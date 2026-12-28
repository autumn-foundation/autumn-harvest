//! Payload-codec key rotation and the lazy re-encryption sweep on the
//! `SQLite` backend.
//!
//! Each test mirrors a Postgres test of `codec_rotation_db_tests.rs` by name.
//! The sweep moves each stored envelope onto the active key. Only the
//! ciphertext changes, so each history decodes and replays as before. A
//! compare-and-swap makes the sweep lose to an erasure. A durable cursor makes
//! it resumable, and a census confirms the end of a pass.
//!
//! A file is one shard, so each report names shard `0`.

// A `#[workflow]` must be `async`, even when its body has no `.await`. A
// workflow input that the body ignores keeps its underscore.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use std::sync::{Arc, Mutex};

use autumn_harvest::WorkflowIdReusePolicy;
use autumn_harvest::aead_codec::{AeadCodec, DataKey};
use autumn_harvest::codec_rotation::reencrypt_event_payload_fields;
use autumn_harvest::entity::{ENTITY_OP_SIGNAL, Entity, EntityMessage};
use autumn_harvest::erase::erasure_tombstone;
use autumn_harvest::payload_codec::{
    CODEC_ENVELOPE_KEY, CODEC_ENVELOPE_KID_KEY, CODEC_LEGACY_KEY_ID, CodecError, IdentityCodec,
    PayloadCodec, PayloadCodecs,
};
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::codec_rotation::{compare_and_swap_event, write_cursor};
use autumn_harvest_sqlite::{RunState, SqliteReader, SqliteRuntime, StartOptions};
use jiff::{SignedDuration, Timestamp};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

// ── codecs ───────────────────────────────────────────────────────────────────

/// Two instances differ only in key material, as in the Postgres file.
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

/// Counts `record_codec_reencrypted` calls.
#[derive(Default)]
struct CountingMetrics {
    reencrypted: Mutex<Vec<(String, u64)>>,
}

impl MetricsRecorder for CountingMetrics {
    fn record_codec_reencrypted(&self, shard: &str, count: u64) {
        self.reencrypted
            .lock()
            .unwrap()
            .push((shard.to_string(), count));
    }
}

/// A registry with `k1` (outgoing) and `k2` (incoming), active on `k1`.
fn two_key_registry() -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    codecs.register_key("k1", Arc::new(XorCodec(0x11))).unwrap();
    codecs.register_key("k2", Arc::new(XorCodec(0x22))).unwrap();
    codecs.set_active_key("k1").unwrap();
    codecs
}

/// As [`two_key_registry`], with AES-256-GCM codecs.
fn two_aead_key_registry() -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    for (key_id, byte) in [("k1", 0x11), ("k2", 0x22)] {
        let key = DataKey::from_bytes(&[byte; 32]).unwrap();
        AeadCodec::new(key_id, &key)
            .unwrap()
            .register_with(&codecs)
            .unwrap();
    }
    codecs.set_active_key("k1").unwrap();
    codecs
}

/// `value` encoded under `key_id`. The active key of `codecs` stays.
fn encode_under(codecs: &PayloadCodecs, key_id: &str, value: &Value) -> Value {
    let restore = codecs.active_key_id();
    codecs.set_active_key(key_id).unwrap();
    let encoded = codecs.encode_payload(value).unwrap();
    codecs.set_active_key(&restore).unwrap();
    encoded
}

// ── workflows ────────────────────────────────────────────────────────────────

/// Returns its input.
#[workflow]
async fn echo_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Waits for `go` and returns its payload.
#[workflow]
async fn wait_wf(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// An entity whose state is the list of applied ops.
#[workflow]
async fn ledger(ctx: &WorkflowContext, input: Value) -> Result<Vec<String>, String> {
    Entity::<Vec<String>>::from_input(ctx, input)
        .run(|mut state: Vec<String>, op: String| async move {
            state.push(op);
            Ok(state)
        })
        .await
        .map_err(|err| err.to_string())
}

// ── harness ──────────────────────────────────────────────────────────────────

fn runtime(path: &std::path::Path, codecs: &PayloadCodecs) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&echo_wf_info());
    rt.register_workflow(&wait_wf_info());
    rt.register_workflow(&ledger_info());
    rt.set_payload_codecs(codecs.clone()).unwrap();
    rt
}

/// Run `echo_wf` with `input` to its end. The history replays.
async fn completed_echo(rt: &mut SqliteRuntime, input: Value) -> ExecutionId {
    let exec = rt.start_workflow("echo_wf", input).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(rt, exec).await;
    exec
}

/// Replay the history of `exec` with the one handler of its workflow.
///
/// The reads happen before the future, so the future holds no runtime.
fn assert_replays(rt: &SqliteRuntime, exec: ExecutionId) -> impl Future<Output = ()> + Send {
    let described = rt.describe(exec).unwrap();
    let name = described.summary.workflow_name.value().unwrap().clone();
    let handler = [echo_wf_info(), wait_wf_info(), ledger_info()]
        .into_iter()
        .find(|info| info.name == name)
        .unwrap()
        .handler;
    let history = rt.load_history(exec).unwrap();
    async move {
        let report = WorkflowReplayer::new()
            .register_fn(&name, handler)
            .replay_from_events(history)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }
}

/// The stored `event_json` of each event of `exec`, in order.
fn raw_events(path: &std::path::Path, exec: ExecutionId) -> Vec<Value> {
    let raw = Connection::open(path).unwrap();
    let mut stmt = raw
        .prepare("SELECT event_json FROM harvest_events WHERE exec_id = ?1 ORDER BY seq")
        .unwrap();
    stmt.query_map([exec.to_string()], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|text| serde_json::from_str(&text.unwrap()).unwrap())
        .collect()
}

/// Every stored `event_json` of the file, in `rowid` order.
fn all_raw_events(path: &std::path::Path) -> Vec<Value> {
    let raw = Connection::open(path).unwrap();
    let mut stmt = raw
        .prepare("SELECT event_json FROM harvest_events ORDER BY rowid")
        .unwrap();
    stmt.query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|text| serde_json::from_str(&text.unwrap()).unwrap())
        .collect()
}

/// Insert one `WorkflowStarted` row whose input is `input`, as stored.
/// `rowid` sets the row id when it is `Some`. Returns the row id.
fn insert_started(path: &std::path::Path, rowid: Option<i64>, seq: i64, input: &Value) -> i64 {
    let raw = Connection::open(path).unwrap();
    let event = json!({
        "type": "WorkflowStarted",
        "data": {"input": input, "timestamp": "2026-08-31T00:00:00Z"}
    });
    raw.execute(
        "INSERT INTO harvest_events (rowid, exec_id, seq, event_json) VALUES (?1, ?2, ?3, ?4)",
        params![
            rowid,
            ExecutionId::new().to_string(),
            seq,
            event.to_string()
        ],
    )
    .unwrap();
    raw.last_insert_rowid()
}

/// Insert `count` `WorkflowStarted` rows, each with an input under `key_id`.
fn insert_under_key(path: &std::path::Path, codecs: &PayloadCodecs, key_id: &str, count: i64) {
    for i in 0..count {
        let encoded = encode_under(codecs, key_id, &json!({ "i": i }));
        insert_started(path, None, 0, &encoded);
    }
}

fn kid_of(event: &Value, field: &str) -> Option<String> {
    event["data"][field][CODEC_ENVELOPE_KEY][CODEC_ENVELOPE_KID_KEY]
        .as_str()
        .or_else(|| event["data"][field][CODEC_ENVELOPE_KID_KEY].as_str())
        .map(str::to_string)
}

fn cursor_row_count(path: &std::path::Path) -> i64 {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM harvest_codec_rotation_cursor",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

/// A shard's raw cursor row, unfiltered by active key.
struct CursorSnapshot {
    active_key_id: String,
    last_event_id: i64,
    rows_reencrypted: i64,
    unresolved_rows: i64,
}

fn cursor_row(conn: &Connection) -> Option<CursorSnapshot> {
    conn.query_row(
        "SELECT active_key_id, last_event_id, rows_reencrypted, unresolved_rows \
         FROM harvest_codec_rotation_cursor WHERE shard_id = 0",
        [],
        |r| {
            Ok(CursorSnapshot {
                active_key_id: r.get(0)?,
                last_event_id: r.get(1)?,
                rows_reencrypted: r.get(2)?,
                unresolved_rows: r.get(3)?,
            })
        },
    )
    .ok()
}

/// A clock that a test moves by hand.
#[derive(Clone)]
struct Clock(Arc<Mutex<Timestamp>>);

impl Clock {
    fn install(rt: &mut SqliteRuntime) -> Self {
        let clock = Self(Arc::new(Mutex::new(Timestamp::now())));
        let read = clock.clone();
        rt.set_clock(move || *read.0.lock().unwrap());
        clock
    }

    fn advance(&self, by: SignedDuration) {
        let mut now = self.0.lock().unwrap();
        *now = now.checked_add(by).unwrap();
    }
}

// ── AC1 to AC4: the sweep converts stored history ────────────────────────────

/// Mirrors `a_kidless_pre_upgrade_row_is_swept_onto_the_active_key`.
#[tokio::test]
async fn a_kidless_pre_upgrade_row_is_swept_onto_the_active_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = PayloadCodecs::default();
    codecs
        .register_key(CODEC_LEGACY_KEY_ID, Arc::new(XorCodec(0x11)))
        .unwrap();
    let mut rt = runtime(&path, &codecs);
    let exec = completed_echo(&mut rt, json!({"user": "alice"})).await;
    let before = raw_events(&path, exec);
    assert!(
        before[0]["data"]["input"].get(CODEC_ENVELOPE_KEY).is_some(),
        "the fixture stores an envelope"
    );
    assert_eq!(kid_of(&before[0], "input"), None, "a kid-less row");

    codecs.register_key("k2", Arc::new(XorCodec(0x22))).unwrap();
    codecs.set_active_key("k2").unwrap();
    let swept = rt.sweep_codec_reencryption_once(100).unwrap();

    assert_eq!(swept, 2, "the input row and the output row");
    let after = raw_events(&path, exec);
    assert_eq!(kid_of(&after[0], "input"), Some("k2".to_string()));
    match &rt.load_history(exec).unwrap()[0] {
        WorkflowEvent::WorkflowStarted { input, .. } => {
            assert_eq!(*input, json!({"user": "alice"}));
        }
        other => panic!("unexpected event: {other:?}"),
    }
    assert_replays(&rt, exec).await;
}

/// Mirrors `new_writes_land_under_the_new_key_immediately_after_a_flip`. The
/// runtime holds a clone taken before the flip.
#[tokio::test]
async fn new_writes_land_under_the_new_key_immediately_after_a_flip() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs.clone());
    let exec = rt.start_workflow("wait_wf", json!({"n": 1})).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    codecs.set_active_key("k2").unwrap();
    rt.send_signal(exec, "go", json!({"n": 2})).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    let rows = raw_events(&path, exec);
    assert_eq!(kid_of(&rows[0], "input"), Some("k1".to_string()));
    let last = rows.last().unwrap();
    assert_eq!(last["type"], "WorkflowCompleted");
    assert_eq!(
        kid_of(last, "output"),
        Some("k2".to_string()),
        "a write through a pre-flip clone must still use the new key"
    );
}

/// Mirrors `a_mixed_key_history_loads_transparently`.
#[tokio::test]
async fn a_mixed_key_history_loads_transparently() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let exec = rt
        .start_workflow("wait_wf", json!({"first": true}))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    codecs.set_active_key("k2").unwrap();
    rt.send_signal(exec, "go", json!({"second": true})).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(&state, RunState::Completed(out) if *out == json!({"second": true})),
        "{state:?}"
    );
    let history = rt.load_history(exec).unwrap();
    match &history[0] {
        WorkflowEvent::WorkflowStarted { input, .. } => {
            assert_eq!(*input, json!({"first": true}));
        }
        other => panic!("unexpected event: {other:?}"),
    }
    assert_replays(&rt, exec).await;
}

/// Mirrors `the_sweep_is_batched_and_resumes_from_its_cursor`.
#[tokio::test]
async fn the_sweep_is_batched_and_resumes_from_its_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    insert_under_key(&path, &codecs, "k1", 5);
    codecs.set_active_key("k2").unwrap();

    let first = rt.sweep_codec_reencryption_once(2).unwrap();
    assert_eq!(first, 2, "the batch limit really bounds the work");

    let progress = rt.codec_rotation_progress().unwrap();
    let cursor = progress.cursor.expect("a cursor row exists after a batch");
    assert!(cursor.last_event_id > 0);
    assert_eq!(cursor.rows_reencrypted, 2);
    assert_eq!(progress.rows_by_key_id.get("k1"), Some(&3));
    assert_eq!(progress.rows_by_key_id.get("k2"), Some(&2));

    let second = rt.sweep_codec_reencryption_once(2).unwrap();
    let third = rt.sweep_codec_reencryption_once(2).unwrap();
    assert_eq!(
        second + third,
        3,
        "the remaining rows convert across batches"
    );

    let done = rt.codec_rotation_progress().unwrap();
    assert_eq!(done.rows_remaining(), 0);
    assert_eq!(done.rows_by_key_id.get("k2"), Some(&5));
}

/// Mirrors `a_zero_batch_size_disables_the_sweep`.
#[tokio::test]
async fn a_zero_batch_size_disables_the_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let exec = completed_echo(&mut rt, json!({"a": 1})).await;
    codecs.set_active_key("k2").unwrap();

    assert_eq!(rt.sweep_codec_reencryption_once(0).unwrap(), 0);
    assert_eq!(
        kid_of(&raw_events(&path, exec)[0], "input"),
        Some("k1".to_string())
    );
}

/// Mirrors `a_converted_shard_stops_rewriting_its_cursor_every_tick`.
#[tokio::test]
async fn a_converted_shard_stops_rewriting_its_cursor_every_tick() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let clock = Clock::install(&mut rt);
    completed_echo(&mut rt, json!({"a": 1})).await;
    codecs.set_active_key("k2").unwrap();

    rt.sweep_codec_reencryption_once(100).unwrap();
    let first = rt.codec_rotation_progress().unwrap().cursor.unwrap();
    assert!(
        first.completed_at.is_some(),
        "a pass that converted everything must be stamped complete"
    );

    clock.advance(SignedDuration::from_secs(1));
    rt.sweep_codec_reencryption_once(100).unwrap();
    let second = rt.codec_rotation_progress().unwrap().cursor.unwrap();

    assert_eq!(
        first.updated_at, second.updated_at,
        "an idle tick on a converted shard must not rewrite the cursor"
    );
    assert_eq!(first.last_event_id, second.last_event_id);
    assert_eq!(first.rows_reencrypted, second.rows_reencrypted);
}

/// Mirrors `re_running_the_sweep_rewrites_nothing`.
#[tokio::test]
async fn re_running_the_sweep_rewrites_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let exec = completed_echo(&mut rt, json!({"a": 1})).await;
    codecs.set_active_key("k2").unwrap();

    assert_eq!(rt.sweep_codec_reencryption_once(100).unwrap(), 2);
    let after_first = raw_events(&path, exec);
    assert_eq!(rt.sweep_codec_reencryption_once(100).unwrap(), 0);
    assert_eq!(
        raw_events(&path, exec),
        after_first,
        "a re-run leaves the stored bytes as they are"
    );
}

/// Mirrors `flipping_the_active_key_starts_a_fresh_pass`.
#[tokio::test]
async fn flipping_the_active_key_starts_a_fresh_pass() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    codecs.register_key("k3", Arc::new(XorCodec(0x33))).unwrap();
    let mut rt = runtime(&path, &codecs);
    insert_under_key(&path, &codecs, "k1", 1);

    codecs.set_active_key("k2").unwrap();
    assert_eq!(rt.sweep_codec_reencryption_once(100).unwrap(), 1);
    codecs.set_active_key("k3").unwrap();
    assert_eq!(
        rt.sweep_codec_reencryption_once(100).unwrap(),
        1,
        "the second rotation must rescan from the start of the shard"
    );
    assert_eq!(
        kid_of(&all_raw_events(&path)[0], "input"),
        Some("k3".to_string())
    );
}

// ── AC5: the fidelity proof of the sanctioned rewrite ────────────────────────

/// Mirrors `replay_fidelity_is_byte_identical_across_a_sweep`, with the XOR
/// codec and with the production AES-256-GCM codec.
#[tokio::test]
async fn replay_fidelity_is_byte_identical_across_a_sweep() {
    assert_replay_fidelity_across_a_sweep("xor", two_key_registry()).await;
    assert_replay_fidelity_across_a_sweep("aes-256-gcm", two_aead_key_registry()).await;
}

async fn assert_replay_fidelity_across_a_sweep(codec_id: &str, codecs: PayloadCodecs) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let mut rt = runtime(&path, &codecs);
    let exec = rt
        .start_workflow("wait_wf", json!({"order": 7, "pii": "alice"}))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    rt.send_signal(exec, "go", json!({"paid": true})).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let decoded_before = serde_json::to_value(rt.load_history(exec).unwrap()).unwrap();
    assert_replays(&rt, exec).await;
    let stored_before = raw_events(&path, exec);
    assert_eq!(
        stored_before[0]["data"]["input"]["codec_id"], codec_id,
        "the fixture runs on {codec_id}"
    );

    codecs.set_active_key("k2").unwrap();
    assert!(rt.sweep_codec_reencryption_once(100).unwrap() > 0);

    let stored_after = raw_events(&path, exec);
    assert_eq!(stored_after.len(), stored_before.len());
    for (before, after) in stored_before.iter().zip(&stored_after) {
        assert_eq!(before["type"], after["type"], "the event type never moves");
    }
    assert_eq!(kid_of(&stored_after[0], "input"), Some("k2".to_string()));
    assert_ne!(stored_after, stored_before, "the ciphertext really changed");
    assert_eq!(
        serde_json::to_value(rt.load_history(exec).unwrap()).unwrap(),
        decoded_before,
        "the decoded history is identical across the sweep"
    );
    assert_replays(&rt, exec).await;
}

/// Mirrors `an_erasure_tombstone_committed_before_the_sweep_is_never_overwritten`.
#[tokio::test]
async fn an_erasure_tombstone_committed_before_the_sweep_is_never_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let exec = completed_echo(&mut rt, json!({"ssn": "123-45-6789"})).await;
    rt.erase_workflow_payloads(exec, "DSR-1").unwrap();
    codecs.set_active_key("k2").unwrap();

    assert_eq!(
        rt.sweep_codec_reencryption_once(100).unwrap(),
        0,
        "there is nothing left to rotate on a tombstone"
    );
    assert_eq!(
        raw_events(&path, exec)[0]["data"]["input"],
        erasure_tombstone()
    );
}

/// Mirrors `a_stale_read_can_never_overwrite_a_committed_erasure`.
#[tokio::test]
async fn a_stale_read_can_never_overwrite_a_committed_erasure() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let exec = completed_echo(&mut rt, json!({"ssn": "123-45-6789"})).await;
    codecs.set_active_key("k2").unwrap();

    // 1. The sweep reads the row and prepares its re-encrypted copy.
    let mut raw = Connection::open(&path).unwrap();
    let (rowid, stale): (i64, String) = raw
        .query_row(
            "SELECT rowid, event_json FROM harvest_events WHERE exec_id = ?1 AND seq = 0",
            [exec.to_string()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let mut candidate: Value = serde_json::from_str(&stale).unwrap();
    let outcome = reencrypt_event_payload_fields(&codecs, &mut candidate).unwrap();
    assert!(outcome.changed(), "the sweep really did produce a rewrite");

    // 2. An erasure tombstones the row and commits.
    rt.erase_workflow_payloads(exec, "DSR-2").unwrap();

    // 3. The write of the sweep must lose.
    let swapped = compare_and_swap_event(&mut raw, rowid, &stale, &candidate.to_string()).unwrap();
    assert!(!swapped, "a stale compare-and-swap must not take effect");
    assert_eq!(
        raw_events(&path, exec)[0]["data"]["input"],
        erasure_tombstone(),
        "the erasure must survive"
    );
}

/// Mirrors `offload_envelopes_and_tombstones_survive_a_sweep_untouched`.
#[tokio::test]
async fn offload_envelopes_and_tombstones_survive_a_sweep_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let offload_envelope = json!({
        "_harvest_offload_envelope": 1,
        "store_id": "mem",
        "key": "blob/abc",
        "len": 4096,
        "checksum": "deadbeef",
    });
    insert_started(&path, None, 0, &offload_envelope);
    insert_started(&path, None, 0, &erasure_tombstone());
    codecs.set_active_key("k2").unwrap();

    assert_eq!(
        rt.sweep_codec_reencryption_once(100).unwrap(),
        0,
        "neither field carries rotatable ciphertext"
    );
    let after = all_raw_events(&path);
    assert_eq!(after[0]["data"]["input"], offload_envelope);
    assert_eq!(after[1]["data"]["input"], erasure_tombstone());
    assert_eq!(
        rt.codec_rotation_progress().unwrap().rows_remaining(),
        0,
        "rows with no ciphertext must not block retirement forever"
    );
}

// ── AC7: the progress report and the metric ──────────────────────────────────

/// Mirrors `rotation_progress_reports_rows_per_key_id_and_the_cursor`.
#[tokio::test]
async fn rotation_progress_reports_rows_per_key_id_and_the_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let rt = runtime(&path, &codecs);
    insert_under_key(&path, &codecs, "k1", 2);
    insert_under_key(&path, &codecs, "k2", 1);
    codecs.set_active_key("k2").unwrap();

    let progress = rt.codec_rotation_progress().unwrap();
    assert_eq!(progress.active_key_id, "k2");
    assert_eq!(progress.rows_by_key_id.get("k1"), Some(&2));
    assert_eq!(progress.rows_by_key_id.get("k2"), Some(&1));
    assert_eq!(progress.rows_remaining(), 2);
    assert!(
        progress.cursor.is_none(),
        "no cursor row exists before the first batch"
    );
}

/// Mirrors `the_sweep_records_the_reencrypted_metric`. A file is shard `0`.
#[tokio::test]
async fn the_sweep_records_the_reencrypted_metric() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    completed_echo(&mut rt, json!({"a": 1})).await;
    codecs.set_active_key("k2").unwrap();
    let metrics = Arc::new(CountingMetrics::default());
    rt.set_metrics(metrics.clone());

    rt.sweep_codec_reencryption_once(100).unwrap();

    assert_eq!(
        metrics.reencrypted.lock().unwrap().clone(),
        vec![("0".to_string(), 2u64)],
        "harvest.codec.reencrypted is labelled by shard and counts swept rows"
    );
}

/// Mirrors `a_near_envelope_is_neither_counted_nor_swept`,
/// `a_four_key_version_1_payload_is_not_counted_by_the_census` and
/// `a_nested_near_envelope_is_neither_counted_nor_swept`.
#[tokio::test]
async fn a_near_envelope_is_neither_counted_nor_swept() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    for near in [
        json!({"_harvest_codec_envelope": 2, "codec_id": "xor", "data": "AAAA", "x": true}),
        json!({"_harvest_codec_envelope": 1, "codec_id": "xor", "data": "AAAA", "x": 1}),
        json!({"_harvest_codec_envelope": {"codec_id": "xor", "data": "AAAA"}, "x": 1}),
        json!({"_harvest_codec_envelope": {"codec_id": "xor", "data": "AAAA", "kid": "a b"}}),
    ] {
        insert_started(&path, None, 0, &near);
    }
    codecs.set_active_key("k2").unwrap();

    assert_eq!(
        rt.codec_rotation_progress().unwrap().rows_remaining(),
        0,
        "a near-envelope must not be counted by the census"
    );
    assert_eq!(
        rt.sweep_codec_reencryption_once(100).unwrap(),
        0,
        "and must not be swept either"
    );
}

/// Mirrors `a_nested_envelope_is_counted_and_swept`.
///
/// The identity codec escapes envelope-shaped business data into the nested
/// shape. The census counts that row, and the sweep converts it.
#[tokio::test]
async fn a_nested_envelope_is_counted_and_swept() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = PayloadCodecs::default();
    codecs.register_key("k1", Arc::new(IdentityCodec)).unwrap();
    codecs.register_key("k2", Arc::new(XorCodec(0x22))).unwrap();
    codecs.set_active_key("k1").unwrap();
    let mut rt = runtime(&path, &codecs);
    let colliding = json!({
        "_harvest_codec_envelope": 2,
        "codec_id": "xor",
        "data": "AAAA",
        "kid": "k9",
    });
    let encoded = codecs.encode_payload(&colliding).unwrap();
    assert_eq!(
        encoded.as_object().map(serde_json::Map::len),
        Some(1),
        "the escaped value is nested, one top-level key: {encoded}"
    );
    assert_eq!(encoded[CODEC_ENVELOPE_KEY]["codec_id"], "identity");
    assert_eq!(encoded[CODEC_ENVELOPE_KEY][CODEC_ENVELOPE_KID_KEY], "k1");
    insert_started(&path, None, 0, &encoded);
    codecs.set_active_key("k2").unwrap();

    assert_eq!(rt.codec_rotation_progress().unwrap().rows_remaining(), 1);
    assert_eq!(rt.sweep_codec_reencryption_once(100).unwrap(), 1);
    assert_eq!(rt.codec_rotation_progress().unwrap().rows_remaining(), 0);
    let converted = all_raw_events(&path).remove(0);
    assert_eq!(kid_of(&converted, "input"), Some("k2".to_string()));
    let decoded = codecs.decode_payload(&converted["data"]["input"]).unwrap();
    assert_eq!(
        decoded, colliding,
        "the business value survives byte-identical"
    );
}

/// Mirrors `a_registry_with_no_keyed_codecs_sweeps_nothing_and_writes_no_cursor`.
#[tokio::test]
async fn a_registry_with_no_keyed_codecs_sweeps_nothing_and_writes_no_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(XorCodec(0x11)));
    let mut rt = runtime(&path, &codecs);
    let exec = completed_echo(&mut rt, json!({"a": 1})).await;
    let before = raw_events(&path, exec);

    assert_eq!(rt.sweep_codec_reencryption_once(100).unwrap(), 0);
    assert_eq!(raw_events(&path, exec), before);
    assert_eq!(
        cursor_row_count(&path),
        0,
        "an un-rotated deployment must not even create a cursor row"
    );
    assert!(
        rt.codec_rotation_progress()
            .unwrap()
            .rows_by_key_id
            .is_empty(),
        "the admin read must not run the census when rotation was never adopted"
    );
}

/// Mirrors `rolling_back_to_a_previous_key_rescans_the_shard`.
#[tokio::test]
async fn rolling_back_to_a_previous_key_rescans_the_shard() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    insert_under_key(&path, &codecs, "k1", 1);

    codecs.set_active_key("k2").unwrap();
    assert_eq!(rt.sweep_codec_reencryption_once(100).unwrap(), 1);
    assert!(
        rt.codec_rotation_progress()
            .unwrap()
            .cursor
            .unwrap()
            .completed_at
            .is_some(),
        "the forward pass completed"
    );

    codecs.set_active_key("k1").unwrap();
    assert_eq!(
        rt.sweep_codec_reencryption_once(100).unwrap(),
        1,
        "a rollback must rescan the shard, not resume the old k1 cursor"
    );
    assert_eq!(
        kid_of(&all_raw_events(&path)[0], "input"),
        Some("k1".to_string())
    );
    assert_eq!(rt.codec_rotation_progress().unwrap().rows_remaining(), 0);
}

/// Mirrors `an_unconvertible_row_is_retried_once_its_key_comes_back`.
#[tokio::test]
async fn an_unconvertible_row_is_retried_once_its_key_comes_back() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let writer = PayloadCodecs::default();
    writer.register_key("k0", Arc::new(XorCodec(0x00))).unwrap();
    insert_under_key(&path_ready(&path), &writer, "k0", 1);

    let codecs = PayloadCodecs::default();
    codecs.register_key("k2", Arc::new(XorCodec(0x22))).unwrap();
    let mut rt = runtime(&path, &codecs);

    assert_eq!(rt.sweep_codec_reencryption_once(100).unwrap(), 0);
    let stalled = rt.codec_rotation_progress().unwrap().cursor.unwrap();
    assert!(
        stalled.completed_at.is_none(),
        "a pass that left a row unconverted must NOT report itself complete"
    );
    assert_eq!(
        stalled.last_event_id, 0,
        "and must rewind so the row gets another attempt"
    );

    codecs.register_key("k0", Arc::new(XorCodec(0x00))).unwrap();
    assert_eq!(
        rt.sweep_codec_reencryption_once(100).unwrap(),
        1,
        "the row is picked up with no manual step"
    );
    let done = rt.codec_rotation_progress().unwrap();
    assert_eq!(done.rows_remaining(), 0);
    assert!(done.cursor.unwrap().completed_at.is_some());
}

/// Create the schema of `path` with a runtime that drops at once.
fn path_ready(path: &std::path::Path) -> std::path::PathBuf {
    drop(SqliteRuntime::open(path).unwrap());
    path.to_path_buf()
}

/// Mirrors `a_crafted_key_id_in_stored_input_is_not_counted`. Business data
/// that names a key id is not an envelope.
#[tokio::test]
async fn a_crafted_key_id_in_stored_input_is_not_counted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let exec = completed_echo(
        &mut rt,
        json!({"_harvest_codec_envelope": {"codec_id": "xor", "data": "AAAA", "kid": "evil"}}),
    )
    .await;
    codecs.set_active_key("k2").unwrap();

    let progress = rt.codec_rotation_progress().unwrap();
    assert_eq!(progress.rows_by_key_id.get("evil"), None, "{progress:?}");
    rt.sweep_codec_reencryption_once(100).unwrap();
    assert_eq!(rt.codec_rotation_progress().unwrap().rows_remaining(), 0);
    assert_replays(&rt, exec).await;
}

/// Mirrors `shard_progress_classifies_against_the_pinned_key_not_the_live_one`.
#[tokio::test]
async fn shard_progress_classifies_against_the_pinned_key_not_the_live_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let rt = runtime(&path, &codecs);
    insert_under_key(&path, &codecs, "k1", 2);

    // The report pinned `k1`, and the live key moved on to `k2`.
    codecs.set_active_key("k2").unwrap();
    let pinned = rt.codec_rotation_progress_against("k1").unwrap();
    assert_eq!(pinned.active_key_id, "k1");
    assert_eq!(pinned.rows_remaining(), 0);

    let reader = SqliteReader::open(&path).unwrap();
    let read = reader
        .codec_rotation_progress_against(&codecs, "k2")
        .unwrap();
    assert_eq!(read.active_key_id, "k2");
    assert_eq!(read.rows_remaining(), 2);
}

/// Mirrors `a_row_committing_below_the_cursor_is_still_converted`. A purge
/// can free the top `rowid`, so a new row can land below the cursor.
#[tokio::test]
async fn a_row_committing_below_the_cursor_is_still_converted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let clock = Clock::install(&mut rt);
    let early = encode_under(&codecs, "k1", &json!({"early": true}));
    insert_started(&path, Some(10_000), 0, &early);

    codecs.set_active_key("k2").unwrap();
    rt.sweep_codec_reencryption_once(100).unwrap();
    let cursor = rt.codec_rotation_progress().unwrap().cursor.unwrap();
    assert_eq!(cursor.last_event_id, 10_000);
    assert!(
        cursor.completed_at.is_some(),
        "the first pass must complete"
    );

    let late = encode_under(&codecs, "k1", &json!({"late": true}));
    insert_started(&path, Some(5_000), 0, &late);
    for _ in 0..3 {
        rt.sweep_codec_reencryption_once(100).unwrap();
    }
    assert_eq!(
        rt.codec_rotation_progress().unwrap().rows_remaining(),
        1,
        "inside the revalidation window the sweep must not re-census"
    );

    clock.advance(SignedDuration::from_secs(301));
    for _ in 0..3 {
        rt.sweep_codec_reencryption_once(100).unwrap();
    }
    assert_eq!(
        rt.codec_rotation_progress().unwrap().rows_remaining(),
        0,
        "once the revalidation clock comes round, the row below the cursor converts"
    );
}

/// Mirrors `a_cursor_from_another_key_is_not_reported_as_the_active_keys`.
#[tokio::test]
async fn a_cursor_from_another_key_is_not_reported_as_the_active_keys() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    insert_under_key(&path, &codecs, "k1", 1);

    codecs.set_active_key("k2").unwrap();
    rt.sweep_codec_reencryption_once(100).unwrap();
    let k2_cursor = rt.codec_rotation_progress().unwrap().cursor.unwrap();
    assert_eq!(k2_cursor.active_key_id, "k2");
    assert!(k2_cursor.completed_at.is_some());

    codecs.set_active_key("k1").unwrap();
    let k1_view = rt.codec_rotation_progress().unwrap();
    assert_eq!(k1_view.active_key_id, "k1");
    assert!(
        k1_view.cursor.is_none(),
        "a cursor recorded for a different key must not be reported as this key's"
    );
}

/// Mirrors `a_completed_cursor_advances_over_rows_it_has_examined`.
#[tokio::test]
async fn a_completed_cursor_advances_over_rows_it_has_examined() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    insert_under_key(&path, &codecs, "k1", 1);
    codecs.set_active_key("k2").unwrap();
    rt.sweep_codec_reencryption_once(100).unwrap();
    let first = rt.codec_rotation_progress().unwrap().cursor.unwrap();
    assert!(first.completed_at.is_some());

    insert_under_key(&path, &codecs, "k2", 1);
    rt.sweep_codec_reencryption_once(100).unwrap();
    let after = rt.codec_rotation_progress().unwrap().cursor.unwrap();
    assert!(
        after.last_event_id > first.last_event_id,
        "the cursor must advance over rows the tick already examined"
    );
    assert!(
        after.completed_at.is_some(),
        "advancing over converted rows must not un-complete the pass"
    );
}

// ── The cursor write is a compare-and-swap ───────────────────────────────────

/// A raw connection to a file that a runtime created.
fn cursor_conn(dir: &tempfile::TempDir) -> Connection {
    let path = dir.path().join("rotation.db");
    Connection::open(path_ready(&path)).unwrap()
}

/// Mirrors `a_stale_cursor_write_cannot_overwrite_newer_progress`.
#[test]
fn a_stale_cursor_write_cannot_overwrite_newer_progress() {
    let dir = tempfile::tempdir().unwrap();
    let conn = cursor_conn(&dir);
    let now = Timestamp::now();

    assert!(write_cursor(&conn, "k2", 100, 50, 0, None, now).unwrap());
    assert!(write_cursor(&conn, "k2", 200, 60, 0, None, now).unwrap());
    assert!(
        !write_cursor(&conn, "k2", 150, 55, 0, None, now).unwrap(),
        "a write computed from a stale read must be dropped"
    );
    let cursor = cursor_row(&conn).unwrap();
    assert_eq!(
        cursor.last_event_id, 200,
        "the cursor must not move backward"
    );
    assert_eq!(cursor.rows_reencrypted, 60, "the total must not decrease");
}

/// Mirrors `a_deliberate_rewind_to_zero_always_applies`.
#[test]
fn a_deliberate_rewind_to_zero_always_applies() {
    let dir = tempfile::tempdir().unwrap();
    let conn = cursor_conn(&dir);
    let now = Timestamp::now();

    assert!(write_cursor(&conn, "k2", 500, 40, 0, None, now).unwrap());
    assert!(
        write_cursor(&conn, "k2", 0, 40, 3, None, now).unwrap(),
        "a rewind to last_event_id = 0 must always apply"
    );
    let cursor = cursor_row(&conn).unwrap();
    assert_eq!(cursor.last_event_id, 0);
    assert_eq!(cursor.unresolved_rows, 3);
}

/// Mirrors `a_stale_rewind_cannot_decrease_rows_reencrypted`.
#[test]
fn a_stale_rewind_cannot_decrease_rows_reencrypted() {
    let dir = tempfile::tempdir().unwrap();
    let conn = cursor_conn(&dir);
    let now = Timestamp::now();

    assert!(write_cursor(&conn, "k2", 500, 100, 0, None, now).unwrap());
    assert!(write_cursor(&conn, "k2", 0, 130, 20, None, now).unwrap());
    assert!(
        !write_cursor(&conn, "k2", 0, 120, 30, None, now).unwrap(),
        "a stale rewind must not decrease rows_reencrypted"
    );
    assert_eq!(cursor_row(&conn).unwrap().rows_reencrypted, 130);
}

/// Mirrors `a_new_active_key_always_starts_a_fresh_pass`.
#[test]
fn a_new_active_key_always_starts_a_fresh_pass() {
    let dir = tempfile::tempdir().unwrap();
    let conn = cursor_conn(&dir);
    let now = Timestamp::now();

    write_cursor(&conn, "k1", 900, 80, 0, None, now).unwrap();
    assert!(
        write_cursor(&conn, "k2", 10, 1, 0, None, now).unwrap(),
        "a cursor write for a different active key must always apply"
    );
    let cursor = cursor_row(&conn).unwrap();
    assert_eq!(cursor.active_key_id, "k2");
    assert_eq!(cursor.last_event_id, 10);
    assert_eq!(cursor.rows_reencrypted, 1);
}

// ── The revalidation deadline ────────────────────────────────────────────────

/// The stored revalidation deadline, in epoch microseconds.
fn deadline(path: &std::path::Path) -> Option<i64> {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT next_revalidation_at FROM harvest_codec_rotation_cursor WHERE shard_id = 0",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

/// Mirrors `an_ordinary_advancing_write_does_not_reset_the_revalidation_deadline`.
#[tokio::test]
async fn an_ordinary_advancing_write_does_not_reset_the_revalidation_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let clock = Clock::install(&mut rt);
    insert_under_key(&path, &codecs, "k1", 1);
    codecs.set_active_key("k2").unwrap();
    rt.sweep_codec_reencryption_once(100).unwrap();
    let armed = deadline(&path).expect("a completed pass arms the deadline");

    clock.advance(SignedDuration::from_secs(10));
    insert_under_key(&path, &codecs, "k2", 1);
    rt.sweep_codec_reencryption_once(100).unwrap();

    assert_eq!(
        deadline(&path),
        Some(armed),
        "an advancing write over a complete pass keeps the deadline"
    );
}

/// Mirrors `a_claimed_idle_revalidation_still_bumps_updated_at`.
#[tokio::test]
async fn a_claimed_idle_revalidation_still_bumps_updated_at() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let clock = Clock::install(&mut rt);
    insert_under_key(&path, &codecs, "k1", 1);
    codecs.set_active_key("k2").unwrap();
    rt.sweep_codec_reencryption_once(100).unwrap();
    let first = rt.codec_rotation_progress().unwrap().cursor.unwrap();

    clock.advance(SignedDuration::from_secs(301));
    rt.sweep_codec_reencryption_once(100).unwrap();
    let second = rt.codec_rotation_progress().unwrap().cursor.unwrap();

    assert!(
        second.updated_at > first.updated_at,
        "the claim is a write, so updated_at records it"
    );
    assert!(second.next_revalidation_at > first.next_revalidation_at);
    assert!(
        second.completed_at.is_some(),
        "a clean re-census keeps the stamp"
    );
}

// ── The codec columns ────────────────────────────────────────────────────────

/// The stored snapshot of the entity state row of `exec`.
fn stored_snapshot(path: &std::path::Path, exec: ExecutionId) -> Value {
    let text: String = Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT snapshot FROM harvest_entity_state WHERE exec_id = ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

/// Run the entity `key` through one op and its delete. Its snapshot row
/// stays. The history replays.
async fn completed_snapshot(rt: &mut SqliteRuntime, key: &str) -> ExecutionId {
    let mut exec = None;
    for message in [EntityMessage::op("a".to_owned()), EntityMessage::delete()] {
        let outcome = rt
            .signal_with_start(autumn_harvest_sqlite::SignalWithStart {
                workflow_name: "ledger",
                workflow_id: key,
                input: json!({}),
                reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
                signal_name: ENTITY_OP_SIGNAL,
                signal_payload: serde_json::to_value(message).unwrap(),
                idempotency_key: None,
                tenant: None,
                queue: None,
                load_shed: false,
            })
            .unwrap();
        exec = Some(outcome.exec_id);
    }
    let exec = exec.unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(rt, exec).await;
    exec
}

/// The count of stored events of the file with a payload field under
/// `key_id`.
fn events_under(path: &std::path::Path, key_id: &str) -> i64 {
    let fields = [
        "input",
        "output",
        "payload",
        "details",
        "value",
        "last_completion_result",
    ];
    let count = all_raw_events(path)
        .iter()
        .filter(|event| {
            fields
                .iter()
                .any(|field| kid_of(event, field).as_deref() == Some(key_id))
        })
        .count();
    i64::try_from(count).unwrap()
}

/// Mirrors `the_census_counts_every_codec_column`. The entity state snapshot
/// copies the ciphertext of its event, so it is a codec column here too.
#[tokio::test(flavor = "multi_thread")]
async fn the_census_counts_every_codec_column() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let exec = completed_snapshot(&mut rt, "acct-1").await;
    let snapshot = stored_snapshot(&path, exec);
    assert_eq!(
        kid_of(&json!({"data": {"value": snapshot}}), "value").as_deref(),
        Some("k1"),
        "{snapshot}"
    );

    let progress = rt.codec_rotation_progress().unwrap();
    assert_eq!(
        progress.rows_by_key_id.get("k1"),
        Some(&(events_under(&path, "k1") + 1)),
        "the census counts each event row and the snapshot cell"
    );
}

/// Mirrors `the_sweep_re_encrypts_every_codec_column_without_changing_plaintext`.
#[tokio::test(flavor = "multi_thread")]
async fn the_sweep_re_encrypts_every_codec_column_without_changing_plaintext() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let exec = completed_snapshot(&mut rt, "acct-1").await;
    let before = codecs
        .decode_payload(&stored_snapshot(&path, exec))
        .unwrap();
    codecs.set_active_key("k2").unwrap();

    while rt.sweep_codec_reencryption_once(100).unwrap() > 0 {}
    let after = stored_snapshot(&path, exec);

    assert_eq!(
        after[CODEC_ENVELOPE_KID_KEY], "k2",
        "the snapshot moved onto the active key: {after}"
    );
    assert_eq!(codecs.decode_payload(&after).unwrap(), before);
    let progress = rt.codec_rotation_progress().unwrap();
    assert_eq!(progress.rows_remaining(), 0, "{progress:?}");
    assert!(progress.cursor.unwrap().completed_at.is_some());
}

/// Mirrors `the_column_sweep_loses_to_an_erasure`.
#[tokio::test(flavor = "multi_thread")]
async fn the_column_sweep_loses_to_an_erasure() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let exec = completed_snapshot(&mut rt, "acct-1").await;
    rt.erase_workflow_payloads(exec, "DSR-3").unwrap();
    codecs.set_active_key("k2").unwrap();

    assert_eq!(rt.sweep_codec_reencryption_once(100).unwrap(), 0);
    assert_eq!(stored_snapshot(&path, exec), erasure_tombstone());
}

/// Mirrors `an_undecodable_column_cell_blocks_completion_but_not_its_neighbours`.
#[tokio::test(flavor = "multi_thread")]
async fn an_undecodable_column_cell_blocks_completion_but_not_its_neighbours() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let good = completed_snapshot(&mut rt, "acct-1").await;
    let bad = completed_snapshot(&mut rt, "acct-2").await;
    // The second cell names a key that no codec holds.
    let mut damaged = stored_snapshot(&path, bad);
    damaged[CODEC_ENVELOPE_KID_KEY] = json!("gone");
    Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE harvest_entity_state SET snapshot = ?2 WHERE exec_id = ?1",
            params![bad.to_string(), damaged.to_string()],
        )
        .unwrap();
    codecs.set_active_key("k2").unwrap();

    for _ in 0..3 {
        rt.sweep_codec_reencryption_once(100).unwrap();
    }

    assert_eq!(stored_snapshot(&path, good)[CODEC_ENVELOPE_KID_KEY], "k2");
    let progress = rt.codec_rotation_progress().unwrap();
    assert_eq!(progress.rows_by_key_id.get("gone"), Some(&1));
    assert!(
        progress.cursor.unwrap().completed_at.is_none(),
        "an undecodable cell keeps the pass open"
    );
}

// ── The completion columns ───────────────────────────────────────────────────

/// The value that each completion column of these tests holds.
fn completion_value() -> Value {
    json!({ "result": { "email": "erin@example.com" } })
}

/// Seed the completion columns of `exec` under `key_id`. The rows are one
/// delivery, its `CALLBACK` dead letter and one deferred trigger start of
/// the run. Each row stays out of a pump and a relay.
fn seed_completion_columns(
    path: &std::path::Path,
    codecs: &PayloadCodecs,
    key_id: &str,
    exec: ExecutionId,
) {
    let encoded = encode_under(codecs, key_id, &completion_value()).to_string();
    let raw = Connection::open(path).unwrap();
    let delivery = uuid::Uuid::new_v4().to_string();
    raw.execute(
        "INSERT INTO harvest_completion_deliveries \
           (id, exec_id, callback_index, workflow_name, workflow_id, target_url, \
            event_filter, terminal_state, payload, state, attempt, max_attempts, \
            retry_policy, next_attempt_at, created_at_us, updated_at_us) \
         VALUES (?1, ?2, 0, 'echo_wf', 'e', 'https://receiver.example.com/hook', \
                 '{\"type\":\"AnyTerminal\"}', 'COMPLETED', ?3, 'FAILED', 5, 5, '{}', \
                 0, 0, 0)",
        params![delivery, exec.to_string(), encoded],
    )
    .unwrap();
    raw.execute(
        "INSERT INTO harvest_dead_letters \
           (id, original_task_id, queue_name, task_type, exec_id, input_json, error, \
            attempts, failed_at) \
         VALUES (?1, ?2, 'completion-callback', 'CALLBACK', ?3, ?4, 'exhausted', 5, 0)",
        params![
            uuid::Uuid::new_v4().to_string(),
            delivery,
            exec.to_string(),
            encoded
        ],
    )
    .unwrap();
    raw.execute(
        "INSERT INTO harvest_completion_trigger_outbox \
           (id, source_exec_id, trigger_id, target_shard, target_workflow_name, \
            target_workflow_id, target_input, priority, max_workflow_input_bytes, \
            created_at_us, next_attempt_at) \
         VALUES (?1, ?2, 'trigger', 0, 'echo_wf', 'target', ?3, '\"Normal\"', 1024, 0, ?4)",
        params![
            uuid::Uuid::new_v4().to_string(),
            exec.to_string(),
            encoded,
            i64::MAX / 2
        ],
    )
    .unwrap();
}

/// The stored cell of each completion column of `exec`: the delivery
/// payload, the dead letter input and the outbox input.
fn completion_cells(path: &std::path::Path, exec: ExecutionId) -> Vec<Value> {
    let raw = Connection::open(path).unwrap();
    [
        "SELECT payload FROM harvest_completion_deliveries WHERE exec_id = ?1",
        "SELECT input_json FROM harvest_dead_letters WHERE exec_id = ?1",
        "SELECT target_input FROM harvest_completion_trigger_outbox WHERE source_exec_id = ?1",
    ]
    .into_iter()
    .map(|sql| {
        let text: String = raw
            .query_row(sql, [exec.to_string()], |r| r.get(0))
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        serde_json::from_str(&text).unwrap()
    })
    .collect()
}

/// Each completion column is a codec column, as on Postgres. The census
/// counts each cell. The sweep moves each cell onto the active key, and the
/// plaintext stays.
#[tokio::test]
async fn the_sweep_re_encrypts_the_completion_columns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let exec = completed_echo(&mut rt, json!({ "n": 1 })).await;
    seed_completion_columns(&path, &codecs, "k1", exec);
    let events = events_under(&path, "k1");
    assert_eq!(
        rt.codec_rotation_progress()
            .unwrap()
            .rows_by_key_id
            .get("k1"),
        Some(&(events + 3)),
        "the census counts each completion cell"
    );
    codecs.set_active_key("k2").unwrap();

    while rt.sweep_codec_reencryption_once(100).unwrap() > 0 {}

    for cell in completion_cells(&path, exec) {
        assert_eq!(cell[CODEC_ENVELOPE_KID_KEY], "k2", "{cell}");
        assert_eq!(codecs.decode_payload(&cell).unwrap(), completion_value());
    }
    let progress = rt.codec_rotation_progress().unwrap();
    assert_eq!(progress.rows_remaining(), 0, "{progress:?}");
    assert!(progress.cursor.unwrap().completed_at.is_some());
    assert_replays(&rt, exec).await;
}

/// A deferred start of a remote verdict keeps the digest of its planned
/// input in its frozen target, in the column form of its input. The census
/// counts that digest, and the sweep moves it onto the active key. The
/// Postgres outbox stores no frozen target, so this test has no twin.
#[tokio::test]
async fn the_sweep_re_encrypts_the_outbox_input_digest() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let exec = completed_echo(&mut rt, json!({ "n": 1 })).await;
    let digest = json!("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef");
    let frozen = json!({
        "workflow_name": "echo_wf",
        "input_digest": encode_under(&codecs, "k1", &digest),
    });
    let raw = Connection::open(&path).unwrap();
    raw.execute(
        "INSERT INTO harvest_completion_trigger_outbox \
           (id, source_exec_id, trigger_id, target_shard, target_workflow_name, \
            target_workflow_id, target_input, priority, max_workflow_input_bytes, \
            created_at_us, next_attempt_at, frozen_target_json) \
         VALUES (?1, ?2, 'trigger', 0, 'echo_wf', 'target', '{}', '\"Normal\"', 1024, 0, ?3, ?4)",
        params![
            uuid::Uuid::new_v4().to_string(),
            exec.to_string(),
            i64::MAX / 2,
            frozen.to_string()
        ],
    )
    .unwrap();
    let events = events_under(&path, "k1");
    assert_eq!(
        rt.codec_rotation_progress()
            .unwrap()
            .rows_by_key_id
            .get("k1"),
        Some(&(events + 1)),
        "the census counts the outbox digest"
    );
    codecs.set_active_key("k2").unwrap();

    while rt.sweep_codec_reencryption_once(100).unwrap() > 0 {}

    let text: String = raw
        .query_row(
            "SELECT frozen_target_json FROM harvest_completion_trigger_outbox",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let stored: Value = serde_json::from_str(&text).unwrap();
    let cell = &stored["input_digest"];
    assert_eq!(cell[CODEC_ENVELOPE_KID_KEY], "k2", "{cell}");
    assert_eq!(codecs.decode_payload(cell).unwrap(), digest);
    assert_eq!(stored["workflow_name"], "echo_wf", "{stored}");
    let progress = rt.codec_rotation_progress().unwrap();
    assert_eq!(progress.rows_remaining(), 0, "{progress:?}");
}

/// Mirrors `the_column_sweep_loses_to_an_erasure` for the completion
/// columns. The erasure tombstones the delivery payload and the dead letter
/// input, and deletes the waiting start. The sweep writes no ciphertext
/// over a tombstone.
#[tokio::test]
async fn the_completion_column_sweep_loses_to_an_erasure() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    let mut rt = runtime(&path, &codecs);
    let exec = completed_echo(&mut rt, json!({ "n": 1 })).await;
    seed_completion_columns(&path, &codecs, "k1", exec);
    rt.erase_workflow_payloads(exec, "DSR-6").unwrap();
    codecs.set_active_key("k2").unwrap();

    while rt.sweep_codec_reencryption_once(100).unwrap() > 0 {}

    let raw = Connection::open(&path).unwrap();
    for sql in [
        "SELECT payload FROM harvest_completion_deliveries WHERE exec_id = ?1",
        "SELECT input_json FROM harvest_dead_letters WHERE exec_id = ?1",
    ] {
        let text: String = raw
            .query_row(sql, [exec.to_string()], |r| r.get(0))
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&text).unwrap(),
            erasure_tombstone(),
            "{sql}"
        );
    }
    let waiting: i64 = raw
        .query_row(
            "SELECT count(*) FROM harvest_completion_trigger_outbox WHERE source_exec_id = ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(waiting, 0, "the erasure deleted the waiting start");
}

// ── The run columns ──────────────────────────────────────────────────────────

/// The run column cells of `exec` and its signal payload cell, as stored:
/// the input, the output, the memo and the payload.
fn run_column_cells(path: &std::path::Path, exec: ExecutionId) -> Vec<Value> {
    let raw = Connection::open(path).unwrap();
    [
        "SELECT input_json FROM harvest_executions WHERE exec_id = ?1",
        "SELECT output_json FROM harvest_executions WHERE exec_id = ?1",
        "SELECT memo FROM harvest_executions WHERE exec_id = ?1",
        "SELECT payload_json FROM harvest_signals WHERE exec_id = ?1",
    ]
    .into_iter()
    .map(|sql| {
        let text: String = raw
            .query_row(sql, [exec.to_string()], |r| r.get(0))
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        serde_json::from_str(&text).unwrap()
    })
    .collect()
}

/// With column encoding on, the run columns and the signal payloads are
/// codec columns, as on Postgres. The census counts each cell. The sweep
/// moves each cell onto the active key, and the plaintext stays.
#[tokio::test]
async fn the_sweep_re_encrypts_the_run_columns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotation.db");
    let codecs = two_key_registry();
    codecs.set_column_encoding(true);
    let mut rt = runtime(&path, &codecs);
    let exec = rt
        .start_workflow_with_options(
            "wait_wf",
            json!({ "card": "4111" }),
            StartOptions::new().memo(json!({ "note": "vip" })),
        )
        .unwrap()
        .exec_id;
    rt.run_until_blocked(exec).await.unwrap();
    rt.send_signal(exec, "go", json!({ "pin": "1234" }))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let plain = [
        json!({ "card": "4111" }),
        json!({ "pin": "1234" }),
        json!({ "note": "vip" }),
        json!({ "pin": "1234" }),
    ];
    let events = events_under(&path, "k1");
    assert_eq!(
        rt.codec_rotation_progress()
            .unwrap()
            .rows_by_key_id
            .get("k1"),
        Some(&(events + 4)),
        "the census counts each run column cell"
    );
    codecs.set_active_key("k2").unwrap();

    while rt.sweep_codec_reencryption_once(100).unwrap() > 0 {}

    for (cell, plain) in run_column_cells(&path, exec).iter().zip(plain) {
        assert_eq!(cell[CODEC_ENVELOPE_KID_KEY], "k2", "{cell}");
        assert_eq!(codecs.decode_payload(cell).unwrap(), plain);
    }
    let progress = rt.codec_rotation_progress().unwrap();
    assert_eq!(progress.rows_remaining(), 0, "{progress:?}");
    assert_replays(&rt, exec).await;
}
