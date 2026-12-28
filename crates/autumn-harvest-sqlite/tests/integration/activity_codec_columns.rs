//! Column encoding of the activity rows on the `SQLite` backend.
//!
//! Each test mirrors a test of the Postgres `codec_column_coverage_tests.rs`.
//! With column encoding on, an activity task stores its input and its
//! heartbeat checkpoint encoded, and its result in the attempt log. An
//! external handoff stores its input encoded. The body and the dispatcher
//! read plaintext. A cell that does not decode fails the attempt with
//! `PayloadDecodeFailed`, and the body never runs.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use autumn_harvest::dlq_model::NewDeadLetterEntry;
use autumn_harvest::erase::erasure_tombstone;
use autumn_harvest::failure::ERROR_TYPE_PAYLOAD_DECODE_FAILED;
use autumn_harvest::payload_codec::{
    CODEC_ENVELOPE_KEY, CODEC_ENVELOPE_KID_KEY, CodecError, PayloadCodec, PayloadCodecs,
    is_codec_envelope,
};
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ExternalHandoffFilter, RunState, SqliteReader, SqliteRuntime, StartOptions, run_remote_task,
};
use serde_json::{Value, json};

// ── Codecs ───────────────────────────────────────────────────────────────────

/// Byte-reversal "encryption", as in `payload_codec.rs`.
#[derive(Debug)]
struct ReverseCodec;

impl PayloadCodec for ReverseCodec {
    fn codec_id(&self) -> &'static str {
        "reverse"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut bytes = raw.to_vec();
        bytes.reverse();
        Ok(bytes)
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut bytes = encoded.to_vec();
        bytes.reverse();
        Ok(bytes)
    }
}

/// Two instances differ only in key material, as in `codec_rotation.rs`.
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

/// The reverse codecs. Column encoding is off.
fn reverse_codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs
}

/// The reverse codecs with column encoding on, as
/// `HarvestBuilder::encode_payload_columns` sets them on Postgres.
fn column_codecs() -> PayloadCodecs {
    let codecs = reverse_codecs();
    codecs.set_column_encoding(true);
    codecs
}

/// Keys `k1` and `k2`, active on `k1`, with column encoding on.
fn two_key_column_codecs() -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    codecs.register_key("k1", Arc::new(XorCodec(0x11))).unwrap();
    codecs.register_key("k2", Arc::new(XorCodec(0x22))).unwrap();
    codecs.set_active_key("k1").unwrap();
    codecs.set_column_encoding(true);
    codecs
}

/// Each secret of this file starts with this marker. A stored cell that
/// holds it holds plaintext.
const PLAIN: &str = "plain-";

fn input() -> Value {
    json!({ "ssn": format!("{PLAIN}ssn") })
}

fn checkpoint() -> Value {
    json!({ "cursor": format!("{PLAIN}cursor") })
}

// ── Activities and workflows ─────────────────────────────────────────────────

/// Writes a checkpoint and fails on its first attempt. The retry returns
/// its input and the checkpoint that it read.
#[activity(retry = RetryPolicy::fixed(2, Duration::ZERO))]
async fn cc_checkpoint(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    let seen: Option<Value> = ctx.heartbeat_details().map_err(|e| e.to_string())?;
    if ctx.attempt() == 1 {
        ctx.heartbeat(checkpoint())
            .await
            .map_err(|e| e.to_string())?;
        return Err("retry after a checkpoint".to_owned());
    }
    Ok(json!({ "input": input, "seen": seen }))
}

#[workflow]
async fn cc_checkpoint_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&cc_checkpoint_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// Returns its input and the checkpoint that it read.
#[activity]
async fn cc_resume(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    let seen: Option<Value> = ctx.heartbeat_details().map_err(|e| e.to_string())?;
    Ok(json!({ "input": input, "seen": seen }))
}

#[workflow]
async fn cc_resume_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&cc_resume_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// Counts the runs of `cc_guarded`. No test runs its body.
static GUARDED_RUNS: AtomicUsize = AtomicUsize::new(0);

/// Returns its input. The default policy retries a decode failure once.
#[activity(retry = RetryPolicy::fixed(2, Duration::ZERO))]
async fn cc_guarded(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    GUARDED_RUNS.fetch_add(1, Ordering::SeqCst);
    Ok(input)
}

#[workflow]
async fn cc_guarded_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&cc_guarded_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// Counts the runs of `cc_guarded_nr`. No test runs its body.
static GUARDED_NR_RUNS: AtomicUsize = AtomicUsize::new(0);

/// A policy that skips `PayloadDecodeFailed`.
fn skip_decode_failures() -> RetryPolicy {
    RetryPolicy {
        non_retryable_errors: vec![ERROR_TYPE_PAYLOAD_DECODE_FAILED.to_owned()],
        ..RetryPolicy::fixed(3, Duration::ZERO)
    }
}

/// Returns its input, under a policy that skips `PayloadDecodeFailed`.
#[activity(retry = skip_decode_failures())]
async fn cc_guarded_nr(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    GUARDED_NR_RUNS.fetch_add(1, Ordering::SeqCst);
    Ok(input)
}

#[workflow]
async fn cc_guarded_nr_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&cc_guarded_nr_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// Counts the runs of `cc_guarded_cb`. No test runs its body.
static GUARDED_CB_RUNS: AtomicUsize = AtomicUsize::new(0);

/// Returns its input, behind a breaker that one failure trips.
#[activity(
    retry = RetryPolicy::fixed(2, Duration::ZERO),
    circuit_breaker = CircuitBreakerPolicy::new(
        1,
        Duration::from_secs(60),
        Duration::from_secs(60)
    )
)]
async fn cc_guarded_cb(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    GUARDED_CB_RUNS.fetch_add(1, Ordering::SeqCst);
    Ok(input)
}

#[workflow]
async fn cc_guarded_cb_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&cc_guarded_cb_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// Awaits one external activity with the input of the run.
#[workflow]
async fn cc_bridge(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity_external("cc_bridge", input, "camel", 3600)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`cc_remote`] on a queue that the driver does not serve.
#[workflow]
async fn cc_remote_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&cc_remote_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// Returns its input and the checkpoint that it read, on `remote`.
#[activity(queue = "remote")]
async fn cc_remote(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    let seen: Option<Value> = ctx.heartbeat_details().map_err(|e| e.to_string())?;
    Ok(json!({ "input": input, "seen": seen }))
}

/// While set, each encode of [`Flaky`] fails and counts one failure.
static FLAKY_FAILING: AtomicBool = AtomicBool::new(false);
/// The encodes of [`Flaky`] that failed.
static FLAKY_FAILURES: AtomicUsize = AtomicUsize::new(0);
/// The file of the flaky checkpoint test, for the body to read.
static FLAKY_FILE: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();
/// What the body saw: the cell while the codec failed, and the cell after.
static FLAKY_SEEN: std::sync::Mutex<Vec<Option<String>>> = std::sync::Mutex::new(Vec::new());

/// The reverse codec. While [`FLAKY_FAILING`] is set, each encode fails.
#[derive(Debug)]
struct Flaky;

impl PayloadCodec for Flaky {
    fn codec_id(&self) -> &'static str {
        "flaky"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        if FLAKY_FAILING.load(Ordering::SeqCst) {
            FLAKY_FAILURES.fetch_add(1, Ordering::SeqCst);
            return Err(CodecError("the key service is down".to_owned()));
        }
        ReverseCodec.encode(raw)
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        ReverseCodec.decode(encoded)
    }
}

/// The [`Flaky`] codec as the active key, with column encoding on.
fn flaky_codecs() -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    codecs.register_key("flaky", Arc::new(Flaky)).unwrap();
    codecs.set_active_key("flaky").unwrap();
    codecs.set_column_encoding(true);
    codecs
}

/// The stored checkpoint of `cc_flaky_checkpoint`, read on its own
/// connection while the body runs.
fn flaky_cell() -> Option<String> {
    raw(FLAKY_FILE.get().expect("the test sets the file"))
        .query_row(
            "SELECT heartbeat_details FROM harvest_tasks WHERE name = 'cc_flaky_checkpoint'",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

/// Sends one checkpoint while the codec fails, and sends no other. It
/// records the stored cell while the codec fails. Then it heals the codec
/// and waits until the cell holds the checkpoint.
#[activity]
async fn cc_flaky_checkpoint(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    FLAKY_FAILING.store(true, Ordering::SeqCst);
    ctx.heartbeat(checkpoint())
        .await
        .map_err(|e| e.to_string())?;
    for _ in 0..400 {
        tokio::time::sleep(Duration::from_millis(5)).await;
        if FLAKY_FAILURES.load(Ordering::SeqCst) > 0 {
            break;
        }
    }
    FLAKY_SEEN.lock().unwrap().push(flaky_cell());
    FLAKY_FAILING.store(false, Ordering::SeqCst);
    for _ in 0..400 {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let cell = flaky_cell();
        if cell.is_some() {
            FLAKY_SEEN.lock().unwrap().push(cell);
            return Ok(json!({ "done": true, "input": input }));
        }
    }
    Err("the checkpoint never reached the row".to_owned())
}

#[workflow]
async fn cc_flaky_checkpoint_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&cc_flaky_checkpoint_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// The codec of a key service that goes down for a time. While `failing`
/// is set, each encode fails and counts in `failures`. A decode always
/// works, so a stored row stays readable.
#[derive(Debug)]
struct Outage {
    codec_id: &'static str,
    failing: &'static AtomicBool,
    failures: &'static AtomicUsize,
}

impl PayloadCodec for Outage {
    fn codec_id(&self) -> &'static str {
        self.codec_id
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        if self.failing.load(Ordering::SeqCst) {
            self.failures.fetch_add(1, Ordering::SeqCst);
            return Err(CodecError("the key service is down".to_owned()));
        }
        ReverseCodec.encode(raw)
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        ReverseCodec.decode(encoded)
    }
}

/// The [`Outage`] codec as the active key, with column encoding on.
fn outage_codecs(
    codec_id: &'static str,
    failing: &'static AtomicBool,
    failures: &'static AtomicUsize,
) -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    let codec = Outage {
        codec_id,
        failing,
        failures,
    };
    codecs.register_key(codec_id, Arc::new(codec)).unwrap();
    codecs.set_active_key(codec_id).unwrap();
    codecs.set_column_encoding(true);
    codecs
}

/// While set, each encode of the stalled checkpoint test fails.
static STALL_FAILING: AtomicBool = AtomicBool::new(false);
/// The encodes that failed in the stalled checkpoint test.
static STALL_FAILURES: AtomicUsize = AtomicUsize::new(0);
/// The file of the stalled checkpoint test, for the body to read.
static STALL_FILE: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();

/// The stored checkpoint of `cc_stall_checkpoint`.
fn stall_cell() -> Option<String> {
    raw(STALL_FILE.get().expect("the test sets the file"))
        .query_row(
            "SELECT heartbeat_details FROM harvest_tasks WHERE name = 'cc_stall_checkpoint'",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

/// Sends one checkpoint while the codec fails, then waits in one long call
/// and sends no other. Another thread heals the codec during the wait, so
/// no poll of the body follows the heal. The body returns the stored cell
/// that it reads after the wait, and its input.
#[activity]
async fn cc_stall_checkpoint(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    STALL_FAILING.store(true, Ordering::SeqCst);
    ctx.heartbeat(checkpoint())
        .await
        .map_err(|e| e.to_string())?;
    tokio::task::yield_now().await;
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_millis(300));
        STALL_FAILING.store(false, Ordering::SeqCst);
    });
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    Ok(json!({ "cell": stall_cell(), "input": input }))
}

#[workflow]
async fn cc_stall_checkpoint_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&cc_stall_checkpoint_info(), input)
        .await
        .map_err(|e| e.to_string())
}

// ── Harness ──────────────────────────────────────────────────────────────────

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

fn runtime(path: &std::path::Path, codecs: PayloadCodecs) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.set_payload_codecs(codecs).unwrap();
    for info in [
        cc_checkpoint_flow_info(),
        cc_resume_flow_info(),
        cc_guarded_flow_info(),
        cc_guarded_nr_flow_info(),
        cc_guarded_cb_flow_info(),
        cc_bridge_info(),
        cc_remote_flow_info(),
        cc_flaky_checkpoint_flow_info(),
        cc_stall_checkpoint_flow_info(),
    ] {
        rt.register_workflow(&info);
    }
    for info in [
        cc_checkpoint_info(),
        cc_resume_info(),
        cc_guarded_info(),
        cc_guarded_nr_info(),
        cc_guarded_cb_info(),
        cc_remote_info(),
        cc_flaky_checkpoint_info(),
        cc_stall_checkpoint_info(),
    ] {
        rt.register_activity(&info);
    }
    rt
}

/// Drive `exec` to its end and return its output.
async fn completed(rt: &mut SqliteRuntime, exec: ExecutionId) -> Value {
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::Completed(output) => output,
        other => panic!("expected a completed run, got {other:?}"),
    }
}

fn raw(path: &std::path::Path) -> rusqlite::Connection {
    rusqlite::Connection::open(path).unwrap()
}

/// The stored `(input_json, heartbeat_details)` of the task of `name`.
fn task_cells(path: &std::path::Path, name: &str) -> (String, Option<String>) {
    raw(path)
        .query_row(
            "SELECT input_json, heartbeat_details FROM harvest_tasks WHERE name = ?1",
            [name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

/// The stored `(ok, detail)` rows of the attempt log of `name`.
fn attempt_cells(path: &std::path::Path, name: &str) -> Vec<(i64, String)> {
    let conn = raw(path);
    let mut stmt = conn
        .prepare(
            "SELECT ok, detail FROM harvest_activity_attempts WHERE name = ?1 \
             ORDER BY attempt_seq",
        )
        .unwrap();
    stmt.query_map([name], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// The stored input of the external handoff of `exec`.
fn handoff_cell(path: &std::path::Path, exec: ExecutionId) -> String {
    raw(path)
        .query_row(
            "SELECT input_json FROM harvest_external_tasks WHERE exec_id = ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap()
}

/// Assert that `cell` holds one envelope of `codec_id` and no plaintext.
fn assert_envelope_cell(cell: &str, codec_id: &str, what: &str) {
    assert!(!cell.contains(PLAIN), "{what} holds plaintext: {cell}");
    let value: Value = serde_json::from_str(cell).unwrap();
    assert!(
        is_codec_envelope(&value),
        "{what} is not an envelope: {cell}"
    );
    assert!(cell.contains(codec_id), "{what}: {cell}");
}

/// Assert that `cell` holds `expected` as plain JSON.
fn assert_plain_cell(cell: &str, expected: &Value, what: &str) {
    let value: Value = serde_json::from_str(cell).unwrap();
    assert_eq!(&value, expected, "{what}: {cell}");
}

async fn assert_replays(history: Vec<WorkflowEvent>, info: WorkflowInfo) {
    let report = WorkflowReplayer::new()
        .register(vec![info])
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// The checkpoint run: its output, as the body saw plaintext.
fn checkpoint_output() -> Value {
    json!({ "input": input(), "seen": checkpoint() })
}

/// A stored envelope that names a codec that no registry holds.
fn foreign_envelope() -> String {
    json!({
        CODEC_ENVELOPE_KEY: { "codec_id": "cc-gone", "data": "AAAA" }
    })
    .to_string()
}

// ── Task rows and the attempt log ────────────────────────────────────────────

/// Mirrors `covered_columns_hold_ciphertext_and_the_engine_reads_plaintext`
/// and `a_heartbeat_checkpoint_is_ciphertext_and_the_retry_reads_plaintext`.
/// The task input, the checkpoint and the stored result hold envelopes. The
/// body reads plaintext, and the attempt read decodes the result. A failure
/// keeps its error text in clear.
#[tokio::test]
async fn activity_rows_hold_ciphertext_and_the_engine_reads_plaintext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = rt.start_workflow("cc_checkpoint_flow", input()).unwrap();
    assert_eq!(completed(&mut rt, exec).await, checkpoint_output());

    let (stored_input, stored_checkpoint) = task_cells(&path, "cc_checkpoint");
    assert_envelope_cell(&stored_input, "reverse", "task input");
    assert_envelope_cell(
        stored_checkpoint.as_deref().unwrap(),
        "reverse",
        "task checkpoint",
    );
    let attempts = attempt_cells(&path, "cc_checkpoint");
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    assert_eq!(attempts[0].0, 0, "{attempts:?}");
    assert!(
        !attempts[0].1.contains(CODEC_ENVELOPE_KEY),
        "a failure keeps its error text in clear: {attempts:?}"
    );
    assert_eq!(attempts[1].0, 1, "{attempts:?}");
    assert_envelope_cell(&attempts[1].1, "reverse", "attempt result");

    let read = rt.activity_attempts(exec, "cc_checkpoint").unwrap();
    assert_eq!(read.len(), 2);
    assert!(read[0].result.is_err(), "{read:?}");
    assert_eq!(read[1].result.as_ref().unwrap(), &checkpoint_output());
    assert_replays(rt.load_history(exec).unwrap(), cc_checkpoint_flow_info()).await;
}

/// Mirrors `activity_rows_stay_clear_while_column_encoding_is_off`.
#[tokio::test]
async fn activity_rows_stay_clear_while_column_encoding_is_off() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, reverse_codecs());
    let exec = rt.start_workflow("cc_checkpoint_flow", input()).unwrap();
    assert_eq!(completed(&mut rt, exec).await, checkpoint_output());

    let (stored_input, stored_checkpoint) = task_cells(&path, "cc_checkpoint");
    assert_plain_cell(&stored_input, &input(), "task input");
    assert_plain_cell(
        stored_checkpoint.as_deref().unwrap(),
        &checkpoint(),
        "task checkpoint",
    );
    let attempts = attempt_cells(&path, "cc_checkpoint");
    assert_plain_cell(&attempts[1].1, &checkpoint_output(), "attempt result");
    assert_replays(rt.load_history(exec).unwrap(), cc_checkpoint_flow_info()).await;
}

/// A task written before column encoding holds plain cells. A runtime with
/// the switch on still runs it on the plain values, and it encodes only its
/// new writes.
#[tokio::test]
async fn an_old_plain_task_row_reads_with_column_encoding_on() {
    let (_dir, path) = temp_db();
    let exec = {
        let mut rt = runtime(&path, reverse_codecs());
        rt.pause_activity("cc_resume", "hold", "test").unwrap();
        let exec = rt.start_workflow("cc_resume_flow", input()).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(!matches!(state, RunState::Completed(_)), "{state:?}");
        exec
    };
    raw(&path)
        .execute(
            "UPDATE harvest_tasks SET heartbeat_details = ?1 WHERE name = 'cc_resume'",
            [checkpoint().to_string()],
        )
        .unwrap();

    let mut rt = runtime(&path, column_codecs());
    rt.resume_activity("cc_resume").unwrap();
    assert_eq!(completed(&mut rt, exec).await, checkpoint_output());
    let (stored_input, _) = task_cells(&path, "cc_resume");
    assert_plain_cell(&stored_input, &input(), "old task input");
    let attempts = attempt_cells(&path, "cc_resume");
    assert_envelope_cell(&attempts[0].1, "reverse", "new attempt result");
    assert_replays(rt.load_history(exec).unwrap(), cc_resume_flow_info()).await;
}

/// Pause `activity`, start `workflow`, drive it until it waits, then put a
/// foreign envelope in the task input.
async fn corrupt_task_input(
    rt: &mut SqliteRuntime,
    path: &std::path::Path,
    workflow: &str,
    activity: &str,
) -> ExecutionId {
    rt.pause_activity(activity, "hold", "test").unwrap();
    let exec = rt.start_workflow(workflow, input()).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(!matches!(state, RunState::Completed(_)), "{state:?}");
    raw(path)
        .execute(
            "UPDATE harvest_tasks SET input_json = ?1 WHERE name = ?2",
            [foreign_envelope(), activity.to_owned()],
        )
        .unwrap();
    rt.resume_activity(activity).unwrap();
    exec
}

/// The `(error_type, non_retryable, attempt)` of each `ActivityFailed`.
fn failures(history: &[WorkflowEvent]) -> Vec<(String, bool, u32)> {
    history
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityFailed {
                error_type,
                non_retryable,
                attempt,
                ..
            } => Some((error_type.clone(), *non_retryable, *attempt)),
            _ => None,
        })
        .collect()
}

/// Mirrors `an_activity_that_cannot_decode_its_input_fails_the_attempt_and_never_runs`.
#[tokio::test]
async fn an_activity_that_cannot_decode_its_input_fails_the_attempt_and_never_runs() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = corrupt_task_input(&mut rt, &path, "cc_guarded_flow", "cc_guarded").await;

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(
        GUARDED_RUNS.load(Ordering::SeqCst),
        0,
        "the body never runs on ciphertext"
    );
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        failures(&history),
        [(ERROR_TYPE_PAYLOAD_DECODE_FAILED.to_owned(), false, 2)],
        "the default policy retries a decode failure"
    );
    let attempts = attempt_cells(&path, "cc_guarded");
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    assert!(
        attempts
            .iter()
            .all(|(ok, detail)| *ok == 0 && detail.contains(ERROR_TYPE_PAYLOAD_DECODE_FAILED)),
        "{attempts:?}"
    );
    assert_replays(rt.load_history(exec).unwrap(), cc_guarded_flow_info()).await;
}

/// Mirrors `an_activity_that_cannot_decode_its_headers_fails_the_attempt_and_never_runs`.
///
/// A Postgres task row keeps its own copy of the headers, so only its
/// attempt fails. A `SQLite` task has no header cell. Its activity reads the
/// headers of its run, so the run fails, as in
/// `a_workflow_whose_headers_cannot_decode_fails_and_never_runs`. The body
/// never runs on either backend. A remote task carries its own headers, and
/// `a_remote_task_whose_headers_do_not_decode_fails_only_its_attempt` covers
/// that attempt.
#[tokio::test]
async fn an_activity_that_cannot_decode_its_headers_fails_the_attempt_and_never_runs() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    rt.pause_activity("cc_guarded", "hold", "test").unwrap();
    let headers = std::collections::HashMap::from([("tier".to_owned(), format!("{PLAIN}tier"))]);
    let exec = rt
        .start_workflow_with_options(
            "cc_guarded_flow",
            input(),
            StartOptions::new().context_headers(headers),
        )
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(!matches!(state, RunState::Completed(_)), "{state:?}");
    raw(&path)
        .execute(
            "UPDATE harvest_executions SET context_headers = ?1 WHERE exec_id = ?2",
            [foreign_envelope(), exec.to_string()],
        )
        .unwrap();
    rt.resume_activity("cc_guarded").unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(
        GUARDED_RUNS.load(Ordering::SeqCst),
        0,
        "the body never runs without its headers"
    );
    assert_eq!(
        attempt_cells(&path, "cc_guarded"),
        [] as [(i64, String); 0],
        "no attempt runs without the headers"
    );
}

/// Mirrors `a_decode_failure_the_policy_skips_is_counted_as_non_retryable`.
///
/// The policy lists the error type, so the first attempt is final. The
/// event keeps the flag of the typed payload, as the Postgres
/// `finalize_activity_failure` does. The payload is retryable, so the flag
/// is `false`.
#[tokio::test]
async fn a_decode_failure_the_policy_skips_is_non_retryable() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = corrupt_task_input(&mut rt, &path, "cc_guarded_nr_flow", "cc_guarded_nr").await;

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(GUARDED_NR_RUNS.load(Ordering::SeqCst), 0);
    assert_eq!(
        failures(&rt.load_history(exec).unwrap()),
        [(ERROR_TYPE_PAYLOAD_DECODE_FAILED.to_owned(), false, 1)],
        "the policy lists PayloadDecodeFailed, so one attempt is final"
    );
}

/// The `(error_type, non_retryable)` labels of each failed attempt.
#[derive(Default)]
struct FailureLabels(std::sync::Mutex<Vec<(String, bool)>>);

impl autumn_harvest::telemetry::MetricsRecorder for FailureLabels {
    fn record_activity_failed(
        &self,
        _activity_name: &str,
        _workflow_type: &str,
        error_type: &str,
        non_retryable: bool,
    ) {
        self.0
            .lock()
            .unwrap()
            .push((error_type.to_owned(), non_retryable));
    }
}

/// Fail the corrupt task of `activity` with a recorder on the runtime, and
/// return the labels that it recorded.
async fn failure_labels(workflow: &str, activity: &str) -> Vec<(String, bool)> {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let labels = Arc::new(FailureLabels::default());
    rt.set_metrics(labels.clone());
    let exec = corrupt_task_input(&mut rt, &path, workflow, activity).await;
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    labels.0.lock().unwrap().clone()
}

/// Mirrors the metric assertion of
/// `an_activity_that_cannot_decode_its_input_fails_the_attempt_and_never_runs`.
/// Each failed attempt records `harvest.activity.failed`. The default
/// policy retries a decode failure, so the label is retryable.
#[tokio::test]
async fn a_decode_failure_records_the_failed_counter_as_retryable() {
    let labels = failure_labels("cc_guarded_flow", "cc_guarded").await;
    assert_eq!(
        labels,
        [
            (ERROR_TYPE_PAYLOAD_DECODE_FAILED.to_owned(), false),
            (ERROR_TYPE_PAYLOAD_DECODE_FAILED.to_owned(), false)
        ],
        "one record for each failed attempt"
    );
}

/// Mirrors `a_decode_failure_the_policy_skips_is_counted_as_non_retryable`.
/// The policy lists the error type, so the label is non-retryable.
#[tokio::test]
async fn a_decode_failure_the_policy_skips_is_counted_as_non_retryable() {
    let labels = failure_labels("cc_guarded_nr_flow", "cc_guarded_nr").await;
    assert_eq!(
        labels,
        [(ERROR_TYPE_PAYLOAD_DECODE_FAILED.to_owned(), true)],
        "the policy lists PayloadDecodeFailed, so the metric says non-retryable"
    );
}

/// Mirrors `a_decode_failure_does_not_trip_the_breaker`. The Postgres worker
/// fails such an attempt before its handler. Its breaker hears a cancel, not
/// a failure. A downstream that never got the call is not unhealthy.
#[tokio::test]
async fn a_decode_failure_does_not_trip_the_breaker() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = corrupt_task_input(&mut rt, &path, "cc_guarded_cb_flow", "cc_guarded_cb").await;

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(GUARDED_CB_RUNS.load(Ordering::SeqCst), 0);
    assert_eq!(
        failures(&rt.load_history(exec).unwrap()).len(),
        1,
        "the second attempt also fails, so the breaker admitted it"
    );
    let snapshot = rt
        .circuit_breakers()
        .snapshot("cc_guarded_cb", std::time::Instant::now())
        .expect("the breaker tracks the activity");
    assert_eq!(snapshot.state, "closed", "{snapshot:?}");
    assert_eq!(snapshot.rolling_failure_count, 0, "{snapshot:?}");
}

// ── External handoffs ────────────────────────────────────────────────────────

/// The input of an external handoff holds an envelope. The dispatcher read
/// of the runtime and of a reader returns plaintext. The stored read keeps
/// the envelope, for an operator route.
#[tokio::test]
async fn an_external_handoff_input_is_ciphertext_and_the_dispatcher_reads_plaintext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = rt.start_workflow("cc_bridge", input()).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingExternal(_)), "{state:?}");

    assert_envelope_cell(&handoff_cell(&path, exec), "reverse", "handoff input");
    let filter = ExternalHandoffFilter::pending().activity_name("cc_bridge");
    let handoffs = rt.list_external_handoffs(&filter).unwrap();
    assert_eq!(handoffs.len(), 1, "{handoffs:?}");
    assert_eq!(handoffs[0].input, input());
    let stored = rt.stored_external_handoffs(&filter).unwrap();
    assert_envelope_cell(&stored[0].input.to_string(), "reverse", "stored read");

    let reader = SqliteReader::open(&path).unwrap();
    reader.set_payload_codecs(column_codecs()).unwrap();
    assert_eq!(
        reader.list_external_handoffs(&filter).unwrap()[0].input,
        input()
    );
    assert_envelope_cell(
        &reader.stored_external_handoffs(&filter).unwrap()[0]
            .input
            .to_string(),
        "reverse",
        "stored reader read",
    );

    let token = handoffs[0].token;
    assert!(rt.complete_external(token, json!({ "ok": true })).unwrap());
    assert_eq!(completed(&mut rt, exec).await, json!({ "ok": true }));
    assert_replays(rt.load_history(exec).unwrap(), cc_bridge_info()).await;
}

/// With column encoding off, the handoff input stays in clear.
#[tokio::test]
async fn an_external_handoff_input_stays_clear_while_column_encoding_is_off() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, reverse_codecs());
    let exec = rt.start_workflow("cc_bridge", input()).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_plain_cell(&handoff_cell(&path, exec), &input(), "handoff input");
    let filter = ExternalHandoffFilter::pending();
    assert_eq!(
        rt.list_external_handoffs(&filter).unwrap()[0].input,
        input()
    );
}

/// A handoff input that does not decode keeps its stored envelope in the
/// dispatcher list. The other handoffs still list as plaintext, and the
/// token of the broken row still settles. The Postgres list reads no input,
/// so one row never fails the read there either.
#[tokio::test]
async fn a_handoff_input_that_does_not_decode_keeps_the_dispatcher_list_whole() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let broken = rt.start_workflow("cc_bridge", input()).unwrap();
    rt.run_until_blocked(broken).await.unwrap();
    let healthy = rt.start_workflow("cc_bridge", input()).unwrap();
    rt.run_until_blocked(healthy).await.unwrap();
    raw(&path)
        .execute(
            "UPDATE harvest_external_tasks SET input_json = ?1 WHERE exec_id = ?2",
            [foreign_envelope(), broken.to_string()],
        )
        .unwrap();
    let foreign: Value = serde_json::from_str(&foreign_envelope()).unwrap();

    let filter = ExternalHandoffFilter::pending();
    let handoffs = rt.list_external_handoffs(&filter).unwrap();
    let input_of = |exec: ExecutionId| {
        handoffs
            .iter()
            .find(|handoff| handoff.execution_id == exec)
            .map(|handoff| handoff.input.clone())
    };
    assert_eq!(input_of(healthy), Some(input()), "{handoffs:?}");
    assert_eq!(input_of(broken), Some(foreign.clone()), "{handoffs:?}");

    let reader = SqliteReader::open(&path).unwrap();
    reader.set_payload_codecs(column_codecs()).unwrap();
    let read = reader.list_external_handoffs(&filter).unwrap();
    assert_eq!(read.len(), 2, "{read:?}");

    let token = handoffs
        .iter()
        .find(|handoff| handoff.execution_id == broken)
        .unwrap()
        .token;
    assert!(rt.complete_external(token, json!({ "ok": true })).unwrap());
    assert_eq!(completed(&mut rt, broken).await, json!({ "ok": true }));
}

// ── The task market ──────────────────────────────────────────────────────────

/// A published remote task carries the stored envelopes, so the market row
/// holds no plaintext. The serving process decodes them with its codecs,
/// and the body reads plaintext.
#[tokio::test]
async fn a_remote_task_ships_the_envelopes_and_the_body_reads_plaintext() {
    let (_dir, path) = temp_db();
    let codecs = column_codecs();
    let mut rt = runtime(&path, codecs.clone());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    let exec = rt.start_workflow("cc_remote_flow", input()).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    // A dead claimant left a checkpoint. The return puts the task back to
    // `PENDING`, so the next publish carries the stored checkpoint.
    let first = rt.publish_remote_tasks(10).unwrap();
    assert_eq!(first.len(), 1, "{first:?}");
    assert!(
        rt.record_remote_heartbeat(&first[0].key(), &checkpoint())
            .unwrap()
    );
    assert!(rt.return_remote_task(&first[0].key()).unwrap());
    let (_, stored_checkpoint) = task_cells(&path, "cc_remote");
    assert_envelope_cell(
        stored_checkpoint.as_deref().unwrap(),
        "reverse",
        "remote checkpoint",
    );

    let published = rt.publish_remote_tasks(10).unwrap();
    assert_eq!(published.len(), 1, "{published:?}");
    let task = &published[0];
    assert_envelope_cell(&task.input.to_string(), "reverse", "published input");
    assert_envelope_cell(
        &task.heartbeat_details.as_ref().unwrap().to_string(),
        "reverse",
        "published checkpoint",
    );

    let handler = cc_remote_info().handler;
    let state = autumn_harvest::context::empty_shared_state();
    let result = run_remote_task(
        task,
        &serve(&codecs, &handler, &state, "w-remote"),
        &mut |_| {},
    )
    .await;
    assert_eq!(result.outcome.as_ref().unwrap(), &checkpoint_output());
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(completed(&mut rt, exec).await, checkpoint_output());
    assert_replays(rt.load_history(exec).unwrap(), cc_remote_flow_info()).await;
}

/// The headers of one run do not decode. Only the attempt of its remote
/// task fails, with `PayloadDecodeFailed`, as the Postgres worker fails a
/// task whose headers do not decode. The publish goes on, so the task of
/// another run still reaches the market. The broken run then fails at its
/// next cycle, as an inline run does.
#[tokio::test]
async fn a_remote_task_whose_headers_do_not_decode_fails_only_its_attempt() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    let broken = rt.start_workflow("cc_remote_flow", input()).unwrap();
    rt.run_until_blocked(broken).await.unwrap();
    let healthy = rt.start_workflow("cc_remote_flow", input()).unwrap();
    rt.run_until_blocked(healthy).await.unwrap();
    raw(&path)
        .execute(
            "UPDATE harvest_executions SET context_headers = ?1 WHERE exec_id = ?2",
            [foreign_envelope(), broken.to_string()],
        )
        .unwrap();

    let published = rt.publish_remote_tasks(10).unwrap();
    let execs: Vec<ExecutionId> = published.iter().map(|task| task.exec_id).collect();
    assert_eq!(execs, [healthy], "{published:?}");
    let attempts = attempt_cells(&path, "cc_remote");
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    assert_eq!(attempts[0].0, 0, "{attempts:?}");
    assert!(
        attempts[0].1.contains(ERROR_TYPE_PAYLOAD_DECODE_FAILED),
        "{attempts:?}"
    );

    let state = rt.run_until_blocked(broken).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
}

// ── Rotation and erasure ─────────────────────────────────────────────────────

/// With column encoding on, the activity cells are codec columns, as on
/// Postgres. The census counts each cell. The sweep moves each cell onto the
/// active key, and the plaintext stays.
#[tokio::test]
async fn the_sweep_re_encrypts_the_activity_columns() {
    let (_dir, path) = temp_db();
    let codecs = two_key_column_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let done = rt.start_workflow("cc_checkpoint_flow", input()).unwrap();
    assert_eq!(completed(&mut rt, done).await, checkpoint_output());
    let parked = rt.start_workflow("cc_bridge", input()).unwrap();
    rt.run_until_blocked(parked).await.unwrap();

    let cells = |path: &std::path::Path| -> Vec<Value> {
        let (task_input, task_checkpoint) = task_cells(path, "cc_checkpoint");
        let attempts = attempt_cells(path, "cc_checkpoint");
        [
            task_input,
            task_checkpoint.unwrap(),
            attempts[1].1.clone(),
            handoff_cell(path, parked),
        ]
        .iter()
        .map(|text| serde_json::from_str(text).unwrap())
        .collect()
    };
    for cell in cells(&path) {
        assert_eq!(cell[CODEC_ENVELOPE_KID_KEY], "k1", "{cell}");
    }
    let before = rt.codec_rotation_progress().unwrap();
    codecs.set_active_key("k2").unwrap();

    while rt.sweep_codec_reencryption_once(100).unwrap() > 0 {}

    let plain = [input(), checkpoint(), checkpoint_output(), input()];
    for (cell, plain) in cells(&path).iter().zip(plain) {
        assert_eq!(cell[CODEC_ENVELOPE_KID_KEY], "k2", "{cell}");
        assert_eq!(codecs.decode_payload(cell).unwrap(), plain);
    }
    let after = rt.codec_rotation_progress().unwrap();
    assert_eq!(after.rows_remaining(), 0, "{after:?}");
    assert_eq!(
        after.rows_by_key_id.get("k2"),
        before.rows_by_key_id.get("k1"),
        "the census counts the four activity cells on both sides"
    );
    assert_replays(rt.load_history(done).unwrap(), cc_checkpoint_flow_info()).await;
}

/// An erasure replaces each encoded activity cell with the tombstone, as
/// the Postgres row scrub does. It needs no key. A failure keeps its text.
#[tokio::test]
async fn an_erasure_tombstones_each_encoded_activity_column() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = rt.start_workflow("cc_checkpoint_flow", input()).unwrap();
    assert_eq!(completed(&mut rt, exec).await, checkpoint_output());
    let bridged = rt.start_workflow("cc_bridge", input()).unwrap();
    rt.run_until_blocked(bridged).await.unwrap();
    let token = rt
        .list_external_handoffs(&ExternalHandoffFilter::pending())
        .unwrap()[0]
        .token;
    assert!(rt.complete_external(token, json!({ "ok": true })).unwrap());
    completed(&mut rt, bridged).await;

    rt.erase_workflow_payloads(exec, "DSR-1").unwrap();
    rt.erase_workflow_payloads(bridged, "DSR-2").unwrap();

    let tombstone = erasure_tombstone();
    let (stored_input, stored_checkpoint) = task_cells(&path, "cc_checkpoint");
    assert_plain_cell(&stored_input, &tombstone, "task input");
    assert_plain_cell(
        stored_checkpoint.as_deref().unwrap(),
        &tombstone,
        "checkpoint",
    );
    let attempts = attempt_cells(&path, "cc_checkpoint");
    assert!(!attempts[0].1.contains(PLAIN), "{attempts:?}");
    assert_ne!(
        attempts[0].1,
        tombstone.to_string(),
        "the failure text stays"
    );
    assert_plain_cell(&attempts[1].1, &tombstone, "attempt result");
    assert_plain_cell(&handoff_cell(&path, bridged), &tombstone, "handoff input");
}

// ── The payloads on the task market ──────────────────────────────────────────

/// The context headers of each market run. Each value holds plaintext.
fn secret_headers() -> std::collections::HashMap<String, String> {
    std::collections::HashMap::from([("x-account".to_owned(), format!("{PLAIN}account"))])
}

/// Assert that the wire text of `what` holds no plaintext.
fn assert_sealed(wire: &impl serde::Serialize, what: &str) {
    let text = serde_json::to_string(wire).unwrap();
    assert!(!text.contains(PLAIN), "{what} holds plaintext: {text}");
}

/// Mirrors `covered_columns_hold_ciphertext_and_the_engine_reads_plaintext`.
/// The market row of a remote task holds the input, the checkpoint and the
/// context headers as envelopes, as the file holds them. The body reads
/// plaintext.
#[tokio::test]
async fn a_published_remote_task_holds_ciphertext_and_the_body_reads_plaintext() {
    let (_dir, path) = temp_db();
    let codecs = column_codecs();
    let mut rt = runtime(&path, codecs.clone());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    let options = StartOptions::new().context_headers(secret_headers());
    let exec = rt
        .start_workflow_with_options("cc_remote_flow", input(), options)
        .unwrap()
        .exec_id;
    rt.run_until_blocked(exec).await.unwrap();

    let task = rt.publish_remote_tasks(10).unwrap().remove(0);
    assert_sealed(&task, "the published task");

    let handler = cc_remote_info().handler;
    let state = autumn_harvest::context::empty_shared_state();
    let result = run_remote_task(
        &task,
        &serve(&codecs, &handler, &state, "w-remote"),
        &mut |_| {},
    )
    .await;
    let expected = json!({ "input": input(), "seen": Value::Null });
    assert_eq!(result.outcome.as_ref().unwrap(), &expected);
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(completed(&mut rt, exec).await, expected);
    assert_replays(rt.load_history(exec).unwrap(), cc_remote_flow_info()).await;
}

/// Mirrors `a_heartbeat_checkpoint_is_ciphertext_and_the_retry_reads_plaintext`.
/// The serving process seals each heartbeat and its result before the
/// market gets them. The driver opens them, so the file stores the
/// checkpoint as an envelope and the run reads plaintext.
#[tokio::test]
async fn a_remote_heartbeat_and_result_are_ciphertext_on_the_wire() {
    use autumn_harvest_sqlite::remote_wire;

    let (_dir, path) = temp_db();
    let codecs = column_codecs();
    let mut rt = runtime(&path, codecs.clone());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    let exec = rt.start_workflow("cc_remote_flow", input()).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let first = rt.publish_remote_tasks(10).unwrap().remove(0);

    let beat = remote_wire::seal_heartbeat(&codecs, &checkpoint()).unwrap();
    assert_sealed(&beat, "the sealed heartbeat");
    assert!(rt.record_remote_heartbeat(&first.key(), &beat).unwrap());
    let (_, stored_checkpoint) = task_cells(&path, "cc_remote");
    assert_envelope_cell(
        stored_checkpoint.as_deref().unwrap(),
        "reverse",
        "the stored checkpoint",
    );
    assert!(rt.return_remote_task(&first.key()).unwrap());

    let task = rt.publish_remote_tasks(10).unwrap().remove(0);
    let handler = cc_remote_info().handler;
    let state = autumn_harvest::context::empty_shared_state();
    let plain = run_remote_task(
        &task,
        &serve(&codecs, &handler, &state, "w-remote"),
        &mut |_| {},
    )
    .await;
    let sealed = remote_wire::seal_result(&codecs, plain);
    assert_sealed(&sealed, "the sealed result");
    assert!(rt.apply_remote_result(&sealed).await.unwrap());
    assert_eq!(completed(&mut rt, exec).await, checkpoint_output());
    assert_replays(rt.load_history(exec).unwrap(), cc_remote_flow_info()).await;
}

/// A driver that serves `default` and sends each other decision to the
/// market, with `codecs`.
fn decision_driver(path: &std::path::Path, codecs: PayloadCodecs) -> SqliteRuntime {
    let mut rt = runtime(path, codecs);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A serving process with `codecs` that decides the market decisions.
fn decision_server(codecs: PayloadCodecs) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.set_payload_codecs(codecs).unwrap();
    rt.register_workflow(&cc_remote_flow_info());
    rt.register_activity(&cc_remote_info());
    rt.set_worker_id("decider");
    rt
}

/// Start `cc_remote_flow` on the `far` queue with the secret headers, and
/// take its first decision.
async fn far_decision(
    rt: &mut SqliteRuntime,
) -> (ExecutionId, autumn_harvest_sqlite::RemoteDecision) {
    let options = StartOptions::new()
        .queue("far")
        .context_headers(secret_headers());
    let exec = rt
        .start_workflow_with_options("cc_remote_flow", input(), options)
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let mut decisions = rt.take_remote_decisions();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    (exec, decisions.remove(0))
}

/// Mirrors `covered_columns_hold_ciphertext_and_the_engine_reads_plaintext`.
/// A published decision holds the run input, each payload of its history
/// and the context headers as envelopes. The serving process decodes them,
/// so the cycle reads plaintext.
#[tokio::test]
async fn a_published_decision_holds_ciphertext_input_history_and_headers() {
    let (_dir, path) = temp_db();
    let codecs = column_codecs();
    let mut rt = decision_driver(&path, codecs.clone());
    let (exec, decision) = far_decision(&mut rt).await;
    assert_sealed(&decision, "the published decision");

    let mut far = decision_server(codecs);
    let verdict = far.decide_remote(&decision).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let history = rt.load_history(exec).unwrap();
    let scheduled = history.iter().find_map(|event| match event {
        WorkflowEvent::ActivityScheduled { input, .. } => Some(input.clone()),
        _ => None,
    });
    assert_eq!(scheduled, Some(input()), "the cycle read the plain input");
}

/// Mirrors `a_child_workflow_runs_on_plaintext_and_its_rows_hold_ciphertext`.
/// The verdict carries each command payload as an envelope. The driver
/// decodes it, and the file stores it as it stores a local cycle.
#[tokio::test]
async fn a_remote_verdict_carries_ciphertext_commands() {
    let (_dir, path) = temp_db();
    let codecs = column_codecs();
    let mut rt = decision_driver(&path, codecs.clone());
    let (exec, decision) = far_decision(&mut rt).await;
    let mut far = decision_server(codecs);

    let verdict = far.decide_remote(&decision).await;
    assert_sealed(&verdict, "the posted verdict");
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let history = rt.load_history(exec).unwrap();
    assert!(
        history.iter().any(|event| matches!(
            event,
            WorkflowEvent::ActivityScheduled { input: scheduled, .. } if *scheduled == input()
        )),
        "{history:?}"
    );
}

// ── Activity dead letters ────────────────────────────────────────────────────

/// The input of the dead letters of this section.
fn dead_letter_input() -> Value {
    json!({ "email": format!("{PLAIN}email") })
}

/// Hold `cc_resume`, drive a `cc_resume_flow` run until its activity waits,
/// and return the run with the id of its task.
async fn held_activity(rt: &mut SqliteRuntime, path: &std::path::Path) -> (ExecutionId, String) {
    rt.pause_activity("cc_resume", "hold", "test").unwrap();
    let exec = rt.start_workflow("cc_resume_flow", input()).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(!matches!(state, RunState::Completed(_)), "{state:?}");
    let task: String = raw(path)
        .query_row(
            "SELECT task_id FROM harvest_tasks WHERE name = 'cc_resume'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    (exec, task)
}

/// An activity dead letter of `exec` for the task `task`, with `input`.
fn activity_entry(exec: ExecutionId, task: &str, input: Value) -> NewDeadLetterEntry {
    NewDeadLetterEntry {
        original_task_id: task.parse().unwrap(),
        queue_name: "default".to_owned(),
        task_type: "activity".to_owned(),
        workflow_exec_id: Some(exec.as_uuid()),
        activity_name: Some("cc_resume".to_owned()),
        input,
        error: "boom".to_owned(),
        attempts: 1,
        owner: None,
        severity: None,
    }
}

/// Write the dead letter of `entry`, and take its task off the queue, as a
/// quarantine fails the task row. Returns the id of the dead letter.
fn dead_letter_the_task(
    rt: &mut SqliteRuntime,
    path: &std::path::Path,
    entry: &NewDeadLetterEntry,
) -> uuid::Uuid {
    let id = rt.dead_letter(entry).unwrap();
    raw(path)
        .execute(
            "DELETE FROM harvest_tasks WHERE task_id = ?1",
            [entry.original_task_id.to_string()],
        )
        .unwrap();
    id
}

/// The stored input of the task `task`.
fn input_of_task(path: &std::path::Path, task: &str) -> String {
    raw(path)
        .query_row(
            "SELECT input_json FROM harvest_tasks WHERE task_id = ?1",
            [task],
            |r| r.get(0),
        )
        .unwrap()
}

/// Mirrors `a_dead_letter_input_is_ciphertext_and_replay_requeues_plaintext`.
/// The dead letter stores one envelope. A replay puts the activity back on
/// its queue with the input in the column form, and the body reads the
/// plaintext.
#[tokio::test]
async fn a_dead_letter_input_is_ciphertext_and_replay_requeues_plaintext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let (exec, task) = held_activity(&mut rt, &path).await;
    let entry = activity_entry(exec, &task, dead_letter_input());
    let id = dead_letter_the_task(&mut rt, &path, &entry);

    let stored: String = raw(&path)
        .query_row(
            "SELECT input_json FROM harvest_dead_letters WHERE id = ?1",
            [id.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert_envelope_cell(&stored, "reverse", "dead_letters.input");
    let listed = rt.list_dead_letters(10, None).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].task_type, "activity");
    assert_eq!(listed[0].activity_name.as_deref(), Some("cc_resume"));

    rt.resume_activity("cc_resume").unwrap();
    let requeued = rt.replay_dead_letter(id).unwrap().to_string();
    assert_ne!(requeued, task, "the replay enqueues a new task");
    let cell = input_of_task(&path, &requeued);
    assert_envelope_cell(&cell, "reverse", "the requeued activity input");
    assert_eq!(
        rt.decode_column(&serde_json::from_str(&cell).unwrap())
            .unwrap(),
        dead_letter_input(),
        "the requeued row decodes to the plaintext the worker runs on"
    );
    assert!(
        rt.list_dead_letters(10, None).unwrap().is_empty(),
        "the replay consumes the dead letter"
    );
    assert_eq!(
        completed(&mut rt, exec).await,
        json!({ "input": dead_letter_input(), "seen": null }),
        "the body runs on the plaintext of the dead letter"
    );
    assert_replays(rt.load_history(exec).unwrap(), cc_resume_flow_info()).await;
}

/// Mirrors `an_envelope_shaped_activity_input_survives_a_dead_letter_round_trip`.
/// An argument that only looks like an envelope is replayed as it was,
/// never unwrapped.
#[tokio::test]
async fn an_envelope_shaped_activity_input_survives_a_dead_letter_round_trip() {
    let (_dir, path) = temp_db();
    let codecs = column_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let (exec, task) = held_activity(&mut rt, &path).await;
    let shaped = json!({
        CODEC_ENVELOPE_KEY: 1,
        "codec_id": "identity",
        "data": "e30=",
    });
    // The task row stores the argument in the column form, and the dead
    // letter takes that stored form.
    let stored = codecs.encode_column(&shaped).unwrap();
    let id = dead_letter_the_task(&mut rt, &path, &activity_entry(exec, &task, stored));

    rt.resume_activity("cc_resume").unwrap();
    let requeued = rt.replay_dead_letter(id).unwrap().to_string();
    let cell = input_of_task(&path, &requeued);
    assert_eq!(
        rt.decode_column(&serde_json::from_str(&cell).unwrap())
            .unwrap(),
        shaped,
        "the activity argument is replayed exactly as it was, never unwrapped"
    );
    assert_eq!(
        completed(&mut rt, exec).await,
        json!({ "input": shaped, "seen": null })
    );
}

/// An activity dead letter of a run that is not `RUNNING` is refused, as on
/// Postgres. The row stays.
#[tokio::test]
async fn an_activity_dead_letter_of_a_closed_run_is_refused() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let (exec, task) = held_activity(&mut rt, &path).await;
    let id = dead_letter_the_task(&mut rt, &path, &activity_entry(exec, &task, input()));
    rt.terminate(exec, "done").unwrap();

    let error = rt.replay_dead_letter(id).unwrap_err();
    assert!(
        matches!(
            error,
            autumn_harvest_sqlite::SqliteError::WorkflowNotRunning { .. }
        ),
        "{error:?}"
    );
    assert_eq!(rt.list_dead_letters(10, None).unwrap().len(), 1);
}

/// Mirrors `a_checkpoint_that_fails_to_encode_is_retried_on_the_next_flush`.
/// A checkpoint that does not encode is never stored in clear. The body
/// sends no later heartbeat, so only a retry of the flush can store it.
#[tokio::test]
async fn a_checkpoint_that_fails_to_encode_is_retried_on_the_next_flush() {
    let (_dir, path) = temp_db();
    FLAKY_FILE.set(path.clone()).unwrap();
    let mut rt = runtime(&path, flaky_codecs());
    let exec = rt
        .start_workflow("cc_flaky_checkpoint_flow", input())
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        FLAKY_FAILURES.load(Ordering::SeqCst) > 0,
        "the flush must try to encode the checkpoint"
    );
    let seen = FLAKY_SEEN.lock().unwrap().clone();
    assert_eq!(
        seen.first(),
        Some(&None),
        "a checkpoint that does not encode is not stored in clear: {seen:?}"
    );
    assert!(
        matches!(state, RunState::Completed(_)),
        "the flush retries the checkpoint once the codec works: {state:?}"
    );
    let stored = seen
        .last()
        .cloned()
        .flatten()
        .expect("the stored checkpoint");
    assert_envelope_cell(&stored, "flaky", "task checkpoint");
    assert_eq!(
        rt.decode_column(&serde_json::from_str(&stored).unwrap())
            .unwrap(),
        checkpoint(),
        "the retry stores the checkpoint that the activity sent"
    );
}

/// Mirrors `a_checkpoint_that_fails_to_encode_is_retried_on_the_next_flush`
/// for a body that waits in one long call. The Postgres flusher tries the
/// kept checkpoint again each second, whatever the body does. So the
/// checkpoint reaches the row during the wait, and no poll of the body is
/// needed for it.
#[tokio::test]
async fn a_kept_checkpoint_is_retried_while_the_body_waits() {
    let (_dir, path) = temp_db();
    STALL_FILE.set(path.clone()).unwrap();
    let codecs = outage_codecs("stall", &STALL_FAILING, &STALL_FAILURES);
    let mut rt = runtime(&path, codecs);
    let exec = rt
        .start_workflow("cc_stall_checkpoint_flow", input())
        .unwrap();

    let output = completed(&mut rt, exec).await;

    assert!(
        STALL_FAILURES.load(Ordering::SeqCst) > 0,
        "the drive must try to encode the checkpoint"
    );
    let stored = output["cell"]
        .as_str()
        .expect("the retry stores the checkpoint during the wait")
        .to_owned();
    assert_envelope_cell(&stored, "stall", "task checkpoint");
    assert_eq!(
        rt.decode_column(&serde_json::from_str(&stored).unwrap())
            .unwrap(),
        checkpoint(),
        "the retry stores the checkpoint that the activity sent"
    );
}

/// Mirrors `bulk_replay_of_1000_tasks_spreads_scheduled_at_across_the_window`.
/// A spread replay makes the requeued activity task due at its slot. The
/// slot is also the `scheduled_at` anchor of the task, as on Postgres.
#[tokio::test]
async fn a_spread_replay_holds_the_requeued_activity_until_its_slot() {
    use autumn_harvest::dlq_model::{redrive_schedule, redrive_spread_window};
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let (exec, task) = held_activity(&mut rt, &path).await;
    let entry = activity_entry(exec, &task, dead_letter_input());
    let id = dead_letter_the_task(&mut rt, &path, &entry);
    rt.resume_activity("cc_resume").unwrap();
    let now = jiff::Timestamp::now();
    rt.set_clock(move || now);

    let result = rt.replay_dead_letter_batch(&[id], Some(600)).unwrap();

    assert_eq!(result.acted_on, 1, "{:?}", result.failures);
    let slot = redrive_schedule(now, redrive_spread_window(Some(600), 1), &[id])[0]
        .expect("a spread replay gives the row a slot")
        .as_millisecond();
    let (run_at, scheduled_at): (i64, i64) = raw(&path)
        .query_row(
            "SELECT run_at, scheduled_at FROM harvest_tasks WHERE name = 'cc_resume'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(run_at, slot, "the requeued task waits for its slot");
    assert_eq!(scheduled_at, slot, "the slot anchors the schedule deadline");
}

/// While set, each encode of the outage replay test fails.
static REPLAY_OUTAGE: AtomicBool = AtomicBool::new(false);
/// The encodes that failed in the outage replay test.
static REPLAY_OUTAGE_FAILURES: AtomicUsize = AtomicUsize::new(0);

/// Mirrors `seal_requeued_input` of the Postgres replay. An input that does
/// not decode is requeued as it is, and no codec sees it. So a key service
/// that is down does not refuse the replay.
#[tokio::test]
async fn a_replay_requeues_an_undecodable_input_while_the_key_service_is_down() {
    let (_dir, path) = temp_db();
    let codecs = outage_codecs("outage", &REPLAY_OUTAGE, &REPLAY_OUTAGE_FAILURES);
    let mut rt = runtime(&path, codecs);
    let (exec, task) = held_activity(&mut rt, &path).await;
    let foreign: Value = serde_json::from_str(&foreign_envelope()).unwrap();
    let id = dead_letter_the_task(
        &mut rt,
        &path,
        &activity_entry(exec, &task, foreign.clone()),
    );
    rt.resume_activity("cc_resume").unwrap();

    REPLAY_OUTAGE.store(true, Ordering::SeqCst);
    let replayed = rt.replay_dead_letter(id);
    REPLAY_OUTAGE.store(false, Ordering::SeqCst);

    let requeued = replayed
        .expect("the replay requeues the stored bytes")
        .to_string();
    assert_eq!(
        REPLAY_OUTAGE_FAILURES.load(Ordering::SeqCst),
        0,
        "no codec encodes an input that does not decode"
    );
    assert_plain_cell(
        &input_of_task(&path, &requeued),
        &foreign,
        "the requeued input keeps its stored bytes",
    );
    assert!(
        rt.list_dead_letters(10, None).unwrap().is_empty(),
        "the replay consumes the dead letter"
    );
}

/// What a serving process runs `task` with, after a bare admission.
fn serve<'a>(
    codecs: &'a autumn_harvest::payload_codec::PayloadCodecs,
    handler: &'a autumn_harvest_sqlite::ContextFn,
    state: &'a autumn_harvest::context::SharedState,
    worker: &'a str,
) -> autumn_harvest_sqlite::RemoteServe<'a> {
    static BREAKERS: std::sync::LazyLock<autumn_harvest::circuit_breaker::CircuitBreakerRegistry> =
        std::sync::LazyLock::new(autumn_harvest::circuit_breaker::CircuitBreakerRegistry::empty);
    static ADMISSION: autumn_harvest_sqlite::RemoteAdmission =
        autumn_harvest_sqlite::RemoteAdmission {
            started_at: 0,
            llm_budget: None,
        };
    static METRICS: std::sync::LazyLock<
        std::sync::Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
    > = std::sync::LazyLock::new(|| std::sync::Arc::new(autumn_harvest::telemetry::NoOpMetrics));
    autumn_harvest_sqlite::RemoteServe {
        codecs,
        handler,
        state,
        worker_id: worker,
        breakers: &BREAKERS,
        admission: &ADMISSION,
        metrics: &METRICS,
        worker_build: "",
        task_outcomes: None,
        write_ledger: None,
        progress: None,
        max_result_bytes: None,
    }
}
