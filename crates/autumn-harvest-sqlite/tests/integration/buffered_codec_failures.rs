//! Codec failures of the buffered starts, the batch jobs, the schedules and
//! a rerun on the `SQLite` backend.
//!
//! Each test mirrors a test of the Postgres `codec_column_coverage_tests.rs`.
//! A cell that does not decode never starts a run and never fails a pass. A
//! write that stores no payload needs no encoder.

// The `#[workflow]` macro needs an `async fn`.
#![allow(clippy::unused_async)]
// The workflow macros read their input parameters, so an unused parameter
// reads as a used underscore binding after the expansion.
#![allow(clippy::used_underscore_binding)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use autumn_harvest::admission_gate::GateScope;
use autumn_harvest::batch::{BatchAction, BatchFilter, BatchSubmission};
use autumn_harvest::payload_codec::{
    CODEC_ENVELOPE_KEY, CodecError, PayloadCodec, PayloadCodecs, is_codec_envelope,
};
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{
    Admission, ExecutionId, RunState, SqliteError, SqliteRerunRequest, SqliteRuntime, StartOptions,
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

/// The reverse codec with column encoding on.
fn column_codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs.set_column_encoding(true);
    codecs
}

/// A registry that does not hold the reverse codec. Each stored envelope
/// fails its decode.
fn reader_without_the_key() -> PayloadCodecs {
    PayloadCodecs::default()
}

/// The reverse codec. While `failing` is set, each encode fails and counts
/// one failure in `failures`. A decode always works.
struct Flaky {
    failing: &'static AtomicBool,
    failures: &'static AtomicUsize,
}

impl PayloadCodec for Flaky {
    fn codec_id(&self) -> &'static str {
        "flaky"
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

/// The [`Flaky`] codec of `failing` and `failures` as the active key, with
/// column encoding on.
fn flaky_codecs(failing: &'static AtomicBool, failures: &'static AtomicUsize) -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    codecs
        .register_key("flaky", Arc::new(Flaky { failing, failures }))
        .unwrap();
    codecs.set_active_key("flaky").unwrap();
    codecs.set_column_encoding(true);
    codecs
}

// ── Values ───────────────────────────────────────────────────────────────────

/// Each secret of this file starts with this marker. A stored cell that
/// holds it holds plaintext.
const PLAIN: &str = "plain-";

fn keyed_secret(key: &str, what: &str) -> Value {
    json!({ "k": key, "ssn": format!("{PLAIN}{what}") })
}

fn secret(what: &str) -> Value {
    keyed_secret("a", what)
}

fn headers() -> HashMap<String, String> {
    HashMap::from([("tier".to_owned(), format!("{PLAIN}tier"))])
}

fn options() -> StartOptions {
    StartOptions::new()
        .memo(json!({ "note": format!("{PLAIN}memo") }))
        .context_headers(headers())
}

/// A stored envelope that names a codec that no registry holds.
fn foreign_envelope() -> String {
    json!({
        CODEC_ENVELOPE_KEY: { "codec_id": "bcf-gone", "data": "AAAA" }
    })
    .to_string()
}

// ── Workflows ────────────────────────────────────────────────────────────────

/// Returns its input and the `tier` header it sees.
fn echo(ctx: &WorkflowContext, input: &Value) -> Value {
    json!({ "input": input, "tier": ctx.header("tier") })
}

#[workflow(debounce(key = "input.k", window = "2s"))]
async fn bcf_debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(echo(ctx, &input))
}

#[workflow(throttle(rate = "1/h", burst = 1, key = "input.k"))]
async fn bcf_throttled(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(echo(ctx, &input))
}

/// A batch that only a long wait or ten items fire.
#[workflow(batch(key = "input.k", max_size = 10, max_wait = "1h"))]
async fn bcf_wide(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(echo(ctx, &input))
}

/// A batch that a second item flushes.
#[workflow(batch(key = "input.k", max_size = 2, max_wait = "1h"))]
async fn bcf_pair(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(echo(ctx, &input))
}

/// A batch that a short wait fires.
#[workflow(batch(key = "input.k", max_size = 10, max_wait = "10s"))]
async fn bcf_short(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(echo(ctx, &input))
}

#[workflow]
async fn bcf_echo(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(echo(ctx, &input))
}

/// Waits for `go`, so a scheduled run stays live.
#[workflow]
async fn bcf_waiter(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

// ── Fixtures ─────────────────────────────────────────────────────────────────

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

fn runtime(path: &std::path::Path, codecs: PayloadCodecs) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.set_payload_codecs(codecs).unwrap();
    for info in [
        bcf_debounced_info(),
        bcf_throttled_info(),
        bcf_wide_info(),
        bcf_pair_info(),
        bcf_short_info(),
        bcf_echo_info(),
        bcf_waiter_info(),
    ] {
        rt.register_workflow(&info);
    }
    rt
}

fn raw(path: &std::path::Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

/// The one integer cell that `sql` selects.
fn int(path: &std::path::Path, sql: &str) -> i64 {
    raw(path).query_row(sql, [], |r| r.get(0)).unwrap()
}

/// The one text cell that `sql` selects.
fn text(path: &std::path::Path, sql: &str) -> String {
    raw(path).query_row(sql, [], |r| r.get(0)).unwrap()
}

/// The runs of `workflow` in the file.
fn runs_of(path: &std::path::Path, workflow: &str) -> i64 {
    int(
        path,
        &format!("SELECT COUNT(*) FROM harvest_executions WHERE workflow_name = '{workflow}'"),
    )
}

/// The wall clock in epoch milliseconds.
fn wall_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

/// Move the clock of `rt` to `base + ms` epoch milliseconds, and return it.
fn set_clock(rt: &mut SqliteRuntime, base: i64, ms: i64) -> i64 {
    let at = base + ms;
    rt.set_clock(move || jiff::Timestamp::from_millisecond(at).unwrap());
    at
}

/// Store the headers of the open batch of `key` as [`foreign_envelope`].
fn corrupt_batch_headers(path: &std::path::Path, key: &str) {
    raw(path)
        .execute(
            "UPDATE harvest_event_batches \
               SET start_options = json_set(start_options, '$.context_headers', json(?1)) \
             WHERE batch_key = ?2",
            [foreign_envelope(), key.to_owned()],
        )
        .unwrap();
}

/// The number of elements of the open batch of `key`.
fn batch_elements(path: &std::path::Path, key: &str) -> i64 {
    int(
        path,
        &format!(
            "SELECT json_array_length(buffered_payloads) FROM harvest_event_batches \
             WHERE batch_key = '{key}'"
        ),
    )
}

/// The stored fire time of the open batch of `key`.
fn batch_fire_at(path: &std::path::Path, key: &str) -> i64 {
    int(
        path,
        &format!("SELECT fire_at FROM harvest_event_batches WHERE batch_key = '{key}'"),
    )
}

// ── Held starts ──────────────────────────────────────────────────────────────

/// Mirrors `a_debounce_row_whose_headers_cannot_decode_moves_back_and_never_starts`.
/// The input is clear, so only the headers and the memo fail the decode.
#[tokio::test]
async fn a_debounce_row_whose_headers_cannot_decode_moves_back_and_never_starts() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    rt.admit_start("bcf_debounced", secret("debounce"), options())
        .unwrap();
    raw(&path)
        .execute(
            "UPDATE harvest_debounce SET last_input = ?1",
            [secret("debounce").to_string()],
        )
        .unwrap();

    rt.set_payload_codecs(reader_without_the_key()).unwrap();
    let now = set_clock(&mut rt, wall_ms(), 3_000);
    rt.run_until_idle()
        .await
        .expect("a bad row never fails the scan");
    let fire_at = int(&path, "SELECT effective_fire_at FROM harvest_debounce");
    assert!(
        fire_at > now + 10_000,
        "the row moves back and stays: {fire_at} <= {now} + 10 s"
    );
    assert_eq!(
        runs_of(&path, "bcf_debounced"),
        0,
        "no run starts without its headers"
    );
}

/// Hold one start of `bcf_throttled` behind a first start that takes the
/// only token. Returns the workflow id of the held start.
fn hold_throttled(rt: &mut SqliteRuntime) -> String {
    let first = rt
        .admit_start("bcf_throttled", secret("first"), StartOptions::new())
        .unwrap();
    assert!(matches!(first, Admission::Started(_)), "{first:?}");
    let Admission::Throttled(held) = rt
        .admit_start("bcf_throttled", secret("held"), options())
        .unwrap()
    else {
        panic!("the bucket is empty, so the start is held");
    };
    held.workflow_id
}

/// The stored deferral of the held throttle row of `workflow_id`.
fn deferred_at(path: &std::path::Path, workflow_id: &str) -> i64 {
    int(
        path,
        &format!(
            "SELECT deferred_at FROM harvest_start_throttle WHERE workflow_id = '{workflow_id}'"
        ),
    )
}

/// Mirrors `a_throttle_row_whose_headers_cannot_decode_moves_back_and_never_starts`.
/// The input is clear, so only the headers and the memo fail the decode.
#[tokio::test]
async fn a_throttle_row_whose_headers_cannot_decode_moves_back_and_never_starts() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let workflow_id = hold_throttled(&mut rt);
    raw(&path)
        .execute(
            "UPDATE harvest_start_throttle SET input = ?1 WHERE workflow_id = ?2",
            [secret("held").to_string(), workflow_id.clone()],
        )
        .unwrap();
    let started = runs_of(&path, "bcf_throttled");

    rt.set_payload_codecs(reader_without_the_key()).unwrap();
    let now = set_clock(&mut rt, wall_ms(), 3_700_000);
    rt.run_until_idle()
        .await
        .expect("a bad row never fails the scan");
    let at = deferred_at(&path, &workflow_id);
    assert!(
        at > now + 10_000,
        "the row moves back and stays: {at} <= {now} + 10 s"
    );
    assert_eq!(
        runs_of(&path, "bcf_throttled"),
        started,
        "no run starts without its headers"
    );
}

/// Mirrors `an_undecodable_throttle_row_is_written_once_per_backoff_window`.
/// A second pass inside the backoff window writes the row no more.
#[tokio::test]
async fn an_undecodable_throttle_row_is_written_once_per_backoff_window() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let workflow_id = hold_throttled(&mut rt);

    rt.set_payload_codecs(reader_without_the_key()).unwrap();
    let base = wall_ms();
    let now = set_clock(&mut rt, base, 3_700_000);
    rt.run_until_idle().await.expect("first pass");
    let after_first = deferred_at(&path, &workflow_id);
    assert!(
        after_first > now + 10_000,
        "the first pass moves the row back: {after_first} <= {now} + 10 s"
    );

    let watcher = raw(&path);
    let version = data_version(&watcher);
    set_clock(&mut rt, base, 3_701_000);
    rt.run_until_idle().await.expect("second pass");
    assert_eq!(
        deferred_at(&path, &workflow_id),
        after_first,
        "a row inside its backoff window is not written again"
    );
    assert_eq!(data_version(&watcher), version, "the pass writes nothing");
}

/// The data version of `conn`. It moves when another connection commits a
/// write to the file.
fn data_version(conn: &rusqlite::Connection) -> i64 {
    conn.query_row("PRAGMA data_version", [], |r| r.get(0))
        .unwrap()
}

/// Mirrors `an_undecodable_batch_row_moves_back_and_is_never_dropped_or_started`.
#[tokio::test]
async fn an_undecodable_batch_row_moves_back_and_is_never_dropped_or_started() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    rt.admit_start("bcf_short", secret("one"), StartOptions::new())
        .unwrap();

    rt.set_payload_codecs(reader_without_the_key()).unwrap();
    let now = set_clock(&mut rt, wall_ms(), 11_000);
    rt.run_until_idle()
        .await
        .expect("a bad row never fails the scan");
    assert_eq!(batch_elements(&path, "a"), 1, "the row stays");
    let fire_at = batch_fire_at(&path, "a");
    assert!(
        fire_at > now + 10_000,
        "the row moves back: {fire_at} <= {now} + 10 s"
    );
    assert_eq!(
        runs_of(&path, "bcf_short"),
        0,
        "the batch must not start on ciphertext"
    );
}

/// Mirrors `a_batch_append_needs_no_key_for_the_headers`. An admission that
/// only appends never reads the headers.
#[tokio::test]
async fn a_batch_append_needs_no_key_for_the_headers() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    rt.admit_start("bcf_wide", secret("one"), options())
        .unwrap();
    corrupt_batch_headers(&path, "a");

    rt.admit_start("bcf_wide", secret("two"), options())
        .expect("a later admission still appends");
    assert_eq!(batch_elements(&path, "a"), 2);
}

/// Mirrors `a_flush_that_cannot_decode_gets_a_short_deadline_and_keeps_its_elements`.
/// The second admission fills the batch, and the flush cannot decode. The
/// row keeps both elements, and its deadline moves in from one hour.
#[tokio::test]
async fn a_flush_that_cannot_decode_gets_a_short_deadline_and_keeps_its_elements() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let now = set_clock(&mut rt, wall_ms(), 0);
    rt.admit_start("bcf_pair", secret("one"), options())
        .unwrap();
    corrupt_batch_headers(&path, "a");

    let Admission::Batched(outcome) = rt
        .admit_start("bcf_pair", secret("two"), options())
        .expect("an admission never fails on a flush it cannot decode")
    else {
        panic!("a keyed start is batched");
    };
    assert!(
        outcome.flushed.is_none(),
        "no run starts without its headers"
    );
    assert!(
        outcome.fire_at.as_millisecond() < now + 120_000,
        "the outcome reports the deadline that the fire pass uses: {}",
        outcome.fire_at
    );
    assert_eq!(batch_elements(&path, "a"), 2);
    let fire_at = batch_fire_at(&path, "a");
    assert!(
        fire_at < now + 120_000,
        "the deadline moves in from one hour, so a restored key retries soon: {fire_at}"
    );
    assert_eq!(
        runs_of(&path, "bcf_pair"),
        0,
        "no run starts without its headers"
    );
}

/// Mirrors `a_batch_row_that_cannot_decode_does_not_hold_up_the_next_due_row`.
#[tokio::test]
async fn a_batch_row_that_cannot_decode_does_not_hold_up_the_next_due_row() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let now = set_clock(&mut rt, wall_ms(), 0);
    let mut held = HashMap::new();
    for key in ["bad", "good"] {
        let Admission::Batched(open) = rt
            .admit_start("bcf_wide", keyed_secret(key, key), options())
            .unwrap()
        else {
            panic!("a keyed start is batched");
        };
        held.insert(key, open.workflow_id);
    }
    // The bad row is due first. Its headers name a codec that no registry
    // holds.
    corrupt_batch_headers(&path, "bad");
    for (key, ago) in [("bad", 120_000), ("good", 60_000)] {
        raw(&path)
            .execute(
                "UPDATE harvest_event_batches SET fire_at = ?1 WHERE batch_key = ?2",
                rusqlite::params![now - ago, key],
            )
            .unwrap();
    }

    rt.run_until_idle()
        .await
        .expect("a bad row never fails the scan");
    let good = rt
        .newest_run_of_key("bcf_wide", &held["good"])
        .unwrap()
        .expect("the good row starts its run");
    assert!(
        matches!(
            rt.run_until_blocked(good).await.unwrap(),
            RunState::Completed(_)
        ),
        "the good run completes"
    );
    assert!(
        rt.newest_run_of_key("bcf_wide", &held["bad"])
            .unwrap()
            .is_none(),
        "the bad row starts nothing"
    );
    let fire_at = batch_fire_at(&path, "bad");
    assert!(
        fire_at > now + 10_000,
        "the bad row moves back and stays: {fire_at} <= {now} + 10 s"
    );
}

static GATE_FAILING: AtomicBool = AtomicBool::new(false);
static GATE_FAILURES: AtomicUsize = AtomicUsize::new(0);

/// Mirrors `a_gated_debounce_admission_returns_the_gate_result_while_the_encoder_fails`.
/// The gate refuses the request before any encode, so the caller gets the
/// gate result and the file keeps no row.
#[tokio::test]
async fn a_gated_debounce_admission_returns_the_gate_result_while_the_encoder_fails() {
    let (_dir, path) = temp_db();
    GATE_FAILING.store(true, Ordering::SeqCst);
    let mut rt = runtime(&path, flaky_codecs(&GATE_FAILING, &GATE_FAILURES));
    let gate = rt
        .create_admission_gate(
            &GateScope::WorkflowName("bcf_debounced".to_owned()),
            "incident",
            None,
            "ops",
            None,
        )
        .unwrap();

    match rt.admit_start("bcf_debounced", secret("gated"), StartOptions::new()) {
        Err(SqliteError::AdmissionBlocked { gate_id, .. }) => assert_eq!(gate_id, gate.id.0),
        other => panic!("a gated admission gives the gate result, got {other:?}"),
    }
    assert_eq!(
        GATE_FAILURES.load(Ordering::SeqCst),
        0,
        "a refused admission needs no ciphertext"
    );
    assert_eq!(
        int(&path, "SELECT COUNT(*) FROM harvest_debounce"),
        0,
        "a gated admission leaves no row"
    );

    assert!(rt.lift_admission_gate(gate.id.0, "ops").unwrap());
    assert!(
        rt.admit_start("bcf_debounced", secret("gated"), StartOptions::new())
            .is_err(),
        "an admitted request still needs the encoder"
    );
    assert!(GATE_FAILURES.load(Ordering::SeqCst) > 0);
}

// ── Batch jobs ───────────────────────────────────────────────────────────────

fn signal_job(name: &str) -> BatchSubmission {
    BatchSubmission {
        action: BatchAction::Signal,
        filter: BatchFilter {
            states: vec!["RUNNING".to_owned()],
            workflow_name: Some(name.to_owned()),
            ..BatchFilter::default()
        },
        signal_name: Some("go".to_owned()),
        signal_payload: Some(secret("signal")),
        idempotency_key: None,
        created_by: None,
    }
}

static CANCEL_FAILING: AtomicBool = AtomicBool::new(false);
static CANCEL_FAILURES: AtomicUsize = AtomicUsize::new(0);

/// Mirrors `a_cancel_batch_submission_stores_no_payload_and_needs_no_encoder`.
#[tokio::test]
async fn a_cancel_batch_submission_stores_no_payload_and_needs_no_encoder() {
    let (_dir, path) = temp_db();
    CANCEL_FAILING.store(true, Ordering::SeqCst);
    let mut rt = runtime(&path, flaky_codecs(&CANCEL_FAILING, &CANCEL_FAILURES));
    let id = rt
        .submit_batch_job(&BatchSubmission {
            action: BatchAction::Cancel,
            signal_name: None,
            ..signal_job("bcf_waiter")
        })
        .expect("a cancel does not depend on the encoder");

    let stored: Option<String> = raw(&path)
        .query_row(
            "SELECT signal_payload_json FROM harvest_batch_jobs WHERE id = ?1",
            [id.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        stored, None,
        "a cancel never reads the payload, so the row stores none"
    );
    assert_eq!(
        CANCEL_FAILURES.load(Ordering::SeqCst),
        0,
        "the encoder is not called for a cancel"
    );
}

static RETRY_FAILING: AtomicBool = AtomicBool::new(false);
static RETRY_FAILURES: AtomicUsize = AtomicUsize::new(0);

/// Mirrors `a_retry_of_an_accepted_batch_submission_resolves_while_the_encoder_fails`.
/// The key of an accepted job resolves to that job before any encode.
#[tokio::test]
async fn a_retry_of_an_accepted_batch_submission_resolves_while_the_encoder_fails() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, flaky_codecs(&RETRY_FAILING, &RETRY_FAILURES));
    let submission = BatchSubmission {
        idempotency_key: Some("bcf-retry".to_owned()),
        ..signal_job("bcf_waiter")
    };
    let first = rt.submit_batch_job(&submission).expect("accepted");

    RETRY_FAILING.store(true, Ordering::SeqCst);
    let retry = rt
        .submit_batch_job(&submission)
        .expect("a retry of an accepted submission needs no encoder");
    assert_eq!(retry, first, "the retry resolves to the accepted job");
    assert_eq!(
        RETRY_FAILURES.load(Ordering::SeqCst),
        0,
        "the encoder is not called for a retry"
    );
    assert_eq!(int(&path, "SELECT COUNT(*) FROM harvest_batch_jobs"), 1);

    // A new key still needs the encoder, so it fails instead of storing
    // clear text.
    let fresh = BatchSubmission {
        idempotency_key: Some("bcf-fresh".to_owned()),
        ..signal_job("bcf_waiter")
    };
    assert!(rt.submit_batch_job(&fresh).is_err());
    assert_eq!(int(&path, "SELECT COUNT(*) FROM harvest_batch_jobs"), 1);
}

// ── Rerun ────────────────────────────────────────────────────────────────────

/// Mirrors `a_rerun_keeps_the_headers_one_layer_deep_and_fails_on_a_cell_it_cannot_read`.
#[tokio::test]
async fn a_rerun_keeps_the_headers_one_layer_deep_and_fails_on_a_cell_it_cannot_read() {
    let (_dir, path) = temp_db();
    let codecs = column_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let source = rt
        .start_workflow_with_options("bcf_echo", json!({}), options())
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(source).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    // A registry without the key cannot clone the headers. The rerun fails.
    rt.set_payload_codecs(reader_without_the_key()).unwrap();
    assert!(
        rt.rerun(source, SqliteRerunRequest::default()).is_err(),
        "a rerun never drops the headers"
    );
    assert_eq!(
        runs_of(&path, "bcf_echo"),
        1,
        "the refused rerun adds no run"
    );

    rt.set_payload_codecs(codecs.clone()).unwrap();
    let outcome = rt
        .rerun(source, SqliteRerunRequest::default())
        .expect("rerun");
    let rerun: ExecutionId = outcome.exec_id;
    let cell: Value = serde_json::from_str(&text(
        &path,
        &format!("SELECT context_headers FROM harvest_executions WHERE exec_id = '{rerun}'"),
    ))
    .unwrap();
    assert!(
        is_codec_envelope(&cell) && !cell.to_string().contains(PLAIN),
        "the rerun headers are ciphertext: {cell}"
    );
    assert_eq!(
        codecs.decode_column(&cell).unwrap(),
        json!(headers()),
        "the rerun cell decodes once, with no second layer"
    );
}

// ── Schedules ────────────────────────────────────────────────────────────────

/// The state of the run `exec`.
fn state_of(path: &std::path::Path, exec: &str) -> String {
    text(
        path,
        &format!("SELECT state FROM harvest_executions WHERE exec_id = '{exec}'"),
    )
}

/// Mirrors `an_overlap_policy_disturbs_no_run_when_the_schedule_input_cannot_decode`.
/// A slot whose input does not decode must not run its overlap step. So the
/// in-flight run stays. A restored cell lets the policy replace it.
#[tokio::test]
async fn an_overlap_policy_disturbs_no_run_when_the_schedule_input_cannot_decode() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let mut ws = WorkflowSchedule::new("bcf_waiter", Schedule::Interval(Duration::from_secs(3600)));
    ws.input = secret("schedule");
    ws.overlap_policy = OverlapPolicy::TerminateOther;
    ws.max_active_runs = 1;
    rt.upsert_schedule(&ws).unwrap();

    // One scheduled run is in flight and fills the only slot.
    let base = wall_ms();
    set_clock(&mut rt, base, 3_700_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(runs_of(&path, "bcf_waiter"), 1, "the first slot fires");
    let in_flight = text(&path, "SELECT exec_id FROM harvest_executions");
    assert_eq!(state_of(&path, &in_flight), "RUNNING");

    // The next slot is due, and its input cannot decode.
    let stored = (
        text(&path, "SELECT input_json FROM harvest_schedules"),
        text(&path, "SELECT effective_json FROM harvest_schedules"),
    );
    let mut effective: Value = serde_json::from_str(&stored.1).unwrap();
    effective["input"] = serde_json::from_str(&foreign_envelope()).unwrap();
    raw(&path)
        .execute(
            "UPDATE harvest_schedules SET input_json = ?1, effective_json = ?2",
            [foreign_envelope(), effective.to_string()],
        )
        .unwrap();
    set_clock(&mut rt, base, 7_300_000);
    rt.run_until_idle()
        .await
        .expect("a bad row never fails the pass");
    assert_eq!(
        state_of(&path, &in_flight),
        "RUNNING",
        "the in-flight run is left alone"
    );
    assert_eq!(
        runs_of(&path, "bcf_waiter"),
        1,
        "no run starts on ciphertext"
    );

    // Positive control: with the cells restored, the policy replaces the run.
    raw(&path)
        .execute(
            "UPDATE harvest_schedules SET input_json = ?1, effective_json = ?2",
            [stored.0, stored.1],
        )
        .unwrap();
    rt.run_until_idle().await.unwrap();
    assert_ne!(
        state_of(&path, &in_flight),
        "RUNNING",
        "the policy replaces the in-flight run"
    );
    assert_eq!(
        runs_of(&path, "bcf_waiter"),
        2,
        "the replacement run started"
    );
}

/// A codec that differs from [`ReverseCodec`] in its key material.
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

/// A registry that holds the key `k9` only, with column encoding on. An
/// envelope of [`column_codecs`] does not decode under it.
fn another_key() -> PayloadCodecs {
    let codecs = PayloadCodecs::default();
    codecs.register_key("k9", Arc::new(XorCodec(0x9a))).unwrap();
    codecs.set_active_key("k9").unwrap();
    codecs.set_column_encoding(true);
    codecs
}

/// The stored cells of the schedule of `name`.
fn schedule_cells(path: &std::path::Path, name: &str) -> (String, String, String) {
    raw(path)
        .query_row(
            "SELECT schedule_json, input_json, effective_json FROM harvest_schedules \
             WHERE workflow_name = ?1",
            [name],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
}

/// The stored override input of the schedule of `name`, if any.
fn override_input_cell(path: &std::path::Path, name: &str) -> Option<Value> {
    use rusqlite::OptionalExtension as _;
    raw(path)
        .query_row(
            "SELECT json_extract(fields_json, '$.input') FROM harvest_schedule_overrides \
             WHERE workflow_name = ?1",
            [name],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()
        .unwrap()
        .flatten()
        .map(|text| serde_json::from_str(&text).unwrap())
}

/// An interval schedule of `name` every `secs` seconds.
fn every(name: &str, secs: u64) -> WorkflowSchedule {
    let mut ws = WorkflowSchedule::new(name, Schedule::Interval(Duration::from_secs(secs)));
    ws.input = secret("schedule");
    ws
}

/// Mirrors `an_override_input_that_cannot_decode_holds_back_its_own_schedule_only`.
/// An override input under a key that the process does not hold holds back
/// its own schedule only. Every other schedule still converges. A patch that
/// sets a new input replaces it, and a clear removes it.
#[tokio::test]
async fn an_override_input_that_cannot_decode_holds_back_its_own_schedule_only() {
    use autumn_harvest::schedule_patch::WorkflowSchedulePatch;
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    rt.upsert_schedule(&every("bcf_echo", 3600)).unwrap();
    rt.upsert_schedule(&every("bcf_waiter", 3600)).unwrap();
    let first_override = WorkflowSchedulePatch {
        input: Some(secret("override")),
        ..WorkflowSchedulePatch::default()
    };
    rt.set_schedule_override("bcf_echo", &first_override, "ops", None)
        .unwrap();
    let before = schedule_cells(&path, "bcf_echo");

    // The process holds another key only. A redeploy moves both cadences.
    rt.set_payload_codecs(another_key()).unwrap();
    rt.upsert_schedule(&every("bcf_echo", 60))
        .expect("a bad override never fails the registration");
    rt.upsert_schedule(&every("bcf_waiter", 60)).unwrap();
    assert_eq!(
        schedule_cells(&path, "bcf_echo"),
        before,
        "the schedule with the bad input keeps its row"
    );
    let peer = schedule_cells(&path, "bcf_waiter");
    assert_eq!(
        serde_json::from_str::<Schedule>(&peer.0).unwrap(),
        Schedule::Interval(Duration::from_secs(60)),
        "every other schedule still converges"
    );

    // A patch of another field needs the stored input, so it fails.
    let other_field = WorkflowSchedulePatch {
        max_runs: Some(Some(5)),
        ..WorkflowSchedulePatch::default()
    };
    let error = rt
        .set_schedule_override("bcf_echo", &other_field, "ops", None)
        .expect_err("a patch that keeps an unreadable input fails");
    assert!(
        !error.to_string().contains(PLAIN),
        "the error never holds the input: {error}"
    );
    assert_eq!(schedule_cells(&path, "bcf_echo"), before);

    // A patch that sets a new input does not read the old one.
    let fresh = WorkflowSchedulePatch {
        input: Some(json!({ "ssn": "new" })),
        ..WorkflowSchedulePatch::default()
    };
    rt.set_schedule_override("bcf_echo", &fresh, "ops", None)
        .expect("a new input replaces an unreadable one");
    let stored = override_input_cell(&path, "bcf_echo").expect("the new input is stored");
    assert_eq!(
        autumn_harvest::payload_codec::codec_envelope_key_id(&stored),
        Some("k9")
    );
    rt.upsert_schedule(&every("bcf_echo", 60)).unwrap();
    assert_eq!(
        serde_json::from_str::<Schedule>(&schedule_cells(&path, "bcf_echo").0).unwrap(),
        Schedule::Interval(Duration::from_secs(60)),
        "the schedule converges again once its input decodes"
    );

    // A clear never decodes the row, so a process with no key removes it.
    rt.set_payload_codecs(rt_reader()).unwrap();
    assert!(
        rt.clear_schedule_override("bcf_echo")
            .expect("a clear needs no key")
    );
    assert_eq!(override_input_cell(&path, "bcf_echo"), None);
    assert!(rt.schedule_override("bcf_echo").unwrap().is_none());
}

/// A registry with no key and column encoding on.
fn rt_reader() -> PayloadCodecs {
    let codecs = reader_without_the_key();
    codecs.set_column_encoding(true);
    codecs
}
