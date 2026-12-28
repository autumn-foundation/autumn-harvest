//! Column encoding of the buffered starts, the schedules, the batch jobs and
//! the context headers on the `SQLite` backend.
//!
//! Each test mirrors a test of the Postgres `codec_column_coverage_tests.rs`.
//! With column encoding on, a debounce, a throttle and a batch store their
//! input and the memo and headers of their start options encoded. A
//! schedule stores its input and its override input encoded. A signal batch
//! job stores its payload encoded. A run stores its context headers
//! encoded. Each engine read decodes, so a run sees plaintext.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]
// The workflow macros read their input parameters, so an unused parameter
// reads as a used underscore binding after the expansion.
#![allow(clippy::used_underscore_binding)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use autumn_harvest::batch::{BatchAction, BatchFilter, BatchSubmission};
use autumn_harvest::payload_codec::{
    CODEC_ENVELOPE_KEY, CODEC_ENVELOPE_KID_KEY, CodecError, PayloadCodec, PayloadCodecs,
    is_codec_envelope,
};
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::schedule_patch::WorkflowSchedulePatch;
use autumn_harvest_sqlite::{Admission, ExecutionId, RunState, SqliteRuntime, StartOptions};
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

/// The reverse codecs with column encoding on.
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

fn secret(what: &str) -> Value {
    json!({ "k": "a", "ssn": format!("{PLAIN}{what}") })
}

fn memo() -> Value {
    json!({ "note": format!("{PLAIN}memo") })
}

fn headers() -> HashMap<String, String> {
    HashMap::from([("tier".to_owned(), format!("{PLAIN}tier"))])
}

fn options() -> StartOptions {
    StartOptions::new().memo(memo()).context_headers(headers())
}

// ── Workflows ────────────────────────────────────────────────────────────────

/// Returns its input and the `tier` header it sees.
fn echo(ctx: &WorkflowContext, input: &Value) -> Value {
    json!({ "input": input, "tier": ctx.header("tier") })
}

#[workflow(debounce(key = "input.k", window = "2s"))]
async fn bc_debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(echo(ctx, &input))
}

#[workflow(throttle(rate = "1/h", burst = 1, key = "input.k"))]
async fn bc_throttled(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(echo(ctx, &input))
}

#[workflow(batch(key = "input.k", max_size = 2, max_wait = "10s"))]
async fn bc_batched(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(echo(ctx, &input))
}

#[workflow]
async fn bc_echo(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(echo(ctx, &input))
}

/// Waits for `go` and returns its payload.
#[workflow]
async fn bc_waiter(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Reads the `tier` header in an activity.
#[activity]
async fn bc_header_step(ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    Ok(json!(ctx.header("tier")))
}

#[workflow]
async fn bc_activity(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.execute_activity(&bc_header_step_info(), json!(null))
        .await
        .map_err(|e| e.to_string())
}

/// Starts `bc_echo` as a child and returns its output.
#[workflow]
async fn bc_parent(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("bc_echo", json!({}))
        .await
        .map_err(|e| e.to_string())
}

/// A retry policy of `attempts` attempts with no wait and no jitter.
const fn quick_retry(attempts: u32) -> RetryPolicy {
    RetryPolicy {
        max_attempts: attempts,
        initial_interval: Duration::ZERO,
        backoff_coefficient: 1.0,
        max_interval: Duration::ZERO,
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
}

/// The bodies of `bc_guarded` that ran.
static GUARDED_RUNS: AtomicUsize = AtomicUsize::new(0);

/// Counts each body that runs, then returns the `tier` header.
#[workflow(retry = quick_retry(3))]
async fn bc_guarded(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    GUARDED_RUNS.fetch_add(1, Ordering::SeqCst);
    Ok(json!(ctx.header("tier")))
}

/// The bodies of `bc_retried` that ran.
static RETRIED_RUNS: AtomicUsize = AtomicUsize::new(0);

/// Fails its first attempt. The retry returns the `tier` header.
#[workflow(retry = quick_retry(2))]
async fn bc_retried(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    if RETRIED_RUNS.fetch_add(1, Ordering::SeqCst) == 0 {
        return Err("first attempt fails".to_owned());
    }
    Ok(json!(ctx.header("tier")))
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
        bc_debounced_info(),
        bc_throttled_info(),
        bc_batched_info(),
        bc_echo_info(),
        bc_waiter_info(),
        bc_activity_info(),
        bc_parent_info(),
        bc_guarded_info(),
        bc_retried_info(),
    ] {
        rt.register_workflow(&info);
    }
    rt.register_activity(&bc_header_step_info());
    rt
}

fn raw(path: &std::path::Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

/// The one text cell that `sql` selects.
fn cell(path: &std::path::Path, sql: &str) -> String {
    raw(path).query_row(sql, [], |r| r.get(0)).unwrap()
}

/// The parsed cell that `sql` selects.
fn json_cell(path: &std::path::Path, sql: &str) -> Value {
    serde_json::from_str(&cell(path, sql)).unwrap()
}

/// Assert that `value` is one envelope of `codec_id` with no plaintext.
fn assert_envelope(value: &Value, codec_id: &str, what: &str) {
    let text = value.to_string();
    assert!(!text.contains(PLAIN), "{what} holds plaintext: {text}");
    assert!(
        is_codec_envelope(value),
        "{what} is not an envelope: {text}"
    );
    assert!(text.contains(codec_id), "{what}: {text}");
}

/// Assert that the memo and the headers of stored start options are
/// envelopes.
fn assert_options_encoded(options: &Value, what: &str) {
    assert_envelope(&options["memo"], "reverse", &format!("{what} memo"));
    assert_envelope(
        &options["context_headers"],
        "reverse",
        &format!("{what} headers"),
    );
}

/// The stored headers of `exec`, parsed.
fn stored_headers(path: &std::path::Path, exec: ExecutionId) -> Value {
    json_cell(
        path,
        &format!("SELECT context_headers FROM harvest_executions WHERE exec_id = '{exec}'"),
    )
}

/// The output that `echo` returns for `input`.
fn echoed(input: &Value) -> Value {
    json!({ "input": input, "tier": format!("{PLAIN}tier") })
}

/// The output of `bc_echo` for a run that carries no headers. A schedule
/// start sets none, on both backends.
fn echoed_bare(input: &Value) -> Value {
    json!({ "input": input, "tier": null })
}

async fn completed(rt: &mut SqliteRuntime, exec: ExecutionId) -> Value {
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::Completed(output) => output,
        other => panic!("expected a completed run, got {other:?}"),
    }
}

/// Move the clock of `rt` `ms` milliseconds past the wall clock.
fn advance(rt: &mut SqliteRuntime, ms: i64) {
    let now = jiff::Timestamp::now().as_millisecond();
    rt.set_clock(move || jiff::Timestamp::from_millisecond(now + ms).unwrap());
}

/// The run of `workflow_id`, which a fire started.
fn run_of(rt: &SqliteRuntime, workflow: &str, workflow_id: &str) -> ExecutionId {
    rt.newest_run_of_key(workflow, workflow_id)
        .unwrap()
        .expect("the fire starts one run")
}

/// A stored envelope that names a codec that no registry holds.
fn foreign_envelope() -> String {
    json!({
        CODEC_ENVELOPE_KEY: { "codec_id": "bc-gone", "data": "AAAA" }
    })
    .to_string()
}

fn signal_job() -> BatchSubmission {
    BatchSubmission {
        action: BatchAction::Signal,
        filter: BatchFilter {
            workflow_name: Some("bc_waiter".to_owned()),
            ..BatchFilter::default()
        },
        signal_name: Some("go".to_owned()),
        signal_payload: Some(secret("signal")),
        idempotency_key: None,
        created_by: None,
    }
}

fn interval_schedule(name: &str, input: Value) -> WorkflowSchedule {
    let mut ws = WorkflowSchedule::new(name, Schedule::Interval(Duration::from_secs(3600)));
    ws.input = input;
    ws
}

// ── Held starts ──────────────────────────────────────────────────────────────

/// Mirrors `a_debounced_input_is_ciphertext_and_the_fire_starts_on_plaintext`
/// and `buffered_start_headers_are_ciphertext_and_the_fire_starts_with_plaintext`.
#[tokio::test]
async fn a_debounced_start_is_ciphertext_and_the_fire_starts_on_plaintext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let Admission::Debounced(held) = rt
        .admit_start("bc_debounced", secret("debounce"), options())
        .unwrap()
    else {
        panic!("a keyed start is debounced");
    };
    let input = json_cell(&path, "SELECT last_input FROM harvest_debounce");
    assert_envelope(&input, "reverse", "debounce input");
    let stored = json_cell(&path, "SELECT start_options FROM harvest_debounce");
    assert_options_encoded(&stored, "debounce options");

    advance(&mut rt, 3_000);
    rt.run_until_idle().await.unwrap();
    let exec = run_of(&rt, "bc_debounced", &held.workflow_id);
    assert_envelope(&stored_headers(&path, exec), "reverse", "run headers");
    assert_eq!(completed(&mut rt, exec).await, echoed(&secret("debounce")));
}

/// Mirrors `a_throttled_input_is_ciphertext_and_the_fire_starts_on_plaintext`
/// and `throttled_start_headers_are_ciphertext_and_the_fire_starts_with_plaintext`.
#[tokio::test]
async fn a_throttled_start_is_ciphertext_and_the_fire_starts_on_plaintext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let first = rt
        .admit_start("bc_throttled", secret("first"), StartOptions::new())
        .unwrap();
    assert!(matches!(first, Admission::Started(_)), "{first:?}");
    let Admission::Throttled(held) = rt
        .admit_start("bc_throttled", secret("held"), options())
        .unwrap()
    else {
        panic!("the bucket is empty, so the start is held");
    };
    let input = json_cell(&path, "SELECT input FROM harvest_start_throttle");
    assert_envelope(&input, "reverse", "throttle input");
    let stored = json_cell(&path, "SELECT start_options FROM harvest_start_throttle");
    assert_options_encoded(&stored, "throttle options");

    advance(&mut rt, 3_700_000);
    rt.run_until_idle().await.unwrap();
    let exec = run_of(&rt, "bc_throttled", &held.workflow_id);
    assert_eq!(completed(&mut rt, exec).await, echoed(&secret("held")));
}

/// Mirrors `a_buffered_batch_payload_is_ciphertext_and_the_fire_starts_on_plaintext`
/// `batched_start_headers_are_ciphertext_and_both_start_paths_decode_them`
/// and `an_immediate_batch_flush_starts_on_plaintext`. Each element holds
/// its own envelope. The flush and the timer fire both
/// start on plaintext.
#[tokio::test]
async fn a_batch_is_ciphertext_and_both_start_paths_decode_it() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let Admission::Batched(open) = rt
        .admit_start("bc_batched", secret("one"), options())
        .unwrap()
    else {
        panic!("a keyed start is batched");
    };
    assert!(open.flushed.is_none());
    let payloads = json_cell(&path, "SELECT buffered_payloads FROM harvest_event_batches");
    assert_eq!(payloads.as_array().unwrap().len(), 1, "{payloads}");
    assert_envelope(&payloads[0], "reverse", "batch element");
    let stored = json_cell(&path, "SELECT start_options FROM harvest_event_batches");
    assert_options_encoded(&stored, "batch options");

    let Admission::Batched(full) = rt
        .admit_start("bc_batched", secret("two"), StartOptions::new())
        .unwrap()
    else {
        panic!("a keyed start is batched");
    };
    let exec = full.flushed.expect("the second item flushes the batch");
    assert_envelope(&stored_headers(&path, exec), "reverse", "run headers");
    let both = json!([secret("one"), secret("two")]);
    assert_eq!(completed(&mut rt, exec).await, echoed(&both));

    let Admission::Batched(timed) = rt
        .admit_start("bc_batched", secret("three"), options())
        .unwrap()
    else {
        panic!("a keyed start is batched");
    };
    advance(&mut rt, 11_000);
    rt.run_until_idle().await.unwrap();
    let exec = run_of(&rt, "bc_batched", &timed.workflow_id);
    assert_eq!(
        completed(&mut rt, exec).await,
        echoed(&json!([secret("three")]))
    );
}

/// Mirrors `batch_payloads_stay_in_clear_while_column_encoding_is_off` and
/// `headers_stay_in_clear_while_column_encoding_is_off`.
#[tokio::test]
async fn held_starts_stay_clear_while_column_encoding_is_off() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, reverse_codecs());
    rt.admit_start("bc_debounced", secret("debounce"), options())
        .unwrap();
    rt.admit_start("bc_batched", secret("one"), options())
        .unwrap();
    assert_eq!(
        json_cell(&path, "SELECT last_input FROM harvest_debounce"),
        secret("debounce")
    );
    assert_eq!(
        json_cell(&path, "SELECT start_options FROM harvest_debounce")["memo"],
        memo()
    );
    assert_eq!(
        json_cell(&path, "SELECT buffered_payloads FROM harvest_event_batches"),
        json!([secret("one")])
    );
    let exec = rt
        .start_workflow_with_options("bc_echo", json!({}), options())
        .unwrap()
        .exec_id;
    assert_eq!(
        stored_headers(&path, exec),
        json!({ "tier": format!("{PLAIN}tier") })
    );
}

/// A held start from before column encoding still fires with it on. A cell
/// with no envelope decodes as it is.
#[tokio::test]
async fn an_old_plain_held_start_fires_with_column_encoding_on() {
    let (_dir, path) = temp_db();
    let held = {
        let mut rt = runtime(&path, reverse_codecs());
        let Admission::Debounced(held) = rt
            .admit_start("bc_debounced", secret("old"), options())
            .unwrap()
        else {
            panic!("a keyed start is debounced");
        };
        held
    };
    let mut rt = runtime(&path, column_codecs());
    advance(&mut rt, 3_000);
    rt.run_until_idle().await.unwrap();
    let exec = run_of(&rt, "bc_debounced", &held.workflow_id);
    assert_eq!(completed(&mut rt, exec).await, echoed(&secret("old")));
}

/// Mirrors `an_undecodable_buffer_row_moves_back_and_never_starts_a_run`. A
/// held start whose input does not decode starts no run. Its row stays and
/// moves its fire later, so a restored key fires it.
#[tokio::test]
async fn an_undecodable_held_start_moves_back_and_never_starts_a_run() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    rt.admit_start("bc_debounced", secret("debounce"), options())
        .unwrap();
    raw(&path)
        .execute(
            "UPDATE harvest_debounce SET last_input = ?1",
            [foreign_envelope()],
        )
        .unwrap();
    let before: i64 = raw(&path)
        .query_row("SELECT effective_fire_at FROM harvest_debounce", [], |r| {
            r.get(0)
        })
        .unwrap();

    advance(&mut rt, 3_000);
    let _ = rt.run_until_idle().await;
    let runs: i64 = raw(&path)
        .query_row("SELECT COUNT(*) FROM harvest_executions", [], |r| r.get(0))
        .unwrap();
    assert_eq!(runs, 0, "no run starts on ciphertext");
    let after: i64 = raw(&path)
        .query_row("SELECT effective_fire_at FROM harvest_debounce", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(after > before, "the row moves back: {before} -> {after}");
}

// ── Batch jobs ───────────────────────────────────────────────────────────────

/// Mirrors `a_batch_signal_payload_is_ciphertext_and_each_delivery_is_plaintext`.
#[tokio::test]
async fn a_batch_signal_payload_is_ciphertext_and_each_delivery_is_plaintext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = rt.start_workflow("bc_waiter", json!({})).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    rt.submit_batch_job(&signal_job()).unwrap();
    let stored = json_cell(&path, "SELECT signal_payload_json FROM harvest_batch_jobs");
    assert_envelope(&stored, "reverse", "batch signal payload");

    rt.run_until_idle().await.unwrap();
    assert_eq!(completed(&mut rt, exec).await, secret("signal"));
}

/// A slot fleet repairs a file that missed a batch job with the stored
/// submission only. The check decodes the stored signal payload, so the
/// same payload matches and another payload does not.
#[tokio::test]
async fn a_batch_job_matches_its_stored_submission_through_the_codec() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let id = rt.submit_batch_job(&signal_job()).unwrap();
    let reader = autumn_harvest_sqlite::SqliteReader::open(&path).unwrap();
    reader.set_payload_codecs(column_codecs()).unwrap();
    assert!(reader.batch_job_matches(id, &signal_job()).unwrap());
    let mut other = signal_job();
    other.signal_payload = Some(json!({ "another": "payload" }));
    assert!(!reader.batch_job_matches(id, &other).unwrap());
    let mut renamed = signal_job();
    renamed.signal_name = Some("stop".to_owned());
    assert!(!reader.batch_job_matches(id, &renamed).unwrap());
    assert!(
        !reader
            .batch_job_matches(uuid::Uuid::new_v4(), &signal_job())
            .unwrap()
    );
}

// ── Context headers ──────────────────────────────────────────────────────────

/// Mirrors `context_headers_are_ciphertext_and_handlers_read_plaintext` and
/// `a_child_workflow_inherits_the_encoded_headers_one_layer_deep`.
#[tokio::test]
async fn context_headers_are_ciphertext_and_handlers_read_plaintext() {
    let (_dir, path) = temp_db();
    let codecs = column_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let start = |rt: &mut SqliteRuntime, name: &str| {
        rt.start_workflow_with_options(name, json!({}), options())
            .unwrap()
            .exec_id
    };
    let exec = start(&mut rt, "bc_echo");
    let stored = stored_headers(&path, exec);
    assert_envelope(&stored, "reverse", "run headers");
    assert_eq!(codecs.decode_payload(&stored).unwrap(), json!(headers()));
    assert_eq!(completed(&mut rt, exec).await, echoed(&json!({})));

    let exec = start(&mut rt, "bc_activity");
    assert_eq!(
        completed(&mut rt, exec).await,
        json!(format!("{PLAIN}tier"))
    );

    let parent = start(&mut rt, "bc_parent");
    assert_eq!(completed(&mut rt, parent).await, echoed(&json!({})));
    let child: String = raw(&path)
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE parent_exec_id = ?1",
            [parent.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    let child_headers = stored_headers(&path, child.parse().unwrap());
    assert_envelope(&child_headers, "reverse", "child headers");
    assert_eq!(
        codecs.decode_payload(&child_headers).unwrap(),
        json!(headers()),
        "one layer"
    );
}

/// An old plain header cell still reads with column encoding on.
#[tokio::test]
async fn an_old_plain_header_cell_reads_with_column_encoding_on() {
    let (_dir, path) = temp_db();
    let exec = {
        let mut rt = runtime(&path, reverse_codecs());
        rt.start_workflow_with_options("bc_echo", json!({}), options())
            .unwrap()
            .exec_id
    };
    let mut rt = runtime(&path, column_codecs());
    assert_eq!(completed(&mut rt, exec).await, echoed(&json!({})));
}

// ── Schedules ────────────────────────────────────────────────────────────────

/// Mirrors `a_schedule_input_is_ciphertext_and_a_second_registration_writes_nothing`
/// and `a_due_schedule_starts_its_run_on_the_plaintext_input`. The operator
/// list returns the stored envelope, as on Postgres. The fire and a manual
/// trigger start on plaintext.
#[tokio::test]
async fn a_schedule_input_is_ciphertext_and_the_fire_reads_plaintext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    rt.upsert_schedule(&interval_schedule("bc_echo", secret("schedule")))
        .unwrap();
    for column in ["input_json", "json_extract(code_json, '$.input')"] {
        let stored = json_cell(&path, &format!("SELECT {column} FROM harvest_schedules"));
        assert_envelope(&stored, "reverse", column);
    }
    let effective = json_cell(&path, "SELECT effective_json FROM harvest_schedules");
    assert_envelope(&effective["input"], "reverse", "effective input");
    let listed = rt.list_schedules().unwrap();
    assert_envelope(&listed[0].input, "reverse", "the operator list");

    let autumn_harvest_sqlite::ScheduleTrigger::Fired { exec_id, .. } =
        rt.trigger_schedule("bc_echo", true, None).unwrap()
    else {
        panic!("a forced trigger fires");
    };
    assert_eq!(
        completed(&mut rt, exec_id).await,
        echoed_bare(&secret("schedule"))
    );

    advance(&mut rt, 7_300_000);
    rt.run_until_idle().await.unwrap();
    let runs: Vec<(String, String)> = {
        let conn = raw(&path);
        let mut stmt = conn
            .prepare("SELECT exec_id, state FROM harvest_executions ORDER BY rowid")
            .unwrap();
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
    assert!(runs.len() >= 2, "the tick fires the schedule: {runs:?}");
    let fired: ExecutionId = runs[1].0.parse().unwrap();
    assert_eq!(
        completed(&mut rt, fired).await,
        echoed_bare(&secret("schedule"))
    );
}

/// Mirrors `a_schedule_input_override_is_ciphertext_and_the_fire_reads_plaintext`.
#[tokio::test]
async fn a_schedule_input_override_is_ciphertext_and_reads_plaintext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    rt.upsert_schedule(&interval_schedule("bc_echo", json!({})))
        .unwrap();
    let fields_patch = WorkflowSchedulePatch {
        input: Some(secret("override")),
        ..WorkflowSchedulePatch::default()
    };
    let merged = rt
        .set_schedule_override("bc_echo", &fields_patch, "ops", None)
        .unwrap();
    assert_eq!(merged.input, secret("override"));
    let fields = json_cell(&path, "SELECT fields_json FROM harvest_schedule_overrides");
    assert_envelope(&fields["input"], "reverse", "override input");
    assert_envelope(
        &json_cell(&path, "SELECT input_json FROM harvest_schedules"),
        "reverse",
        "effective input",
    );
    let stored = rt.schedule_override("bc_echo").unwrap().unwrap();
    assert_eq!(stored.fields.input, Some(secret("override")));

    // A second upsert merges the override over the code value again.
    rt.upsert_schedule(&interval_schedule("bc_echo", json!({})))
        .unwrap();
    let autumn_harvest_sqlite::ScheduleTrigger::Fired { exec_id, .. } =
        rt.trigger_schedule("bc_echo", true, None).unwrap()
    else {
        panic!("a forced trigger fires");
    };
    assert_eq!(
        completed(&mut rt, exec_id).await,
        echoed_bare(&secret("override"))
    );
}

/// A schedule stays clear while column encoding is off.
#[tokio::test]
async fn a_schedule_input_stays_clear_while_column_encoding_is_off() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, reverse_codecs());
    rt.upsert_schedule(&interval_schedule("bc_echo", secret("schedule")))
        .unwrap();
    assert_eq!(
        json_cell(&path, "SELECT input_json FROM harvest_schedules"),
        secret("schedule")
    );
    assert_eq!(rt.list_schedules().unwrap()[0].input, secret("schedule"));
}

/// An AES-256-GCM key `cc-k1` with column encoding on. Each encode takes a
/// new nonce, so a second encode of one value gives other bytes.
fn aead_column_codecs() -> PayloadCodecs {
    use autumn_harvest::aead_codec::{AeadCodec, DataKey};
    let codecs = PayloadCodecs::default();
    let key = DataKey::from_bytes(&[0x5a; 32]).unwrap();
    AeadCodec::new("cc-k1", &key)
        .unwrap()
        .register_with(&codecs)
        .unwrap();
    codecs.set_column_encoding(true);
    codecs
}

/// A codec whose encode always fails, as a key service that is down would.
struct DownEncoder;

impl PayloadCodec for DownEncoder {
    fn codec_id(&self) -> &'static str {
        "down-encoder"
    }

    fn encode(&self, _raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        Err(CodecError("the key service is down".to_owned()))
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(encoded.to_vec())
    }
}

/// The key of [`aead_column_codecs`] still decodes. The active key cannot
/// encode.
fn encoder_down() -> PayloadCodecs {
    let codecs = aead_column_codecs();
    codecs.register_key("down", Arc::new(DownEncoder)).unwrap();
    codecs.set_active_key("down").unwrap();
    codecs
}

/// The three stored cells that hold the schedule input.
fn schedule_input_cells(path: &std::path::Path) -> (String, String, String) {
    raw(path)
        .query_row(
            "SELECT input_json, code_json, effective_json FROM harvest_schedules",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
}

/// The data version of `conn`. It moves when another connection commits a
/// write to the file.
fn data_version(conn: &rusqlite::Connection) -> i64 {
    conn.query_row("PRAGMA data_version", [], |r| r.get(0))
        .unwrap()
}

/// Mirrors `a_schedule_input_is_ciphertext_and_a_second_registration_writes_nothing`.
/// A converged row keeps its envelopes, and the second registration
/// commits no write.
#[tokio::test]
async fn a_schedule_input_is_ciphertext_and_a_second_registration_writes_nothing() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, aead_column_codecs());
    let ws = interval_schedule("bc_echo", secret("schedule"));
    rt.upsert_schedule(&ws).unwrap();
    let first = schedule_input_cells(&path);
    assert_envelope(
        &serde_json::from_str(&first.0).unwrap(),
        "aes",
        "input_json",
    );

    let watcher = raw(&path);
    let version = data_version(&watcher);
    rt.upsert_schedule(&ws).unwrap();
    assert_eq!(
        schedule_input_cells(&path),
        first,
        "a converged row keeps its envelopes"
    );
    assert_eq!(
        data_version(&watcher),
        version,
        "a converged row is not written"
    );
}

/// Mirrors `a_converged_schedule_registers_again_while_the_encoder_is_down`.
#[tokio::test]
async fn a_converged_schedule_registers_again_while_the_encoder_is_down() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, aead_column_codecs());
    let ws = interval_schedule("bc_echo", secret("schedule"));
    rt.upsert_schedule(&ws).unwrap();
    let before = schedule_input_cells(&path);

    // An idempotent request needs no write, so it needs no encode.
    rt.set_payload_codecs(encoder_down()).unwrap();
    let watcher = raw(&path);
    let version = data_version(&watcher);
    rt.upsert_schedule(&ws)
        .expect("a converged schedule needs no encoder");
    assert_eq!(schedule_input_cells(&path), before);
    assert_eq!(data_version(&watcher), version, "nothing is written");

    // A change still needs the encoder, so it fails instead of storing clear.
    let changed = interval_schedule("bc_echo", secret("new-input"));
    assert!(
        rt.upsert_schedule(&changed).is_err(),
        "a changed input is never stored in clear"
    );
    assert_eq!(
        schedule_input_cells(&path),
        before,
        "the stored input is unchanged"
    );
}

/// Mirrors `a_schedule_input_stored_in_clear_becomes_ciphertext_at_the_next_registration`.
/// The default codec of the registry encrypts, with no keyed codec. A row
/// in clear still reads as drift, so the registration stores it encoded.
#[tokio::test]
async fn a_schedule_input_stored_in_clear_becomes_ciphertext_at_the_next_registration() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, reverse_codecs());
    let ws = interval_schedule("bc_echo", secret("schedule"));
    rt.upsert_schedule(&ws).unwrap();
    assert_eq!(
        json_cell(&path, "SELECT input_json FROM harvest_schedules"),
        secret("schedule"),
        "the old row is clear"
    );

    rt.set_payload_codecs(column_codecs()).unwrap();
    rt.upsert_schedule(&ws).unwrap();
    for column in [
        "input_json",
        "json_extract(code_json, '$.input')",
        "json_extract(effective_json, '$.input')",
    ] {
        let stored = json_cell(&path, &format!("SELECT {column} FROM harvest_schedules"));
        assert_envelope(&stored, "reverse", column);
        assert_eq!(rt.decode_column(&stored).unwrap(), secret("schedule"));
    }
}

// ── Rotation ─────────────────────────────────────────────────────────────────

/// With column encoding on, each new column is a codec column, as on
/// Postgres. The sweep moves each cell onto the active key, and the
/// plaintext stays.
#[tokio::test]
async fn the_sweep_re_encrypts_the_buffered_columns() {
    let (_dir, path) = temp_db();
    let codecs = two_key_column_codecs();
    let mut rt = runtime(&path, codecs.clone());
    rt.admit_start("bc_debounced", secret("debounce"), options())
        .unwrap();
    rt.admit_start("bc_batched", secret("one"), options())
        .unwrap();
    rt.admit_start("bc_throttled", secret("first"), StartOptions::new())
        .unwrap();
    rt.admit_start("bc_throttled", secret("held"), options())
        .unwrap();
    let waiter = rt.start_workflow("bc_waiter", json!({})).unwrap();
    rt.submit_batch_job(&signal_job()).unwrap();
    rt.upsert_schedule(&interval_schedule("bc_echo", secret("schedule")))
        .unwrap();
    rt.set_schedule_override(
        "bc_echo",
        &WorkflowSchedulePatch {
            input: Some(secret("override")),
            ..WorkflowSchedulePatch::default()
        },
        "ops",
        None,
    )
    .unwrap();
    let headed = rt
        .start_workflow_with_options("bc_echo", json!({}), options())
        .unwrap()
        .exec_id;

    let cells = |path: &std::path::Path| -> Vec<(Value, Value)> {
        let debounce = json_cell(path, "SELECT start_options FROM harvest_debounce");
        let batch = json_cell(path, "SELECT start_options FROM harvest_event_batches");
        let throttle = json_cell(path, "SELECT start_options FROM harvest_start_throttle");
        let fields = json_cell(path, "SELECT fields_json FROM harvest_schedule_overrides");
        vec![
            (
                json_cell(path, "SELECT last_input FROM harvest_debounce"),
                secret("debounce"),
            ),
            (debounce["memo"].clone(), memo()),
            (debounce["context_headers"].clone(), json!(headers())),
            (
                json_cell(path, "SELECT buffered_payloads FROM harvest_event_batches")[0].clone(),
                secret("one"),
            ),
            (batch["memo"].clone(), memo()),
            (batch["context_headers"].clone(), json!(headers())),
            (
                json_cell(path, "SELECT input FROM harvest_start_throttle"),
                secret("held"),
            ),
            (throttle["memo"].clone(), memo()),
            (throttle["context_headers"].clone(), json!(headers())),
            (
                json_cell(path, "SELECT signal_payload_json FROM harvest_batch_jobs"),
                secret("signal"),
            ),
            (
                json_cell(path, "SELECT input_json FROM harvest_schedules"),
                secret("override"),
            ),
            (fields["input"].clone(), secret("override")),
            (stored_headers(path, headed), json!(headers())),
        ]
    };
    for (cell, _) in cells(&path) {
        assert_eq!(cell[CODEC_ENVELOPE_KID_KEY], "k1", "{cell}");
    }
    codecs.set_active_key("k2").unwrap();

    while rt.sweep_codec_reencryption_once(100).unwrap() > 0 {}

    for (cell, plain) in cells(&path) {
        assert_eq!(cell[CODEC_ENVELOPE_KID_KEY], "k2", "{cell}");
        assert_eq!(codecs.decode_payload(&cell).unwrap(), plain);
    }
    let after = rt.codec_rotation_progress().unwrap();
    assert_eq!(after.rows_remaining(), 0, "{after:?}");
    rt.run_until_blocked(waiter).await.unwrap();
}

/// An erasure clears the encoded header cell of a run, as the Postgres row
/// scrub does. It needs no key.
#[tokio::test]
async fn an_erasure_clears_the_encoded_headers() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = rt
        .start_workflow_with_options("bc_echo", json!({}), options())
        .unwrap()
        .exec_id;
    completed(&mut rt, exec).await;
    rt.erase_workflow_payloads(exec, "DSR-1").unwrap();
    let stored: Option<String> = raw(&path)
        .query_row(
            "SELECT context_headers FROM harvest_executions WHERE exec_id = ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stored, None);
}

/// Mirrors `a_workflow_whose_headers_cannot_decode_fails_and_never_runs` and
/// `a_workflow_retry_is_skipped_when_the_headers_cannot_decode`. A run whose
/// headers name a codec that no registry holds fails. Its body never runs,
/// and no retry starts.
#[tokio::test]
async fn a_run_whose_headers_cannot_decode_fails_and_never_runs() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = rt
        .start_workflow_with_options("bc_guarded", json!({}), options())
        .unwrap()
        .exec_id;
    raw(&path)
        .execute(
            "UPDATE harvest_executions SET context_headers = ?1 WHERE exec_id = ?2",
            [foreign_envelope(), exec.to_string()],
        )
        .unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    rt.run_until_idle().await.unwrap();
    assert_eq!(
        GUARDED_RUNS.load(Ordering::SeqCst),
        0,
        "the body never runs"
    );
    let stored = cell(
        &path,
        &format!("SELECT state FROM harvest_executions WHERE exec_id = '{exec}'"),
    );
    assert_eq!(stored, "FAILED");
    let retries: i64 = raw(&path)
        .query_row("SELECT COUNT(*) FROM harvest_executions", [], |r| r.get(0))
        .unwrap();
    assert_eq!(retries, 1, "no retry starts without the headers");
}

/// Mirrors `a_workflow_whose_headers_cannot_decode_writes_no_dead_letter`.
/// The Postgres worker fails such a run through
/// `fail_task_and_execution`, which writes no dead letter. A redrive would
/// meet the same cell, so this backend writes none either.
#[tokio::test]
async fn a_run_whose_headers_cannot_decode_writes_no_dead_letter() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = rt
        .start_workflow_with_options("bc_guarded", json!({}), options())
        .unwrap()
        .exec_id;
    raw(&path)
        .execute(
            "UPDATE harvest_executions SET context_headers = ?1 WHERE exec_id = ?2",
            [foreign_envelope(), exec.to_string()],
        )
        .unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let dead_letters: i64 = raw(&path)
        .query_row(
            "SELECT COUNT(*) FROM harvest_dead_letters WHERE exec_id = ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(dead_letters, 0, "the failed run writes no dead letter");
}

/// Mirrors `a_workflow_retry_keeps_the_headers_one_layer_deep`.
#[tokio::test]
async fn a_workflow_retry_keeps_the_headers_one_layer_deep() {
    let (_dir, path) = temp_db();
    let codecs = column_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let exec = rt
        .start_workflow_with_options("bc_retried", json!({}), options())
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let retry: String = raw(&path)
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE exec_id <> ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    let retry: ExecutionId = retry.parse().unwrap();
    let cell = stored_headers(&path, retry);
    assert_envelope(&cell, "reverse", "retry headers");
    assert_eq!(
        codecs.decode_payload(&cell).unwrap(),
        json!(headers()),
        "one layer"
    );
    assert_eq!(
        completed(&mut rt, retry).await,
        json!(format!("{PLAIN}tier"))
    );
}

/// Mirrors `an_undecodable_batch_job_stays_pending_and_sends_no_signal`.
#[tokio::test]
async fn an_undecodable_batch_job_stays_pending_and_sends_no_signal() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = rt.start_workflow("bc_waiter", json!({})).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let id = rt.submit_batch_job(&signal_job()).unwrap();
    raw(&path)
        .execute(
            "UPDATE harvest_batch_jobs SET signal_payload_json = ?1",
            [foreign_envelope()],
        )
        .unwrap();

    rt.run_until_idle().await.unwrap();
    assert_eq!(rt.batch_job(id).unwrap().unwrap().status, "Pending");
    let signals: i64 = raw(&path)
        .query_row("SELECT COUNT(*) FROM harvest_signals", [], |r| r.get(0))
        .unwrap();
    assert_eq!(signals, 0, "no signal is sent");
}

/// Mirrors `a_cancel_batch_job_runs_without_the_key_for_its_unused_payload`.
/// A cancel job that an older writer stored with a payload runs. The
/// executor never reads that payload.
#[tokio::test]
async fn a_cancel_batch_job_runs_without_the_key_for_its_unused_payload() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = rt.start_workflow("bc_waiter", json!({})).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let id = rt
        .submit_batch_job(&BatchSubmission {
            action: BatchAction::Cancel,
            signal_name: None,
            signal_payload: None,
            ..signal_job()
        })
        .unwrap();
    raw(&path)
        .execute(
            "UPDATE harvest_batch_jobs SET signal_payload_json = ?1",
            [foreign_envelope()],
        )
        .unwrap();

    rt.run_until_idle().await.unwrap();
    assert_eq!(rt.batch_job(id).unwrap().unwrap().status, "Completed");
    let stored = cell(
        &path,
        &format!("SELECT state FROM harvest_executions WHERE exec_id = '{exec}'"),
    );
    assert_eq!(stored, "CANCELLED");
}

/// Mirrors `a_schedule_input_that_cannot_decode_never_starts_a_run`. A bad
/// row never fails the pass. The slot stays due, and a restored key fires
/// it.
#[tokio::test]
async fn a_schedule_input_that_cannot_decode_never_starts_a_run() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    rt.upsert_schedule(&interval_schedule("bc_echo", secret("schedule")))
        .unwrap();
    let stored = (
        cell(&path, "SELECT input_json FROM harvest_schedules"),
        cell(&path, "SELECT effective_json FROM harvest_schedules"),
    );
    let mut effective: Value = serde_json::from_str(&stored.1).unwrap();
    effective["input"] = serde_json::from_str(&foreign_envelope()).unwrap();
    raw(&path)
        .execute(
            "UPDATE harvest_schedules SET input_json = ?1, effective_json = ?2",
            [foreign_envelope(), effective.to_string()],
        )
        .unwrap();
    let runs = |path: &std::path::Path| -> i64 {
        raw(path)
            .query_row("SELECT COUNT(*) FROM harvest_executions", [], |r| r.get(0))
            .unwrap()
    };

    advance(&mut rt, 3_700_000);
    rt.run_until_idle()
        .await
        .expect("a bad row never fails the pass");
    assert_eq!(runs(&path), 0, "no run starts on ciphertext");
    let now = jiff::Timestamp::now().as_millisecond() + 3_700_000;
    let next: i64 = raw(&path)
        .query_row("SELECT next_run_at FROM harvest_schedules", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(next <= now, "the slot stays due: {next} > {now}");

    // Positive control: with the cells restored, the same slot fires.
    raw(&path)
        .execute(
            "UPDATE harvest_schedules SET input_json = ?1, effective_json = ?2",
            [stored.0, stored.1],
        )
        .unwrap();
    rt.run_until_idle().await.unwrap();
    assert_eq!(runs(&path), 1, "a restored key starts the run");
}
