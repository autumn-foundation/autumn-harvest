//! Column encoding of the run rows that a promise, a retry, a child, a
//! continue-as-new, a reset and a fork write on the `SQLite` backend.
//!
//! Each test mirrors a test of the Postgres `codec_column_coverage_tests.rs`.
//! A new row encodes a clear legacy cell, and wraps an encoded cell once.

// The `#[workflow]` macro needs an `async fn`.
#![allow(clippy::unused_async)]
// The workflow macros read their input parameters, so an unused parameter
// reads as a used underscore binding after the expansion.
#![allow(clippy::used_underscore_binding)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use autumn_harvest::durable_promise::{PROMISE_SIGNAL_PREFIX, PromiseSettlement};
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs, is_codec_envelope};
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::{ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest_sqlite::{ExecutionId, RunState, SqliteRuntime, StartOptions};
use serde_json::{Value, json};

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

/// The reverse codec with column encoding set to `columns`.
fn codecs(columns: bool) -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs.set_column_encoding(columns);
    codecs
}

/// Each secret of this file starts with this marker. A stored cell that
/// holds it holds plaintext.
const PLAIN: &str = "plain-";

fn input() -> Value {
    json!({ "ssn": format!("{PLAIN}input") })
}

fn memo() -> Value {
    json!({ "account": format!("{PLAIN}memo") })
}

/// A retry policy of two attempts with no wait and no jitter.
const fn retry_once() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 2,
        initial_interval: Duration::ZERO,
        backoff_coefficient: 1.0,
        max_interval: Duration::ZERO,
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
}

/// The bodies of `rc_retry_once` that ran.
static RETRY_RUNS: AtomicUsize = AtomicUsize::new(0);

/// Fails its first attempt. The retry returns its input.
#[workflow(retry = retry_once())]
async fn rc_retry_once(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if RETRY_RUNS.fetch_add(1, Ordering::SeqCst) == 0 {
        return Err("first attempt fails".to_owned());
    }
    Ok(input)
}

/// Returns its input.
#[workflow]
async fn rc_child(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Starts `rc_child` on its own input and returns the child output.
#[workflow]
async fn rc_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let child = ctx
        .spawn_child_workflow_raw("rc_child", input)
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "child": child }))
}

/// Continues as new once. The successor returns its input.
#[workflow]
async fn rc_continue_once(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input.get("second").is_some() {
        return Ok(input);
    }
    ctx.continue_as_new(json!({ "second": true }))
        .await
        .map_err(|e| e.to_string())?;
    Ok(Value::Null)
}

/// Sends `go` to `target`.
#[workflow]
async fn rc_sender(ctx: &WorkflowContext, target: ExecutionId) -> Result<(), String> {
    ctx.signal_external_workflow(target, "go", json!({ "pin": format!("{PLAIN}pin") }))
        .await
        .map_err(|e| e.to_string())
}

/// Waits for `go` and returns its payload.
#[workflow]
async fn rc_waiter(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

fn runtime(path: &std::path::Path, codecs: PayloadCodecs) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.set_payload_codecs(codecs).unwrap();
    for info in [
        rc_retry_once_info(),
        rc_child_info(),
        rc_parent_info(),
        rc_continue_once_info(),
        rc_waiter_info(),
        rc_sender_info(),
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

/// The stored cell of `column` of the run `exec`, parsed.
fn run_cell(path: &std::path::Path, exec: &str, column: &str) -> Value {
    let text: String = raw(path)
        .query_row(
            &format!("SELECT {column} FROM harvest_executions WHERE exec_id = ?1"),
            [exec],
            |r| r.get(0),
        )
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

/// The id of the one run whose `column` names `exec`.
fn linked_run(path: &std::path::Path, column: &str, exec: ExecutionId) -> String {
    raw(path)
        .query_row(
            &format!("SELECT exec_id FROM harvest_executions WHERE {column} = ?1"),
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap()
}

/// Assert that `cell` is one reverse envelope with no plaintext, and that
/// it decodes once to `plain`.
fn assert_one_layer(cell: &Value, plain: &Value, what: &str) {
    let text = cell.to_string();
    assert!(!text.contains(PLAIN), "{what} holds plaintext: {text}");
    assert!(is_codec_envelope(cell), "{what} is not an envelope: {text}");
    assert_eq!(
        &codecs(true).decode_column(cell).unwrap(),
        plain,
        "{what} decodes once to plaintext, not to another envelope"
    );
}

async fn completed(rt: &mut SqliteRuntime, exec: ExecutionId) -> Value {
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::Completed(output) => output,
        other => panic!("expected a completed run, got {other:?}"),
    }
}

/// Mirrors `a_promise_settlement_with_codecs_is_ciphertext`. The dedupe key
/// stays in clear, so a second settlement is still refused.
#[tokio::test]
async fn a_promise_settlement_with_codecs_is_ciphertext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, codecs(true));
    let exec = rt.start_workflow("rc_waiter", json!({})).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let approve = format!("{PROMISE_SIGNAL_PREFIX}approve");
    let deny = format!("{PROMISE_SIGNAL_PREFIX}deny");
    let value = json!({ "pin": format!("{PLAIN}pin") });

    let settle = |rt: &mut SqliteRuntime, name: &str, settlement: PromiseSettlement| {
        rt.send_signal_idempotent(exec, name, settlement.to_value(), None)
            .unwrap()
    };
    assert!(settle(
        &mut rt,
        &approve,
        PromiseSettlement::resolved(value.clone())
    ));
    assert!(settle(
        &mut rt,
        &deny,
        PromiseSettlement::rejected(format!("{PLAIN}pin"))
    ));
    assert!(
        !settle(&mut rt, &approve, PromiseSettlement::resolved(value)),
        "the first settlement wins"
    );

    let conn = raw(&path);
    let payloads: Vec<String> = conn
        .prepare("SELECT payload_json FROM harvest_signals WHERE exec_id = ?1")
        .unwrap()
        .query_map([exec.to_string()], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(payloads.len(), 2, "one row per promise");
    for payload in &payloads {
        assert!(
            !payload.contains(PLAIN),
            "a settlement holds plaintext: {payload}"
        );
        assert!(is_codec_envelope(&serde_json::from_str(payload).unwrap()));
    }
}

/// Mirrors `a_workflow_retry_runs_on_the_plaintext_input`.
#[tokio::test]
async fn a_workflow_retry_runs_on_the_plaintext_input() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, codecs(true));
    let exec = rt
        .start_workflow_with_options("rc_retry_once", input(), StartOptions::new().memo(memo()))
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let retry = linked_run(&path, "retry_of_exec_id", exec);
    assert_eq!(
        completed(&mut rt, retry.parse().unwrap()).await,
        input(),
        "the retry runs on the plaintext input"
    );
    assert_one_layer(
        &run_cell(&path, &retry, "input_json"),
        &input(),
        "the retry input",
    );
    assert_one_layer(&run_cell(&path, &retry, "memo"), &memo(), "the retry memo");
}

/// Mirrors `a_child_workflow_runs_on_plaintext_and_its_rows_hold_ciphertext`.
#[tokio::test]
async fn a_child_workflow_runs_on_plaintext_and_its_rows_hold_ciphertext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, codecs(true));
    let exec = rt.start_workflow("rc_parent", input()).unwrap();
    rt.run_until_idle().await.unwrap();
    assert_eq!(
        completed(&mut rt, exec).await,
        json!({ "child": input() }),
        "the child saw plaintext and the parent got the plaintext child result"
    );
    let child = linked_run(&path, "parent_exec_id", exec);
    assert_one_layer(
        &run_cell(&path, &child, "input_json"),
        &input(),
        "the child input",
    );
    assert_one_layer(
        &run_cell(&path, &child, "output_json"),
        &input(),
        "the child output",
    );
}

/// Drive `exec` of `rc_continue_once` to its successor, and return it.
async fn successor(rt: &mut SqliteRuntime, exec: ExecutionId) -> String {
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::ContinuedAsNew(successor) => successor.to_string(),
        other => panic!("expected ContinuedAsNew, got {other:?}"),
    }
}

/// Mirrors `a_successor_of_a_legacy_row_encodes_its_memo`.
#[tokio::test]
async fn a_successor_of_a_legacy_row_encodes_its_memo() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, codecs(false));
    let exec = rt
        .start_workflow_with_options(
            "rc_continue_once",
            json!({}),
            StartOptions::new().memo(memo()),
        )
        .unwrap()
        .exec_id;
    assert_eq!(
        run_cell(&path, &exec.to_string(), "memo"),
        memo(),
        "a legacy row"
    );

    rt.set_payload_codecs(codecs(true)).unwrap();
    let next = successor(&mut rt, exec).await;
    assert_one_layer(
        &run_cell(&path, &next, "memo"),
        &memo(),
        "the successor memo",
    );
}

/// Mirrors `a_successor_of_an_encoded_row_wraps_its_memo_once`.
#[tokio::test]
async fn a_successor_of_an_encoded_row_wraps_its_memo_once() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, codecs(true));
    let exec = rt
        .start_workflow_with_options(
            "rc_continue_once",
            json!({}),
            StartOptions::new().memo(memo()),
        )
        .unwrap()
        .exec_id;
    let next = successor(&mut rt, exec).await;
    assert_one_layer(
        &run_cell(&path, &next, "memo"),
        &memo(),
        "the successor memo",
    );
}

/// A parked `rc_waiter` run with [`input`] and [`memo`], started under
/// `columns`.
async fn parked(rt: &mut SqliteRuntime) -> ExecutionId {
    let exec = rt
        .start_workflow_with_options("rc_waiter", input(), StartOptions::new().memo(memo()))
        .unwrap()
        .exec_id;
    rt.run_until_blocked(exec).await.unwrap();
    exec
}

/// Reset `exec` at its first event, and return the fork.
fn reset_fork(rt: &mut SqliteRuntime, exec: ExecutionId) -> String {
    rt.reset(
        exec,
        WorkflowResetRequest {
            reset_to_event_id: Some(0),
            reset_point: None,
            reason: "codec copy test".to_owned(),
            operator_id: "op-1".to_owned(),
            signal_reapply: ResetSignalReapplyPolicy::default(),
            allow_terminal_source: false,
        },
    )
    .unwrap()
    .new_exec_id
    .to_string()
}

// The Postgres `a_reset_without_a_registry_copies_the_stored_bytes` has no
// twin here. A Postgres reset can run with no handler registry, and then it
// copies the stored bytes of the source. A `SQLite` runtime always holds its
// registry and its codecs, so a reset here always decodes and encodes once.
// The twins below pin that path.

/// Mirrors `a_reset_fork_of_a_legacy_row_encodes_input_and_memo`.
#[tokio::test]
async fn a_reset_fork_of_a_legacy_row_encodes_input_and_memo() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, codecs(false));
    let exec = parked(&mut rt).await;
    assert_eq!(
        run_cell(&path, &exec.to_string(), "input_json"),
        input(),
        "a legacy row"
    );

    rt.set_payload_codecs(codecs(true)).unwrap();
    let fork = reset_fork(&mut rt, exec);
    assert_one_layer(
        &run_cell(&path, &fork, "input_json"),
        &input(),
        "the fork input",
    );
    assert_one_layer(&run_cell(&path, &fork, "memo"), &memo(), "the fork memo");
}

/// Mirrors `a_fork_of_a_legacy_row_encodes_input_and_memo`. A
/// non-destructive fork is a new write too.
#[tokio::test]
async fn a_fork_of_a_legacy_row_encodes_input_and_memo() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, codecs(false));
    let exec = parked(&mut rt).await;
    assert_eq!(
        run_cell(&path, &exec.to_string(), "input_json"),
        input(),
        "a legacy row"
    );

    rt.set_payload_codecs(codecs(true)).unwrap();
    let fork = rt
        .fork(exec, WorkflowForkRequest::default())
        .unwrap()
        .new_exec_id
        .to_string();
    assert_one_layer(
        &run_cell(&path, &fork, "input_json"),
        &input(),
        "the fork input",
    );
    assert_one_layer(&run_cell(&path, &fork, "memo"), &memo(), "the fork memo");
}

/// Mirrors `a_reset_fork_of_an_encoded_row_wraps_once`.
#[tokio::test]
async fn a_reset_fork_of_an_encoded_row_wraps_once() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, codecs(true));
    let exec = parked(&mut rt).await;
    let fork = reset_fork(&mut rt, exec);
    assert_one_layer(
        &run_cell(&path, &fork, "input_json"),
        &input(),
        "the fork input",
    );
    assert_one_layer(&run_cell(&path, &fork, "memo"), &memo(), "the fork memo");
}

/// While this is set, each encode of [`Flaky`] fails.
static SIGNAL_FAILING: AtomicBool = AtomicBool::new(false);
/// The encodes of [`Flaky`] that failed.
static SIGNAL_FAILURES: AtomicUsize = AtomicUsize::new(0);

/// The reverse codec. While [`SIGNAL_FAILING`] is set, each encode fails.
struct Flaky;

impl PayloadCodec for Flaky {
    fn codec_id(&self) -> &'static str {
        "flaky"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        if SIGNAL_FAILING.load(Ordering::SeqCst) {
            SIGNAL_FAILURES.fetch_add(1, Ordering::SeqCst);
            return Err(CodecError("the key service is down".to_owned()));
        }
        ReverseCodec.encode(raw)
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        ReverseCodec.decode(encoded)
    }
}

/// Mirrors `inline_delivery_leaves_a_signal_pending_when_the_codec_fails`.
/// A codec failure does not fail the signal for good. Once the codec
/// works, the target gets the signal, and the sender records no failure.
#[tokio::test]
async fn inline_delivery_leaves_a_signal_pending_when_the_codec_fails() {
    let (_dir, path) = temp_db();
    let flaky = PayloadCodecs::default();
    flaky.register_key("flaky", Arc::new(Flaky)).unwrap();
    flaky.set_active_key("flaky").unwrap();
    flaky.set_column_encoding(true);
    let mut rt = runtime(&path, flaky);
    let waiter = rt.start_workflow("rc_waiter", json!({})).unwrap();
    rt.run_until_blocked(waiter).await.unwrap();
    let sender = rt.start_workflow("rc_sender", json!(waiter)).unwrap();

    SIGNAL_FAILING.store(true, Ordering::SeqCst);
    let _ = rt.run_until_blocked(sender).await;
    assert!(
        SIGNAL_FAILURES.load(Ordering::SeqCst) > 0,
        "the codec fails while the sender runs"
    );
    let staged: i64 = raw(&path)
        .query_row(
            "SELECT COUNT(*) FROM harvest_signals WHERE exec_id = ?1",
            [waiter.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(staged, 0, "no signal row is stored in clear");

    SIGNAL_FAILING.store(false, Ordering::SeqCst);
    rt.run_until_idle().await.unwrap();
    assert_eq!(
        completed(&mut rt, waiter).await,
        json!({ "pin": format!("{PLAIN}pin") }),
        "the target receives the signal"
    );
    let history = format!("{:?}", rt.load_history(sender).unwrap());
    assert!(
        !history.contains("ExternalSignalFailed"),
        "a codec failure must not fail the signal for good: {history}"
    );
}
