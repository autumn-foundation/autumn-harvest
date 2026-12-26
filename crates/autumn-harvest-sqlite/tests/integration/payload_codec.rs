//! The payload codec envelope on the `SQLite` backend.
//!
//! Each test mirrors the Postgres append and load path. An append encodes
//! each payload field of an event through the registered codecs. A replay
//! load decodes them. The stored `harvest_events` rows then hold codec
//! envelopes and no plaintext. The codec is the byte reversal of the
//! Postgres `read_path_decode_integration.rs`. Each new history replays on
//! the core `WorkflowReplayer`.

use std::sync::Arc;

use autumn_harvest::event::ForkEffects;
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs, is_codec_envelope};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ActivitySpec, ExecutionId, ExecutionOutcome, HistoryFilter, ReplayInput, RunState,
    SqliteReader, SqliteRerunRequest, SqliteRuntime, StartOptions,
};
use serde_json::{Value, json};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Byte-reversal "encryption", as in the Postgres read-path tests.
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

fn reverse_codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs
}

/// Each payload in this file starts with this marker. A stored row that
/// holds it holds plaintext.
const PLAIN: &str = "plain-";

/// Seals the secret of the input in an activity, then waits for the signal
/// `go` and returns both. A query `seen` answers the sealed value.
#[workflow]
async fn vault_wf(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let seen = Arc::new(std::sync::Mutex::new(Value::Null));
    let read = Arc::clone(&seen);
    ctx.register_query("seen", move || read.lock().unwrap().clone());
    let sealed = ctx
        .execute_activity_raw("vault_seal", input.clone(), "default")
        .await
        .map_err(|e| e.to_string())?;
    *seen.lock().unwrap() = sealed.clone();
    let pin = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!({ "sealed": sealed, "pin": pin }))
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

/// A runtime with `vault_wf`, its activity and `codecs`.
fn runtime(path: &std::path::Path, codecs: PayloadCodecs) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.set_payload_codecs(codecs).unwrap();
    rt.register_workflow(&vault_wf_info());
    rt.register_activity_raw(
        "vault_seal",
        ActivitySpec::new(1, |input| {
            Ok(json!({ "sealed": format!("{PLAIN}sealed-{}", input["secret"].as_str().unwrap_or("")) }))
        }),
    );
    rt
}

fn input() -> Value {
    json!({ "secret": format!("{PLAIN}hunter2") })
}

fn pin() -> Value {
    json!({ "pin": format!("{PLAIN}4242") })
}

fn expected_output() -> Value {
    json!({
        "sealed": { "sealed": format!("{PLAIN}sealed-{PLAIN}hunter2") },
        "pin": pin(),
    })
}

/// Starts `vault_wf` and drives it to its signal wait.
async fn parked_run(rt: &mut SqliteRuntime) -> ExecutionId {
    let exec = rt.start_workflow("vault_wf", input()).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    exec
}

/// Starts `vault_wf` and drives it to `COMPLETED`.
async fn completed_run(rt: &mut SqliteRuntime) -> ExecutionId {
    let exec = parked_run(rt).await;
    rt.send_signal(exec, "go", pin()).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    match state {
        RunState::Completed(output) => assert_eq!(output, expected_output()),
        other => panic!("expected a completed run, got {other:?}"),
    }
    exec
}

/// The stored `event_json` rows of `exec`, in `seq` order.
fn event_rows(path: &std::path::Path, exec: ExecutionId) -> Vec<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut stmt = raw
        .prepare("SELECT event_json FROM harvest_events WHERE exec_id = ?1 ORDER BY seq")
        .unwrap();
    stmt.query_map([exec.to_string()], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// Each stored row of `exec` holds no plaintext, and the payload rows hold
/// a codec envelope.
fn assert_sealed(path: &std::path::Path, exec: ExecutionId) {
    let rows = event_rows(path, exec);
    for row in &rows {
        assert!(!row.contains(PLAIN), "a stored row holds plaintext: {row}");
    }
    let envelopes = rows
        .iter()
        .filter(|row| row.contains("\"_harvest_codec_envelope\""))
        .count();
    // `WorkflowStarted`, `ActivityScheduled`, `ActivityCompleted`,
    // `SignalReceived` and `WorkflowCompleted` each carry a payload.
    assert!(envelopes >= 5, "{envelopes} envelopes in {rows:#?}");
}

async fn assert_replays(history: Vec<WorkflowEvent>) {
    let report = WorkflowReplayer::new()
        .register_fn("vault_wf", vault_wf_info().handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{:?}",
        report.status
    );
}

/// The `WorkflowStarted` input of `history`.
fn started_input(history: &[WorkflowEvent]) -> Value {
    match history.first() {
        Some(WorkflowEvent::WorkflowStarted { input, .. }) => input.clone(),
        other => panic!("expected WorkflowStarted first, got {other:?}"),
    }
}

// ── Append and load ──────────────────────────────────────────────────────────

/// An append encodes each payload field, as `append_events_with_codecs`
/// does on Postgres. The run still completes with the plaintext output.
#[tokio::test]
async fn an_append_stores_codec_envelopes_and_no_plaintext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, reverse_codecs());
    let exec = completed_run(&mut rt).await;
    assert_sealed(&path, exec);
}

/// A replay load decodes each payload field, as `load_history_with_codecs`
/// does on Postgres. The decoded history replays.
#[tokio::test]
async fn a_load_decodes_the_history_and_it_replays() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, reverse_codecs());
    let exec = completed_run(&mut rt).await;
    let history = rt.load_history(exec).unwrap();
    assert_eq!(started_input(&history), input());
    assert!(history.iter().any(|event| matches!(
        event,
        WorkflowEvent::WorkflowCompleted { output } if *output == expected_output()
    )));
    assert_replays(history).await;
}

/// A query replays the decoded history, so its handler sees plaintext.
#[tokio::test]
async fn a_query_replays_the_decoded_history() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, reverse_codecs());
    let exec = parked_run(&mut rt).await;
    let seen = rt.query(exec, "seen", Value::Null).await.unwrap();
    assert_eq!(
        seen,
        json!({ "sealed": format!("{PLAIN}sealed-{PLAIN}hunter2") })
    );
}

/// A run parked before a restart resumes with the same codecs. The replay
/// of the reopened runtime decodes the stored activity result.
#[tokio::test]
async fn a_reopened_runtime_decodes_and_resumes_a_run() {
    let (_dir, path) = temp_db();
    let exec = {
        let mut rt = runtime(&path, reverse_codecs());
        parked_run(&mut rt).await
    };
    let mut rt = runtime(&path, reverse_codecs());
    rt.send_signal(exec, "go", pin()).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    match state {
        RunState::Completed(output) => assert_eq!(output, expected_output()),
        other => panic!("expected a completed run, got {other:?}"),
    }
    assert_sealed(&path, exec);
    assert_replays(rt.load_history(exec).unwrap()).await;
}

/// A runtime without the codec cannot read the envelopes. Its load fails,
/// as a Postgres load of an unknown codec does. It never replays ciphertext.
#[tokio::test]
async fn a_runtime_without_the_codec_refuses_the_history() {
    let (_dir, path) = temp_db();
    let exec = {
        let mut rt = runtime(&path, reverse_codecs());
        completed_run(&mut rt).await
    };
    let rt = runtime(&path, PayloadCodecs::default());
    let error = rt.load_history(exec).unwrap_err();
    assert!(error.to_string().contains("reverse"), "{error}");
}

// ── Embedder load ────────────────────────────────────────────────────────────

/// A read-only connection that an embedder opens on its own.
fn bare_connection(path: &std::path::Path) -> rusqlite::Connection {
    rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

/// A replay load on a connection that an embedder opens needs no codec
/// function. It decodes under the default codecs, as the Postgres
/// `load_history` does.
#[tokio::test]
async fn a_bare_connection_loads_the_replay_input() {
    let (_dir, path) = temp_db();
    let exec = {
        let mut rt = runtime(&path, PayloadCodecs::default());
        completed_run(&mut rt).await
    };
    let rows = ReplayInput::load(&bare_connection(&path), exec).unwrap();
    assert_eq!(rows.workflow_name(), "vault_wf");
    assert_eq!(started_input(rows.history()), input());
    assert_replays(rows.into_history()).await;
}

/// A load under explicit codecs decodes each envelope, as the Postgres
/// `load_history_with_codecs` does. The default codecs refuse the same
/// envelopes, so a load never returns ciphertext.
#[tokio::test]
async fn a_bare_connection_loads_under_explicit_codecs() {
    let (_dir, path) = temp_db();
    let exec = {
        let mut rt = runtime(&path, reverse_codecs());
        completed_run(&mut rt).await
    };
    let conn = bare_connection(&path);
    let rows = ReplayInput::load_with_codecs(&conn, exec, &reverse_codecs()).unwrap();
    assert_eq!(started_input(rows.history()), input());
    assert_replays(rows.into_history()).await;
    let error = ReplayInput::load(&conn, exec)
        .err()
        .expect("the default codecs refuse");
    assert!(error.to_string().contains("reverse"), "{error}");
}

// ── Reader ───────────────────────────────────────────────────────────────────

/// A reader serves the stored page as it is, as the Postgres history page
/// does. Its full load decodes with the codecs that the reader holds.
#[tokio::test]
async fn a_reader_serves_stored_pages_and_decodes_its_load() {
    let (_dir, path) = temp_db();
    let exec = {
        let mut rt = runtime(&path, reverse_codecs());
        completed_run(&mut rt).await
    };
    let reader = SqliteReader::open(&path).unwrap();
    let page = reader.history_page(exec, &HistoryFilter::new()).unwrap();
    let stored = serde_json::to_string(&page.events[0].event).unwrap();
    assert!(stored.contains("\"_harvest_codec_envelope\""), "{stored}");
    assert!(!stored.contains(PLAIN), "{stored}");
    assert!(reader.load_history(exec).is_err());

    reader.set_payload_codecs(reverse_codecs()).unwrap();
    let history = reader.load_history(exec).unwrap();
    assert_eq!(started_input(&history), input());
    let replay = reader.replay_input(exec).unwrap();
    assert_replays(replay.history().to_vec()).await;
    // The stored form keeps each envelope, for a read that decodes under
    // its own gate.
    let stored = reader.stored_replay_input(exec).unwrap();
    let first = serde_json::to_string(&stored.history()[0]).unwrap();
    assert!(first.contains("\"_harvest_codec_envelope\""), "{first}");
    assert!(!first.contains(PLAIN), "{first}");
    assert_eq!(stored.history().len(), replay.history().len());
}

// ── Fork ─────────────────────────────────────────────────────────────────────

/// A live fork with a new input encodes that input in the new
/// `WorkflowStarted`, as the Postgres fork does. The copied events keep
/// their envelopes.
#[tokio::test]
async fn a_fork_with_a_new_input_encodes_it() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, reverse_codecs());
    let source = completed_run(&mut rt).await;
    let request = WorkflowForkRequest {
        reason: "what-if".to_string(),
        operator_id: "tester".to_string(),
        effects: ForkEffects::Live,
        input: Some(json!({ "secret": format!("{PLAIN}swordfish") })),
        ..WorkflowForkRequest::default()
    };
    let fork = rt.fork(source, request).unwrap().new_exec_id;
    let state = rt.run_until_blocked(fork).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    rt.send_signal(fork, "go", pin()).unwrap();
    let state = rt.run_until_blocked(fork).await.unwrap();
    match state {
        RunState::Completed(output) => assert_eq!(
            output["sealed"],
            json!({ "sealed": format!("{PLAIN}sealed-{PLAIN}swordfish") })
        ),
        other => panic!("expected a completed fork, got {other:?}"),
    }
    for row in event_rows(&path, fork) {
        assert!(!row.contains(PLAIN), "a forked row holds plaintext: {row}");
    }
    let history = rt.load_history(fork).unwrap();
    assert_eq!(
        started_input(&history),
        json!({ "secret": format!("{PLAIN}swordfish") })
    );
    assert_replays(history).await;
}

/// Collects the log lines of the current thread while its guard lives.
#[derive(Clone, Default)]
struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Logs {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

/// The `WARN` lines that `set_payload_codecs` logs for `codecs`.
fn set_codecs_warnings(codecs: PayloadCodecs) -> String {
    let (_dir, path) = temp_db();
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.set_payload_codecs(codecs).unwrap();
    });
    String::from_utf8(logs.0.lock().unwrap().clone()).unwrap()
}

/// Column encoding is ported, so `set_payload_codecs` logs no warning
/// about plaintext run columns. The run columns of a new run then hold
/// envelopes.
#[tokio::test]
async fn column_encoding_logs_no_warning_and_encodes_the_run_columns() {
    let warned = set_codecs_warnings(column_codecs());
    assert!(!warned.contains("encode_payload_columns"), "{warned}");
    let quiet = set_codecs_warnings(reverse_codecs());
    assert!(!quiet.contains("encode_payload_columns"), "{quiet}");

    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = parked_run_with_memo(&mut rt).await;
    let cells = run_cells(&path, exec);
    assert_envelope_cell(&cells.input, "input");
}

// ── Codec columns ────────────────────────────────────────────────────────────

/// The reverse codecs with column encoding on, as
/// `HarvestBuilder::encode_payload_columns` sets them on Postgres.
fn column_codecs() -> PayloadCodecs {
    let codecs = reverse_codecs();
    codecs.set_column_encoding(true);
    codecs
}

fn memo() -> Value {
    json!({ "note": format!("{PLAIN}memo") })
}

/// Starts `vault_wf` with [`memo`] and drives it to its signal wait.
async fn parked_run_with_memo(rt: &mut SqliteRuntime) -> ExecutionId {
    let exec = rt
        .start_workflow_with_options("vault_wf", input(), StartOptions::new().memo(memo()))
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    exec
}

/// Sends [`pin`] to a parked run and drives it to `COMPLETED`.
async fn finish(rt: &mut SqliteRuntime, exec: ExecutionId) {
    rt.send_signal(exec, "go", pin()).unwrap();
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::Completed(output) => assert_eq!(output, expected_output()),
        other => panic!("expected a completed run, got {other:?}"),
    }
}

/// The stored run column cells of one run.
struct RunCells {
    input: String,
    output: Option<String>,
    memo: Option<String>,
}

/// Read the stored run column cells of `exec` on a raw connection.
fn run_cells(path: &std::path::Path, exec: ExecutionId) -> RunCells {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT input_json, output_json, memo FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |r| {
            Ok(RunCells {
                input: r.get(0)?,
                output: r.get(1)?,
                memo: r.get(2)?,
            })
        },
    )
    .unwrap()
}

/// The stored signal payload cells of `exec`, delivered or not.
fn signal_cells(path: &std::path::Path, exec: ExecutionId) -> Vec<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut stmt = raw
        .prepare("SELECT payload_json FROM harvest_signals WHERE exec_id = ?1 ORDER BY signal_seq")
        .unwrap();
    stmt.query_map([exec.to_string()], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// Assert that `cell` holds one reverse codec envelope and no plaintext.
fn assert_envelope_cell(cell: &str, what: &str) {
    assert!(!cell.contains(PLAIN), "{what} holds plaintext: {cell}");
    let value: Value = serde_json::from_str(cell).unwrap();
    assert!(
        is_codec_envelope(&value),
        "{what} is not an envelope: {cell}"
    );
    assert_eq!(codec_id(&value), json!("reverse"), "{what}: {cell}");
}

/// The codec id of an envelope, in the nested or the flat shape.
fn codec_id(envelope: &Value) -> Value {
    let nested = &envelope["_harvest_codec_envelope"]["codec_id"];
    if nested.is_null() {
        envelope["codec_id"].clone()
    } else {
        nested.clone()
    }
}

/// Assert that `cell` holds `expected` as plain JSON.
fn assert_plain_cell(cell: &str, expected: &Value, what: &str) {
    let value: Value = serde_json::from_str(cell).unwrap();
    assert_eq!(&value, expected, "{what}: {cell}");
}

/// With column encoding on, the input, the output, the memo and each
/// signal payload hold envelopes. The run reads plaintext, so it completes
/// with the plaintext output, and the outcome read decodes it. The history
/// replays. It mirrors the Postgres
/// `covered_columns_hold_ciphertext_and_the_engine_reads_plaintext`.
#[tokio::test]
async fn covered_columns_hold_ciphertext_and_the_engine_reads_plaintext() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let exec = parked_run_with_memo(&mut rt).await;
    rt.send_signal(exec, "go", pin()).unwrap();
    let staged = signal_cells(&path, exec);
    assert_eq!(staged.len(), 1, "{staged:?}");
    assert_envelope_cell(&staged[0], "staged signal payload");
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::Completed(output) => assert_eq!(output, expected_output()),
        other => panic!("expected a completed run, got {other:?}"),
    }

    let cells = run_cells(&path, exec);
    assert_envelope_cell(&cells.input, "input");
    assert_envelope_cell(cells.output.as_deref().unwrap(), "output");
    assert_envelope_cell(cells.memo.as_deref().unwrap(), "memo");
    assert!(
        matches!(rt.outcome(exec).unwrap(), ExecutionOutcome::Completed(ref output) if *output == expected_output())
    );
    assert_replays(rt.load_history(exec).unwrap()).await;

    // A reader without the column switch still decodes the columns.
    drop(rt);
    let rt = runtime(&path, reverse_codecs());
    assert!(
        matches!(rt.outcome(exec).unwrap(), ExecutionOutcome::Completed(ref output) if *output == expected_output())
    );
}

/// With column encoding off, the run columns and the signal payloads hold
/// plain values. It mirrors the Postgres
/// `columns_stay_in_clear_while_column_encoding_is_off`.
#[tokio::test]
async fn columns_stay_in_clear_while_column_encoding_is_off() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, reverse_codecs());
    let exec = parked_run_with_memo(&mut rt).await;
    finish(&mut rt, exec).await;

    let cells = run_cells(&path, exec);
    assert_plain_cell(&cells.input, &input(), "input");
    assert_plain_cell(
        cells.output.as_deref().unwrap(),
        &expected_output(),
        "output",
    );
    assert_plain_cell(cells.memo.as_deref().unwrap(), &memo(), "memo");
    let signals = signal_cells(&path, exec);
    assert_eq!(signals.len(), 1, "{signals:?}");
    assert_plain_cell(&signals[0], &pin(), "signal payload");
    assert_replays(rt.load_history(exec).unwrap()).await;
}

/// A run written before column encoding holds plain cells. A runtime with
/// the switch on still reads them, and it encodes only its new writes.
#[tokio::test]
async fn an_old_plain_row_reads_with_column_encoding_on() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, reverse_codecs());
    let exec = parked_run_with_memo(&mut rt).await;
    rt.send_signal(exec, "go", pin()).unwrap();
    drop(rt);

    let mut rt = runtime(&path, column_codecs());
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::Completed(output) => assert_eq!(output, expected_output()),
        other => panic!("expected a completed run, got {other:?}"),
    }
    let cells = run_cells(&path, exec);
    assert_plain_cell(&cells.input, &input(), "old input");
    assert_plain_cell(cells.memo.as_deref().unwrap(), &memo(), "old memo");
    assert_envelope_cell(cells.output.as_deref().unwrap(), "new output");
    assert_replays(rt.load_history(exec).unwrap()).await;
}

/// A rerun reads the decoded input and memo of its source, and it writes
/// both encoded on the new run. The new run sees plaintext.
#[tokio::test]
async fn a_rerun_reads_the_decoded_input_and_memo() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path, column_codecs());
    let source = parked_run_with_memo(&mut rt).await;
    finish(&mut rt, source).await;

    let rerun = rt
        .rerun(source, SqliteRerunRequest::default())
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(rerun).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    finish(&mut rt, rerun).await;
    let cells = run_cells(&path, rerun);
    assert_envelope_cell(&cells.input, "rerun input");
    assert_envelope_cell(cells.memo.as_deref().unwrap(), "rerun memo");
    let summary = rt.describe(rerun).unwrap().summary;
    let stored_memo = summary.memo.value().cloned().unwrap();
    let mut decoded = stored_memo;
    let outcome = column_codecs().decode_column_lossy(&mut decoded);
    assert!(outcome.touched(), "{decoded}");
    assert_eq!(decoded, memo());
    let history = rt.load_history(rerun).unwrap();
    assert_eq!(started_input(&history), input());
    assert_replays(history).await;
}

/// A value of the app that has the shape of a codec envelope.
fn lookalike() -> Value {
    json!({
        "_harvest_codec_envelope": 1,
        "codec_id": "plain-vendor",
        "data": "cGxhaW4=",
    })
}

/// Returns its input. A workflow body is async by contract.
#[allow(clippy::unused_async)]
#[workflow]
async fn mirror_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// With column encoding off, a value with the shape of an envelope goes in
/// an identity envelope, as on Postgres. So no read takes it for an
/// envelope, and the run sees and returns the value as sent.
#[tokio::test]
async fn an_envelope_shaped_value_is_escaped_in_its_column() {
    let (_dir, path) = temp_db();
    let mut rt = SqliteRuntime::open(&path).unwrap();
    rt.register_workflow(&mirror_wf_info());
    let exec = rt.start_workflow("mirror_wf", lookalike()).unwrap();
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::Completed(output) => assert_eq!(output, lookalike()),
        other => panic!("expected a completed run, got {other:?}"),
    }
    let cells = run_cells(&path, exec);
    for (cell, what) in [(cells.input, "input"), (cells.output.unwrap(), "output")] {
        let value: Value = serde_json::from_str(&cell).unwrap();
        assert_eq!(codec_id(&value), json!("identity"), "{what}: {cell}");
    }
    assert!(
        matches!(rt.outcome(exec).unwrap(), ExecutionOutcome::Completed(ref output) if *output == lookalike())
    );
    let report = WorkflowReplayer::new()
        .register_fn("mirror_wf", mirror_wf_info().handler)
        .replay_from_events(rt.load_history(exec).unwrap())
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{:?}",
        report.status
    );
}
