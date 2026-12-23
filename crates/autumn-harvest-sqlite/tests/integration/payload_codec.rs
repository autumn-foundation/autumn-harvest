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
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ActivitySpec, ExecutionId, HistoryFilter, ReplayInput, RunState, SqliteReader, SqliteRuntime,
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

/// This backend does not encode the run columns yet. A runtime that gets
/// codecs with column encoding on warns about it, so the plaintext columns
/// come as no surprise. With column encoding off, it logs nothing.
#[test]
fn column_encoding_warns_that_the_run_columns_stay_plain() {
    let on = reverse_codecs();
    on.set_column_encoding(true);
    let warned = set_codecs_warnings(on);
    assert!(warned.contains("WARN"), "{warned}");
    assert!(warned.contains("encode_payload_columns"), "{warned}");

    let quiet = set_codecs_warnings(reverse_codecs());
    assert!(!quiet.contains("encode_payload_columns"), "{quiet}");
}
