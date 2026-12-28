//! A remote attempt records what an inline attempt records.
//!
//! The serving process records the attempt, the panic and the breaker
//! metrics of a remote attempt on its own recorder. The Postgres worker that
//! runs a body records them the same way. The driver records the retry, because its
//! finalize puts the task back. The body stages its write ledger entries on
//! the serving process, and the driver stores them with the completion. The
//! live chunks of the body go to the progress sink of the serving process.
//!
//! Each test names its inline twin. Each history replays with
//! `ReplaySucceeded` on the core.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]
// The `#[activity]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use autumn_harvest::activity_progress::CaptureProgressSink;
use autumn_harvest::ledger_digest::{DigestRole, LedgerRoot};
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::{ActivityStatus, MetricsRecorder};
use autumn_harvest::write_ledger::{
    LedgerCode, LedgerId, LedgerStep, OUTCOME_EFFECT, ROLE_TOOL_ARGS, ROLE_TOOL_RESULT,
    StoredLedgerKey, WriteLedgerConfig,
};
use autumn_harvest_sqlite::write_ledger::{entries_of, load_key};
use autumn_harvest_sqlite::{
    RemoteResult, RemoteServe, RemoteTask, RunState, SqliteRuntime, StartOptions,
};
use serde_json::{Value, json};

use super::dispatch_support::{assert_replays, file_runtime};

/// The queue that the driver does not serve.
const REMOTE: &str = "remote";

/// The build of the serving process.
const SERVING_BUILD: &str = "serving-7";

/// The tool result that each staged call digests.
const CALL_RESULT: &str = "the mail is sent";

/// The root of the write ledger of each process.
const ROOT: [u8; 32] = [0x5a; 32];

// ── Metrics ──────────────────────────────────────────────────────────────────

/// One recorded call: the metric, the activity, the queue and the detail.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Call {
    metric: &'static str,
    name: String,
    queue: String,
    detail: String,
}

/// Records each activity and breaker call.
#[derive(Default)]
struct Spy(Mutex<Vec<Call>>);

impl Spy {
    fn push(&self, metric: &'static str, name: &str, queue: &str, detail: String) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Call {
                metric,
                name: name.to_owned(),
                queue: queue.to_owned(),
                detail,
            });
    }

    /// The calls of `metric`, as `(name, queue, detail)`.
    fn of(&self, metric: &str) -> Vec<(String, String, String)> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|call| call.metric == metric)
            .map(|call| (call.name.clone(), call.queue.clone(), call.detail.clone()))
            .collect()
    }
}

impl MetricsRecorder for Spy {
    fn record_activity_attempt_for_build(
        &self,
        activity_name: &str,
        queue: &str,
        build_id: &str,
        outcome: ActivityStatus,
    ) {
        self.push(
            "attempt",
            activity_name,
            queue,
            format!("{outcome:?}@{build_id}"),
        );
    }

    fn record_activity_completed_for_build(
        &self,
        activity_name: &str,
        queue: &str,
        _build_id: &str,
        _duration_secs: f64,
        status: ActivityStatus,
        _error_type: Option<&str>,
    ) {
        self.push("duration", activity_name, queue, format!("{status:?}"));
    }

    fn record_activity_panic(&self, activity_name: &str, queue: &str) {
        self.push("panic", activity_name, queue, String::new());
    }

    fn record_activity_retried(&self, activity_name: &str, queue: &str) {
        self.push("retried", activity_name, queue, String::new());
    }

    fn record_circuit_tripped(&self, activity_name: &str) {
        self.push("tripped", activity_name, "", String::new());
    }

    fn record_circuit_deferred(&self, activity_name: &str) {
        self.push("deferred", activity_name, "", String::new());
    }
}

/// Panics on its first attempt, then doubles its input.
#[activity(queue = "remote", retry = RetryPolicy::fixed(2, Duration::ZERO))]
async fn rp_boom(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    assert!(ctx.info().attempt != 1, "rp_boom fails its first attempt");
    Ok(n * 2)
}

/// Always fails. Two failures open its `FailFast` breaker.
#[activity(
    queue = "remote",
    retry = RetryPolicy::fixed(1, Duration::ZERO),
    circuit_breaker = CircuitBreakerPolicy::new(
        2,
        Duration::from_secs(30),
        Duration::from_secs(60)
    ).with_open_mode(CircuitOpenMode::FailFast)
)]
async fn rp_sick(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    Err("the downstream is down".to_owned())
}

/// Always fails. One failure opens its `Defer` breaker.
#[activity(
    queue = "remote",
    retry = RetryPolicy::fixed(1, Duration::ZERO),
    circuit_breaker = CircuitBreakerPolicy::new(
        1,
        Duration::from_secs(30),
        Duration::from_secs(60)
    ).with_open_mode(CircuitOpenMode::Defer)
)]
async fn rp_shy(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    Err("the downstream is down".to_owned())
}

/// Stages one call entry, then answers.
#[activity(queue = "remote")]
async fn rp_ledger(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    stage_call(ctx, &input)?;
    Ok(json!({ "sent": true }))
}

/// Sends one live chunk, then answers.
#[activity(queue = "remote")]
async fn rp_live(ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    ctx.publish_progress(json!({ "text": "remote-live-chunk" }))
        .map_err(|e| e.to_string())?;
    Ok(json!("done"))
}

/// Stages one call entry as a local activity.
#[activity(local = true, retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn rp_local_ledger(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    stage_call(ctx, &input)?;
    Ok(json!({ "sent": "local" }))
}

/// Stage one call entry with its values, when the switch is on.
fn stage_call(ctx: &ActivityContext, input: &Value) -> Result<(), String> {
    let Some(mut entry) = ctx.write_ledger_entry(LedgerStep::Call) else {
        return Ok(());
    };
    entry.tool = Some(LedgerId::new("send_email").map_err(|e| e.to_string())?);
    entry.outcome = Some(LedgerCode::new(OUTCOME_EFFECT).map_err(|e| e.to_string())?);
    let args = input.to_string();
    ctx.record_write(entry, Some(args.as_bytes()), Some(CALL_RESULT.as_bytes()))
        .map_err(|e| e.to_string())
}

/// Runs the activity that `name` names, and reports how it ended.
#[workflow]
async fn rp_flow(ctx: &WorkflowContext, name: String) -> Result<String, String> {
    let info = match name.as_str() {
        "rp_boom" => rp_boom_info(),
        "rp_sick" => rp_sick_info(),
        "rp_shy" => rp_shy_info(),
        "rp_live" => rp_live_info(),
        _ => rp_ledger_info(),
    };
    match ctx.execute_activity::<_, Value>(&info, json!(3)).await {
        Ok(value) => Ok(format!("ran {value}")),
        Err(error) => Ok(format!("failed: {error}")),
    }
}

/// Runs [`rp_local_ledger`] as a local activity.
#[workflow]
async fn rp_local_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_local_activity(&rp_local_ledger_info(), input)
        .await
        .map_err(|e| e.to_string())
}

fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&rp_flow_info());
    rt.register_workflow(&rp_local_flow_info());
    for info in [
        rp_boom_info(),
        rp_sick_info(),
        rp_shy_info(),
        rp_ledger_info(),
        rp_live_info(),
        rp_local_ledger_info(),
    ] {
        rt.register_activity(&info);
    }
}

/// A driver that serves only `default`, with `spy` as its recorder.
fn driver(dir: &tempfile::TempDir, spy: &Arc<Spy>) -> (SqliteRuntime, std::path::PathBuf) {
    let (mut rt, path) = file_runtime(dir);
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_metrics(Arc::clone(spy) as Arc<dyn MetricsRecorder>);
    (rt, path)
}

/// Start [`rp_flow`] on `name`, and publish its one remote task.
async fn published(rt: &mut SqliteRuntime, name: &str) -> (ExecutionId, RemoteTask) {
    let exec = rt.start_workflow("rp_flow", json!(name)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    (exec, next_task(rt))
}

/// The one task that the next publish hands out.
fn next_task(rt: &mut SqliteRuntime) -> RemoteTask {
    let mut tasks = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    tasks.remove(0)
}

/// What a serving process needs beside the task.
struct Server {
    codecs: autumn_harvest::payload_codec::PayloadCodecs,
    state: autumn_harvest::context::SharedState,
    breakers: Arc<autumn_harvest::circuit_breaker::CircuitBreakerRegistry>,
    metrics: Arc<dyn MetricsRecorder>,
    ledger: Option<Arc<WriteLedgerConfig>>,
    progress: Option<Arc<CaptureProgressSink>>,
}

impl Server {
    fn new(
        breakers: Arc<autumn_harvest::circuit_breaker::CircuitBreakerRegistry>,
        spy: &Arc<Spy>,
    ) -> Self {
        Self {
            codecs: autumn_harvest::payload_codec::PayloadCodecs::default(),
            state: autumn_harvest::context::empty_shared_state(),
            breakers,
            metrics: Arc::clone(spy) as Arc<dyn MetricsRecorder>,
            ledger: None,
            progress: None,
        }
    }

    /// Run `task` as this serving process.
    async fn run(&self, task: &RemoteTask) -> RemoteResult {
        static ADMISSION: autumn_harvest_sqlite::RemoteAdmission =
            autumn_harvest_sqlite::RemoteAdmission {
                started_at: 0,
                llm_budget: None,
            };
        let handler = match task.name.as_str() {
            "rp_boom" => rp_boom_info().handler,
            "rp_sick" => rp_sick_info().handler,
            "rp_shy" => rp_shy_info().handler,
            "rp_live" => rp_live_info().handler,
            "rp_ledger" => rp_ledger_info().handler,
            other => panic!("no remote body for {other}"),
        };
        let serve = RemoteServe {
            codecs: &self.codecs,
            handler: &handler,
            state: &self.state,
            worker_id: "serving",
            breakers: &self.breakers,
            admission: &ADMISSION,
            metrics: &self.metrics,
            worker_build: SERVING_BUILD,
            task_outcomes: None,
            write_ledger: self.ledger.as_ref(),
            progress: self.progress.clone().map(|sink| {
                sink as Arc<dyn autumn_harvest::activity_progress::ActivityProgressSink>
            }),
            max_result_bytes: None,
        };
        autumn_harvest_sqlite::run_remote_task(task, &serve, &mut |_| {}).await
    }
}

/// The text of an attempt of `status` on the serving build.
fn served(status: ActivityStatus) -> String {
    format!("{status:?}@{SERVING_BUILD}")
}

/// A panicking remote attempt counts its panic and its attempt on the
/// recorder of the serving process, on the queue of its task. The driver
/// counts the retry that its finalize writes. Twin of
/// `queue_labels::an_activity_panic_and_its_retry_name_the_task_queue`.
#[tokio::test]
async fn a_remote_attempt_records_its_attempt_panic_and_retry() {
    let dir = tempfile::tempdir().unwrap();
    let on_driver = Arc::new(Spy::default());
    let on_server = Arc::new(Spy::default());
    let (mut rt, _path) = driver(&dir, &on_driver);
    let server = Server::new(rt.circuit_breakers(), &on_server);

    let (exec, first) = published(&mut rt, "rp_boom").await;
    let failed = server.run(&first).await;
    assert!(failed.outcome.is_err(), "{failed:?}");
    assert!(rt.apply_remote_result(&failed).await.unwrap());
    let second = next_task(&mut rt);
    let done = server.run(&second).await;
    assert!(rt.apply_remote_result(&done).await.unwrap());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!("ran 6")),
        "{state:?}"
    );

    let boom = || "rp_boom".to_owned();
    let queue = || REMOTE.to_owned();
    assert_eq!(on_server.of("panic"), [(boom(), queue(), String::new())]);
    assert_eq!(
        on_server.of("attempt"),
        [
            (boom(), queue(), served(ActivityStatus::Failed)),
            (boom(), queue(), served(ActivityStatus::Completed)),
        ]
    );
    assert_eq!(on_server.of("duration").len(), 2);
    assert_eq!(on_driver.of("retried"), [(boom(), queue(), String::new())]);
    assert_eq!(on_driver.of("attempt"), [], "the driver ran no body");
    assert_eq!(on_server.of("retried"), [], "the driver puts the task back");
    assert_replays(
        "rp_flow",
        rp_flow_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// Two failures open the `FailFast` breaker of the serving process. It
/// records the trip, and the short circuit of the third call counts as a
/// failed attempt. Twin of
/// `lifecycle_metrics::a_breaker_records_its_trip_its_deferrals_and_its_close`.
#[tokio::test]
async fn a_trip_on_a_serving_process_records_its_breaker_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let on_driver = Arc::new(Spy::default());
    let on_server = Arc::new(Spy::default());
    let (mut rt, _path) = driver(&dir, &on_driver);
    let server = Server::new(rt.circuit_breakers(), &on_server);

    for n in 0..3 {
        let (exec, task) = published(&mut rt, "rp_sick").await;
        let result = server.run(&task).await;
        assert_eq!(result.short_circuit, n == 2, "{result:?}");
        assert!(rt.apply_remote_result(&result).await.unwrap());
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    }

    let sick = || "rp_sick".to_owned();
    assert_eq!(
        on_server.of("tripped"),
        [(sick(), String::new(), String::new())]
    );
    assert_eq!(
        on_server.of("attempt"),
        vec![(sick(), REMOTE.to_owned(), served(ActivityStatus::Failed)); 3]
    );
    assert_eq!(on_driver.of("tripped"), []);
}

/// An open `Defer` breaker of the serving process counts each deferral that
/// it sends back. Twin of
/// `lifecycle_metrics::a_breaker_records_its_trip_its_deferrals_and_its_close`.
#[tokio::test]
async fn a_deferral_on_a_serving_process_records_its_breaker_metric() {
    let dir = tempfile::tempdir().unwrap();
    let on_driver = Arc::new(Spy::default());
    let on_server = Arc::new(Spy::default());
    let (mut rt, _path) = driver(&dir, &on_driver);
    let server = Server::new(rt.circuit_breakers(), &on_server);

    let (_exec, task) = published(&mut rt, "rp_shy").await;
    assert!(
        rt.apply_remote_result(&server.run(&task).await)
            .await
            .unwrap()
    );
    let (_exec, held) = published(&mut rt, "rp_shy").await;
    let deferred = server.run(&held).await;
    assert!(deferred.deferred_until.is_some(), "{deferred:?}");

    let shy = || "rp_shy".to_owned();
    assert_eq!(
        on_server.of("tripped"),
        [(shy(), String::new(), String::new())]
    );
    assert_eq!(
        on_server.of("deferred"),
        [(shy(), String::new(), String::new())]
    );
    assert_eq!(on_server.of("attempt").len(), 1, "a deferral is no attempt");
}

// ── The write ledger ─────────────────────────────────────────────────────────

fn ledger_config() -> WriteLedgerConfig {
    let root = LedgerRoot::from_bytes(&ROOT).expect("a root");
    WriteLedgerConfig::new(LedgerCode::new("root-1").expect("a code"), root)
}

/// The digest of each value of the one row of `exec` matches under the key
/// of the run.
fn assert_one_digested_row(path: &std::path::Path, exec: ExecutionId, args: &str, kind: &str) {
    let conn = rusqlite::Connection::open(path).unwrap();
    let rows = entries_of(&conn, exec).expect("read");
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!(row.entry.activity_type.as_str(), kind);
    assert_eq!(row.entry.attempt, 1);
    let Some(StoredLedgerKey::Live { sealed, .. }) = load_key(&conn, exec).expect("load") else {
        panic!("a run that digests a value has a live key");
    };
    let key = sealed.unseal(&LedgerRoot::from_bytes(&ROOT).expect("a root"), exec);
    let args_role = DigestRole::new(ROLE_TOOL_ARGS).expect("a role");
    let result_role = DigestRole::new(ROLE_TOOL_RESULT).expect("a role");
    let input = row.entry.input_digest.as_ref().expect("an input digest");
    let output = row.entry.output_digest.as_ref().expect("an output digest");
    assert!(key.matches(args_role, args.as_bytes(), input));
    assert!(key.matches(result_role, CALL_RESULT.as_bytes(), output));
}

/// The body of a remote attempt stages its entry on the serving process.
/// The driver stores it with the completion, with each digest under the
/// key of the run. Twin of
/// `write_ledger_export::writer::with_the_switch_on_each_call_records_one_row`.
#[tokio::test]
async fn the_staged_writes_of_a_remote_attempt_reach_the_write_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let spy = Arc::new(Spy::default());
    let (mut rt, path) = driver(&dir, &spy);
    rt.set_write_ledger(Some(Arc::new(ledger_config())));
    let mut server = Server::new(rt.circuit_breakers(), &spy);
    server.ledger = Some(Arc::new(ledger_config()));

    let (exec, task) = published(&mut rt, "rp_ledger").await;
    let result = server.run(&task).await;
    assert_eq!(result.staged_writes.len(), 1, "{result:?}");
    assert!(rt.apply_remote_result(&result).await.unwrap());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert_one_digested_row(&path, exec, &json!(3).to_string(), "rp_ledger");
    assert_replays(
        "rp_flow",
        rp_flow_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A result of an older serving process has no staged writes. It still
/// parses and completes, and it stores no ledger row.
#[tokio::test]
async fn a_result_of_an_older_peer_parses_and_stores_no_ledger_row() {
    let dir = tempfile::tempdir().unwrap();
    let spy = Arc::new(Spy::default());
    let (mut rt, path) = driver(&dir, &spy);
    rt.set_write_ledger(Some(Arc::new(ledger_config())));
    let mut server = Server::new(rt.circuit_breakers(), &spy);
    server.ledger = Some(Arc::new(ledger_config()));

    let (exec, task) = published(&mut rt, "rp_ledger").await;
    let mut wire = serde_json::to_value(server.run(&task).await).unwrap();
    assert!(wire.get("staged_writes").is_some(), "{wire}");
    wire.as_object_mut().unwrap().remove("staged_writes");
    let older: RemoteResult = serde_json::from_value(wire).unwrap();
    assert!(rt.apply_remote_result(&older).await.unwrap());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let conn = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(entries_of(&conn, exec).expect("read").len(), 0);
}

/// A result of a newer serving process stages an entry with a field that
/// this build does not know. The result still parses, so its body never
/// runs again. The driver cannot read the entry, so it stores no ledger
/// row, and the run completes.
#[tokio::test]
async fn a_result_with_a_later_ledger_field_parses_and_completes() {
    let dir = tempfile::tempdir().unwrap();
    let spy = Arc::new(Spy::default());
    let (mut rt, path) = driver(&dir, &spy);
    rt.set_write_ledger(Some(Arc::new(ledger_config())));
    let mut server = Server::new(rt.circuit_breakers(), &spy);
    server.ledger = Some(Arc::new(ledger_config()));

    let (exec, task) = published(&mut rt, "rp_ledger").await;
    let mut wire = serde_json::to_value(server.run(&task).await).unwrap();
    wire["staged_writes"][0]["entry"]["added_by_a_later_build"] = json!(true);
    let newer: RemoteResult = serde_json::from_value(wire).unwrap();
    assert!(rt.apply_remote_result(&newer).await.unwrap());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let conn = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(entries_of(&conn, exec).expect("read").len(), 0);
}

/// A local activity of a remote cycle stages its entry on the decider. The
/// settle stores it with the completion of the attempt. Twin of
/// `write_ledger_export::writer::a_local_activity_records_its_row_with_its_completion`.
#[tokio::test]
async fn the_staged_writes_of_a_remote_local_attempt_reach_the_write_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt.set_write_ledger(Some(Arc::new(ledger_config())));
    let mut far = SqliteRuntime::open_in_memory().unwrap();
    register(&mut far);
    far.set_worker_id("decider");
    far.set_write_ledger(Some(Arc::new(ledger_config())));

    let input = json!({ "to": "alice" });
    let exec = rt
        .start_workflow_with_options(
            "rp_local_flow",
            input.clone(),
            StartOptions::new().queue(REMOTE),
        )
        .unwrap()
        .exec_id;
    let mut state = rt.run_until_blocked(exec).await.unwrap();
    for _ in 0..16 {
        if !matches!(state, RunState::WaitingDelivery) {
            break;
        }
        for decision in rt.take_remote_decisions() {
            let verdict = far.decide_remote(&decision).await;
            assert!(rt.apply_remote_decision(verdict).await.unwrap());
        }
        state = rt.run_until_blocked(exec).await.unwrap();
    }
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert_one_digested_row(&path, exec, &input.to_string(), "rp_local_ledger");
    assert_replays(
        "rp_local_flow",
        rp_local_flow_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

// ── Live progress ────────────────────────────────────────────────────────────

/// Each live chunk of a remote body goes to the progress sink of the
/// serving process, tagged with the run, the activity and the attempt.
/// Twin of
/// `publish_progress::a_live_chunk_arrives_before_the_activity_completes_and_is_never_stored`.
#[tokio::test]
async fn a_remote_body_sends_its_live_chunks_to_the_progress_sink() {
    let dir = tempfile::tempdir().unwrap();
    let spy = Arc::new(Spy::default());
    let (mut rt, _path) = driver(&dir, &spy);
    let sink = Arc::new(CaptureProgressSink::default());
    let mut server = Server::new(rt.circuit_breakers(), &spy);
    server.progress = Some(Arc::clone(&sink));

    let (exec, task) = published(&mut rt, "rp_live").await;
    let result = server.run(&task).await;
    let chunks = sink.chunks();
    assert_eq!(chunks.len(), 1, "{chunks:?}");
    assert_eq!(chunks[0].execution_id, exec);
    assert_eq!(chunks[0].activity_type, "rp_live");
    assert_eq!(chunks[0].attempt, 1);
    assert_eq!(chunks[0].chunk, json!({ "text": "remote-live-chunk" }));
    assert!(rt.apply_remote_result(&result).await.unwrap());
    let history = rt.load_history(exec).unwrap();
    assert!(
        !serde_json::to_string(&history)
            .unwrap()
            .contains("remote-live-chunk"),
        "a live chunk never reaches the history"
    );
}

// ── The wire ─────────────────────────────────────────────────────────────────

/// Byte-reversal "encryption", as in `activity_codec_columns.rs`.
#[derive(Debug)]
struct ReverseCodec;

impl autumn_harvest::payload_codec::PayloadCodec for ReverseCodec {
    fn codec_id(&self) -> &'static str {
        "reverse"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        let mut bytes = raw.to_vec();
        bytes.reverse();
        Ok(bytes)
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        self.encode(encoded)
    }
}

/// A staged value takes the event rule on the wire, as the outcome does.
/// The open gives the plain values back, and the driver stores the row.
/// Twin of
/// `activity_codec_columns::a_remote_heartbeat_and_result_are_ciphertext_on_the_wire`.
#[tokio::test]
async fn the_staged_values_of_a_remote_result_are_ciphertext_on_the_wire() {
    use autumn_harvest_sqlite::remote_wire;

    let dir = tempfile::tempdir().unwrap();
    let spy = Arc::new(Spy::default());
    let (mut rt, path) = driver(&dir, &spy);
    rt.set_write_ledger(Some(Arc::new(ledger_config())));
    let mut server = Server::new(rt.circuit_breakers(), &spy);
    server.ledger = Some(Arc::new(ledger_config()));
    let mut codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));

    let (exec, task) = published(&mut rt, "rp_ledger").await;
    let plain = server.run(&task).await;
    let plain_values = serde_json::to_value(&plain.staged_writes).unwrap();
    let plain_input = plain_values[0]["input"].as_str().unwrap().to_owned();
    let sealed = remote_wire::seal_result(&codecs, plain.clone());
    let wire = serde_json::to_string(&sealed.staged_writes).unwrap();
    assert!(
        !wire.contains(&plain_input),
        "a staged value in clear: {wire}"
    );
    let opened = remote_wire::open_result(&codecs, sealed);
    assert_eq!(opened.staged_writes, plain.staged_writes);

    assert!(rt.apply_remote_result(&opened).await.unwrap());
    rt.run_until_blocked(exec).await.unwrap();
    assert_one_digested_row(&path, exec, &json!(3).to_string(), "rp_ledger");
}
