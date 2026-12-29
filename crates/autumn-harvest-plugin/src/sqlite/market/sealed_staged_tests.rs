//! The market row of a result or a verdict holds no staged value in clear.
//!
//! A staged write value takes the event rule, as the outcome of its attempt
//! does. A result that does not seal fails its attempt. It then carries no
//! staged write, so a codec failure sends no staged value to the control
//! database. Each test searches the bytes of the control database files.

// The `#[workflow]` macro needs an `async fn` and reads an unused input.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use autumn_harvest::payload_codec::{CodecError, PayloadCodec};
use autumn_harvest::prelude::*;
use autumn_harvest::write_ledger::WireStagedWrite;
use autumn_harvest_sqlite::StartOptions;
use autumn_harvest_sqlite::remote_decision::{RecordedAttempt, RecordedLocal, WireCycle};
use serde_json::json;

use super::*;

/// The file of the rows of this suite.
const KEY: &str = "slot-0";

/// The marker of each plain staged value of this suite.
const SECRET: &str = "plain-staged";

/// Never ends its first decision. The market only carries its verdict.
#[workflow]
async fn sealed_staged_flow(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    std::future::pending::<()>().await;
    Ok(Value::Null)
}

/// A codec that flips each byte, so a stored cell holds no plaintext.
#[derive(Debug)]
struct FlipCodec;

impl PayloadCodec for FlipCodec {
    fn codec_id(&self) -> &'static str {
        "flip"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(raw.iter().map(|byte| !byte).collect())
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        self.encode(encoded)
    }
}

/// A codec whose encode always fails, as a key service that is down would.
#[derive(Debug)]
struct DownEncoder;

impl PayloadCodec for DownEncoder {
    fn codec_id(&self) -> &'static str {
        "down"
    }

    fn encode(&self, _raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        Err(CodecError("the key service is down".to_owned()))
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(encoded.to_vec())
    }
}

/// The codecs of `codec` with column encoding on.
fn codecs_of(codec: Arc<dyn PayloadCodec>) -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(codec);
    codecs.set_column_encoding(true);
    codecs
}

/// A market with its table on a fresh control database in `dir`.
async fn market(dir: &std::path::Path) -> Market {
    let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
        url: Some(format!("sqlite://{}", dir.join("control.db").display())),
        ..autumn_web::config::DatabaseConfig::default()
    })
    .unwrap()
    .unwrap();
    let config = autumn_harvest::builder::WorkerConfig {
        queues: vec!["remote".to_owned()],
        ..autumn_harvest::builder::WorkerConfig::default()
    };
    let market = Market::new(pool, &config);
    market.ready().await.unwrap();
    market
}

/// One staged write whose input and output hold [`SECRET`].
fn staged() -> WireStagedWrite {
    WireStagedWrite {
        entry: json!({ "tool": "sealed-staged-tool" }),
        input: Some(json!(format!("{SECRET}-input"))),
        output: Some(json!(format!("{SECRET}-output"))),
    }
}

/// A published task of the `remote` queue.
fn task() -> RemoteTask {
    RemoteTask {
        task_id: uuid::Uuid::new_v4().to_string(),
        exec_id: autumn_harvest::ExecutionId::new(),
        activity_id: autumn_harvest::ActivityExecId::new(),
        name: "far".to_owned(),
        queue: "remote".to_owned(),
        input: Value::Null,
        attempt: 0,
        reclaims: 0,
        max_attempts: 3,
        retry_policy: None,
        start_to_close_ms: None,
        schedule_to_close_at: None,
        schedule_to_start_at: None,
        heartbeat_timeout_ms: None,
        heartbeat_details: None,
        last_error: None,
        workflow_id: "w".to_owned(),
        workflow_type: "flow".to_owned(),
        tenant: None,
        context_headers: None,
        published_at: 0,
        builds: None,
        required_capabilities: None,
        result_offload_bytes: None,
        claim_order: autumn_harvest_sqlite::ClaimOrder::default(),
    }
}

/// A completed result of `claim` with one staged write.
fn completed(claim: &Claim) -> RemoteResult {
    RemoteResult {
        task_id: claim.task.task_id.clone(),
        attempt: claim.task.attempt,
        reclaims: claim.task.reclaims,
        worker_id: claim.claimant.clone(),
        outcome: Ok(json!({ "done": true })),
        heartbeat: Some(json!({ "beat": SECRET })),
        elapsed_ms: 0,
        silent: false,
        llm_calls: Vec::new(),
        short_circuit: false,
        deferred_until: None,
        staged_writes: vec![staged()],
        result_cap: None,
        past_publish_close: false,
        served_build: String::new(),
    }
}

/// Claim the one task of `market` for `a`.
async fn claimed(market: &Market) -> Claim {
    let filter = ClaimFilter {
        labels: &HashMap::new(),
        cost_hold: None,
    };
    market
        .claim(&["far".to_owned()], "a", &filter)
        .await
        .unwrap()
        .expect("a pending task")
}

/// The stored result cell of the one row of [`KEY`].
async fn result_cell(market: &Market) -> String {
    let row = market.rows_of(KEY).await.unwrap().remove(0);
    row.result.expect("a posted cell")
}

/// Assert that `cell` and each file of the control database in `dir` hold
/// no [`SECRET`]. The search reads the raw bytes, the write-ahead log too.
fn assert_no_secret(dir: &std::path::Path, cell: &str) {
    assert!(
        !cell.contains(SECRET),
        "a market cell holds plaintext: {cell}"
    );
    let needle = SECRET.as_bytes();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let bytes = std::fs::read(&path).unwrap();
        let found = bytes.windows(needle.len()).any(|window| window == needle);
        assert!(!found, "{} holds a plain staged value", path.display());
    }
}

/// A result that does not seal fails its attempt with no staged write. So
/// the control database holds no plain staged value. Twin of
/// `write_ledger_export_db_tests::a_failed_attempt_writes_no_ledger_row`:
/// a failed attempt stores no staged entry on Postgres either.
#[tokio::test]
async fn a_result_that_does_not_seal_posts_no_plain_staged_value() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path()).await;
    market.publish(KEY, &task()).await.unwrap();
    let claim = claimed(&market).await;
    let down = codecs_of(Arc::new(DownEncoder));

    assert!(
        market
            .post(&claim, &completed(&claim), &down)
            .await
            .unwrap()
    );

    let cell = result_cell(&market).await;
    assert_no_secret(dir.path(), &cell);
    let posted: RemoteResult = serde_json::from_str(&cell).unwrap();
    let failure = posted.outcome.expect_err("the attempt fails");
    assert!(
        failure.contains(remote_wire::ERROR_TYPE_PAYLOAD_ENCODE_FAILED),
        "{failure}"
    );
    assert_eq!(posted.staged_writes, [] as [WireStagedWrite; 0]);
    assert_eq!(posted.heartbeat, None);
}

/// A result that does not open keeps no staged write, as its doc says. The
/// driver then applies a failed attempt with nothing staged.
#[tokio::test]
async fn a_result_that_does_not_open_keeps_no_staged_write() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path()).await;
    market.publish(KEY, &task()).await.unwrap();
    let claim = claimed(&market).await;
    let flip = codecs_of(Arc::new(FlipCodec));
    let mut result = completed(&claim);
    result.outcome = Ok(json!({ "done": SECRET }));
    let sealed = remote_wire::seal_result(&flip, result);
    assert_eq!(sealed.staged_writes.len(), 1, "{sealed:?}");

    // These codecs do not know the `flip` codec id, so no value opens.
    let opened = remote_wire::open_result(&PayloadCodecs::default(), sealed);

    let failure = opened.outcome.expect_err("the attempt fails");
    assert!(
        failure.contains(autumn_harvest::failure::ERROR_TYPE_PAYLOAD_DECODE_FAILED),
        "{failure}"
    );
    assert_eq!(opened.staged_writes, [] as [WireStagedWrite; 0]);
    assert_eq!(opened.heartbeat, None);
}

/// The decisions of [`sealed_staged_flow`] go to the market.
fn driver() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&sealed_staged_flow_info());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// Start a run of [`sealed_staged_flow`] on `remote`, and take its
/// decision.
async fn publish(rt: &mut SqliteRuntime) -> RemoteDecision {
    let exec = rt
        .start_workflow_with_options(
            "sealed_staged_flow",
            Value::Null,
            StartOptions::new().queue("remote"),
        )
        .unwrap()
        .exec_id;
    rt.run_until_blocked(exec).await.unwrap();
    let mut decisions = rt.take_remote_decisions();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    decisions.remove(0)
}

/// A verdict of `decision` whose local attempt staged one write.
fn staged_verdict(decision: &RemoteDecision) -> RemoteVerdict {
    let mut cycle = WireCycle::task_failed("the cycle of the test".to_owned());
    cycle.local = Some(RecordedLocal {
        activity_id: autumn_harvest::ActivityExecId::new(),
        attempts: vec![RecordedAttempt {
            attempt: 1,
            result: Ok(json!({ "local": "done" })),
            llm_calls: Vec::new(),
            staged_writes: vec![staged()],
            deadline_cut: false,
        }],
    });
    RemoteVerdict {
        decision_id: decision.decision_id.clone(),
        exec_id: decision.exec_id,
        tail_seq: decision.tail_seq,
        worker_id: "w-1".to_owned(),
        cycle,
        revision: autumn_harvest_sqlite::DECIDER_REVISION,
        build: String::new(),
    }
}

/// The staged values of a local attempt in a verdict are ciphertext in the
/// market row, and the open gives the plain values back. Postgres has no
/// market, so no wire test has a Postgres twin. The result path has the
/// same check in
/// `remote_attempt_parity::the_staged_values_of_a_remote_result_are_ciphertext_on_the_wire`.
#[tokio::test]
async fn the_staged_values_of_a_verdict_are_ciphertext_in_the_market() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path()).await;
    let decision = publish(&mut driver()).await;
    market.publish_decision(KEY, &decision).await.unwrap();
    let claim = market
        .claim_decision(&["sealed_staged_flow".to_owned()], "w-1")
        .await
        .unwrap()
        .expect("a pending decision");
    let flip = codecs_of(Arc::new(FlipCodec));
    let plain = staged_verdict(&claim.decision);

    let sealed = remote_wire::seal_verdict(&flip, plain.clone());
    assert!(market.post_verdict(&claim, &sealed).await.unwrap());

    let cell = result_cell(&market).await;
    assert_no_secret(dir.path(), &cell);
    let posted: RemoteVerdict = serde_json::from_str(&cell).unwrap();
    let opened = remote_wire::open_cycle(&flip, posted.cycle);
    assert_eq!(opened, plain.cycle);
}

/// A verdict whose local attempt does not seal keeps the record that the
/// body ran. The record holds no output and no staged value, so the control
/// database holds no plaintext. Postgres has no market. The twin of the
/// outcome is `payload_depth_tests::a_local_result_that_does_not_encode_fails_the_run`.
#[tokio::test]
async fn a_verdict_that_does_not_seal_keeps_the_record_of_its_local_body() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path()).await;
    let decision = publish(&mut driver()).await;
    market.publish_decision(KEY, &decision).await.unwrap();
    let claim = market
        .claim_decision(&["sealed_staged_flow".to_owned()], "w-1")
        .await
        .unwrap()
        .expect("a pending decision");
    let down = codecs_of(Arc::new(DownEncoder));
    let mut plain = staged_verdict(&claim.decision);
    if let Some(local) = plain.cycle.local.as_mut() {
        local.attempts[0].result = Ok(json!({ "local": format!("{SECRET}-output") }));
    }

    let sealed = remote_wire::seal_verdict(&down, plain);
    assert!(market.post_verdict(&claim, &sealed).await.unwrap());

    let cell = result_cell(&market).await;
    assert_no_secret(dir.path(), &cell);
    let posted: RemoteVerdict = serde_json::from_str(&cell).unwrap();
    let opened = remote_wire::open_cycle(&down, posted.cycle);
    assert!(opened.ran_a_local_body(), "{opened:?}");
    let attempts = opened.local.map(|local| local.attempts).unwrap_or_default();
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    assert_eq!(attempts[0].attempt, 1);
    assert!(attempts[0].result.is_err(), "{attempts:?}");
    assert_eq!(attempts[0].staged_writes, [] as [WireStagedWrite; 0]);
}
