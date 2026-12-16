//! The audit export of the SQLite plugin.
//!
//! These tests mirror the Postgres routes of `api/audit_export.rs` and the
//! `audit_export_*` options of the builder:
//!
//! - `GET /admin/audit-export` reports the one shard of the file.
//! - Decommission, reactivate and redrive keep the Postgres status codes,
//!   bodies and audit rows.
//! - `HarvestPlugin::audit_export` starts the exporter. The sink then gets
//!   the audit rows, in seq order, with their chain links.
//! - A webhook with no secret fails the build, as `try_build` does.
//! - Each turn of the exporter reads the process config. A replaced sink
//!   gets the backlog, and a cleared config stops the delivery.
//!
//! The process has one audit export config. So each test that sets a sink
//! holds [`EXPORT_CONFIG`] for its whole body.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use autumn_harvest::audit::{
    OP_AUDIT_EXPORT_DECOMMISSION, OP_AUDIT_EXPORT_REACTIVATE, OP_AUDIT_EXPORT_REDRIVE,
    OP_WORKFLOW_START,
};
use autumn_harvest::audit_export::{
    AuditBatch, AuditExportBuilderConfig, AuditExportRecord, AuditExportRuntimeConfig, AuditSink,
    SinkAttempt, SinkFuture, runtime_chain_key, set_global_audit_export_config,
};
use autumn_harvest::completion_callback::CallbackSecret;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// The actor of each request. The audit rows name it.
const ACTOR: &str = "erin@ops";

/// Serializes the tests that write the process audit export config.
static EXPORT_CONFIG: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn post(client: &TestClient, path: &str, body: &Value) -> (u16, Value) {
    let response = client
        .post(&format!("/harvest{path}"))
        .header("x-harvest-actor", ACTOR)
        .json(body)
        .send()
        .await;
    let status = response.status.as_u16();
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, body)
}

async fn export_status(client: &TestClient) -> Value {
    let response = client
        .get("/harvest/admin/audit-export")
        .header("x-harvest-actor", ACTOR)
        .send()
        .await;
    response.assert_ok();
    response.json()
}

/// The audit rows of `operation`, oldest first.
async fn audit_rows(client: &TestClient, operation: &str) -> Vec<Value> {
    let response = client
        .get(&format!("/harvest/admin/audit?operation={operation}"))
        .header("x-harvest-actor", ACTOR)
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    let mut rows = body.as_array().cloned().expect("audit rows");
    rows.reverse();
    rows
}

/// With no exporter, the shard of the file is `NOT_STARTED`.
#[tokio::test(flavor = "multi_thread")]
async fn the_status_reports_one_shard_that_has_not_started() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    super::start(
        &client,
        &json!({ "input": "yak", "workflow_id": "export-status" }),
    )
    .await;
    let body = export_status(&client).await;
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(body["unavailable_shards"], json!([]), "{body}");
    let shards = body["shards"].as_array().expect("shards");
    assert_eq!(shards.len(), 1, "{body}");
    let shard = &shards[0];
    assert_eq!(shard["shard"], 0, "{shard}");
    assert_eq!(shard["delivery_state"], "NOT_STARTED", "{shard}");
    assert_eq!(shard["cursor_seq"], 0, "{shard}");
    assert!(
        shard["pending_records"].as_i64().is_some_and(|n| n >= 1),
        "the start row waits: {shard}"
    );
}

/// With no cursor, each move is a `404` and writes one failed row.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_without_a_cursor_is_a_404_with_a_failed_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let moves = [
        (
            "/admin/audit-export/decommission",
            json!({ "shard": 0 }),
            OP_AUDIT_EXPORT_DECOMMISSION,
            "POST /admin/audit-export/decommission",
        ),
        (
            "/admin/audit-export/reactivate",
            json!({ "shard": 0 }),
            OP_AUDIT_EXPORT_REACTIVATE,
            "POST /admin/audit-export/reactivate",
        ),
        (
            "/admin/audit-export/redrive",
            json!({ "shard": 0, "to_seq": 0 }),
            OP_AUDIT_EXPORT_REDRIVE,
            "POST /admin/audit-export/redrive",
        ),
    ];
    for (path, body, operation, route) in moves {
        let (status, answer) = post(&client, path, &body).await;
        assert_eq!(status, 404, "{path}: {answer}");
        let rows = audit_rows(&client, operation).await;
        assert_eq!(rows.len(), 1, "{path}: {rows:?}");
        let row = &rows[0];
        assert_eq!(row["status"], "failed", "{row}");
        assert_eq!(row["actor"], ACTOR, "{row}");
        assert_eq!(row["target_type"], "audit_export", "{row}");
        assert_eq!(row["route_or_command"], route, "{row}");
        assert_eq!(row["shard_id"], 0, "{row}");
        assert_eq!(
            row["error_summary"], "refused: shard has no audit-export cursor",
            "{row}"
        );
    }
}

/// A shard other than the one of the file is not configured: a `503` and
/// one failed row, as a Postgres shard with no pool.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_on_another_shard_is_a_503_with_a_failed_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let (status, _) = post(
        &client,
        "/admin/audit-export/decommission",
        &json!({ "shard": 7 }),
    )
    .await;
    assert_eq!(status, 503);
    let rows = audit_rows(&client, OP_AUDIT_EXPORT_DECOMMISSION).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
    assert_eq!(rows[0]["target_id"], "shard=7");
    assert_eq!(rows[0]["error_summary"], "shard 7 is not configured");
}

/// A redrive takes exactly one of `to_seq` and `before`. A lifecycle body
/// refuses an unknown field.
#[tokio::test(flavor = "multi_thread")]
async fn a_malformed_body_is_refused_before_it_moves_a_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let both = json!({ "shard": 0, "to_seq": 0, "before": "2026-01-01T00:00:00Z" });
    let (status, _) = post(&client, "/admin/audit-export/redrive", &both).await;
    assert_eq!(status, 400);
    let (status, _) = post(
        &client,
        "/admin/audit-export/redrive",
        &json!({ "shard": 0 }),
    )
    .await;
    assert_eq!(status, 400);
    let (status, _) = post(
        &client,
        "/admin/audit-export/decommission",
        &json!({ "shard": 0, "force": true }),
    )
    .await;
    assert!(matches!(status, 400 | 422), "{status}");
    let rows = audit_rows(&client, OP_AUDIT_EXPORT_REDRIVE).await;
    assert_eq!(rows, Vec::<Value>::new(), "a refused body writes no row");
}

/// A webhook with no secret fails the build, as `try_build` does.
#[test]
fn a_webhook_with_no_secret_fails_the_build() {
    let dir = tempfile::tempdir().unwrap();
    let config = AuditExportBuilderConfig {
        webhook_url: Some("https://siem.example.com/ingest".to_owned()),
        allowlist: autumn_harvest::completion_callback::HostAllowlist::new()
            .with_pattern("siem.example.com"),
        ..AuditExportBuilderConfig::default()
    };
    let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        TestApp::new()
            .config(super::config(dir.path()))
            .plugin(super::plugin().audit_export(config))
    }));
    let payload = built.err().expect("the build refuses the webhook");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();
    assert!(message.contains("audit_export_secret"), "{message}");
}

/// Poll the status until the shard has no pending row, or fail after 10 s.
async fn wait_drained(client: &TestClient) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let body = export_status(client).await;
        if body["shards"][0]["pending_records"] == 0 {
            return body;
        }
        assert!(
            Instant::now() < deadline,
            "the export did not drain: {body}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A sink that keeps each record that it acknowledges.
#[derive(Default)]
struct Recorder {
    records: Mutex<Vec<AuditExportRecord>>,
}

impl Recorder {
    fn records(&self) -> Vec<AuditExportRecord> {
        self.records.lock().unwrap().clone()
    }
}

impl AuditSink for Recorder {
    fn deliver<'a>(&'a self, batch: &'a AuditBatch<'a>) -> SinkFuture<'a> {
        self.records
            .lock()
            .unwrap()
            .extend_from_slice(batch.records);
        Box::pin(async { SinkAttempt::success(200) })
    }
}

/// Wait until `done` accepts the records of the sink, or fail after 10 s.
async fn wait_records(
    sink: &Recorder,
    done: impl Fn(&[AuditExportRecord]) -> bool,
) -> Vec<AuditExportRecord> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let records = sink.records();
        if done(&records) {
            return records;
        }
        assert!(Instant::now() < deadline, "the sink got {records:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `HarvestPlugin::audit_export` starts the exporter. The sink gets each
/// row once, in seq order, with its chain link. A redrive sends the rows
/// again. A retired cursor sends nothing until it is reactivated.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // one exporter, walked through each move
async fn the_builder_options_export_the_audit_rows_to_the_sink() {
    let _config = EXPORT_CONFIG.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(Recorder::default());
    let config = AuditExportBuilderConfig {
        sink: Some(Arc::clone(&sink) as Arc<dyn AuditSink>),
        secret: Some(CallbackSecret::new(b"export-hmac".to_vec())),
        chain_key: Some(CallbackSecret::new(vec![7; 32])),
        batch_size: 2,
        ..AuditExportBuilderConfig::default()
    };
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("dev")
        .plugin(super::plugin().audit_export(config))
        .build();
    for n in 0..3 {
        super::start(
            &client,
            &json!({ "input": "yak", "workflow_id": format!("export-{n}") }),
        )
        .await;
    }
    let records = wait_records(&sink, |records| {
        records
            .iter()
            .filter(|record| record.operation == OP_WORKFLOW_START)
            .count()
            >= 3
    })
    .await;
    let seqs: Vec<i64> = records.iter().map(|record| record.seq).collect();
    let dense: Vec<i64> = (1..=i64::try_from(seqs.len()).unwrap()).collect();
    assert_eq!(seqs, dense, "each row goes once, in seq order");
    for record in &records {
        assert_eq!(record.shard, 0, "{record:?}");
        assert!(record.chain_hash.is_some(), "{record:?}");
    }
    for pair in records.windows(2) {
        assert_eq!(pair[1].chain_prev, pair[0].chain_hash, "{pair:?}");
    }

    // The apply follows the delivery, so the cursor can lag a moment.
    let body = wait_drained(&client).await;
    assert_eq!(body["sink_configured"], true, "{body}");
    let shard = &body["shards"][0];
    assert!(
        shard["cursor_seq"].as_u64() >= Some(u64::try_from(seqs.len()).unwrap()),
        "{shard}"
    );

    // A forward move is refused. It changed nothing, so its row failed.
    let (status, _) = post(
        &client,
        "/admin/audit-export/redrive",
        &json!({ "shard": 0, "to_seq": 999 }),
    )
    .await;
    assert_eq!(status, 400);

    // A rewind sends the rows after the seq again, with the same links.
    let sent = sink.records().len();
    let (status, answer) = post(
        &client,
        "/admin/audit-export/redrive",
        &json!({ "shard": 0, "to_seq": 1 }),
    )
    .await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["outcome"], "rewound", "{answer}");
    assert_eq!(answer["to"], 1, "{answer}");
    assert_eq!(answer["already_purged_records"], 0, "{answer}");
    assert_eq!(answer["window_truncated"], false, "{answer}");
    let again = wait_records(&sink, |records| {
        records[sent..].iter().any(|record| record.seq == 2)
    })
    .await;
    let resent: Vec<&AuditExportRecord> = again[sent..]
        .iter()
        .filter(|record| record.seq == 2)
        .collect();
    assert_eq!(
        resent[0].chain_hash, records[1].chain_hash,
        "a redrive sends the stored link"
    );
    let redrives = audit_rows(&client, OP_AUDIT_EXPORT_REDRIVE).await;
    let statuses: Vec<&Value> = redrives.iter().map(|row| &row["status"]).collect();
    assert_eq!(
        statuses,
        [&json!("failed"), &json!("succeeded")],
        "{redrives:?}"
    );
    assert_eq!(redrives[1]["target_id"], "shard=0;to_seq=1");

    // A retired cursor exports nothing. Its row stays readable.
    let (status, answer) = post(
        &client,
        "/admin/audit-export/decommission",
        &json!({ "shard": 0 }),
    )
    .await;
    assert_eq!((status, answer["outcome"].clone()), (200, json!("retired")));
    let (status, answer) = post(
        &client,
        "/admin/audit-export/decommission",
        &json!({ "shard": 0 }),
    )
    .await;
    assert_eq!(
        (status, answer["outcome"].clone()),
        (200, json!("already_retired"))
    );
    let (status, _) = post(
        &client,
        "/admin/audit-export/redrive",
        &json!({ "shard": 0, "to_seq": 0 }),
    )
    .await;
    assert_eq!(status, 404, "a retired shard cannot be redriven");
    let (status, answer) = post(
        &client,
        "/admin/audit-export/reactivate",
        &json!({ "shard": 0 }),
    )
    .await;
    assert_eq!(
        (status, answer["outcome"].clone()),
        (200, json!("reactivated"))
    );
    let rows = audit_rows(&client, OP_AUDIT_EXPORT_DECOMMISSION).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[1]["error_summary"], "no-op: shard was already retired");
    let rows = audit_rows(&client, OP_AUDIT_EXPORT_REACTIVATE).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");

    // The lifecycle rows go to the sink after the reactivation.
    wait_records(&sink, |records| {
        records
            .iter()
            .any(|record| record.operation == OP_AUDIT_EXPORT_REACTIVATE)
    })
    .await;
}

/// The builder config of a test exporter that sends to `sink`.
fn export_config(sink: &Arc<Recorder>) -> AuditExportBuilderConfig {
    AuditExportBuilderConfig {
        sink: Some(Arc::clone(sink) as Arc<dyn AuditSink>),
        secret: Some(CallbackSecret::new(b"export-hmac".to_vec())),
        chain_key: Some(CallbackSecret::new(vec![7; 32])),
        batch_size: 2,
        ..AuditExportBuilderConfig::default()
    }
}

/// The runtime config of `config`, as the plugin resolves it.
fn runtime_config(config: &AuditExportBuilderConfig) -> Arc<AuditExportRuntimeConfig> {
    Arc::new(AuditExportRuntimeConfig {
        sink: config.sink.clone().expect("a sink"),
        secret: config.secret.clone().expect("a secret"),
        batch_size: config.effective_batch_size(),
        backoff: config.backoff.clone(),
        lease: config.effective_lease(),
        chain_key: runtime_chain_key(config),
    })
}

/// Start the app with an exporter to `sink`, start one run, and wait until
/// the sink gets its start row.
async fn exporting_app(dir: &std::path::Path, sink: &Arc<Recorder>) -> TestClient {
    let client = TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(super::plugin().audit_export(export_config(sink)))
        .build();
    super::start(
        &client,
        &json!({ "input": "yak", "workflow_id": "export-before" }),
    )
    .await;
    wait_records(sink, |records| {
        records
            .iter()
            .any(|record| record.operation == OP_WORKFLOW_START)
    })
    .await;
    client
}

/// A sink that replaces the first one after the start gets the backlog, as
/// the Postgres exporter reads the process config on each tick.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_sink_gets_the_backlog() {
    let _config = EXPORT_CONFIG.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let first = Arc::new(Recorder::default());
    let client = exporting_app(dir.path(), &first).await;

    let second = Arc::new(Recorder::default());
    set_global_audit_export_config(Some(runtime_config(&export_config(&second))));
    for n in 0..2 {
        super::start(
            &client,
            &json!({ "input": "yak", "workflow_id": format!("export-after-{n}") }),
        )
        .await;
    }
    let records = wait_records(&second, |records| {
        records
            .iter()
            .filter(|record| record.operation == OP_WORKFLOW_START)
            .count()
            >= 2
    })
    .await;
    set_global_audit_export_config(None);
    let seqs: Vec<i64> = records.iter().map(|record| record.seq).collect();
    assert!(
        seqs.windows(2).all(|pair| pair[1] == pair[0] + 1),
        "the second sink gets the backlog in seq order: {seqs:?}"
    );
}

/// A cleared config stops the delivery. The first sink gets no row that was
/// written after the clear.
#[tokio::test(flavor = "multi_thread")]
async fn a_cleared_config_stops_the_delivery() {
    let _config = EXPORT_CONFIG.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(Recorder::default());
    let client = exporting_app(dir.path(), &sink).await;

    set_global_audit_export_config(None);
    // A batch in flight at the clear can still reach the sink once.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let sent = sink.records().len();
    for n in 0..2 {
        super::start(
            &client,
            &json!({ "input": "yak", "workflow_id": format!("export-cleared-{n}") }),
        )
        .await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let records = sink.records();
    assert_eq!(
        records.len(),
        sent,
        "a cleared config sends nothing: {:?}",
        &records[sent..]
    );
    let body = export_status(&client).await;
    assert_eq!(body["sink_configured"], false, "{body}");
}
