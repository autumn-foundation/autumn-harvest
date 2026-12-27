//! `GET /workflows/{id}/archived-history` and its Vantage page on the SQLite
//! plugin.
//!
//! Each test mirrors a test of `tests/archived_history_api_tests.rs`, with a
//! fake archiver of the same shape. Both call the shared shape check of
//! `support/wire_contract.rs`. One more test archives a real run through
//! retention, then reads it back.
//!
//! The plugin takes no keyed codec, so the decode tests store identity
//! envelopes. The read decodes them under the same gate as on Postgres.

// The `#[workflow]` macro reads the unused `_ctx` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use autumn_harvest::WorkflowEvent;
use autumn_harvest::history_export::{
    HistoryExportDocument, HistoryExportRequest, HistoryPayloadPolicy, export_history,
};
use autumn_harvest::payload_codec::{PayloadCodecs, is_codec_envelope};
use autumn_harvest::prelude::*;
use autumn_harvest::retention::{
    ArchiveFetchError, ArchiveFetchFuture, ArchiverFuture, HistoryArchiver, RetentionConfig,
};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::ExecutionId;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::tenant::VerifiedTenant;
use autumn_harvest_sqlite::{AuditFilter, SqliteAuthStore};
use autumn_web::reexports::axum;
use autumn_web::test::{TestApp, TestClient};
use axum::extract::Request;
use axum::middleware::Next;
use serde_json::{Value, json};

use super::wire_contract;

const MARKER: &str = "PLAINTEXT-MARKER-1983";

const DECODE_OP: &str = "payload.decode_read";

/// Returns its input.
#[workflow]
async fn archive_echo(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

// ── The fake archiver ────────────────────────────────────────────────────────

/// How the fake archiver answers a fetch.
#[derive(Clone)]
enum Mode {
    /// Serve the stored documents. An archive adds one.
    Serve,
    /// Use the trait default, which cannot read back.
    WriteOnly,
    /// Fail every fetch.
    Fail,
    /// Answer every fetch with one document, whatever the id.
    Any(Box<HistoryExportDocument>),
}

/// The archiver of one app. A clone shares its documents.
#[derive(Clone)]
struct FakeArchiver {
    mode: Mode,
    docs: Arc<Mutex<HashMap<ExecutionId, HistoryExportDocument>>>,
}

impl FakeArchiver {
    fn new(mode: Mode) -> Self {
        Self {
            mode,
            docs: Arc::default(),
        }
    }

    fn serving(doc: HistoryExportDocument) -> Self {
        let archiver = Self::new(Mode::Serve);
        archiver.docs.lock().unwrap().insert(doc.execution_id, doc);
        archiver
    }

    fn has(&self, exec: ExecutionId) -> bool {
        self.docs.lock().unwrap().contains_key(&exec)
    }
}

impl HistoryArchiver for FakeArchiver {
    fn archive(&self, doc: &HistoryExportDocument) -> ArchiverFuture<'_> {
        self.docs
            .lock()
            .unwrap()
            .insert(doc.execution_id, doc.clone());
        Box::pin(async { Ok(()) })
    }

    fn fetch(&self, execution_id: &ExecutionId) -> ArchiveFetchFuture<'_> {
        let result = match &self.mode {
            Mode::Serve => Ok(self.docs.lock().unwrap().get(execution_id).cloned()),
            Mode::WriteOnly => Err(ArchiveFetchError::Unsupported),
            Mode::Fail => Err(ArchiveFetchError::Backend("bucket unreachable".into())),
            Mode::Any(doc) => Ok(Some((**doc).clone())),
        };
        Box::pin(async move { result })
    }
}

fn doc_with_events(execution_id: ExecutionId, events: Vec<Value>) -> HistoryExportDocument {
    let mut doc = export_history(HistoryExportRequest {
        workflow_name: "archived_wf".to_string(),
        workflow_id: Some("order-42".to_string()),
        queue_name: Some("default".to_string()),
        execution_id,
        shard_id: 0,
        state: "COMPLETED".to_string(),
        events: Vec::new(),
        exported_at: jiff::Timestamp::now(),
        payload_policy: HistoryPayloadPolicy::Full,
        max_bytes: Some(usize::MAX),
        context_headers: None,
        execution_timeout: None,
        deadline_at: None,
        start_provenance: None,
        parent_execution_id: None,
    })
    .unwrap();
    doc.event_count = events.len();
    doc.events = events;
    doc
}

fn plain_event() -> Value {
    serde_json::to_value(WorkflowEvent::WorkflowCompleted {
        output: json!({ "secret": MARKER }),
    })
    .unwrap()
}

/// A payload of the app that has the shape of a codec envelope. The
/// identity codec stores it in an identity envelope. The plugin takes no
/// keyed codec, so this is the envelope that a SQLite read can meet.
fn lookalike() -> Value {
    json!({
        "_harvest_codec_envelope": 1,
        "codec_id": "plain-vendor",
        "data": "cGxhaW4=",
    })
}

/// The stored form of a completion with [`lookalike`] as its output.
fn encoded_event() -> Value {
    PayloadCodecs::default()
        .encode_event(&WorkflowEvent::WorkflowCompleted {
            output: lookalike(),
        })
        .unwrap()
}

// ── The app ──────────────────────────────────────────────────────────────────

fn plugin(dir: &Path) -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![archive_echo])
        .sqlite_path(dir.join("harvest.db"))
        .api("/harvest")
}

fn app(dir: &Path, profile: &str, plugin: HarvestPlugin) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin)
        .build()
}

/// A `dev` app, whose every caller is an admin, with `archiver`.
fn admin_app(dir: &Path, archiver: FakeArchiver) -> TestClient {
    app(dir, "dev", plugin(dir).history_archiver(archiver))
}

/// A `dev` app whose host auth layer binds each caller to `tenant`.
fn tenant_app(dir: &Path, archiver: FakeArchiver, tenant: &'static str) -> TestClient {
    let plugin = plugin(dir).history_archiver(archiver).api_with_auth(
        "/harvest",
        axum::middleware::from_fn(|request: Request, next: Next| next.run(request)),
    );
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(plugin)
        .layer(axum::middleware::from_fn(
            move |mut request: Request, next: Next| async move {
                request
                    .extensions_mut()
                    .insert(VerifiedTenant::new(tenant).unwrap());
                next.run(request).await
            },
        ))
        .build()
}

/// One answer: the status and the body text.
#[derive(Debug)]
struct Answer {
    status: u16,
    text: String,
}

impl Answer {
    fn json(&self) -> Value {
        serde_json::from_str(&self.text).unwrap_or(Value::Null)
    }
}

async fn get(client: &TestClient, path: &str) -> Answer {
    let response = client.get(&format!("/harvest{path}")).send().await;
    Answer {
        status: response.status.as_u16(),
        text: String::from_utf8_lossy(&response.body).into_owned(),
    }
}

fn api_path(id: &ExecutionId) -> String {
    format!("/workflows/{id}/archived-history")
}

fn ui_path(id: &ExecutionId) -> String {
    format!("/ui/workflows/{id}/archived-history")
}

/// The `payload.decode_read` audit rows of `exec`.
async fn decode_audit_rows(client: &TestClient, exec: &ExecutionId) -> Vec<Value> {
    let rows = get(client, &format!("/admin/audit?operation={DECODE_OP}")).await;
    assert_eq!(rows.status, 200, "{rows:?}");
    rows.json()
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|row| row["target_id"] == exec.to_string())
        .collect()
}

// ── The route ────────────────────────────────────────────────────────────────

/// Mirrors `unauthenticated_request_is_blocked`.
#[tokio::test(flavor = "multi_thread")]
async fn unauthenticated_request_is_blocked() {
    let dir = tempfile::tempdir().unwrap();
    let id = ExecutionId::new();
    let archiver = FakeArchiver::serving(doc_with_events(id, vec![plain_event()]));
    let client = app(
        dir.path(),
        "test",
        plugin(dir.path()).history_archiver(archiver),
    );
    let api = get(&client, &api_path(&id)).await;
    assert_eq!(api.status, 401, "{api:?}");
    let ui = get(&client, &ui_path(&id)).await;
    assert_ne!(ui.status, 200, "the page needs admin too: {ui:?}");
    assert!(!ui.text.contains(MARKER), "{ui:?}");
}

/// Mirrors `archived_history_is_served`.
#[tokio::test(flavor = "multi_thread")]
async fn archived_history_is_served() {
    let dir = tempfile::tempdir().unwrap();
    let id = ExecutionId::new();
    let client = admin_app(
        dir.path(),
        FakeArchiver::serving(doc_with_events(id, vec![plain_event()])),
    );
    let answer = get(&client, &api_path(&id)).await;
    assert_eq!(answer.status, 200, "{answer:?}");
    let json = answer.json();
    assert_eq!(json["execution_id"], id.to_string());
    assert_eq!(json["workflow_name"], "archived_wf");
    assert_eq!(json["schema"], "autumn-harvest.history-export");
    assert_eq!(json["events"][0]["type"], "WorkflowCompleted");
    assert_eq!(json["events"][0]["data"]["output"]["secret"], MARKER);
    wire_contract::archived_history_shape(&json, &id.to_string(), 1);
}

/// Mirrors `a_run_missing_from_the_archive_is_not_found`.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_missing_from_the_archive_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(
        dir.path(),
        FakeArchiver::serving(doc_with_events(ExecutionId::new(), vec![])),
    );
    let answer = get(&client, &api_path(&ExecutionId::new())).await;
    assert_eq!(answer.status, 404, "{answer:?}");
}

/// Mirrors `no_archiver_is_service_unavailable`.
#[tokio::test(flavor = "multi_thread")]
async fn no_archiver_is_service_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev", plugin(dir.path()));
    let answer = get(&client, &api_path(&ExecutionId::new())).await;
    assert_eq!(answer.status, 503, "{answer:?}");
    assert!(answer.text.contains("archiver"), "{answer:?}");
}

/// Mirrors `a_write_only_archiver_is_service_unavailable`.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_only_archiver_is_service_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path(), FakeArchiver::new(Mode::WriteOnly));
    let answer = get(&client, &api_path(&ExecutionId::new())).await;
    assert_eq!(answer.status, 503, "{answer:?}");
}

/// Mirrors `a_store_failure_is_service_unavailable`.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_failure_is_service_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path(), FakeArchiver::new(Mode::Fail));
    let answer = get(&client, &api_path(&ExecutionId::new())).await;
    assert_eq!(answer.status, 503, "{answer:?}");
    assert!(answer.text.contains("bucket unreachable"), "{answer:?}");
}

/// Mirrors `an_invalid_id_is_a_bad_request`.
#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_id_is_a_bad_request() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev", plugin(dir.path()));
    let answer = get(&client, "/workflows/not-a-uuid/archived-history").await;
    assert_eq!(answer.status, 400, "{answer:?}");
}

/// Mirrors `payloads_decode_under_the_read_path_gate`. The decode writes
/// one audit row with no payload in it.
// `{id}` is a route template, not a format argument.
#[allow(clippy::literal_string_with_formatting_args)]
#[tokio::test(flavor = "multi_thread")]
async fn payloads_decode_under_the_read_path_gate() {
    let dir = tempfile::tempdir().unwrap();
    let id = ExecutionId::new();
    let archiver = FakeArchiver::serving(doc_with_events(id, vec![encoded_event()]));
    let client = app(
        dir.path(),
        "dev",
        plugin(dir.path())
            .history_archiver(archiver)
            .decode_payloads_on_read(),
    );
    let answer = get(&client, &api_path(&id)).await;
    assert_eq!(answer.status, 200, "{answer:?}");
    let json = answer.json();
    assert_eq!(json["events"][0]["data"]["output"], lookalike());
    assert_eq!(
        json["size_limit"]["actual_bytes"],
        answer.text.len(),
        "the size field states the decoded document"
    );
    wire_contract::archived_history_shape(&json, &id.to_string(), 1);
    let rows = decode_audit_rows(&client, &id).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(
        rows[0]["route_or_command"],
        "GET /workflows/{id}/archived-history"
    );
    assert!(!rows[0].to_string().contains("cGxhaW4="), "{rows:?}");
}

/// Mirrors `payloads_stay_encoded_when_decode_on_read_is_off`.
#[tokio::test(flavor = "multi_thread")]
async fn payloads_stay_encoded_when_decode_on_read_is_off() {
    let dir = tempfile::tempdir().unwrap();
    let id = ExecutionId::new();
    let client = admin_app(
        dir.path(),
        FakeArchiver::serving(doc_with_events(id, vec![encoded_event()])),
    );
    let answer = get(&client, &api_path(&id)).await;
    assert_eq!(answer.status, 200, "{answer:?}");
    let json = answer.json();
    let output = &json["events"][0]["data"]["output"];
    assert!(is_codec_envelope(output), "{output}");
    assert_ne!(output, &lookalike(), "the stored envelope is served");
    assert_eq!(decode_audit_rows(&client, &id).await, Vec::<Value>::new());
}

/// An archive document whose `execution_id` is not the requested run is
/// refused, as on Postgres. Its events never reach the caller.
#[tokio::test(flavor = "multi_thread")]
async fn an_archive_of_another_run_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let requested = ExecutionId::new();
    let other = doc_with_events(ExecutionId::new(), vec![plain_event()]);
    let client = admin_app(dir.path(), FakeArchiver::new(Mode::Any(Box::new(other))));
    let api = get(&client, &api_path(&requested)).await;
    assert_eq!(api.status, 503, "{api:?}");
    assert!(!api.text.contains(MARKER), "{api:?}");
    assert!(api.text.contains("another run"), "{api:?}");
    let ui = get(&client, &ui_path(&requested)).await;
    assert_eq!(ui.status, 503, "{ui:?}");
    assert!(!ui.text.contains(MARKER), "{ui:?}");
}

// ── Tenancy ──────────────────────────────────────────────────────────────────

fn doc_of_tenant(id: ExecutionId, tenant: Option<&str>) -> HistoryExportDocument {
    let mut doc = doc_with_events(id, vec![plain_event()]);
    doc.tenant = tenant.map(ToOwned::to_owned);
    doc
}

/// Mirrors `a_tenant_bound_caller_reads_only_its_own_archives`.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_bound_caller_reads_only_its_own_archives() {
    for (tenant, expected) in [(Some("acme"), 200), (Some("globex"), 404), (None, 404)] {
        let dir = tempfile::tempdir().unwrap();
        let id = ExecutionId::new();
        let client = tenant_app(
            dir.path(),
            FakeArchiver::serving(doc_of_tenant(id, tenant)),
            "acme",
        );
        let answer = get(&client, &api_path(&id)).await;
        assert_eq!(answer.status, expected, "archive of {tenant:?}: {answer:?}");
        if expected == 200 {
            let json = answer.json();
            wire_contract::archived_history_shape(&json, &id.to_string(), 1);
            assert_eq!(json["tenant"], "acme", "{answer:?}");
        } else {
            assert!(!answer.text.contains(MARKER), "{answer:?}");
        }
    }
}

/// The `error_summary` of each `authz.deny` row in the Harvest file.
fn deny_summaries(dir: &Path) -> Vec<String> {
    SqliteAuthStore::open(dir.join("harvest.db"))
        .unwrap()
        .list_audit(&AuditFilter {
            operation: Some("authz.deny".to_owned()),
            limit: 500,
            ..AuditFilter::default()
        })
        .unwrap()
        .into_iter()
        .map(|row| row.error_summary.unwrap_or_default())
        .collect()
}

/// Mirrors `a_refused_archive_writes_one_deny_row`.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_archive_writes_one_deny_row() {
    for (tenant, denied) in [(Some("acme"), 0), (Some("globex"), 1), (None, 1)] {
        let dir = tempfile::tempdir().unwrap();
        let id = ExecutionId::new();
        let client = tenant_app(
            dir.path(),
            FakeArchiver::serving(doc_of_tenant(id, tenant)),
            "acme",
        );
        let answer = get(&client, &api_path(&id)).await;
        let summaries = deny_summaries(dir.path());
        assert_eq!(
            summaries.len(),
            denied,
            "archive of {tenant:?}: {summaries:?}"
        );
        if denied == 1 {
            assert_eq!(answer.status, 404, "{answer:?}");
            assert!(
                summaries[0].contains("archive belongs to another tenant"),
                "{summaries:?}"
            );
            assert!(!answer.text.contains("globex"), "{answer:?}");
        }
    }
}

/// Mirrors `a_missing_archive_writes_no_deny_row`.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_archive_writes_no_deny_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = tenant_app(
        dir.path(),
        FakeArchiver::serving(doc_of_tenant(ExecutionId::new(), Some("acme"))),
        "acme",
    );
    let answer = get(&client, &api_path(&ExecutionId::new())).await;
    assert_eq!(answer.status, 404, "{answer:?}");
    assert_eq!(deny_summaries(dir.path()), Vec::<String>::new());
}

/// Mirrors `an_unbound_admin_reads_the_archive_of_any_tenant`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unbound_admin_reads_the_archive_of_any_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let id = ExecutionId::new();
    let client = admin_app(
        dir.path(),
        FakeArchiver::serving(doc_of_tenant(id, Some("globex"))),
    );
    let answer = get(&client, &api_path(&id)).await;
    assert_eq!(answer.status, 200, "{answer:?}");
    assert_eq!(answer.json()["tenant"], "globex", "{answer:?}");
}

// ── Vantage ──────────────────────────────────────────────────────────────────

/// Mirrors `vantage_shows_the_archived_history`.
#[tokio::test(flavor = "multi_thread")]
async fn vantage_shows_the_archived_history() {
    let dir = tempfile::tempdir().unwrap();
    let id = ExecutionId::new();
    let client = admin_app(
        dir.path(),
        FakeArchiver::serving(doc_with_events(id, vec![plain_event()])),
    );
    let page = get(&client, &ui_path(&id)).await;
    assert_eq!(page.status, 200, "{page:?}");
    let html = &page.text;
    assert!(html.contains("Archived history"), "page title");
    assert!(html.contains("archived_wf"), "workflow name");
    assert!(html.contains("order-42"), "workflow id");
    assert!(html.contains("WorkflowCompleted"), "event type");
    assert!(html.contains(MARKER), "event data");
    assert!(!html.contains("<script"), "Vantage pages carry no script");
}

/// Mirrors `vantage_reports_a_missing_archive`.
#[tokio::test(flavor = "multi_thread")]
async fn vantage_reports_a_missing_archive() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(
        dir.path(),
        FakeArchiver::serving(doc_with_events(ExecutionId::new(), vec![])),
    );
    let page = get(&client, &ui_path(&ExecutionId::new())).await;
    assert_eq!(page.status, 404, "{page:?}");
}

/// Mirrors `vantage_reports_no_archiver`.
#[tokio::test(flavor = "multi_thread")]
async fn vantage_reports_no_archiver() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev", plugin(dir.path()));
    let page = get(&client, &ui_path(&ExecutionId::new())).await;
    assert_eq!(page.status, 503, "{page:?}");
}

/// Mirrors `vantage_escapes_event_data`.
#[tokio::test(flavor = "multi_thread")]
async fn vantage_escapes_event_data() {
    let dir = tempfile::tempdir().unwrap();
    let id = ExecutionId::new();
    let event = serde_json::to_value(WorkflowEvent::WorkflowCompleted {
        output: json!({ "html": "<img src=x onerror=alert(1)>" }),
    })
    .unwrap();
    let client = admin_app(
        dir.path(),
        FakeArchiver::serving(doc_with_events(id, vec![event])),
    );
    let page = get(&client, &ui_path(&id)).await;
    assert_eq!(page.status, 200, "{page:?}");
    assert!(!page.text.contains("<img src=x"), "event data is escaped");
}

/// Mirrors `vantage_caps_a_long_history`.
#[tokio::test(flavor = "multi_thread")]
async fn vantage_caps_a_long_history() {
    let dir = tempfile::tempdir().unwrap();
    let id = ExecutionId::new();
    let events = (0..1001).map(|_| plain_event()).collect();
    let client = admin_app(
        dir.path(),
        FakeArchiver::serving(doc_with_events(id, events)),
    );
    let page = get(&client, &ui_path(&id)).await;
    assert_eq!(page.status, 200, "{page:?}");
    assert!(
        page.text.contains("first 1000 events"),
        "the page says it is capped"
    );
    assert_eq!(
        page.text.matches("view payload").count(),
        1000,
        "1000 rows render"
    );
}

/// The run page of a run that is not in the file links an admin to its
/// archive, as the Postgres hint does.
#[tokio::test(flavor = "multi_thread")]
async fn vantage_links_a_missing_run_to_its_archive() {
    let dir = tempfile::tempdir().unwrap();
    let id = ExecutionId::new();
    let client = admin_app(
        dir.path(),
        FakeArchiver::serving(doc_with_events(id, vec![plain_event()])),
    );
    let page = get(&client, &format!("/ui/workflows/{id}")).await;
    assert_eq!(page.status, 404, "{page:?}");
    assert!(
        page.text
            .contains(&format!("href=\"{id}/archived-history\"")),
        "{page:?}"
    );
    let other = tempfile::tempdir().unwrap();
    let without = app(other.path(), "dev", plugin(other.path()));
    let page = get(&without, &format!("/ui/workflows/{}", ExecutionId::new())).await;
    assert_eq!(page.status, 404, "{page:?}");
    assert!(!page.text.contains("archived-history"), "{page:?}");
}

// ── A run that retention archived ────────────────────────────────────────────

/// Wait until `path` answers `done`.
async fn eventually(client: &TestClient, path: &str, done: impl Fn(&Answer) -> bool) -> Answer {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let answer = get(client, path).await;
        if done(&answer) {
            return answer;
        }
        assert!(Instant::now() < deadline, "timed out on {path}: {answer:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Retention archives a finished run and removes it from the file. The
/// route then serves the archive, and the document replays clean.
#[tokio::test(flavor = "multi_thread")]
async fn the_route_serves_a_run_that_retention_archived() {
    let dir = tempfile::tempdir().unwrap();
    let archiver = FakeArchiver::new(Mode::Serve);
    let client = app(
        dir.path(),
        "dev",
        plugin(dir.path())
            .retention(RetentionConfig {
                max_age_secs: Some(1),
                tick_interval_secs: 3600,
                ..RetentionConfig::default()
            })
            .history_archiver(archiver.clone()),
    );
    let response = client
        .post("/harvest/workflows/archive_echo/start")
        .json(&json!({ "input": { "n": 7 } }))
        .send()
        .await;
    response.assert_status(201);
    let exec: ExecutionId = response.json::<Value>()["execution_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    eventually(&client, &format!("/workflows/{exec}"), |answer| {
        answer.status == 200 && answer.json()["execution"]["state"] == "COMPLETED"
    })
    .await;
    // The age counts on the real clock, from the close of the run.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    client
        .post("/harvest/admin/retention/run-now")
        .send()
        .await
        .assert_ok();
    eventually(&client, &format!("/workflows/{exec}"), |answer| {
        answer.status == 404
    })
    .await;
    assert!(archiver.has(exec), "retention archived the run");

    let answer = get(&client, &api_path(&exec)).await;
    assert_eq!(answer.status, 200, "{answer:?}");
    let json = answer.json();
    let events = json["events"].as_array().map_or(0, Vec::len);
    assert!(events >= 2, "{answer:?}");
    wire_contract::archived_history_shape(&json, &exec.to_string(), events);
    assert_eq!(json["workflow_name"], "archive_echo", "{answer:?}");
    assert_eq!(json["status"]["state"], "COMPLETED", "{answer:?}");
    let report = WorkflowReplayer::new()
        .register(vec![archive_echo_info()])
        .replay_from_json(&answer.text)
        .await
        .unwrap();
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );

    let page = get(&client, &format!("/ui/workflows/{exec}")).await;
    assert_eq!(page.status, 404, "{page:?}");
    assert!(page.text.contains("archived-history"), "{page:?}");
    let page = get(&client, &ui_path(&exec)).await;
    assert_eq!(page.status, 200, "{page:?}");
    assert!(page.text.contains("archive_echo"), "{page:?}");
}
