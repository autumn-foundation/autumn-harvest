//! Read-path payload decode on the SQLite plugin.
//!
//! Each test mirrors a test of the Postgres `read_path_decode_integration.rs`.
//! The envelopes come from the engine. The identity codec wraps a payload
//! that has the shape of a codec envelope, so the stored row holds an
//! identity envelope. Another test reads a file that an embedder wrote with
//! a codec that the plugin does not have.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// Returns its input.
#[workflow]
async fn mirror(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Returns its input, as an MCP task.
#[workflow(mcp, description = "Returns its input")]
async fn mcp_mirror(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// A payload of the app that has the shape of a codec envelope. The
/// identity codec stores it in an identity envelope.
fn lookalike() -> Value {
    json!({
        "_harvest_codec_envelope": 1,
        "codec_id": "plain-vendor",
        "data": "cGxhaW4=",
    })
}

/// The read of [`lookalike`] from a codec column for an admin.
///
/// The column read removes the identity layer, then decodes the value
/// again, as the Postgres `decode_column_lossy` does (issue #2054). The
/// lookalike names a codec that the plugin does not have, so the second
/// pass gives a marker, on both backends.
fn lookalike_column_read() -> Value {
    json!({
        "_harvest_undecodable": { "codec_id": "plain-vendor", "reason": "unknown_codec" }
    })
}

const DECODE_OP: &str = "payload.decode_read";

fn plugin(harvest_file: &Path) -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![mirror, mcp_mirror])
        .sqlite_path(harvest_file)
        .api("/harvest")
}

fn app(dir: &Path, profile: &str, plugin: HarvestPlugin) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin)
        .build()
}

fn harvest_file(dir: &Path) -> std::path::PathBuf {
    dir.join("harvest.db")
}

/// One answer: the status and the JSON body.
#[derive(Debug)]
struct Answer {
    status: u16,
    body: Value,
}

async fn get(client: &TestClient, path: &str) -> Answer {
    let response = client.get(&format!("/harvest{path}")).send().await;
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

/// Start `mirror` with `input`, wait for `COMPLETED` and return the id.
///
/// The wait reads the handle, not a route, so it writes no audit row.
async fn completed(client: &TestClient, input: &Value) -> String {
    let response = client
        .post("/harvest/workflows/mirror/start")
        .json(&json!({ "input": input }))
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 201);
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    let exec = body["execution_id"].as_str().unwrap().to_owned();
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let described = handle.describe(exec.parse().unwrap()).await.unwrap();
        if described.summary.state.value().map(String::as_str) == Some("COMPLETED") {
            return exec;
        }
        assert!(Instant::now() < deadline, "timed out: {described:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The `payload.decode_read` audit rows of `exec`, oldest first.
async fn decode_audit_rows(client: &TestClient, exec: &str) -> Vec<Value> {
    let rows = get(client, &format!("/admin/audit?operation={DECODE_OP}")).await;
    assert_eq!(rows.status, 200, "{rows:?}");
    let mut rows: Vec<Value> = rows
        .body
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|row| row["target_id"] == exec)
        .collect();
    rows.reverse();
    rows
}

/// The stored identity envelope of [`lookalike`].
fn assert_stored_envelope(value: &Value) {
    let envelope = &value["_harvest_codec_envelope"];
    assert_eq!(envelope["codec_id"], json!("identity"), "{value}");
    assert!(envelope["data"].is_string(), "{value}");
}

async fn assert_replays(client: &TestClient, exec: &str) {
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let events = handle.history(exec.parse().unwrap()).await.unwrap();
    let report = WorkflowReplayer::new()
        .register(vec![mirror_info()])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Run `mirror` to its end in an embedder runtime that writes with
/// `codecs`. The runtime closes before the plugin opens the file.
async fn embedder_run(file: &Path, codecs: PayloadCodecs, input: Value) -> String {
    let mut runtime = autumn_harvest_sqlite::SqliteRuntime::open(file).unwrap();
    runtime.set_payload_codecs(codecs).unwrap();
    runtime.register_workflow(&mirror_info());
    let exec = runtime.start_workflow("mirror", input).unwrap();
    runtime.run_until_blocked(exec).await.unwrap();
    exec.to_string()
}

// ── Flag off ────────────────────────────────────────────────────────────────

/// AC1: with the flag off, each read carries the stored envelope and
/// writes no audit row.
#[tokio::test(flavor = "multi_thread")]
async fn responses_carry_the_stored_envelopes_when_the_flag_is_off() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev", plugin(&harvest_file(dir.path())));
    let exec = completed(&client, &lookalike()).await;

    let described = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(described.status, 200, "{described:?}");
    assert_stored_envelope(&described.body["history"][0]["data"]["input"]);
    // The run columns escape the lookalike in an identity envelope, as the
    // Postgres `encode_column` does with column encoding off.
    assert_stored_envelope(&described.body["execution"]["input"]);
    assert_stored_envelope(&described.body["execution"]["output"]);
    let result = get(&client, &format!("/workflows/{exec}/result")).await;
    assert_eq!(result.status, 200, "{result:?}");
    assert_stored_envelope(&result.body["output"]);
    let history = get(&client, &format!("/workflows/{exec}/history")).await;
    assert_stored_envelope(&history.body["events"][0]["data"]["input"]);
    let export = get(&client, &format!("/workflows/{exec}/history/export")).await;
    assert_eq!(export.status, 200, "{export:?}");
    assert!(
        !export.body.to_string().contains("plain-vendor"),
        "{export:?}"
    );
    assert_eq!(decode_audit_rows(&client, &exec).await, Vec::<Value>::new());
    assert_replays(&client, &exec).await;
}

// ── Flag on ─────────────────────────────────────────────────────────────────

/// AC4: describe and the history page decode for an admin. Each request
/// that decodes writes one audit row with no payload in it.
#[tokio::test(flavor = "multi_thread")]
async fn describe_and_history_pages_emit_decoded_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(
        dir.path(),
        "dev",
        plugin(&harvest_file(dir.path())).decode_payloads_on_read(),
    );
    let exec = completed(&client, &lookalike()).await;

    let described = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(described.status, 200, "{described:?}");
    assert_eq!(described.body["history"][0]["data"]["input"], lookalike());
    assert_eq!(
        described.body["execution"]["input"],
        lookalike_column_read()
    );
    assert_eq!(
        described.body["execution"]["output"],
        lookalike_column_read()
    );
    let rows = decode_audit_rows(&client, &exec).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["route_or_command"], "GET /workflows/{id}");

    let history = get(&client, &format!("/workflows/{exec}/history")).await;
    assert_eq!(history.status, 200, "{history:?}");
    assert_eq!(history.body["events"][0]["data"]["input"], lookalike());
    let rows = decode_audit_rows(&client, &exec).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[1]["route_or_command"], "GET /workflows/{id}/history");
    for row in &rows {
        assert!(!row.to_string().contains("plain-vendor"), "{row}");
        assert_eq!(row["status"], "succeeded", "{row}");
    }
    assert_replays(&client, &exec).await;
}

/// AC3: the export decodes under `payload_policy=full` and writes one audit
/// row. A redacted export never decodes and writes none.
#[tokio::test(flavor = "multi_thread")]
async fn history_export_decodes_under_full_and_skips_under_redacted() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(
        dir.path(),
        "dev",
        plugin(&harvest_file(dir.path())).decode_payloads_on_read(),
    );
    let exec = completed(&client, &lookalike()).await;

    let redacted = get(
        &client,
        &format!("/workflows/{exec}/history/export?payload_policy=redacted"),
    )
    .await;
    assert_eq!(redacted.status, 200, "{redacted:?}");
    assert!(!redacted.body.to_string().contains("plain-vendor"));
    assert_eq!(decode_audit_rows(&client, &exec).await, Vec::<Value>::new());

    let full = get(
        &client,
        &format!("/workflows/{exec}/history/export?payload_policy=full"),
    )
    .await;
    assert_eq!(full.status, 200, "{full:?}");
    assert!(full.body.to_string().contains("plain-vendor"), "{full:?}");
    let rows = decode_audit_rows(&client, &exec).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(
        rows[0]["route_or_command"],
        "GET /workflows/{id}/history/export"
    );
}

/// A read that meets no envelope writes no audit row.
#[tokio::test(flavor = "multi_thread")]
async fn no_audit_row_when_no_envelopes_present() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(
        dir.path(),
        "dev",
        plugin(&harvest_file(dir.path())).decode_payloads_on_read(),
    );
    let exec = completed(&client, &json!({ "n": 1 })).await;
    assert_eq!(
        get(&client, &format!("/workflows/{exec}")).await.status,
        200
    );
    let history = get(&client, &format!("/workflows/{exec}/history")).await;
    assert_eq!(
        history.body["events"][0]["data"]["input"],
        json!({ "n": 1 })
    );
    assert_eq!(decode_audit_rows(&client, &exec).await, Vec::<Value>::new());
}

/// A caller that is not an admin gets the stored envelope on an ungated
/// route, even with the flag on.
#[tokio::test(flavor = "multi_thread")]
async fn non_admin_request_on_ungated_route_receives_encoded_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let file = harvest_file(dir.path());
    let exec = embedder_run(&file, PayloadCodecs::default(), lookalike()).await;
    let client = app(dir.path(), "test", plugin(&file).decode_payloads_on_read());
    let described = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(described.status, 200, "{described:?}");
    assert_stored_envelope(&described.body["history"][0]["data"]["input"]);
    assert_stored_envelope(&described.body["execution"]["input"]);
    assert_stored_envelope(&described.body["execution"]["output"]);
    let result = get(&client, &format!("/workflows/{exec}/result")).await;
    assert_stored_envelope(&result.body["output"]);
    let history = get(&client, &format!("/workflows/{exec}/history")).await;
    assert_stored_envelope(&history.body["events"][0]["data"]["input"]);
}

/// The result route decodes the output for an admin with the flag on, and
/// writes one audit row, as the Postgres `respond_with_workflow_result`
/// does. The Rust handle decodes the output with its own codecs. Its decode
/// is strict, so it removes the identity layer only.
#[tokio::test(flavor = "multi_thread")]
async fn the_result_route_decodes_the_output_for_an_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(
        dir.path(),
        "dev",
        plugin(&harvest_file(dir.path())).decode_payloads_on_read(),
    );
    let exec = completed(&client, &lookalike()).await;
    let result = get(&client, &format!("/workflows/{exec}/result")).await;
    assert_eq!(result.status, 200, "{result:?}");
    assert_eq!(result.body["output"], lookalike_column_read(), "{result:?}");
    let rows = decode_audit_rows(&client, &exec).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["route_or_command"], "GET /workflows/{id}/result");
    assert!(!rows[0].to_string().contains("plain-vendor"), "{rows:?}");

    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let typed = handle.result(exec.parse().unwrap()).await.unwrap();
    assert_eq!(typed.output, Some(lookalike()));
}

// ── A codec that the plugin does not have ───────────────────────────────────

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

/// A bad envelope degrades to a marker for its field. The read still
/// answers `200`, and it writes its audit row.
#[tokio::test(flavor = "multi_thread")]
async fn bad_envelope_degrades_per_field_response_still_200_with_marker() {
    let dir = tempfile::tempdir().unwrap();
    let file = harvest_file(dir.path());
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs.set_column_encoding(true);
    let exec = embedder_run(&file, codecs, json!({ "secret": "plain-hunter2" })).await;
    let client = app(dir.path(), "dev", plugin(&file).decode_payloads_on_read());
    let described = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(described.status, 200, "{described:?}");
    let input = &described.body["history"][0]["data"]["input"];
    assert_eq!(
        input["_harvest_undecodable"]["codec_id"],
        json!("reverse"),
        "{input}"
    );
    // The embedder encoded the run columns too, so no part of the body
    // holds the plaintext. Each column degrades to its own marker.
    let body = described.body.to_string();
    assert!(!body.contains("plain-hunter2"), "{body}");
    for column in ["input", "output"] {
        assert_eq!(
            described.body["execution"][column]["_harvest_undecodable"]["codec_id"],
            json!("reverse"),
            "{column}: {body}"
        );
    }
    let rows = decode_audit_rows(&client, &exec).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
}

/// Twin of `export_headers_leaves_out_an_envelope_the_decoder_cannot_read`.
/// An embedder stores the run headers under a codec that the plugin does not
/// have. Each export leaves the headers out, so no part of it holds the
/// plaintext.
#[tokio::test(flavor = "multi_thread")]
async fn a_history_export_leaves_out_headers_that_it_cannot_decode() {
    let dir = tempfile::tempdir().unwrap();
    let file = harvest_file(dir.path());
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs.set_column_encoding(true);
    let exec = {
        let mut runtime = autumn_harvest_sqlite::SqliteRuntime::open(&file).unwrap();
        runtime.set_payload_codecs(codecs).unwrap();
        runtime.register_workflow(&mirror_info());
        let headers =
            std::collections::HashMap::from([("tier".to_owned(), "plain-gold".to_owned())]);
        let exec = runtime
            .start_workflow_with_options(
                "mirror",
                json!({}),
                autumn_harvest_sqlite::StartOptions::new().context_headers(headers),
            )
            .unwrap()
            .exec_id;
        runtime.run_until_blocked(exec).await.unwrap();
        exec.to_string()
    };
    let stored: String = rusqlite::Connection::open(&file)
        .unwrap()
        .query_row(
            "SELECT context_headers FROM harvest_executions WHERE exec_id = ?1",
            [&exec],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!stored.contains("plain-gold"), "{stored}");

    let client = app(dir.path(), "dev", plugin(&file).decode_payloads_on_read());
    for policy in ["full", "redacted"] {
        let export = get(
            &client,
            &format!("/workflows/{exec}/history/export?payload_policy={policy}"),
        )
        .await;
        assert_eq!(export.status, 200, "{policy}: {export:?}");
        assert!(
            export.body["context_headers"].is_null(),
            "{policy}: {export:?}"
        );
        assert!(
            !export.body.to_string().contains("plain-gold"),
            "{policy}: {export:?}"
        );
    }
}

// ── Replay diagnosis ────────────────────────────────────────────────────────

async fn post_diagnosis(client: &TestClient, exec: &str) -> Answer {
    let response = client
        .post(&format!("/harvest/workflows/{exec}/replay-diagnosis"))
        .send()
        .await;
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

/// With the flag on, the diagnosis decodes the history as a drive does,
/// replays it clean and writes one audit row.
#[tokio::test(flavor = "multi_thread")]
async fn a_diagnosis_with_the_flag_on_decodes_and_writes_an_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(
        dir.path(),
        "dev",
        plugin(&harvest_file(dir.path())).decode_payloads_on_read(),
    );
    let exec = completed(&client, &lookalike()).await;
    let diagnosis = post_diagnosis(&client, &exec).await;
    assert_eq!(diagnosis.status, 200, "{diagnosis:?}");
    assert_eq!(diagnosis.body["diagnosis"], "clean", "{diagnosis:?}");
    let rows = decode_audit_rows(&client, &exec).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(
        rows[0]["route_or_command"],
        "POST /workflows/{id}/replay-diagnosis"
    );
}

/// With the flag off, a history under a codec that the identity codec
/// cannot read is the Postgres `410`. It writes no audit row.
#[tokio::test(flavor = "multi_thread")]
async fn a_diagnosis_with_the_flag_off_is_an_honest_410_on_an_encoded_history() {
    let dir = tempfile::tempdir().unwrap();
    let file = harvest_file(dir.path());
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs.set_column_encoding(true);
    let exec = embedder_run(&file, codecs, json!({ "secret": "plain-hunter2" })).await;
    let client = app(dir.path(), "dev", plugin(&file));
    let diagnosis = post_diagnosis(&client, &exec).await;
    assert_eq!(diagnosis.status, 410, "{diagnosis:?}");
    assert!(
        !diagnosis.body.to_string().contains("plain-hunter2"),
        "{diagnosis:?}"
    );
    assert_eq!(decode_audit_rows(&client, &exec).await, Vec::<Value>::new());
}

// ── Vantage run page ────────────────────────────────────────────────────────

/// The HTML of the run page of `exec`.
async fn run_page(client: &TestClient, exec: &str) -> String {
    let response = client
        .get(&format!("/harvest/ui/workflows/{exec}"))
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 200);
    String::from_utf8_lossy(&response.body).into_owned()
}

/// Twin of the Postgres `workflow_detail_ui_renders_decoded_input`.
///
/// For an admin with the flag on, the run page decodes the input, the
/// output and the event data that it shows. It writes one audit row with
/// the source `ui`.
#[tokio::test(flavor = "multi_thread")]
async fn workflow_detail_ui_renders_decoded_input() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(
        dir.path(),
        "dev",
        plugin(&harvest_file(dir.path())).decode_payloads_on_read(),
    );
    let exec = completed(&client, &lookalike()).await;
    let page = run_page(&client, &exec).await;
    // The input and the output cards hold the marker of the column read.
    // The history holds the lookalike. No stored identity envelope is left.
    assert!(page.contains("_harvest_undecodable"), "{page}");
    assert!(page.contains("plain-vendor"), "{page}");
    assert!(!page.contains("identity"), "{page}");
    let rows = decode_audit_rows(&client, &exec).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["route_or_command"], "GET /ui/workflows/{id}");
    assert_eq!(rows[0]["source"], "ui", "{rows:?}");
    assert!(!rows[0].to_string().contains("plain-vendor"), "{rows:?}");
    assert_replays(&client, &exec).await;
}

/// With the flag off, the run page shows the stored envelopes and writes no
/// audit row.
#[tokio::test(flavor = "multi_thread")]
async fn workflow_detail_ui_shows_the_stored_envelopes_when_the_flag_is_off() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev", plugin(&harvest_file(dir.path())));
    let exec = completed(&client, &lookalike()).await;
    let page = run_page(&client, &exec).await;
    assert!(page.contains("identity"), "{page}");
    assert!(!page.contains("_harvest_undecodable"), "{page}");
    assert!(!page.contains("plain-vendor"), "{page}");
    assert_eq!(decode_audit_rows(&client, &exec).await, Vec::<Value>::new());
}

// ── MCP tasks ───────────────────────────────────────────────────────────────

#[cfg(feature = "mcp")]
mod mcp_tasks {
    use super::*;
    use autumn_harvest_plugin::mcp_tasks::{CLIENT_CAPABILITIES_META, TASKS_EXTENSION};

    const TASKS: &str = "/harvest/mcp/tasks";

    fn declared() -> Value {
        json!({
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            CLIENT_CAPABILITIES_META: {
                "extensions": {TASKS_EXTENSION: {}},
                "elicitation": {},
            },
        })
    }

    async fn rpc(client: &TestClient, method: &str, params: Value) -> Value {
        let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
        let name_key = if method == "tools/call" {
            "name"
        } else {
            "taskId"
        };
        let mut request = client
            .post(TASKS)
            .header("mcp-protocol-version", "2026-07-28")
            .header("mcp-method", method);
        if let Some(name) = body["params"][name_key].as_str() {
            request = request.header("mcp-name", name);
        }
        let out: Value = request.json(&body).send().await.json();
        assert!(out.get("error").is_none(), "{method}: {out}");
        out["result"].clone()
    }

    /// Start `mcp_mirror` as a task with `input`. Wait for `completed`. Return
    /// the task id and the last `tasks/get` result.
    async fn completed_task(client: &TestClient, input: &Value) -> (String, Value) {
        let created = rpc(
            client,
            "tools/call",
            json!({
                "name": "start_mcp_mirror",
                "arguments": { "body": input },
                "_meta": declared(),
            }),
        )
        .await;
        assert_eq!(created["resultType"], "task", "{created}");
        let task_id = created["taskId"].as_str().unwrap().to_owned();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let task = rpc(
                client,
                "tasks/get",
                json!({ "taskId": task_id, "_meta": declared() }),
            )
            .await;
            if task["status"] == "completed" {
                return (task_id, task);
            }
            assert!(Instant::now() < deadline, "task never completed: {task}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Twin of the Postgres `tasks/get` decode in `load_task_rows`.
    ///
    /// For an admin with the flag on, `tasks/get` decodes the output of the
    /// live run. Each read that decodes writes one `MCP tasks/get` audit row.
    #[tokio::test(flavor = "multi_thread")]
    async fn mcp_tasks_get_decodes_the_output_for_an_admin() {
        let dir = tempfile::tempdir().unwrap();
        let client = app(
            dir.path(),
            "dev",
            plugin(&harvest_file(dir.path()))
                .mcp_tools()
                .mcp_tasks()
                .decode_payloads_on_read(),
        );
        let (task_id, task) = completed_task(&client, &lookalike()).await;
        let text = task.to_string();
        assert!(text.contains("_harvest_undecodable"), "{task}");
        assert!(!text.contains("identity"), "{task}");
        let rows = decode_audit_rows(&client, &task_id).await;
        assert!(!rows.is_empty(), "{rows:?}");
        for row in &rows {
            assert_eq!(row["route_or_command"], "MCP tasks/get", "{row}");
            assert!(!row.to_string().contains("plain-vendor"), "{row}");
        }
    }

    /// With the flag off, `tasks/get` carries the stored output and writes no
    /// audit row.
    #[tokio::test(flavor = "multi_thread")]
    async fn mcp_tasks_get_carries_the_stored_output_when_the_flag_is_off() {
        let dir = tempfile::tempdir().unwrap();
        let client = app(
            dir.path(),
            "dev",
            plugin(&harvest_file(dir.path())).mcp_tools().mcp_tasks(),
        );
        let (task_id, task) = completed_task(&client, &lookalike()).await;
        let text = task.to_string();
        assert!(text.contains("identity"), "{task}");
        assert!(!text.contains("_harvest_undecodable"), "{task}");
        assert_eq!(
            decode_audit_rows(&client, &task_id).await,
            Vec::<Value>::new()
        );
    }
}

// ── Stack ───────────────────────────────────────────────────────────────────

/// Writes [`lookalike`] as its checkpoint and fails on its first call. The
/// retry waits a minute, so the task stays open with its checkpoint.
#[activity(retry = RetryPolicy::fixed(3, Duration::from_secs(60)).with_jitter(autumn_harvest::policy::JitterPolicy::None))]
async fn stack_step(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    if ctx.attempt() == 1 {
        ctx.heartbeat(lookalike())
            .await
            .map_err(|e| e.to_string())?;
        return Err("retry after a checkpoint".to_owned());
    }
    Ok(input)
}

/// Runs [`stack_step`] with its input.
#[workflow]
async fn stack_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&stack_step_info(), input)
        .await
        .map_err(|e| e.to_string())
}

fn stack_plugin(harvest_file: &Path) -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![stack_flow])
        .activities(activities![stack_step])
        .sqlite_path(harvest_file)
        .api("/harvest")
}

/// Start `stack_flow` with [`lookalike`] and wait for its task to hold a
/// checkpoint. The wait reads the file, so it writes no audit row.
async fn backing_off(client: &TestClient, file: &Path) -> String {
    let response = client
        .post("/harvest/workflows/stack_flow/start")
        .json(&json!({ "input": lookalike() }))
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 201);
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    let exec = body["execution_id"].as_str().unwrap().to_owned();
    let raw = rusqlite::Connection::open(file).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let stored: Option<String> = raw
            .query_row(
                "SELECT heartbeat_details FROM harvest_tasks \
                 WHERE exec_id = ?1 AND state = 'PENDING'",
                [&exec],
                |row| row.get(0),
            )
            .unwrap_or(None);
        if stored.is_some() {
            return exec;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for a checkpoint"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Twin of the Postgres stack read with the flag off. The checkpoint is the
/// stored cell, and the input stays out. The read writes no audit row.
#[tokio::test(flavor = "multi_thread")]
async fn the_stack_carries_the_stored_checkpoint_when_the_flag_is_off() {
    let dir = tempfile::tempdir().unwrap();
    let file = harvest_file(dir.path());
    let client = app(dir.path(), "dev", stack_plugin(&file));
    let exec = backing_off(&client, &file).await;

    let stack = get(&client, &format!("/workflows/{exec}/stack")).await;
    assert_eq!(stack.status, 200, "{stack:?}");
    let activity = &stack.body["pending_activities"][0];
    assert_stored_envelope(&activity["heartbeat_details"]);
    assert!(activity["input"].is_null(), "{activity}");
    assert!(
        stack.body.get("inputs_truncated_for_budget").is_none()
            || stack.body["inputs_truncated_for_budget"].is_null(),
        "{stack:?}"
    );
    assert_eq!(decode_audit_rows(&client, &exec).await, Vec::<Value>::new());
}

/// Twin of the Postgres stack read for an admin with the flag on. The
/// checkpoint decodes one layer, and the input decodes as a column. The
/// read writes one audit row with no payload in it.
#[tokio::test(flavor = "multi_thread")]
async fn the_stack_decodes_the_input_and_the_checkpoint_for_an_admin() {
    let dir = tempfile::tempdir().unwrap();
    let file = harvest_file(dir.path());
    let client = app(
        dir.path(),
        "dev",
        stack_plugin(&file).decode_payloads_on_read(),
    );
    let exec = backing_off(&client, &file).await;

    let stack = get(&client, &format!("/workflows/{exec}/stack")).await;
    assert_eq!(stack.status, 200, "{stack:?}");
    let activity = &stack.body["pending_activities"][0];
    assert_eq!(activity["heartbeat_details"], lookalike(), "{activity}");
    assert_eq!(activity["input"], lookalike_column_read(), "{activity}");
    assert_eq!(activity["input_truncated"], false, "{activity}");
    assert_eq!(
        stack.body["inputs_truncated_for_budget"], false,
        "{stack:?}"
    );
    let rows = decode_audit_rows(&client, &exec).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["route_or_command"], "GET /workflows/{id}/stack");
    assert!(!rows[0].to_string().contains("plain-vendor"), "{rows:?}");
}

// ── Stack caps of one activity ──────────────────────────────────────────────

/// The size of the input and the checkpoint of [`wide_step`]. It is over the
/// global caps and under the declared caps.
const WIDE_BYTES: usize = 3 * 1024 * 1024;

/// Declares caps over the global caps. Its first attempt writes a wide
/// checkpoint and fails. The retry waits a minute, so the task stays open.
#[activity(
    retry = RetryPolicy::fixed(3, Duration::from_secs(60)).with_jitter(autumn_harvest::policy::JitterPolicy::None),
    max_input_bytes = "4MiB",
    max_result_bytes = "4MiB"
)]
async fn wide_step(ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    if ctx.attempt() == 1 {
        ctx.heartbeat(json!("c".repeat(WIDE_BYTES)))
            .await
            .map_err(|e| e.to_string())?;
        return Err("retry after a wide checkpoint".to_owned());
    }
    Ok(input)
}

/// Runs [`wide_step`] on [`WIDE_BYTES`] copies of the input text.
#[workflow]
async fn wide_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let unit = input.as_str().unwrap_or_default().repeat(WIDE_BYTES);
    ctx.execute_activity(&wide_step_info(), json!(unit))
        .await
        .map_err(|e| e.to_string())
}

/// Mirrors the Postgres stack projection, which judges each decoded input
/// with `activity_input_cap` and each checkpoint with `activity_result_cap`.
/// The registry test `activity_input_cap_resolves_per_activity_override`
/// covers that rule. An activity that declares a cap over the global cap
/// keeps its full input and checkpoint in the stack.
#[tokio::test(flavor = "multi_thread")]
async fn the_stack_judges_the_input_and_the_checkpoint_with_the_caps_of_the_activity() {
    let dir = tempfile::tempdir().unwrap();
    let file = harvest_file(dir.path());
    let plugin = HarvestPlugin::new()
        .workflows(workflows![wide_flow])
        .activities(activities![wide_step])
        .sqlite_path(&file)
        .api("/harvest")
        .decode_payloads_on_read();
    let client = app(dir.path(), "dev", plugin);
    let response = client
        .post("/harvest/workflows/wide_flow/start")
        .json(&json!({ "input": "i" }))
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 201);
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    let exec = body["execution_id"].as_str().unwrap().to_owned();
    let raw = rusqlite::Connection::open(&file).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let stored: Option<String> = raw
            .query_row(
                "SELECT heartbeat_details FROM harvest_tasks \
                 WHERE exec_id = ?1 AND state = 'PENDING'",
                [&exec],
                |row| row.get(0),
            )
            .unwrap_or(None);
        if stored.is_some() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for a checkpoint"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let stack = get(&client, &format!("/workflows/{exec}/stack")).await;
    assert_eq!(stack.status, 200);
    let activity = &stack.body["pending_activities"][0];
    assert_eq!(activity["input_truncated"], false);
    assert_eq!(activity["input"], json!("i".repeat(WIDE_BYTES)));
    assert_eq!(activity["heartbeat_details_truncated"], false);
    assert_eq!(activity["heartbeat_details"], json!("c".repeat(WIDE_BYTES)));
}
