//! The audit rows of the workflow writes on the SQLite plugin.
//!
//! These tests mirror the Postgres test `terminate_writes_audit_record` and
//! the cancel and terminate handlers of `api/lifecycle.rs`:
//!
//! - A call that stops a run writes one `succeeded` row on the run that it
//!   stopped.
//! - A malformed id writes one `failed` row on the raw id, with the summary
//!   `malformed execution id`.
//! - A call on an unknown run writes one `failed` row on the id, with the
//!   error as its summary.
//!
//! The start, signal, signal-with-start and update-with-start tests mirror
//! the rows of `api/start.rs`, `api/signal_query.rs`, `api/by_id.rs`,
//! `api/signal_with_start.rs` and `api/update_with_start.rs`. Each row
//! keeps the Postgres action, status, target, route, summary, shard and
//! key. One file is one shard, so a Postgres row on a shard names `0`.

use autumn_harvest::audit::{
    OP_WORKFLOW_CANCEL, OP_WORKFLOW_SIGNAL, OP_WORKFLOW_SIGNAL_WITH_START, OP_WORKFLOW_START,
    OP_WORKFLOW_TERMINATE, OP_WORKFLOW_UPDATE_WITH_START,
};
use autumn_harvest::prelude::*;
use autumn_web::test::TestClient;
use serde_json::{Value, json};

/// The actor of each request. The audit rows name it.
const ACTOR: &str = "carol@ops";

async fn post(client: &TestClient, path: &str, body: &Value) -> u16 {
    client
        .post(&format!("/harvest{path}"))
        .header("x-harvest-actor", ACTOR)
        .json(body)
        .send()
        .await
        .status
        .as_u16()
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

/// The rows of `operation` on `target`.
async fn rows_on(client: &TestClient, operation: &str, target: &str) -> Vec<Value> {
    audit_rows(client, operation)
        .await
        .into_iter()
        .filter(|row| row["target_id"] == target)
        .collect()
}

/// Each verb, with its operation and its route.
const VERBS: [(&str, &str, &str); 2] = [
    ("cancel", OP_WORKFLOW_CANCEL, "POST /workflows/{id}/cancel"),
    (
        "terminate",
        OP_WORKFLOW_TERMINATE,
        "POST /workflows/{id}/terminate",
    ),
];

/// A stop writes one succeeded row, keyed on the run that it stopped.
#[tokio::test(flavor = "multi_thread")]
async fn cancel_and_terminate_write_a_succeeded_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    for (verb, operation, route) in VERBS {
        let exec = super::start(
            &client,
            &json!({ "input": "yak", "workflow_id": format!("audit-{verb}") }),
        )
        .await;
        let status = post(
            &client,
            &format!("/workflows/{exec}/{verb}"),
            &json!({ "reason": "operator kill" }),
        )
        .await;
        assert_eq!(status, 202, "{verb}");
        let rows = rows_on(&client, operation, &exec).await;
        assert_eq!(rows.len(), 1, "exactly one {verb} row: {rows:?}");
        let row = &rows[0];
        assert_eq!(row["status"], "succeeded", "{row}");
        assert_eq!(row["actor"], ACTOR, "{row}");
        assert_eq!(row["target_type"], "workflow", "{row}");
        assert_eq!(row["route_or_command"], route, "{row}");
        assert_eq!(row["error_summary"], Value::Null, "{row}");
    }
}

/// A malformed id and an unknown run each write one failed row.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_cancel_or_terminate_writes_a_failed_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let unknown = ExecutionId::new().to_string();
    for (verb, operation, route) in VERBS {
        let status = post(
            &client,
            &format!("/workflows/not-a-uuid/{verb}"),
            &json!({}),
        )
        .await;
        assert_eq!(status, 400, "{verb}");
        let rows = rows_on(&client, operation, "not-a-uuid").await;
        assert_eq!(rows.len(), 1, "{verb}: {rows:?}");
        assert_eq!(rows[0]["status"], "failed");
        assert_eq!(rows[0]["error_summary"], "malformed execution id");
        assert_eq!(rows[0]["route_or_command"], route);

        let status = post(&client, &format!("/workflows/{unknown}/{verb}"), &json!({})).await;
        assert_eq!(status, 404, "{verb}");
        let rows = rows_on(&client, operation, &unknown).await;
        assert_eq!(rows.len(), 1, "{verb}: {rows:?}");
        assert_eq!(rows[0]["status"], "failed");
        assert!(
            rows[0]["error_summary"]
                .as_str()
                .is_some_and(|summary| !summary.is_empty()),
            "{verb}: {rows:?}"
        );
        assert_eq!(rows[0]["actor"], ACTOR);
    }
}

/// The by-id cancel delegates to the execution route, so it writes the
/// same row, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_by_id_writes_the_execution_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let exec = super::start(
        &client,
        &json!({ "input": "yak", "workflow_id": "audit-by-id" }),
    )
    .await;
    let status = post(
        &client,
        "/workflows/by-id/greet/audit-by-id/cancel",
        &json!({}),
    )
    .await;
    assert_eq!(status, 202);
    let rows = rows_on(&client, OP_WORKFLOW_CANCEL, &exec).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(rows[0]["route_or_command"], "POST /workflows/{id}/cancel");
}

// ── Start, signal, signal-with-start and update-with-start ───────────────────

/// The route of each start row.
const START_ROUTE: &str = "POST /workflows/{workflow_name}/start";

/// The route of each signal row. The by-id signal writes on it too.
const SIGNAL_ROUTE: &str = "POST /workflows/{id}/signal/{signal_name}";

/// The route of a by-id signal that resolves no run.
const SIGNAL_BY_ID_ROUTE: &str =
    "POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}";

/// The route of each signal-with-start row.
const SWS_ROUTE: &str = "POST /workflows/{workflow_name}/signal-with-start";

/// The route of each update-with-start row.
const UWS_ROUTE: &str = "POST /workflows/{workflow_name}/update-with-start";

/// The request id of each request. The audit rows name it.
const REQUEST_ID: &str = "req-audit-1";

/// The fields that one audit row must hold.
struct Expected<'a> {
    status: &'a str,
    route: &'a str,
    summary: Option<&'a str>,
    shard: Option<i32>,
    key: Option<&'a str>,
}

impl Expected<'_> {
    /// Check each field of `row`, and the caller fields.
    fn check(&self, row: &Value) {
        assert_eq!(row["status"], self.status, "{row}");
        assert_eq!(row["route_or_command"], self.route, "{row}");
        assert_eq!(row["error_summary"], json!(self.summary), "{row}");
        assert_eq!(row["shard_id"], json!(self.shard), "{row}");
        assert_eq!(row["idempotency_key"], json!(self.key), "{row}");
        assert_eq!(row["target_type"], "workflow", "{row}");
        assert_eq!(row["actor"], ACTOR, "{row}");
        assert_eq!(row["source"], "api", "{row}");
        assert_eq!(row["request_id"], REQUEST_ID, "{row}");
    }
}

/// A succeeded row on a shard, as each start admission writes.
const fn admitted<'a>(route: &'a str, key: Option<&'a str>) -> Expected<'a> {
    Expected {
        status: "succeeded",
        route,
        summary: None,
        shard: Some(0),
        key,
    }
}

/// POST `body` to `path` with the caller headers, and return the status
/// and the body.
async fn send(client: &TestClient, path: &str, body: &Value) -> (u16, Value) {
    let response = client
        .post(&format!("/harvest{path}"))
        .header("x-harvest-actor", ACTOR)
        .header("x-request-id", REQUEST_ID)
        .json(body)
        .send()
        .await;
    let status = response.status.as_u16();
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, body)
}

/// The only row of `operation` on `target`.
async fn only_row(client: &TestClient, operation: &str, target: &str) -> Value {
    let rows = rows_on(client, operation, target).await;
    assert_eq!(rows.len(), 1, "one {operation} row on {target}: {rows:?}");
    rows[0].clone()
}

/// The rows of `operation` with no target.
async fn untargeted_rows(client: &TestClient, operation: &str) -> Vec<Value> {
    audit_rows(client, operation)
        .await
        .into_iter()
        .filter(|row| row["target_id"].is_null())
        .collect()
}

/// A start writes one succeeded row on the run, an attach another, and a
/// signal one row on the run that took it. The history replays.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_and_a_signal_write_their_succeeded_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let body = json!({ "input": "yak", "workflow_id": "audit-start" });
    let (status, started) = send(&client, "/workflows/greet/start", &body).await;
    assert_eq!(status, 201, "{started}");
    let exec = started["execution_id"].as_str().unwrap().to_owned();
    only_row(&client, OP_WORKFLOW_START, &exec).await;
    let (status, attached) = send(&client, "/workflows/greet/start", &body).await;
    assert_eq!(status, 200, "{attached}");
    let rows = rows_on(&client, OP_WORKFLOW_START, &exec).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    for row in &rows {
        admitted(START_ROUTE, None).check(row);
    }

    let path = format!("/workflows/{exec}/signal/go?idempotency_key=sig-1");
    let (status, ack) = send(&client, &path, &json!("now")).await;
    assert_eq!(status, 202, "{ack}");
    let row = only_row(&client, OP_WORKFLOW_SIGNAL, &exec).await;
    Expected {
        status: "succeeded",
        route: SIGNAL_ROUTE,
        summary: None,
        shard: None,
        key: Some("sig-1"),
    }
    .check(&row);

    super::wait_completed(&client, &exec).await;
    super::handler_parity::assert_replays(&client, &exec, super::greet_info()).await;
}

/// Each refused start writes one failed row, with the Postgres summary,
/// target and shard.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_start_writes_its_failed_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let failed = |summary, shard| Expected {
        status: "failed",
        route: START_ROUTE,
        summary: Some(summary),
        shard,
        key: None,
    };

    let (status, _) = send(&client, "/workflows/nope/start", &json!({})).await;
    assert_eq!(status, 404);
    let row = only_row(&client, OP_WORKFLOW_START, "nope").await;
    failed("workflow not registered", None).check(&row);

    let (status, _) = send(
        &client,
        "/workflows/greet/start",
        &json!({ "workflow_id": "" }),
    )
    .await;
    assert_eq!(status, 400);
    let (status, _) = send(
        &client,
        "/workflows/greet/start",
        &json!({ "reuse_policy": "bogus" }),
    )
    .await;
    assert_eq!(status, 400);
    let rows = rows_on(&client, OP_WORKFLOW_START, "greet").await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    failed("empty workflow_id", None).check(&rows[0]);
    failed("invalid reuse policy", None).check(&rows[1]);

    let exec = super::start(
        &client,
        &json!({ "input": "yak", "workflow_id": "audit-dup" }),
    )
    .await;
    let (status, _) = send(
        &client,
        "/workflows/greet/start",
        &json!({ "workflow_id": "audit-dup", "reuse_policy": "reject_duplicate" }),
    )
    .await;
    assert_eq!(status, 409);
    let row = rows_on(&client, OP_WORKFLOW_START, &exec)
        .await
        .into_iter()
        .find(|row| row["status"] == "failed")
        .expect("the conflict row");
    failed("workflow already exists", Some(0)).check(&row);
}

/// A refused signal writes one failed row. A by-id signal writes the row
/// of the execution route, and an unknown key a row on the by-id route.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_or_by_id_signal_writes_the_postgres_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let failed = |summary, route| Expected {
        status: "failed",
        route,
        summary: Some(summary),
        shard: None,
        key: None,
    };

    let (status, _) = send(&client, "/workflows/not-a-uuid/signal/go", &json!(1)).await;
    assert_eq!(status, 400);
    let row = only_row(&client, OP_WORKFLOW_SIGNAL, "not-a-uuid").await;
    failed("malformed execution id", SIGNAL_ROUTE).check(&row);

    let unknown = ExecutionId::new().to_string();
    let (status, _) = send(
        &client,
        &format!("/workflows/{unknown}/signal/go"),
        &json!(1),
    )
    .await;
    assert_eq!(status, 404);
    let row = only_row(&client, OP_WORKFLOW_SIGNAL, &unknown).await;
    assert_eq!(row["status"], "failed", "{row}");
    assert_eq!(row["route_or_command"], SIGNAL_ROUTE, "{row}");
    assert!(
        row["error_summary"].as_str().is_some_and(|s| !s.is_empty()),
        "{row}"
    );

    let (status, _) = send(
        &client,
        "/workflows/by-id/greet/missing/signal/go",
        &json!(1),
    )
    .await;
    assert_eq!(status, 404);
    let row = only_row(&client, OP_WORKFLOW_SIGNAL, "greet/missing").await;
    failed("business-id resolution failed", SIGNAL_BY_ID_ROUTE).check(&row);

    let exec = super::start(
        &client,
        &json!({ "input": "yak", "workflow_id": "audit-by-id-signal" }),
    )
    .await;
    let (status, _) = send(
        &client,
        "/workflows/by-id/greet/audit-by-id-signal/signal/go",
        &json!(1),
    )
    .await;
    assert_eq!(status, 202);
    let row = only_row(&client, OP_WORKFLOW_SIGNAL, &exec).await;
    Expected {
        status: "succeeded",
        route: SIGNAL_ROUTE,
        summary: None,
        shard: None,
        key: None,
    }
    .check(&row);
}

/// A signal-with-start writes one succeeded row on its run, and each
/// refusal one failed row, with the key of the request.
#[tokio::test(flavor = "multi_thread")]
async fn a_signal_with_start_writes_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let path = "/workflows/greet/signal-with-start";
    let body = json!({
        "workflow_id": "audit-sws",
        "start_input": "yak",
        "signal_name": "go",
        "signal_payload": 1,
        "idempotency_key": "sws-1",
    });
    let (status, fresh) = send(&client, path, &body).await;
    assert_eq!(status, 201, "{fresh}");
    let exec = fresh["execution_id"].as_str().unwrap().to_owned();
    let row = only_row(&client, OP_WORKFLOW_SIGNAL_WITH_START, &exec).await;
    admitted(SWS_ROUTE, Some("sws-1")).check(&row);

    let failed = |summary, shard| Expected {
        status: "failed",
        route: SWS_ROUTE,
        summary: Some(summary),
        shard,
        key: Some("sws-2"),
    };
    let refused = |fields: Value| {
        let mut body = json!({
            "workflow_id": "audit-sws-2",
            "signal_name": "go",
            "idempotency_key": "sws-2",
        });
        body.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        body
    };
    let (status, _) = send(
        &client,
        "/workflows/nope/signal-with-start",
        &refused(json!({})),
    )
    .await;
    assert_eq!(status, 404);
    let row = only_row(&client, OP_WORKFLOW_SIGNAL_WITH_START, "nope").await;
    failed("workflow not registered", None).check(&row);

    let (status, _) = send(
        &client,
        path,
        &refused(json!({ "id_reuse_policy": "bogus" })),
    )
    .await;
    assert_eq!(status, 400);
    let (status, _) = send(&client, path, &refused(json!({ "workflow_id": "" }))).await;
    assert_eq!(status, 400);
    let rows = rows_on(&client, OP_WORKFLOW_SIGNAL_WITH_START, "greet").await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    failed("invalid id_reuse_policy", None).check(&rows[0]);
    failed("empty workflow_id", None).check(&rows[1]);

    super::wait_completed(&client, &exec).await;
    let (status, _) = send(
        &client,
        path,
        &refused(json!({ "workflow_id": "audit-sws", "id_reuse_policy": "reject_duplicate" })),
    )
    .await;
    assert_eq!(status, 409);
    let rows = rows_on(&client, OP_WORKFLOW_SIGNAL_WITH_START, &exec).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    failed("workflow already exists", Some(0)).check(&rows[1]);
    super::handler_parity::assert_replays(&client, &exec, super::greet_info()).await;
}

/// An update-with-start writes one succeeded row on its run, also for a
/// failed handler. A refusal writes one failed row.
#[tokio::test(flavor = "multi_thread")]
async fn an_update_with_start_writes_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::handler_parity::app(dir.path(), "dev");
    let path = "/workflows/shop/update-with-start";
    let body = json!({
        "workflow_id": "audit-uws",
        "start_input": 0,
        "update_name": "add",
        "update_args": 1,
        "idempotency_key": "uws-1",
    });
    let (status, fresh) = send(&client, path, &body).await;
    assert_eq!(status, 201, "{fresh}");
    let exec = fresh["execution_id"].as_str().unwrap().to_owned();
    let row = only_row(&client, OP_WORKFLOW_UPDATE_WITH_START, &exec).await;
    admitted(UWS_ROUTE, Some("uws-1")).check(&row);

    let (status, _) = send(
        &client,
        path,
        &json!({ "workflow_id": "audit-uws", "update_name": "fail" }),
    )
    .await;
    assert_eq!(status, 409);
    let rows = rows_on(&client, OP_WORKFLOW_UPDATE_WITH_START, &exec).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    admitted(UWS_ROUTE, None).check(&rows[1]);

    let failed = |summary, shard| Expected {
        status: "failed",
        route: UWS_ROUTE,
        summary: Some(summary),
        shard,
        key: None,
    };
    let (status, _) = send(
        &client,
        "/workflows/nope/update-with-start",
        &json!({ "workflow_id": "w", "update_name": "add" }),
    )
    .await;
    assert_eq!(status, 404);
    let row = only_row(&client, OP_WORKFLOW_UPDATE_WITH_START, "nope").await;
    failed("workflow not registered", None).check(&row);

    let (status, _) = send(
        &client,
        path,
        &json!({ "workflow_id": "audit-uws-2", "update_name": "restock", "update_args": -1 }),
    )
    .await;
    assert_eq!(status, 422);
    let rows = untargeted_rows(&client, OP_WORKFLOW_UPDATE_WITH_START).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    failed("update validator rejected", Some(0)).check(&rows[0]);
}

// ── A succeeded row that fails to write ──────────────────────────────────────
//
// These tests mirror the Postgres handlers. A start, a signal, a
// signal-with-start, an update-with-start, a cancel and a terminate answer
// `503` when their `succeeded` row fails to write, although the write took
// effect. A refusal row and the row of a keyed replay stay best effort.

/// Make the Harvest file refuse each `succeeded` row of `operation`.
fn refuse_succeeded_rows(dir: &std::path::Path, operation: &str) {
    let conn = rusqlite::Connection::open(dir.join("app.harvest.db")).expect("open the file");
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .expect("busy timeout");
    let name = operation.replace('.', "_");
    conn.execute_batch(&format!(
        "CREATE TRIGGER refuse_{name} BEFORE INSERT ON harvest_audit_log \
         WHEN NEW.operation = '{operation}' AND NEW.status = 'succeeded' \
         BEGIN SELECT RAISE(ABORT, 'the audit insert is refused'); END;"
    ))
    .expect("install the refusing trigger");
}

/// Assert that `body` is the Postgres answer of a failed audit write.
fn assert_audit_failure(status: u16, body: &Value) {
    assert_eq!(status, 503, "{body}");
    assert!(
        body.to_string().contains("audit insert failed"),
        "the answer names the audit write: {body}"
    );
}

/// The runs of `workflow` with the business id `workflow_id`.
async fn runs_with_id(client: &TestClient, workflow: &str, workflow_id: &str) -> Vec<Value> {
    let response = client
        .get(&format!("/harvest/workflows?workflow_name={workflow}"))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    body.as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|run| run["workflow_id"] == workflow_id)
        .collect()
}

/// A start whose succeeded row fails answers `503`, and the run exists. A
/// keyed replay of a committed start keeps its `200`, and a refused start
/// keeps its own answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_whose_succeeded_row_fails_answers_503() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let keyed = json!({ "input": "yak", "workflow_id": "strict-keyed", "idempotency_key": "k-1" });
    let (status, first) = send(&client, "/workflows/greet/start", &keyed).await;
    assert_eq!(status, 201, "{first}");
    refuse_succeeded_rows(dir.path(), OP_WORKFLOW_START);

    let body = json!({ "input": "yak", "workflow_id": "strict-start" });
    let (status, answer) = send(&client, "/workflows/greet/start", &body).await;
    assert_audit_failure(status, &answer);
    let runs = runs_with_id(&client, "greet", "strict-start").await;
    assert_eq!(runs.len(), 1, "the start took effect: {runs:?}");

    let (status, replay) = send(&client, "/workflows/greet/start", &keyed).await;
    assert_eq!(status, 200, "a replay row is best effort: {replay}");
    assert_eq!(replay["execution_id"], first["execution_id"]);

    let (status, _) = send(&client, "/workflows/nope/start", &json!({})).await;
    assert_eq!(status, 404);
    let row = only_row(&client, OP_WORKFLOW_START, "nope").await;
    assert_eq!(row["status"], "failed", "{row}");
}

/// A signal whose succeeded row fails answers `503`. The run takes the
/// signal and completes.
#[tokio::test(flavor = "multi_thread")]
async fn a_signal_whose_succeeded_row_fails_answers_503() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let exec = super::start(
        &client,
        &json!({ "input": "yak", "workflow_id": "strict-signal" }),
    )
    .await;
    refuse_succeeded_rows(dir.path(), OP_WORKFLOW_SIGNAL);
    let (status, answer) = send(&client, &format!("/workflows/{exec}/signal/go"), &json!(1)).await;
    assert_audit_failure(status, &answer);
    super::wait_completed(&client, &exec).await;
    let rows = rows_on(&client, OP_WORKFLOW_SIGNAL, &exec).await;
    assert_eq!(rows.len(), 0, "the refused row is not stored: {rows:?}");
}

/// A signal-with-start whose succeeded row fails answers `503`, and the
/// run exists.
#[tokio::test(flavor = "multi_thread")]
async fn a_signal_with_start_whose_succeeded_row_fails_answers_503() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    // The boot makes the audit table. A start waits for the boot.
    super::start(&client, &json!({ "input": "yak", "workflow_id": "boot" })).await;
    refuse_succeeded_rows(dir.path(), OP_WORKFLOW_SIGNAL_WITH_START);
    let body = json!({
        "workflow_id": "strict-sws",
        "start_input": "yak",
        "signal_name": "go",
        "signal_payload": 1,
    });
    let (status, answer) = send(&client, "/workflows/greet/signal-with-start", &body).await;
    assert_audit_failure(status, &answer);
    let runs = runs_with_id(&client, "greet", "strict-sws").await;
    assert_eq!(runs.len(), 1, "the call took effect: {runs:?}");
}

/// An update-with-start whose succeeded row fails answers `503`, and the
/// run exists.
#[tokio::test(flavor = "multi_thread")]
async fn an_update_with_start_whose_succeeded_row_fails_answers_503() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::handler_parity::app(dir.path(), "dev");
    let path = "/workflows/shop/update-with-start";
    let warm =
        json!({ "workflow_id": "boot", "start_input": 0, "update_name": "add", "update_args": 1 });
    let (status, _) = send(&client, path, &warm).await;
    assert_eq!(status, 201);
    refuse_succeeded_rows(dir.path(), OP_WORKFLOW_UPDATE_WITH_START);
    let body = json!({
        "workflow_id": "strict-uws",
        "start_input": 0,
        "update_name": "add",
        "update_args": 1,
    });
    let (status, answer) = send(&client, path, &body).await;
    assert_audit_failure(status, &answer);
    let runs = runs_with_id(&client, "shop", "strict-uws").await;
    assert_eq!(runs.len(), 1, "the call took effect: {runs:?}");
}

/// A cancel or a terminate whose succeeded row fails answers `503`. The
/// stop took effect. A refused stop keeps its own answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_whose_succeeded_row_fails_answers_503() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    for (verb, operation, _) in VERBS {
        let exec = super::start(
            &client,
            &json!({ "input": "yak", "workflow_id": format!("strict-{verb}") }),
        )
        .await;
        refuse_succeeded_rows(dir.path(), operation);
        let (status, answer) = send(
            &client,
            &format!("/workflows/{exec}/{verb}"),
            &json!({ "reason": "operator kill" }),
        )
        .await;
        assert_audit_failure(status, &answer);
        let (status, again) = send(&client, &format!("/workflows/{exec}/{verb}"), &json!({})).await;
        assert_audit_failure(status, &again);
        let unknown = ExecutionId::new().to_string();
        let status = post(&client, &format!("/workflows/{unknown}/{verb}"), &json!({})).await;
        assert_eq!(status, 404, "{verb}");
    }
    let runs = runs_with_id(&client, "greet", "strict-terminate").await;
    assert_eq!(
        runs[0]["state"], "TERMINATED",
        "the stop took effect: {runs:?}"
    );
}
