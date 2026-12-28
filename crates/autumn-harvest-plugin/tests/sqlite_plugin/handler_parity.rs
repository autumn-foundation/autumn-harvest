//! The by-id query and cancel routes, the handler lists and update-with-start
//! on SQLite.
//!
//! Each test mirrors a Postgres test of the same route, as its doc names.
//! An update runs in the request on this backend. So an update-with-start
//! answers with the update result, as the Postgres default `completed` wait
//! does.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[query]` handler returns a `Result`.
#![allow(clippy::unnecessary_wraps)]

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::UpdateId;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient, TestResponse};
use serde_json::{Value, json};

use super::wire_contract::{self as contract, Reply};

/// Registers the `stage` query and the `add` and `fail` updates, then waits
/// for `go`. It checks for a cancel before the wait, so a cancelled history
/// replays.
#[workflow]
async fn shop(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    ctx.register_query("stage", || json!("open"));
    ctx.register_update_handler_no_validator("add", |input: Value| async move {
        Ok(json!({ "added": input }))
    });
    ctx.register_update_handler_no_validator("fail", |_input: Value| async move {
        Err::<Value, String>("no stock".to_string())
    });
    if ctx.is_cancelled() {
        return Ok(json!("cancelled"));
    }
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Completes at once.
#[workflow]
async fn quick(_ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    Ok(json!("done"))
}

/// A declarative query of `shop`. The macro needs a plain `fn`.
#[allow(clippy::missing_const_for_fn)]
#[query(workflow = "shop")]
fn total(_ctx: &WorkflowContext) -> Result<i64, String> {
    Ok(7)
}

fn positive(input: &Value) -> Result<(), String> {
    if input.as_i64().is_some_and(|n| n > 0) {
        Ok(())
    } else {
        Err("qty must be positive".to_string())
    }
}

/// A declarative update of `shop`, with a validator.
#[update(workflow = "shop", validator = positive)]
async fn restock(_ctx: &WorkflowContext, qty: i64) -> Result<i64, String> {
    Ok(qty)
}

pub fn app(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![shop, quick])
                .queries(queries![total])
                .updates(updates![restock])
                .api("/harvest"),
        )
        .build()
}

fn reply(response: &TestResponse) -> Reply {
    let header = |name: &str| response.header(name).map(str::to_owned);
    Reply {
        status: response.status.as_u16(),
        retry_after: header("retry-after"),
        execution_id: header(contract::EXECUTION_ID_HEADER),
        body: if response.body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&response.body).unwrap_or(Value::Null)
        },
    }
}

async fn get(client: &TestClient, path: &str) -> Reply {
    reply(&client.get(&format!("/harvest{path}")).send().await)
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Reply {
    reply(
        &client
            .post(&format!("/harvest{path}"))
            .json(body)
            .send()
            .await,
    )
}

/// Start `workflow` with `workflow_id`, and return the execution id.
async fn start(client: &TestClient, workflow: &str, workflow_id: &str) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "workflow_id": workflow_id, "input": 0 }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// Poll `path` until `done` accepts the reply, or fail after 10 s.
async fn wait_for(client: &TestClient, path: &str, done: impl Fn(&Reply) -> bool) -> Reply {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let answer = get(client, path).await;
        if done(&answer) {
            return answer;
        }
        assert!(Instant::now() < deadline, "timed out on {path}: {answer:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_state(client: &TestClient, exec: &str, state: &str) {
    wait_for(client, &format!("/workflows/{exec}"), |answer| {
        answer.body["execution"]["state"] == state
    })
    .await;
}

/// Wait until the `stage` query of `exec` answers, so the body has run.
async fn wait_open(client: &TestClient, exec: &str) {
    wait_for(
        client,
        &format!("/workflows/{exec}/query/stage"),
        |answer| answer.status == 200,
    )
    .await;
}

/// The history of `exec` replays on the core.
pub async fn assert_replays(client: &TestClient, exec: &str, info: WorkflowInfo) {
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let events = handle
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    let report = WorkflowReplayer::new()
        .register(vec![info])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Append one `UpdateAdmitted` with no result to the history of `exec`.
///
/// This backend runs an update in the request, so it never stores an
/// admission without its result. A stored history can still hold one, for
/// example from an import. The fixture writes it straight to the file.
fn admit_without_result(dir: &Path, exec: &str, update_id: UpdateId) {
    let raw = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    raw.busy_timeout(Duration::from_secs(5)).unwrap();
    let event = WorkflowEvent::UpdateAdmitted {
        update_id,
        name: "add".to_owned(),
        input: json!(5),
        timestamp: jiff::Timestamp::now(),
    };
    raw.execute(
        "INSERT INTO harvest_events (exec_id, seq, event_json) \
         SELECT ?1, MAX(seq) + 1, ?2 FROM harvest_events WHERE exec_id = ?1",
        rusqlite::params![exec, serde_json::to_string(&event).unwrap()],
    )
    .unwrap();
}

// ── By-id query and cancel (by_id_integration.rs) ───────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn query_by_id_get_and_post_rewrap_execution_id_and_result() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "shop", "order-query").await;
    wait_open(&client, &exec).await;

    let got = get(&client, "/workflows/by-id/shop/order-query/query/stage").await;
    assert_eq!(got.status, 200, "{got:?}");
    assert_eq!(got.execution_id.as_deref(), Some(exec.as_str()));
    assert_eq!(got.body, json!({ "execution_id": exec, "result": "open" }));

    let posted = post(
        &client,
        "/workflows/by-id/shop/order-query/query/total",
        &json!({ "args": null }),
    )
    .await;
    assert_eq!(posted.status, 200, "{posted:?}");
    assert_eq!(posted.execution_id.as_deref(), Some(exec.as_str()));
    assert_eq!(posted.body, json!({ "execution_id": exec, "result": 7 }));

    // An unknown query names the resolved run too.
    let missing = get(&client, "/workflows/by-id/shop/order-query/query/nope").await;
    assert_eq!(missing.status, 404, "{missing:?}");
    assert_eq!(missing.execution_id.as_deref(), Some(exec.as_str()));
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_by_id_requires_admin_then_cancels() {
    // `test` is not `dev`, so no admin boundary is open.
    let locked_dir = tempfile::tempdir().unwrap();
    let locked = app(locked_dir.path(), "test");
    let refused = post(
        &locked,
        "/workflows/by-id/shop/order-cancel/cancel",
        &json!({ "reason": "dup" }),
    )
    .await;
    assert_eq!(refused.status, 401, "{refused:?}");

    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "shop", "order-cancel").await;
    wait_open(&client, &exec).await;

    let cancelled = post(
        &client,
        "/workflows/by-id/shop/order-cancel/cancel",
        &json!({ "reason": "dup" }),
    )
    .await;
    assert_eq!(cancelled.status, 202, "{cancelled:?}");
    assert_eq!(cancelled.execution_id.as_deref(), Some(exec.as_str()));
    assert_eq!(cancelled.body["execution_id"], exec);
    wait_state(&client, &exec, "CANCELLED").await;
    assert_replays(&client, &exec, shop_info()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_by_id_on_terminal_execution_returns_conflict_not_bad_request() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "quick", "order-already-done").await;
    wait_state(&client, &exec, "COMPLETED").await;

    let refused = post(
        &client,
        "/workflows/by-id/quick/order-already-done/cancel",
        &json!({}),
    )
    .await;
    assert_eq!(refused.status, 409, "{refused:?}");
    assert_eq!(refused.body["status"], json!(409));
    assert_eq!(refused.execution_id.as_deref(), Some(exec.as_str()));
    let run = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(run.body["execution"]["state"], "COMPLETED");
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_by_id_rejects_empty_workflow_id() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let refused = post(
        &client,
        "/workflows/by-id/shop//cancel",
        &json!({ "reason": "dup" }),
    )
    .await;
    assert_eq!(refused.status, 400, "{refused:?}");
    assert_eq!(
        refused.body["detail"],
        json!("workflow_id must not be empty")
    );
}

// ── Handler lists (contract_regression.rs) ───────────────────────────────────

/// The Postgres twin of the same name is in
/// `admin_route_twins_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn the_queries_and_handlers_routes_list_the_declared_handlers() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "shop", "order-handlers").await;
    wait_open(&client, &exec).await;

    // The body registers `stage`. The app declares `total`. The list is
    // sorted, as on Postgres.
    let queries = get(&client, &format!("/workflows/{exec}/queries")).await;
    assert_eq!(queries.status, 200, "{queries:?}");
    contract::queries_shape(&queries.body);
    assert_eq!(queries.body, json!(["stage", "total"]));
    let unknown = get(
        &client,
        &format!("/workflows/{}/queries", ExecutionId::new()),
    )
    .await;
    assert_eq!(unknown.status, 404, "{unknown:?}");

    let handlers = get(&client, "/workflows/types/shop/handlers").await;
    assert_eq!(handlers.status, 200, "{handlers:?}");
    contract::handlers_shape(&handlers.body);
    assert_eq!(handlers.body["workflow"], "shop");
    let queries = handlers.body["queries"].as_array().expect("queries");
    assert_eq!(queries.len(), 1, "{handlers:?}");
    assert_eq!(queries[0]["name"], "total");
    for key in ["input_type_hint", "output_type_hint"] {
        assert!(queries[0][key].is_string(), "{key}: {handlers:?}");
    }
    let updates = handlers.body["updates"].as_array().expect("updates");
    assert_eq!(updates.len(), 1, "{handlers:?}");
    assert_eq!(updates[0]["name"], "restock");
    assert_eq!(updates[0]["has_validator"], true);

    // Postgres lists no handler for an unknown type, with `200`.
    let none = get(&client, "/workflows/types/nope/handlers").await;
    assert_eq!(none.status, 200, "{none:?}");
    assert_eq!(
        none.body,
        json!({ "workflow": "nope", "queries": [], "updates": [] })
    );
}

// ── The update result (retry_chain_routing_integration.rs) ───────────────────

/// Mirrors `retry_chain_routing_integration::update_result_route_reads_the_live_retry_attempt`
/// and the `test_get_update_result_*` tests of `workflow_result_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn update_result_route_answers_each_stored_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "shop", "order-result").await;
    wait_open(&client, &exec).await;

    let added = post(
        &client,
        &format!("/workflows/{exec}/update/add"),
        &json!({ "input": 2 }),
    )
    .await;
    assert_eq!(added.status, 200, "{added:?}");
    let update_id = added.body["update_id"].as_str().unwrap().to_owned();
    let done = get(
        &client,
        &format!("/workflows/{exec}/update/{update_id}/result"),
    )
    .await;
    assert_eq!(done.status, 200, "{done:?}");
    assert_eq!(
        done.body,
        json!({ "update_id": update_id, "output": { "added": 2 } })
    );

    let failed = post(
        &client,
        &format!("/workflows/{exec}/update/fail"),
        &json!({ "input": 1 }),
    )
    .await;
    assert_eq!(failed.status, 409, "{failed:?}");
    let failed_id = failed.body["update_id"].as_str().unwrap().to_owned();
    let read = get(
        &client,
        &format!("/workflows/{exec}/update/{failed_id}/result"),
    )
    .await;
    assert_eq!(read.status, 409, "{read:?}");
    assert_eq!(
        read.body,
        json!({ "update_id": failed_id, "error": "no stock" })
    );

    // An admission with no result is in flight.
    let pending = UpdateId::new();
    admit_without_result(dir.path(), &exec, pending);
    let in_flight = get(
        &client,
        &format!("/workflows/{exec}/update/{pending}/result"),
    )
    .await;
    assert_eq!(in_flight.status, 202, "{in_flight:?}");
    assert_eq!(in_flight.body, json!({ "update_id": pending.to_string() }));

    // A run that ended leaves it orphaned.
    let ended = post(
        &client,
        &format!("/workflows/{exec}/terminate"),
        &json!({ "reason": "stop" }),
    )
    .await;
    assert_eq!(ended.status, 202, "{ended:?}");
    let orphaned = get(
        &client,
        &format!("/workflows/{exec}/update/{pending}/result"),
    )
    .await;
    assert_eq!(orphaned.status, 409, "{orphaned:?}");
    assert_eq!(orphaned.body["error_type"], "update_orphaned");
    assert_eq!(orphaned.body["workflow_state"], "TERMINATED");

    let unknown = UpdateId::new();
    let missing = get(
        &client,
        &format!("/workflows/{exec}/update/{unknown}/result"),
    )
    .await;
    assert_eq!(missing.status, 404, "{missing:?}");
    let bad = get(
        &client,
        &format!("/workflows/{exec}/update/not-a-uuid/result"),
    )
    .await;
    assert_eq!(bad.status, 400, "{bad:?}");
}

// ── Update-with-start (update_with_start.rs) ─────────────────────────────────

async fn update_with_start(client: &TestClient, body: &Value) -> Reply {
    post(client, "/workflows/shop/update-with-start", body).await
}

/// Mirrors `interface_schema_integration::update_with_start_accepts_valid_payload`.
#[tokio::test(flavor = "multi_thread")]
async fn update_with_start_starts_then_attaches_and_answers_the_result() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let body = json!({
        "workflow_id": "cart-1",
        "start_input": 0,
        "update_name": "add",
        "update_args": 1,
    });

    let fresh = update_with_start(&client, &body).await;
    assert_eq!(fresh.status, 201, "{fresh:?}");
    contract::update_with_start_shape(&fresh.body);
    let exec = fresh.body["execution_id"].as_str().unwrap().to_owned();
    assert_eq!(fresh.body["workflow_name"], "shop");
    assert_eq!(fresh.body["workflow_id"], "cart-1");
    assert_eq!(fresh.body["state"], "RUNNING");
    assert_eq!(fresh.body["started_fresh"], true);
    assert_eq!(fresh.body["result"], json!({ "added": 1 }));
    let update_id = fresh.body["update_id"].as_str().unwrap().to_owned();
    let read = get(
        &client,
        &format!("/workflows/{exec}/update/{update_id}/result"),
    )
    .await;
    assert_eq!(read.status, 200, "{read:?}");

    let attached = update_with_start(&client, &body).await;
    assert_eq!(attached.status, 200, "{attached:?}");
    assert_eq!(attached.body["execution_id"], exec);
    assert_eq!(attached.body["started_fresh"], false);
    assert_ne!(attached.body["update_id"], fresh.body["update_id"]);

    // A run that exists refuses a `reject_duplicate` call.
    let rejected = update_with_start(
        &client,
        &json!({
            "workflow_id": "cart-1",
            "update_name": "add",
            "id_reuse_policy": "reject_duplicate",
        }),
    )
    .await;
    assert_eq!(rejected.status, 409, "{rejected:?}");
    assert_eq!(rejected.body["existing_execution_id"], exec);
    assert_eq!(rejected.body["existing_state"], "RUNNING");

    // A failed handler answers `409` with the ids.
    let failed = update_with_start(
        &client,
        &json!({ "workflow_id": "cart-1", "update_name": "fail" }),
    )
    .await;
    assert_eq!(failed.status, 409, "{failed:?}");
    assert_eq!(failed.body["execution_id"], exec);
    assert_eq!(failed.body["result"]["error"], "no stock");

    let go = post(&client, &format!("/workflows/{exec}/signal/go"), &json!(1)).await;
    assert_eq!(go.status, 202, "{go:?}");
    wait_state(&client, &exec, "COMPLETED").await;
    assert_replays(&client, &exec, shop_info()).await;
}

/// Mirrors `interface_schema_integration::uws_committed_keyed_replay_after_running_short_circuits_before_validation`.
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_update_with_start_retry_answers_the_first_admission() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let body = json!({
        "workflow_id": "cart-key",
        "update_name": "add",
        "update_args": 3,
        "idempotency_key": "k-1",
    });
    let first = update_with_start(&client, &body).await;
    assert_eq!(first.status, 201, "{first:?}");
    let retry = update_with_start(&client, &body).await;
    assert_eq!(retry.status, 200, "{retry:?}");
    assert_eq!(retry.body["execution_id"], first.body["execution_id"]);
    assert_eq!(retry.body["update_id"], first.body["update_id"]);
    assert_eq!(retry.body["started_fresh"], false);
    assert_eq!(retry.body["result"], json!({ "added": 3 }));
}

/// Mirrors `uws_empty_idempotency_key_replays_the_first_admission` in
/// `interface_schema_integration.rs`. An empty key is a key, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_key_update_with_start_retry_answers_the_first_admission() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let keyed = |args: i64, policy: &str| {
        json!({
            "workflow_id": "cart-empty-key",
            "update_name": "add",
            "update_args": args,
            "idempotency_key": "",
            "id_reuse_policy": policy,
        })
    };
    let first = update_with_start(&client, &keyed(3, "allow_duplicate")).await;
    assert_eq!(first.status, 201, "{first:?}");
    let exec = first.body["execution_id"].as_str().unwrap().to_owned();

    // A retry with other args answers the first admission and admits nothing.
    let retry = update_with_start(&client, &keyed(4, "allow_duplicate")).await;
    assert_eq!(retry.status, 200, "{retry:?}");
    assert_eq!(retry.body["execution_id"], first.body["execution_id"]);
    assert_eq!(retry.body["update_id"], first.body["update_id"]);
    assert_eq!(retry.body["started_fresh"], false);
    assert_eq!(retry.body["result"], json!({ "added": 3 }));

    // The replay comes before the reuse check.
    let rejected = update_with_start(&client, &keyed(3, "reject_duplicate")).await;
    assert_eq!(rejected.status, 200, "{rejected:?}");
    assert_eq!(rejected.body["update_id"], first.body["update_id"]);

    // The history holds one admission.
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let history = handle
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    let admitted = history
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::UpdateAdmitted { .. }))
        .count();
    assert_eq!(admitted, 1, "{history:?}");
}

/// The Postgres twin of the same name is in
/// `admin_route_twins_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn update_with_start_answers_the_postgres_refusals() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let unknown = post(
        &client,
        "/workflows/nope/update-with-start",
        &json!({ "workflow_id": "x", "update_name": "add" }),
    )
    .await;
    assert_eq!(unknown.status, 404, "{unknown:?}");
    let empty =
        update_with_start(&client, &json!({ "workflow_id": "", "update_name": "add" })).await;
    assert_eq!(empty.status, 400, "{empty:?}");
    let invalid = update_with_start(
        &client,
        &json!({ "workflow_id": "cart-v", "update_name": "restock", "update_args": -1 }),
    )
    .await;
    assert_eq!(invalid.status, 422, "{invalid:?}");
    assert_eq!(invalid.body["error"], "update rejected by validator");
    // The rejection rolls the start back.
    let runs = get(&client, "/workflows?workflow_id=cart-v").await;
    assert_eq!(runs.body, json!([]), "{runs:?}");
}
