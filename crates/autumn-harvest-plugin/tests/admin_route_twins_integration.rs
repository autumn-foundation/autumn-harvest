//! Postgres twins of SQLite admin route tests.
//!
//! Each test here has the name of a test in `tests/sqlite_plugin/`, and it
//! makes the same requests and the same checks on the Postgres router. A
//! difference between the two answers is a parity gap.
//!
//! `HARVEST_TEST_DATABASE_URL`, when set, is an admin base URL. Each test
//! makes its own database there. Otherwise a testcontainers Postgres starts.

// A `#[workflow]` or `#[activity]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::audit::OP_BATCH_START;
use autumn_harvest::prelude::*;
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::types::ExecutionId;
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, harvest_api_router,
};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::Request;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::{Value, json};
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

#[path = "support/wire_contract.rs"]
mod wire_contract;

#[activity(circuit_breaker = CircuitBreakerPolicy::new(
    3,
    Duration::from_secs(30),
    Duration::from_secs(60)
))]
async fn cb_downstream(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[activity]
async fn cb_plain(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn gp_target(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Completes at once. No worker runs in these tests, so it stays open.
#[workflow]
async fn quick(_ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    Ok(json!("done"))
}

/// Registers the `stage` query, then waits for `go`.
#[workflow]
async fn shop(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    ctx.register_query("stage", || json!("open"));
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// A declarative query of `shop`. The macro needs a plain `fn`.
#[allow(clippy::missing_const_for_fn, clippy::unnecessary_wraps)]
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

#[workflow(debounce(key = "input.k", window = "1h"))]
async fn adm_debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(batch(key = "input.k", max_size = 2, max_wait = "1h"))]
async fn adm_batched(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Swap the database name of a Postgres URL. The query string stays.
fn replace_db_name(url: &str, db: &str) -> String {
    let (base, query) = url
        .split_once('?')
        .map_or((url, None), |(b, q)| (b, Some(q)));
    let prefix = base.rsplit_once('/').map_or(base, |(p, _)| p);
    query.map_or_else(
        || format!("{prefix}/{db}"),
        |q| format!("{prefix}/{db}?{q}"),
    )
}

/// A new, migrated database for one test.
async fn setup_database() -> (String, Option<ContainerAsync<Postgres>>) {
    let (admin_url, container) = if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        (url, None)
    } else {
        let container = Postgres::default()
            .with_tag("16")
            .start()
            .await
            .expect("postgres container should start");
        let host = container.get_host().await.unwrap();
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        (
            format!("postgres://postgres:postgres@{host}:{port}/postgres"),
            Some(container),
        )
    };
    let fresh_db = format!("harvest_twins_test_{}", uuid::Uuid::new_v4().simple());
    let mut admin_conn = <AsyncPgConnection as AsyncConnection>::establish(&admin_url)
        .await
        .expect("connect to the admin database");
    diesel::sql_query(format!("CREATE DATABASE {fresh_db}"))
        .execute(&mut admin_conn)
        .await
        .expect("create the test database");
    let db_url = replace_db_name(&admin_url, &fresh_db);
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&db_url)
        .await
        .expect("connect to the test database");
    diesel_async::SimpleAsyncConnection::batch_execute(&mut conn, &autumn_harvest::test_init_sql())
        .await
        .expect("apply the migrations");
    (db_url, container)
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool should build")
}

/// The router over `pool`, with the registrations of these tests. The outer
/// auth boundary is set, as the SQLite `dev` profile opens the admin routes.
fn build_app(pool: &DbPool) -> axum::Router {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        Arc::new(
            HandlerRegistry::new(
                vec![
                    gp_target_info(),
                    adm_debounced_info(),
                    adm_batched_info(),
                    quick_info(),
                    shop_info(),
                ],
                vec![cb_downstream_info(), cb_plain_info()],
            )
            .with_handler_infos(queries![total], updates![restock], Vec::new()),
        ),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("admin-route-twins".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::default(),
    ));
    harvest_api_router(api_state)
}

/// One answer: its status and its JSON body, or `null`.
#[derive(Debug)]
struct Answer {
    status: u16,
    body: Value,
}

async fn send(app: &axum::Router, method: &str, uri: &str, body: Option<&Value>) -> Answer {
    let mut request = Request::builder().method(method).uri(uri);
    if body.is_some() {
        request = request.header("content-type", "application/json");
    }
    let body = body.map_or_else(Body::empty, |json| Body::from(json.to_string()));
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .expect("the request completes");
    let status = response.status().as_u16();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    Answer {
        status,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    }
}

async fn get(app: &axum::Router, uri: &str) -> Answer {
    send(app, "GET", uri, None).await
}

async fn post(app: &axum::Router, uri: &str, body: &Value) -> Answer {
    send(app, "POST", uri, Some(body)).await
}

async fn delete(app: &axum::Router, uri: &str) -> Answer {
    send(app, "DELETE", uri, None).await
}

/// The audit rows of `operation`, oldest first.
async fn audit_rows(app: &axum::Router, operation: &str) -> Vec<Value> {
    let rows = get(app, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(rows.status, 200, "{rows:?}");
    let mut rows = rows.body.as_array().cloned().expect("audit rows");
    rows.reverse();
    rows
}

/// Twin of the SQLite test of the same name. It mirrors
/// `registry_builds_breakers_from_declared_policies` through the routes.
#[tokio::test]
async fn the_circuit_list_and_get_show_each_declared_breaker() {
    let (url, _container) = setup_database().await;
    let app = build_app(&build_pool(&url));
    let listed = get(&app, "/admin/circuits").await;
    assert_eq!(listed.status, 200, "{listed:?}");
    wire_contract::circuit_list_shape(&listed.body);
    let names: Vec<&str> = listed
        .body
        .as_array()
        .expect("an array")
        .iter()
        .filter_map(|row| row["activity_name"].as_str())
        .collect();
    assert_eq!(names, ["cb_downstream"], "{listed:?}");

    let one = get(&app, "/admin/circuits/cb_downstream").await;
    assert_eq!(one.status, 200, "{one:?}");
    wire_contract::circuit_shape(&one.body);
    assert_eq!(one.body["state"], "closed");
    assert_eq!(one.body["forced_open"], false);
    assert_eq!(one.body["failure_threshold"], 3);
    assert_eq!(one.body["window_secs"], 30.0);
    assert_eq!(one.body["cooldown_secs"], 60.0);
    assert_eq!(one.body["open_mode"], "defer");
    assert_eq!(one.body["rolling_failure_count"], 0);

    let none = get(&app, "/admin/circuits/cb_plain").await;
    assert_eq!(none.status, 404, "{none:?}");
    assert!(
        none.body
            .to_string()
            .contains("no circuit breaker configured for activity 'cb_plain'"),
        "{none:?}"
    );
}

/// Twin of the SQLite test of the same name. It covers the create, list and
/// lift path of the gate routes, with the refusals and the audit rows.
#[tokio::test]
async fn a_gate_round_trips_through_the_admin_routes() {
    let (url, _container) = setup_database().await;
    let app = build_app(&build_pool(&url));

    let fleet_with_value = post(
        &app,
        "/admin/gates",
        &json!({ "scope_kind": "fleet", "scope_value": "x", "reason": "r" }),
    )
    .await;
    assert_eq!(fleet_with_value.status, 400);
    assert_eq!(
        fleet_with_value.body,
        json!({ "error": "scope_kind 'fleet' must not include a scope_value" })
    );
    let unknown = post(
        &app,
        "/admin/gates",
        &json!({ "scope_kind": "tenant", "scope_value": "x", "reason": "r" }),
    )
    .await;
    assert_eq!(unknown.status, 400);
    assert_eq!(
        unknown.body,
        json!({ "error": "unknown scope_kind 'tenant'" })
    );
    let empty = post(
        &app,
        "/admin/gates",
        &json!({ "scope_kind": "fleet", "reason": " " }),
    )
    .await;
    assert_eq!(empty.status, 400);
    assert_eq!(
        empty.body,
        json!({ "error": "admission gate reason must not be empty" })
    );

    let created = post(
        &app,
        "/admin/gates",
        &json!({
            "scope_kind": "workflow_name",
            "scope_value": "gp_target",
            "reason": "incident-7",
            "message": "see the runbook",
            "expires_at": "2099-01-01T00:00:00Z",
        }),
    )
    .await;
    assert_eq!(created.status, 201, "{created:?}");
    wire_contract::gate_shape(&created.body);
    let view = &created.body;
    let id = view["id"].as_str().unwrap().to_owned();
    assert_eq!(view["scope_kind"], "workflow_name");
    assert_eq!(view["scope_value"], "gp_target");
    assert_eq!(view["reason"], "incident-7");
    assert_eq!(view["message"], "see the runbook");
    assert_eq!(view["created_by"], "anonymous");
    assert_eq!(view["expires_at"], "2099-01-01T00:00:00Z");
    assert_eq!(view["is_active"], true);
    assert!(view["created_at"].is_string());

    let listed = get(&app, "/admin/gates").await;
    wire_contract::gate_list_shape(&listed.body);
    assert_eq!(listed.body["gates"], json!([view]));

    let first_lift = delete(&app, &format!("/admin/gates/{id}")).await;
    wire_contract::gate_lift_shape(&first_lift.body);
    assert_eq!(
        (first_lift.status, &first_lift.body),
        (200, &json!({ "lifted": true }))
    );
    let again = delete(&app, &format!("/admin/gates/{id}")).await;
    assert_eq!(
        (again.status, &again.body),
        (200, &json!({ "lifted": false })),
        "a second lift is idempotent"
    );
    assert_eq!(get(&app, "/admin/gates").await.body["gates"], json!([]));
    assert_eq!(delete(&app, "/admin/gates/not-a-uuid").await.status, 400);

    let create_rows = audit_rows(&app, "gate.create").await;
    let statuses: Vec<&Value> = create_rows.iter().map(|row| &row["status"]).collect();
    assert_eq!(
        statuses,
        [&json!("failed"), &json!("succeeded")],
        "{create_rows:?}"
    );
    assert_eq!(create_rows[1]["target_id"], id.as_str());
    assert_eq!(create_rows[1]["target_type"], "gate");
    assert_eq!(create_rows[1]["route_or_command"], "POST /admin/gates");
    let lift_rows = audit_rows(&app, "gate.lift").await;
    assert_eq!(lift_rows.len(), 1, "an idempotent miss writes no row");
    assert_eq!(lift_rows[0]["target_id"], id.as_str());
    assert_eq!(
        lift_rows[0]["route_or_command"],
        concat!("DELETE /admin/gates/", "{id}")
    );
}

/// Start `name` with `input`, and check that the admission holds it.
async fn start_held(app: &axum::Router, name: &str, input: Value) {
    let answer = post(
        app,
        &format!("/workflows/{name}/start"),
        &json!({ "input": input }),
    )
    .await;
    assert_eq!(answer.status, 202, "{name}: {answer:?}");
}

/// Twin of the SQLite test of the same name: the debounce and batch views
/// list each held start.
#[tokio::test]
async fn the_debounce_and_batch_views_list_each_held_start() {
    let (url, _container) = setup_database().await;
    let app = build_app(&build_pool(&url));
    start_held(&app, "adm_debounced", json!({ "k": "a" })).await;
    start_held(&app, "adm_debounced", json!({ "k": "a" })).await;
    start_held(&app, "adm_batched", json!({ "k": "b" })).await;

    let debounces = get(&app, "/admin/debounce").await;
    assert_eq!(debounces.status, 200, "{debounces:?}");
    let debounces = debounces.body;
    wire_contract::debounce_list_shape(&debounces);
    assert_eq!(debounces.as_array().unwrap().len(), 1, "{debounces}");
    let row = &debounces[0];
    assert_eq!(row["workflow_name"], "adm_debounced");
    assert_eq!(row["debounce_key"], "a");
    assert_eq!(row["pending_count"], 2);
    assert_eq!(
        (row["shard_id"].clone(), row["queue_name"].clone()),
        (json!(0), json!("default"))
    );
    for field in [
        "id",
        "effective_fire_at",
        "max_fire_at",
        "created_at",
        "updated_at",
    ] {
        assert!(row[field].is_string(), "{field}: {row}");
    }

    let batches = get(&app, "/batches/pending").await;
    assert_eq!(batches.status, 200, "{batches:?}");
    wire_contract::pending_batch_list_shape(&batches.body);
    let row = &batches.body[0];
    assert_eq!(row["batch_key"], "b");
    assert_eq!(
        (row["current_size"].clone(), row["max_size"].clone()),
        (json!(1), json!(2))
    );
    assert!(row["fire_at"].is_string(), "{row}");
}

/// Twin of the SQLite test of the same name. No worker runs here, so the
/// test does not wait for the started run to complete.
#[tokio::test]
async fn a_batch_start_reports_each_item() {
    let (url, _container) = setup_database().await;
    let app = build_app(&build_pool(&url));

    let started = post(
        &app,
        "/workflows/batch_start",
        &json!({
            "atomic": false,
            "items": [
                { "workflow_name": "quick", "workflow_id": "s-1", "input": 1 },
                { "workflow_name": "nope", "workflow_id": "s-2" },
            ],
        }),
    )
    .await;
    assert_eq!(started.status, 200, "{started:?}");
    wire_contract::batch_start_shape(&started.body);
    let results = started.body["results"].as_array().unwrap();
    assert_eq!(results[0]["status"], "started", "{started:?}");
    assert_eq!(results[1]["status"], "rejected", "{started:?}");
    assert_eq!(results[1]["error"], "workflow 'nope' is not registered");
    assert!(results[0]["execution_id"].is_string(), "{started:?}");

    let rejected = post(
        &app,
        "/workflows/batch_start",
        &json!({
            "atomic": true,
            "items": [
                { "workflow_name": "quick", "workflow_id": "s-3" },
                { "workflow_name": "nope", "workflow_id": "s-4" },
            ],
        }),
    )
    .await;
    assert_eq!(rejected.status, 409, "{rejected:?}");
    wire_contract::batch_start_rejected_shape(&rejected.body);
    let none = get(&app, "/workflows/by-id/quick/s-3").await;
    assert_eq!(none.status, 404, "{none:?}");

    let bad = post(&app, "/workflows/batch_start", &json!({ "items": 1 })).await;
    assert_eq!(bad.status, 400, "{bad:?}");

    let rows = audit_rows(&app, OP_BATCH_START).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
    assert_eq!(rows[0]["error_summary"], "1 of 2 items rejected");
    assert_eq!(
        rows[1]["error_summary"],
        "atomic batch rejected: one or more items invalid"
    );
    assert_eq!(rows[1]["route_or_command"], "POST /workflows/batch_start");
}

/// Twin of the SQLite test of the same name. The run list replays the
/// stored history, so the run needs no worker.
#[tokio::test]
async fn the_queries_and_handlers_routes_list_the_declared_handlers() {
    let (url, _container) = setup_database().await;
    let app = build_app(&build_pool(&url));
    let started = post(
        &app,
        "/workflows/shop/start",
        &json!({ "workflow_id": "order-handlers", "input": 0 }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    let exec = started.body["execution_id"].as_str().unwrap().to_owned();

    // The body registers `stage`. The app declares `total`. The list is
    // sorted.
    let queries = get(&app, &format!("/workflows/{exec}/queries")).await;
    assert_eq!(queries.status, 200, "{queries:?}");
    wire_contract::queries_shape(&queries.body);
    assert_eq!(queries.body, json!(["stage", "total"]));
    let unknown = get(&app, &format!("/workflows/{}/queries", ExecutionId::new())).await;
    assert_eq!(unknown.status, 404, "{unknown:?}");

    let handlers = get(&app, "/workflows/types/shop/handlers").await;
    assert_eq!(handlers.status, 200, "{handlers:?}");
    wire_contract::handlers_shape(&handlers.body);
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

    let none = get(&app, "/workflows/types/nope/handlers").await;
    assert_eq!(none.status, 200, "{none:?}");
    assert_eq!(
        none.body,
        json!({ "workflow": "nope", "queries": [], "updates": [] })
    );
}

/// Twin of the SQLite test of the same name: the refusals of
/// update-with-start. A validator refusal starts no run.
#[tokio::test]
async fn update_with_start_answers_the_postgres_refusals() {
    let (url, _container) = setup_database().await;
    let app = build_app(&build_pool(&url));
    let unknown = post(
        &app,
        "/workflows/nope/update-with-start",
        &json!({ "workflow_id": "x", "update_name": "add" }),
    )
    .await;
    assert_eq!(unknown.status, 404, "{unknown:?}");
    let empty = post(
        &app,
        "/workflows/shop/update-with-start",
        &json!({ "workflow_id": "", "update_name": "add" }),
    )
    .await;
    assert_eq!(empty.status, 400, "{empty:?}");
    let invalid = post(
        &app,
        "/workflows/shop/update-with-start",
        &json!({ "workflow_id": "cart-v", "update_name": "restock", "update_args": -1 }),
    )
    .await;
    assert_eq!(invalid.status, 422, "{invalid:?}");
    assert_eq!(invalid.body["error"], "update rejected by validator");
    let runs = get(&app, "/workflows?workflow_id=cart-v").await;
    assert_eq!(runs.body, json!([]), "{runs:?}");
}

/// Twin of the SQLite `the_calendar_routes_round_trip`. A create is `201`,
/// and a second create is `409`. A replace and a delete are `204`. A
/// built-in delete is `400`, and a missing calendar is `404`.
#[tokio::test]
async fn the_calendar_routes_round_trip() {
    let (url, _container) = setup_database().await;
    let app = build_app(&build_pool(&url));

    let listed = get(&app, "/calendars").await;
    assert_eq!(listed.status, 200, "{listed:?}");
    let names: Vec<&str> = listed
        .body
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["nyse", "us-federal-holidays", "weekends-off"]);
    for calendar in listed.body.as_array().unwrap() {
        wire_contract::calendar_shape(calendar);
        assert_eq!(calendar["built_in"], true, "{calendar}");
    }

    let created = post(
        &app,
        "/calendars",
        &json!({ "name": "ops-freeze", "description": "change freeze" }),
    )
    .await;
    assert_eq!(created.status, 201, "{created:?}");
    wire_contract::calendar_shape(&created.body);
    assert_eq!(created.body["name"], "ops-freeze");
    assert_eq!(created.body["description"], "change freeze");
    assert_eq!(created.body["built_in"], false);
    let again = post(&app, "/calendars", &json!({ "name": "ops-freeze" })).await;
    assert_eq!(again.status, 409, "{again:?}");
    let empty = post(&app, "/calendars", &json!({ "name": "" })).await;
    assert_eq!(empty.status, 400, "{empty:?}");

    let one = get(&app, "/calendars/ops-freeze").await;
    wire_contract::calendar_detail_shape(&one.body);
    assert_eq!(one.body["exclusion_dates"], json!([]), "{one:?}");
    let replaced = send(
        &app,
        "PUT",
        "/calendars/ops-freeze",
        Some(&json!({ "exclusion_dates": ["2026-03-03", "2026-03-02"] })),
    )
    .await;
    assert_eq!(replaced.status, 204, "{replaced:?}");
    let one = get(&app, "/calendars/ops-freeze").await;
    assert_eq!(
        one.body["exclusion_dates"],
        json!(["2026-03-02", "2026-03-03"])
    );
    assert_eq!(one.body["built_in"], false);

    assert_eq!(get(&app, "/calendars/nope").await.status, 404);
    let missing = send(
        &app,
        "PUT",
        "/calendars/nope",
        Some(&json!({ "exclusion_dates": [] })),
    )
    .await;
    assert_eq!(missing.status, 404, "{missing:?}");
    let built_in = delete(&app, "/calendars/nyse").await;
    assert_eq!(built_in.status, 400, "{built_in:?}");
    assert!(
        built_in.body.to_string().contains("cannot be deleted"),
        "{built_in:?}"
    );
    assert_eq!(delete(&app, "/calendars/ops-freeze").await.status, 204);
    assert_eq!(delete(&app, "/calendars/ops-freeze").await.status, 404);
}

/// The bulk dead-letter routes and the redrive answer the contract shape.
/// A dry run on an empty table matches nothing. The SQLite suite runs the
/// same checks in `dlq_parity.rs`.
#[tokio::test]
async fn the_dead_letter_bulk_routes_answer_the_contract_shape() {
    let (url, _container) = setup_database().await;
    let app = build_app(&build_pool(&url));
    for path in ["/dead-letters/replay", "/dead-letters/discard"] {
        let preview = post(
            &app,
            path,
            &json!({ "activity_name": "preview_task", "dry_run": true }),
        )
        .await;
        assert_eq!(preview.status, 200, "{path}: {preview:?}");
        wire_contract::dead_letter_bulk_shape(&preview.body);
        assert_eq!(preview.body["matched"], 0, "{preview:?}");
    }
    let redrive = post(
        &app,
        "/dlq/redrive",
        &json!({ "queue": "dryq", "dry_run": true }),
    )
    .await;
    assert_eq!(redrive.status, 200, "{redrive:?}");
    wire_contract::dlq_redrive_shape(&redrive.body);
}

/// The served `OpenAPI` document has the contract shape. The SQLite suite
/// serves the same bytes, and `admin_read_parity.rs` runs the same check.
#[tokio::test]
async fn the_openapi_document_has_the_contract_shape() {
    let (url, _container) = setup_database().await;
    let app = build_app(&build_pool(&url));
    let document = get(&app, "/openapi.json").await;
    assert_eq!(document.status, 200, "{document:?}");
    wire_contract::openapi_shape(&document.body);
}
