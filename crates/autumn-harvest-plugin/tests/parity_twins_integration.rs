//! Postgres twins of SQLite Vantage page tests (issue #3195).
//!
//! Each test mirrors a test of the same name in
//! `tests/sqlite_plugin/ui_parity.rs`. The admin checks of the gate lift and
//! the build routing forms are in `security.rs`, because they need no
//! database.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres. Each
//! test then makes its own database on that server, because the gates page
//! reads every gate. Otherwise each test boots a testcontainers Postgres.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest::{StartWorkflowParams, start_or_load_workflow_execution};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, harvest_api_router,
};
use autumn_harvest_plugin::ui::harvest_ui_router;
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

/// The workflow type of the update form test.
const INVOICE: &str = "invoice_workflow";

/// A migrated database for one test, and the container that holds it.
///
/// On a shared server, a drop removes the database that the test made.
struct Database {
    url: String,
    _container: Option<ContainerAsync<Postgres>>,
    made: Option<(String, String)>,
}

impl Drop for Database {
    fn drop(&mut self) {
        let Some((server, name)) = self.made.take() else {
            return;
        };
        // A drop cannot await. A thread with its own runtime sends the
        // statement, and `FORCE` closes the connections that the test left.
        let dropped = std::thread::spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(async move {
                if let Ok(mut admin) = AsyncPgConnection::establish(&server).await {
                    let _ =
                        diesel::sql_query(format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
                            .execute(&mut admin)
                            .await;
                }
            });
        });
        let _ = dropped.join();
    }
}

/// Make a fresh migrated database.
async fn fresh_database() -> Database {
    if let Ok(server) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        let name = format!("harvest_twins_{}", uuid::Uuid::new_v4().simple());
        let mut admin = AsyncPgConnection::establish(&server)
            .await
            .expect("connect to the test server");
        diesel::sql_query(format!("CREATE DATABASE {name}"))
            .execute(&mut admin)
            .await
            .expect("create the test database");
        let url = sibling_url(&server, &name);
        migrate(&url).await;
        return Database {
            url,
            _container: None,
            made: Some((server, name)),
        };
    }
    let container = Postgres::default()
        .with_tag("16")
        .start()
        .await
        .expect("postgres start");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    migrate(&url).await;
    Database {
        url,
        _container: Some(container),
        made: None,
    }
}

async fn migrate(url: &str) {
    let mut conn = AsyncPgConnection::establish(url)
        .await
        .expect("connect to the test database");
    conn.batch_execute(&autumn_harvest::test_init_sql())
        .await
        .expect("migrate the test database");
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool build")
}

type BoxFut<'a> = Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>>;

fn waits(_ctx: &autumn_harvest::WorkflowContext, input: Value) -> BoxFut<'_> {
    Box::pin(async move { Ok(input) })
}

fn invoice_info() -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name: INVOICE,
        module: "parity_twins_integration",
        handler: waits,
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    }
}

/// The API router with the Vantage pages under `/ui`. The test sits inside
/// the admin boundary, so each caller is an admin.
fn app(pool: &DbPool) -> axum::Router {
    let state = HarvestApiState::new();
    state.set_admin_auth_boundary(true);
    state.set_allow_unauthenticated_mutations(true);
    state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![invoice_info()], vec![])),
        Arc::new(HashMap::new()),
        Arc::new(Vec::new()),
        None,
        vec!["default".to_string()],
        autumn_harvest::scheduler::SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::single(),
    ));
    harvest_api_router(state.clone()).nest("/ui", harvest_ui_router(state))
}

/// One answer: the status, the `Location` header and the body.
#[derive(Debug)]
struct Answer {
    status: StatusCode,
    location: Option<String>,
    text: String,
}

impl Answer {
    fn json(&self) -> Value {
        serde_json::from_str(&self.text).unwrap_or(Value::Null)
    }
}

async fn send(app: &axum::Router, request: Request<Body>) -> Answer {
    let response = app.clone().oneshot(request).await.expect("request");
    let status = response.status();
    let location = response
        .headers()
        .get("location")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    Answer {
        status,
        location,
        text: String::from_utf8_lossy(&bytes).into_owned(),
    }
}

async fn get(app: &axum::Router, uri: &str) -> Answer {
    send(
        app,
        Request::builder().uri(uri).body(Body::empty()).unwrap(),
    )
    .await
}

async fn post(app: &axum::Router, uri: &str, body: &Value) -> Answer {
    send(
        app,
        Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await
}

async fn post_form(app: &axum::Router, uri: &str, body: &str) -> Answer {
    send(
        app,
        Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/x-www-form-urlencoded")
            .header("sec-fetch-site", "same-origin")
            .body(Body::from(body.to_owned()))
            .unwrap(),
    )
    .await
}

async fn audit_rows(app: &axum::Router, operation: &str) -> Vec<Value> {
    let rows = get(app, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(rows.status, StatusCode::OK, "{rows:?}");
    rows.json().as_array().cloned().expect("audit rows")
}

/// Create a gate on `ui_payment` through the JSON route. Return its id.
async fn create_gate(app: &axum::Router, reason: &str) -> String {
    let created = post(
        app,
        "/admin/gates",
        &json!({
            "scope_kind": "workflow_name",
            "scope_value": "ui_payment",
            "reason": reason,
            "message": "back soon",
        }),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{created:?}");
    created.json()["id"].as_str().expect("gate id").to_owned()
}

/// The gates page lists an active gate, and its lift form lifts it with a
/// redirect to the list and one audit row.
#[tokio::test]
async fn ui_gates_page_lists_an_active_gate_and_lifts_it() {
    let db = fresh_database().await;
    let app = app(&build_pool(&db.url));
    let empty = get(&app, "/ui/admin/gates").await;
    assert_eq!(empty.status, StatusCode::OK, "{empty:?}");
    assert!(
        empty.text.contains("No active admission gates."),
        "{empty:?}"
    );

    let id = create_gate(&app, "payments freeze").await;
    let page = get(&app, "/ui/admin/gates").await;
    assert_eq!(page.status, StatusCode::OK, "{page:?}");
    for needle in [
        "Admission Gates",
        "payments freeze",
        "back soon",
        "workflow_name",
        "ui_payment",
        "ACTIVE",
        &format!("gates/{id}/lift"),
    ] {
        assert!(page.text.contains(needle), "{needle}: {page:?}");
    }

    let lifted = post_form(&app, &format!("/ui/admin/gates/{id}/lift"), "").await;
    assert_eq!(lifted.status, StatusCode::SEE_OTHER, "{lifted:?}");
    assert_eq!(lifted.location.as_deref(), Some("../../gates"));
    let gates = get(&app, "/admin/gates").await;
    assert_eq!(gates.json()["gates"], json!([]), "{gates:?}");
    let after = get(&app, "/ui/admin/gates").await;
    assert!(
        after.text.contains("No active admission gates."),
        "{after:?}"
    );

    let rows = audit_rows(&app, autumn_harvest::audit::OP_GATE_LIFT).await;
    let row = rows
        .iter()
        .find(|row| row["target_id"] == id.as_str())
        .unwrap_or_else(|| panic!("no lift audit row: {rows:?}"));
    // The audit row names the route template, not the gate id.
    #[allow(
        clippy::literal_string_with_formatting_args,
        reason = "a route template, not a format string"
    )]
    let template = "POST /ui/admin/gates/{id}/lift";
    assert_eq!(row["route_or_command"], template, "{row}");
    assert_eq!(row["source"], "ui", "{row}");
    assert_eq!(row["actor"], "ui", "{row}");
    assert_eq!(row["status"], "succeeded", "{row}");
}

/// A lift of an unknown gate goes back to the list and writes no audit row.
#[tokio::test]
async fn ui_gate_lift_of_an_unknown_gate_redirects_without_an_audit_row() {
    let db = fresh_database().await;
    let app = app(&build_pool(&db.url));
    let unknown = uuid::Uuid::new_v4();
    let lifted = post_form(&app, &format!("/ui/admin/gates/{unknown}/lift"), "").await;
    assert_eq!(lifted.status, StatusCode::SEE_OTHER, "{lifted:?}");
    assert_eq!(lifted.location.as_deref(), Some("../../gates"));
    let rows = audit_rows(&app, autumn_harvest::audit::OP_GATE_LIFT).await;
    assert!(rows.is_empty(), "{rows:?}");
}

/// The paused queue banner of the workers page shows a held queue and its
/// reason.
#[tokio::test]
async fn ui_workers_page_shows_a_paused_queue() {
    let db = fresh_database().await;
    let app = app(&build_pool(&db.url));
    let paused = post(
        &app,
        "/admin/queues/billing/pause",
        &json!({ "reason": "incident 42" }),
    )
    .await;
    assert_eq!(paused.status, StatusCode::OK, "{paused:?}");
    let read = get(&app, "/ui/workers").await;
    assert_eq!(read.status, StatusCode::OK, "{read:?}");
    for needle in ["Queue dispatch paused", "billing", "incident 42"] {
        assert!(read.text.contains(needle), "{needle}: {read:?}");
    }
}

/// Start a run of [`INVOICE`]. No worker runs, so it stays `RUNNING`.
async fn start_invoice(url: &str) -> ExecutionId {
    let mut conn = AsyncPgConnection::establish(url).await.expect("connect");
    let workflow_id = format!("invoice-{}", uuid::Uuid::new_v4());
    let params = StartWorkflowParams::new(
        INVOICE,
        &workflow_id,
        ExecutionId::new_for_shard(ShardId::new(0)),
        json!({}),
        "default",
    );
    start_or_load_workflow_execution(&mut conn, params, None)
        .await
        .expect("start")
        .exec_id
}

/// The update form admits an update and goes back with a flash. A payload
/// that is not JSON renders the page with the typed values. Each post writes
/// one `workflow.update` row with the source `ui`.
///
/// The SQLite twin also posts an unknown update name, which SQLite refuses.
/// Postgres admits an update by name and checks the name in the run, so that
/// post is not part of this twin.
#[tokio::test]
async fn ui_update_form_admits_an_update_and_renders_a_refusal() {
    let db = fresh_database().await;
    let app = app(&build_pool(&db.url));
    let exec = start_invoice(&db.url).await.as_uuid();
    let path = format!("/ui/workflows/{exec}/trigger-update");

    let admitted = post_form(&app, &path, "update_name=bump&payload=%7B%22n%22%3A1%7D").await;
    assert_eq!(admitted.status, StatusCode::SEE_OTHER, "{admitted:?}");
    assert_eq!(
        admitted.location.as_deref(),
        Some(format!("../../workflows/{exec}?flash=Update%20%27bump%27%20admitted").as_str())
    );

    let bad = post_form(&app, &path, "update_name=bump&payload=%7Bnot+json").await;
    assert_eq!(bad.status, StatusCode::OK, "{bad:?}");
    assert!(bad.text.contains("Invalid JSON payload"), "{bad:?}");
    assert!(bad.text.contains("{not json"), "{bad:?}");

    let rows = audit_rows(&app, "workflow.update").await;
    let statuses: Vec<&str> = rows
        .iter()
        .map(|row| row["status"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(
        statuses
            .iter()
            .filter(|status| **status == "succeeded")
            .count(),
        1,
        "{rows:?}"
    );
    for row in &rows {
        assert_eq!(row["source"], "ui", "{row}");
        assert_eq!(
            row["route_or_command"],
            "POST /workflows/{id}/trigger-update"
        );
    }
}

/// Send `body` as JSON with `method` to `uri`.
async fn send_json(app: &axum::Router, method: &str, uri: &str, body: &Value) -> Answer {
    send(
        app,
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await
}

/// Send a `DELETE` to `uri`.
async fn delete(app: &axum::Router, uri: &str) -> Answer {
    send(
        app,
        Request::builder()
            .method("DELETE")
            .uri(uri)
            .body(Body::empty())
            .unwrap(),
    )
    .await
}

/// The Postgres twin of the SQLite test
/// `the_preview_of_a_stored_schedule_lists_its_next_fires`. The preview
/// lists the next fires as JSON. A calendar exclusion suppresses a fire, and
/// a paused schedule previews nothing.
#[tokio::test]
async fn the_preview_of_a_stored_schedule_lists_its_next_fires() {
    let db = fresh_database().await;
    let app = app(&build_pool(&db.url));
    let created = post(
        &app,
        "/admin/schedules/workflow",
        &json!({
            "workflow_name": INVOICE,
            "schedule_expr": "cron:0 9 * * *",
            "jitter_secs": 0,
            "calendar": "weekends-off",
        }),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{created:?}");
    let id = created.json()["id"]
        .as_str()
        .expect("schedule id")
        .to_owned();

    // 2026-03-06 is a Friday, so the second fire falls on a Saturday.
    let preview = get(
        &app,
        &format!("/admin/schedules/{id}/preview?count=3&from=2026-03-06T00:00:00Z"),
    )
    .await;
    assert_eq!(preview.status, StatusCode::OK, "{preview:?}");
    let preview = preview.json();
    assert_eq!(preview["count_requested"], 3, "{preview}");
    assert_eq!(preview["is_paused"], false);
    let entries = preview["entries"].as_array().expect("entries");
    assert_eq!(entries.len(), 3, "{preview}");
    assert_eq!(entries[0]["scheduled_at"], "2026-03-06T09:00:00Z");
    assert_eq!(entries[0]["reason"], "cron");
    assert_eq!(entries[0]["effective_at"], "2026-03-06T09:00:00Z");
    assert_eq!(entries[0]["would_skip_if_active"], true);
    assert_eq!(entries[1]["scheduled_at"], "2026-03-07T09:00:00Z");
    assert_eq!(entries[1]["reason"], "skipped:calendar-excluded");
    assert!(entries[1].get("effective_at").is_none(), "{preview}");

    let paused = post(
        &app,
        &format!("/admin/schedules/{id}/pause"),
        &json!({ "reason": "freeze" }),
    )
    .await;
    assert_eq!(paused.status, StatusCode::OK, "{paused:?}");
    let paused = get(&app, &format!("/admin/schedules/{id}/preview"))
        .await
        .json();
    assert_eq!(paused["entries"], json!([]), "{paused}");
    assert_eq!(paused["is_paused"], true);
    assert_eq!(paused["pause_reason"], "freeze");
    assert_eq!(paused["count_requested"], 10);

    let unknown = get(
        &app,
        &format!("/admin/schedules/{}/preview", uuid::Uuid::new_v4()),
    )
    .await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND, "{unknown:?}");
    let bad = get(&app, &format!("/admin/schedules/{id}/preview?from=soon")).await;
    assert_eq!(bad.status, StatusCode::BAD_REQUEST, "{bad:?}");
}

/// The Postgres twin of the SQLite test `the_calendar_routes_round_trip`.
/// The calendar routes create, read, replace and delete a calendar. A
/// built-in calendar cannot be deleted.
#[tokio::test]
async fn the_calendar_routes_round_trip() {
    let db = fresh_database().await;
    let app = app(&build_pool(&db.url));

    let listed = get(&app, "/calendars").await;
    assert_eq!(listed.status, StatusCode::OK, "{listed:?}");
    let listed = listed.json();
    let names: Vec<&str> = listed
        .as_array()
        .expect("calendars")
        .iter()
        .filter_map(|calendar| calendar["name"].as_str())
        .collect();
    assert_eq!(names, ["nyse", "us-federal-holidays", "weekends-off"]);
    for calendar in listed.as_array().expect("calendars") {
        assert_eq!(calendar["built_in"], true, "{calendar}");
        for field in ["description", "created_at", "updated_at"] {
            assert!(calendar.get(field).is_some(), "{field}: {calendar}");
        }
    }

    let created = post(
        &app,
        "/calendars",
        &json!({ "name": "ops-freeze", "description": "change freeze" }),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{created:?}");
    let created = created.json();
    assert_eq!(created["name"], "ops-freeze");
    assert_eq!(created["description"], "change freeze");
    assert_eq!(created["built_in"], false);
    let again = post(&app, "/calendars", &json!({ "name": "ops-freeze" })).await;
    assert_eq!(again.status, StatusCode::CONFLICT, "{again:?}");
    let empty = post(&app, "/calendars", &json!({ "name": "" })).await;
    assert_eq!(empty.status, StatusCode::BAD_REQUEST, "{empty:?}");

    let one = get(&app, "/calendars/ops-freeze").await.json();
    assert_eq!(one["exclusion_dates"], json!([]), "{one}");
    let replaced = send_json(
        &app,
        "PUT",
        "/calendars/ops-freeze",
        &json!({ "exclusion_dates": ["2026-03-03", "2026-03-02"] }),
    )
    .await;
    assert_eq!(replaced.status, StatusCode::NO_CONTENT, "{replaced:?}");
    let one = get(&app, "/calendars/ops-freeze").await.json();
    assert_eq!(one["exclusion_dates"], json!(["2026-03-02", "2026-03-03"]));
    assert_eq!(one["built_in"], false);

    let missing = get(&app, "/calendars/nope").await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND, "{missing:?}");
    let missing = send_json(
        &app,
        "PUT",
        "/calendars/nope",
        &json!({ "exclusion_dates": [] }),
    )
    .await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND, "{missing:?}");
    let built_in = delete(&app, "/calendars/nyse").await;
    assert_eq!(built_in.status, StatusCode::BAD_REQUEST, "{built_in:?}");
    assert!(built_in.text.contains("cannot be deleted"), "{built_in:?}");
    let deleted = delete(&app, "/calendars/ops-freeze").await;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT, "{deleted:?}");
    let gone = delete(&app, "/calendars/ops-freeze").await;
    assert_eq!(gone.status, StatusCode::NOT_FOUND, "{gone:?}");
}

/// The URL of the database `name` on the server of `server`. The query of
/// `server` stays, so a socket host or other options still apply.
fn sibling_url(server: &str, name: &str) -> String {
    let (base, query) = server
        .split_once('?')
        .map_or((server, None), |(base, query)| (base, Some(query)));
    let (prefix, _) = base.rsplit_once('/').expect("a database URL has a path");
    query.map_or_else(
        || format!("{prefix}/{name}"),
        |query| format!("{prefix}/{name}?{query}"),
    )
}
