//! HTTP integration tests for task-queue pause/resume (issue #619).
//!
//! Drives the three management routes end to end against a real Postgres:
//!
//!   * `POST   /admin/queues/{queue_name}/pause`
//!   * `POST   /admin/queues/{queue_name}/resume`
//!   * `GET    /admin/queues/paused`
//!
//! Coverage:
//!   (a) AC1/AC6 — pause returns 200, is durable, and writes an audit row
//!       carrying the operator identity and the human-readable reason.
//!   (b) AC7 — the read endpoint lists paused queues with `paused_at`,
//!       `reason` and a held-task count.
//!   (c) AC1 — pause is idempotent: a repeat returns `newly_paused: false` and
//!       preserves the ORIGINAL provenance (actor/reason/paused_at).
//!   (d) AC1/AC6 — resume returns 200, clears the row, and audits.
//!   (e) Resume of an unpaused queue is an idempotent no-op (never a 404/500).
//!   (f) A blank or oversized queue name is rejected 400 (never a 500).
//!   (g) Admin gate: without the admin boundary the mutating routes 401.
//!   (h) AC1 durability — a pause survives a full teardown of the API state
//!       (the "plugin restart" proxy). A fresh router over the same database
//!       still reports the queue as held, because the gate is a row, not a
//!       process-local cache.
//!   (i) AC7 — the read endpoint's `effective_scope` reports what a hold
//!       ACTUALLY covers (`fleet` / `partial_fleet` / `shard`). It derives
//!       that from the shards that hold the queue. The recorded
//!       `scope_shard_id` is identical for a complete and a partial fleet-wide
//!       hold.
//!   (j) A typo'd field in a queue-control body is rejected 400. It must not
//!       widen a shard-scoped request to fleet-wide. On the resume route that
//!       would release every hold mid-outage.
//!   (k) A failed pause-state lookup on the eligibility explainer propagates as
//!       a 5xx, not as "no queues paused". That would tell a triaging operator
//!       a held queue is unimpeded.

// Test-code style lints, consistent with `queue_pause_tests.rs` in the core
// crate: the module docs name response/database fields verbatim.
#![allow(clippy::similar_names)]
#![allow(clippy::too_many_lines)]
#![allow(clippy::doc_markdown)]

use std::sync::Arc;

use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, harvest_api_router,
};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

#[path = "support/wire_contract.rs"]
mod wire_contract;

// The activities of the activity list test. Their bodies never run.
// A `#[activity]` must be `async`, even with no `.await`.
#[allow(clippy::unused_async)]
mod catalog {
    use autumn_harvest::prelude::*;

    /// A remote activity on the default queue.
    #[activity]
    pub async fn ops_hung(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
        Ok(n)
    }

    /// A second remote activity, which no hold holds.
    #[activity]
    pub async fn ops_flaky(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
        Ok(n)
    }

    /// A local activity, so the list reports `is_local`.
    #[activity(local = true)]
    pub async fn ops_local(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
        Ok(n)
    }
}

type HarvestApiApp = axum::Router;

/// Actor identity sent as `x-harvest-actor` — the header the default
/// `HarvestApiState::extract_actor` reads into audit rows.
const TEST_ACTOR: &str = "alice@ops";

/// Swap the database-name path segment of a Postgres URL, preserving any query
/// string (so a fresh per-test database can be addressed off an admin URL).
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

/// Provision a pristine, migrated Postgres database for one test.
///
/// `HARVEST_TEST_DATABASE_URL`, when set, is an admin base URL. Each test
/// creates a uniquely-named database there, so no sibling test skews the
/// exact counts. Otherwise a throwaway testcontainers Postgres boots
/// (requires Docker).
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

    let fresh_db = format!("harvest_qpause_test_{}", uuid::Uuid::new_v4().simple());
    let mut admin_conn = <AsyncPgConnection as AsyncConnection>::establish(&admin_url)
        .await
        .expect("connect to admin database");
    diesel::sql_query(format!("CREATE DATABASE {fresh_db}"))
        .execute(&mut admin_conn)
        .await
        .expect("create fresh test database");

    let db_url = replace_db_name(&admin_url, &fresh_db);
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&db_url)
        .await
        .expect("connect to fresh test database");
    diesel_async::SimpleAsyncConnection::batch_execute(&mut conn, &autumn_harvest::test_init_sql())
        .await
        .expect("apply migrations to fresh test database");

    (db_url, container)
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool should build")
}

fn build_app(pool: &DbPool) -> HarvestApiApp {
    build_app_with_admin_boundary(pool, true)
}

/// Without the outer-auth-boundary declaration the built-in
/// `require_harvest_admin` guard applies — mirrors the `build_app_no_admin`
/// precedent in `fail_now_integration.rs`.
fn build_app_no_admin(pool: &DbPool) -> HarvestApiApp {
    build_app_with_admin_boundary(pool, false)
}

fn build_app_with_admin_boundary(pool: &DbPool, boundary: bool) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    if boundary {
        api_state.set_admin_auth_boundary(true);
    }
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("queue-pause-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::default(),
    ));
    harvest_api_router(api_state)
}

async fn read_json(response: axum::response::Response) -> (StatusCode, Value) {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).to_string()))
    };
    (status, json)
}

async fn post_json(app: &HarvestApiApp, uri: &str, body: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .header("x-harvest-admin", "true")
                .header("x-harvest-actor", TEST_ACTOR)
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .expect("POST request");
    read_json(response).await
}

/// A POST with no body and no content type, as a bare `curl -X POST` sends.
async fn post_no_body(app: &HarvestApiApp, uri: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("x-harvest-admin", "true")
                .header("x-harvest-actor", TEST_ACTOR)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("POST request");
    read_json(response).await
}

async fn get_json(app: &HarvestApiApp, uri: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(uri)
                .header("x-harvest-admin", "true")
                .header("x-harvest-actor", TEST_ACTOR)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("GET request");
    read_json(response).await
}

/// Enqueue `n` PENDING activity tasks on `queue` so the held-task count is
/// non-trivial.
async fn seed_pending_tasks(pool: &DbPool, queue: &str, n: usize) {
    let mut conn = pool.get().await.expect("pooled conn");
    for _ in 0..n {
        let exec_id = autumn_harvest::types::ExecutionId::new();
        diesel::sql_query(
            "INSERT INTO harvest_workflow_executions \
             (id, workflow_name, workflow_id, shard_id, input, queue_name) \
             VALUES ($1, 'qp_wf', $2, 0, '{}'::jsonb, $3)",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .bind::<diesel::sql_types::Text, _>(exec_id.to_string())
        .bind::<diesel::sql_types::Text, _>(queue)
        .execute(&mut conn)
        .await
        .expect("insert execution");

        diesel::sql_query(
            "INSERT INTO harvest_task_queue \
             (id, workflow_exec_id, task_type, queue_name, state, scheduled_at, input) \
             VALUES (gen_random_uuid(), $1, 'activity', $2, 'PENDING', NOW(), '{}'::jsonb)",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .bind::<diesel::sql_types::Text, _>(queue)
        .execute(&mut conn)
        .await
        .expect("insert task");
    }
}

#[derive(diesel::QueryableByName, Debug)]
struct AuditRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    operation: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    actor: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    target_type: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    target_id: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    status: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    route_or_command: String,
    /// `harvest_audit_log` has no metadata column, so the hold's reason (plus
    /// any on-behalf-of label and partial-failure text) is carried here.
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    error_summary: Option<String>,
}

async fn audit_rows(pool: &DbPool, operation: &str) -> Vec<AuditRow> {
    let mut conn = pool.get().await.expect("pooled conn");
    diesel::sql_query(
        "SELECT operation, actor, target_type, target_id, status, route_or_command, \
                error_summary \
         FROM harvest_audit_log WHERE operation = $1 ORDER BY occurred_at",
    )
    .bind::<diesel::sql_types::Text, _>(operation)
    .load::<AuditRow>(&mut conn)
    .await
    .expect("load audit rows")
}

// ── (a) + (b) + (c) + (d): the full operator round trip ─────────────────────

/// AC1/AC6/AC7: pause → list → resume, with audit rows on both mutations and
/// the held-task count surfaced on the read.
#[tokio::test]
async fn pause_list_resume_round_trip_with_audit() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);

    seed_pending_tasks(&pool, "email-workers", 3).await;

    // ── pause ────────────────────────────────────────────────────────────
    let (status, body) = post_json(
        &app,
        "/admin/queues/email-workers/pause",
        json!({"reason": "SMTP provider outage"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "pause body: {body}");
    wire_contract::queue_pause_shape(&body);
    assert_eq!(body["queue_name"], "email-workers");
    assert_eq!(body["newly_paused"], true);
    assert_eq!(body["reason"], "SMTP provider outage");
    assert_eq!(body["paused_by"], TEST_ACTOR);
    assert_eq!(
        body["held_task_count"], 3,
        "the pause response reports how much work is held"
    );
    assert!(
        body["paused_at"].is_string(),
        "paused_at must be surfaced: {body}"
    );

    // ── list (AC7) ───────────────────────────────────────────────────────
    let (status, body) = get_json(&app, "/admin/queues/paused").await;
    assert_eq!(status, StatusCode::OK, "list body: {body}");
    wire_contract::paused_queues_shape(&body);
    let queues = body["paused_queues"].as_array().expect("queues array");
    assert_eq!(queues.len(), 1, "exactly one paused queue: {body}");
    let q = &queues[0];
    assert_eq!(q["queue_name"], "email-workers");
    assert_eq!(q["reason"], "SMTP provider outage");
    assert_eq!(q["paused_by"], TEST_ACTOR);
    assert_eq!(q["held_task_count"], 3);
    assert!(q["paused_at"].is_string());

    // ── idempotent repeat (AC1) ──────────────────────────────────────────
    let (status, body) = post_json(
        &app,
        "/admin/queues/email-workers/pause",
        json!({"reason": "a second, different reason"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "repeat pause body: {body}");
    assert_eq!(
        body["newly_paused"], false,
        "a repeat pause is a no-op, not an error"
    );
    assert_eq!(
        body["reason"], "SMTP provider outage",
        "the ORIGINAL provenance is preserved — a repeat never rewrites who paused it or why"
    );
    assert_eq!(body["paused_by"], TEST_ACTOR);

    // ── resume ───────────────────────────────────────────────────────────
    let (status, body) = post_json(&app, "/admin/queues/email-workers/resume", json!({})).await;
    assert_eq!(status, StatusCode::OK, "resume body: {body}");
    wire_contract::queue_resume_shape(&body);
    assert_eq!(body["queue_name"], "email-workers");
    assert_eq!(body["newly_resumed"], true);
    assert_eq!(
        body["released_task_count"], 3,
        "resume reports how much work it released"
    );
    assert!(
        body["paused_duration_secs"].is_i64(),
        "resume reports how long the hold lasted: {body}"
    );
    assert_eq!(
        body["released_reason"], "SMTP provider outage",
        "resume echoes the reason it is releasing -- the pause row is deleted, \
         so this is the last moment the *why* is recoverable: {body}"
    );
    assert_eq!(body["released_paused_by"], TEST_ACTOR);

    let (status, body) = get_json(&app, "/admin/queues/paused").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body["paused_queues"]
            .as_array()
            .expect("queues array")
            .is_empty(),
        "nothing is paused after resume: {body}"
    );

    // ── audit (AC6) ──────────────────────────────────────────────────────
    let pauses = audit_rows(&pool, "queue.pause").await;
    assert_eq!(
        pauses.len(),
        2,
        "both the fresh pause AND the idempotent repeat are audited"
    );
    assert_eq!(pauses[0].actor, TEST_ACTOR, "operator identity is recorded");
    assert_eq!(pauses[0].operation, "queue.pause");
    assert_eq!(pauses[0].target_type, "queue");
    assert_eq!(pauses[0].target_id, "email-workers");
    assert_eq!(pauses[0].status, "succeeded");
    assert_eq!(
        pauses[0].route_or_command,
        "POST /admin/queues/{queue_name}/pause"
    );

    let resumes = audit_rows(&pool, "queue.resume").await;
    assert_eq!(resumes.len(), 1);
    assert_eq!(resumes[0].actor, TEST_ACTOR);
    assert_eq!(resumes[0].target_type, "queue");
    assert_eq!(resumes[0].target_id, "email-workers");
    assert_eq!(resumes[0].status, "succeeded");
    assert_eq!(
        resumes[0].route_or_command,
        "POST /admin/queues/{queue_name}/resume"
    );
}

/// An idempotent re-pause must audit the hold actually IN EFFECT, not the
/// reason the retry happened to carry (issue #807).
///
/// `pause_queue` preserves the ORIGINAL row on a re-pause, by design. A second
/// pause with a different or omitted reason leaves every shard held for the
/// *first* incident. The response body already reports the effective
/// provenance. The durable audit row survives the resume's `DELETE`. A row
/// that echoed the request would be the only permanent record of the hold. It
/// would name a reason that was in effect nowhere.
///
/// This is the wiring-level assertion for that contract. It drives the real
/// route and reads the real `harvest_audit_log` row. So it fails if the handler
/// ever uses the request's reason again. The per-activity sibling shares the
/// `held_holds_audit_reason` helper and call-site shape, and is unit-covered.
#[tokio::test]
async fn a_re_pause_audits_the_effective_hold_not_the_new_request() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);

    let (status, _) = post_json(
        &app,
        "/admin/queues/email-workers/pause",
        json!({"reason": "SMTP provider outage"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // The retry a real operator makes: same hold, different words.
    let (status, body) = post_json(
        &app,
        "/admin/queues/email-workers/pause",
        json!({"reason": "retry: unrelated wording"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "re-pause body: {body}");
    assert_eq!(
        body["newly_paused"], false,
        "the hold was already in effect"
    );
    assert_eq!(
        body["reason"], "SMTP provider outage",
        "the RESPONSE already reports the effective hold: {body}"
    );

    let pauses = audit_rows(&pool, "queue.pause").await;
    assert_eq!(pauses.len(), 2, "both attempts are audited");
    let repeat = pauses[1]
        .error_summary
        .as_deref()
        .expect("a successful pause still records its reason");
    assert!(
        repeat.contains("SMTP provider outage"),
        "the durable row must name the hold actually in effect -- it outlives \
         the response and the pause row; got {repeat}"
    );
    assert!(
        !repeat.contains("retry: unrelated wording"),
        "the request's reason is in effect on no shard and must not be recorded \
         as though it were; got {repeat}"
    );
}

// ── (e): resume of an unpaused queue is a no-op ─────────────────────────────

/// Resuming a queue that is not paused is an idempotent success, never a 404 or
/// a 500. An operator who retries after a lost response must not have to tell
/// "already resumed" from "failed".
#[tokio::test]
async fn resume_of_an_unpaused_queue_is_an_idempotent_no_op() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);

    let (status, body) = post_json(&app, "/admin/queues/never-paused/resume", json!({})).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["newly_resumed"], false);
    assert_eq!(body["released_task_count"], 0);
}

// ── (f): input validation ───────────────────────────────────────────────────

/// A blank or oversized queue name is rejected with a structured 400, never a
/// 500 and never a silently-created unusable row.
#[tokio::test]
async fn invalid_queue_names_are_rejected_with_400() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);

    // Whitespace-only.
    let (status, body) =
        post_json(&app, "/admin/queues/%20%20/pause", json!({"reason": "x"})).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "blank queue name must be 400: {body}"
    );

    // Over the 255-char cap.
    let long = "q".repeat(256);
    let (status, body) = post_json(
        &app,
        &format!("/admin/queues/{long}/pause"),
        json!({"reason": "x"}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "oversized queue name must be 400: {body}"
    );

    // Nothing was created.
    let (status, body) = get_json(&app, "/admin/queues/paused").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body["paused_queues"]
            .as_array()
            .expect("queues array")
            .is_empty(),
        "a rejected request must not create a pause row: {body}"
    );
}

/// A reason padded past the truncation cap must still hold the queue.
///
/// The route checks that the reason is not empty, then bounds it with
/// `truncate_operator_reason`. The check once ran on the raw string, but the
/// stored string was truncated. So 500+ leading spaces before real text passed
/// the check but truncated to pure whitespace. The core then rejected that on
/// every shard. The operator got an opaque 500, and the queue kept
/// dispatching. Normalizing at validation makes the two agree. It also keeps
/// the operator's words, so padding cannot eat the budget.
#[tokio::test]
async fn a_reason_padded_past_the_cap_still_holds_the_queue() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let queue = "padded-reason-workers";
    seed_pending_tasks(&pool, queue, 1).await;

    // 600 spaces then the real reason: passes the non-empty check, and a
    // pre-normalization truncation to 500 chars would leave only whitespace.
    let padded = format!("{}Stripe outage", " ".repeat(600));
    let (status, body) = post_json(
        &app,
        &format!("/admin/queues/{queue}/pause"),
        json!({ "reason": padded }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::OK,
        "a padded reason must not become a 500 with the queue still \
         dispatching: {body}"
    );
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(
        body["reason"], "Stripe outage",
        "the operator's actual words must survive the cap, not be evicted by \
         padding: {body}"
    );

    // The hold is genuinely in effect, not merely reported.
    let (status, body) = get_json(&app, "/admin/queues/paused").await;
    assert_eq!(status, StatusCode::OK);
    let queues = body["paused_queues"].as_array().expect("queues array");
    assert_eq!(queues.len(), 1, "the queue must actually be held: {body}");
    assert_eq!(queues[0]["queue_name"], queue);
    assert_eq!(queues[0]["reason"], "Stripe outage");

    // A genuinely blank reason is still the audited 400 the route promises.
    let (status, body) = post_json(
        &app,
        "/admin/queues/blank-reason-workers/pause",
        json!({ "reason": "   \t\n  " }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "a whitespace-only reason must stay a 400: {body}"
    );
}

// ── (g): admin gate ─────────────────────────────────────────────────────────

/// Without the outer auth boundary the built-in admin guard rejects both
/// mutating routes — pausing dispatch fleet-wide is an admin-only action.
#[tokio::test]
async fn pause_and_resume_require_admin() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app_no_admin(&pool);

    for (uri, body) in [
        ("/admin/queues/email-workers/pause", json!({"reason": "x"})),
        ("/admin/queues/email-workers/resume", json!({})),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .expect("POST request");
        assert_eq!(
            response.status(),
            StatusCode::UNAUTHORIZED,
            "{uri} must be admin-gated"
        );
    }
}

// ── (h): AC1 durability across a "plugin restart" ───────────────────────────

/// AC1: the paused state is durable and is re-applied before the worker pool
/// begins claiming. The gate is a ROW that the claim query reads, not a
/// process-local cache seeded at boot. So a fresh router over the same database
/// sees the hold at once. No boot window leaves a held queue claimable.
#[tokio::test]
async fn pause_survives_a_full_api_state_teardown() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);

    {
        let app = build_app(&pool);
        let (status, _) = post_json(
            &app,
            "/admin/queues/email-workers/pause",
            json!({"reason": "downstream outage"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        // `app` (and its whole HarvestApiState) is dropped here.
    }

    // A brand-new router + API state over the same database.
    let restarted = build_app(&pool);
    let (status, body) = get_json(&restarted, "/admin/queues/paused").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let queues = body["paused_queues"].as_array().expect("queues array");
    assert_eq!(
        queues.len(),
        1,
        "the pause survived the restart with no re-application step: {body}"
    );
    assert_eq!(queues[0]["queue_name"], "email-workers");
    assert_eq!(queues[0]["reason"], "downstream outage");

    // And the claim gate itself still holds — the authoritative check, not just
    // the read model.
    let mut conn = pool.get().await.expect("pooled conn");
    assert!(
        autumn_harvest::queue_pause::is_queue_paused(&mut conn, "email-workers")
            .await
            .expect("is_queue_paused"),
        "the claim-time gate must still see the queue as held after a restart"
    );
}

// ── Post-review hardening (AC7 multi-shard write path, partial reporting) ─────

/// Build a two-shard app: shard 0 is the live database, shard 1 points at an
/// unreachable URL. Mirrors the `workflow_reachability_integration.rs`
/// partial-shard harness.
fn build_two_shard_app(pool: &DbPool) -> HarvestApiApp {
    use autumn_harvest::shard::ShardedDbPool;
    use autumn_harvest::types::ShardId;

    // Shard 0 is the live database; shard 1 points at an unreachable URL, so
    // every operation against it fails at connection-acquire time.
    let mut shard_pools = std::collections::BTreeMap::new();
    shard_pools.insert(ShardId::new(0), pool.clone());
    shard_pools.insert(
        ShardId::new(1),
        build_pool("postgres://postgres:postgres@127.0.0.1:1/nonexistent"),
    );

    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::sharded(ShardedDbPool::from_map(
        shard_pools,
        ShardId::new(0),
    )));
    api_state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("queue-pause-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::new(
            vec![ShardId::new(0), ShardId::new(1)],
            vec![ShardId::new(0), ShardId::new(1)],
            ShardId::new(0),
        ),
    ));
    harvest_api_router(api_state)
}

/// AC7, the write half: `shard_id` scopes the hold to one shard, and the read
/// endpoint reports that scope back.
///
/// Every other test in this file exercises the fleet-wide default. This one
/// pins the *scoped* branch of `queue_pause_target_pools`. An operator uses it
/// when only one shard's downstream is degraded.
#[tokio::test]
async fn a_shard_scoped_pause_targets_only_that_shard() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_two_shard_app(&pool);

    // Shard 0 is live, so a hold scoped to it must fully apply (200), even
    // with shard 1 unreachable. A scoped request must not fan out.
    let (status, body) = post_json(
        &app,
        "/admin/queues/payments/pause",
        json!({ "reason": "shard-0 provider degraded", "shard_id": 0 }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "a hold scoped to a reachable shard must fully apply: {body}"
    );
    assert_eq!(body["status"], "complete");
    assert_eq!(body["ok"], true);
    assert_eq!(body["scope_shard_id"], 0);
    assert!(
        body.get("partial_failures").is_none(),
        "a fully-applied scoped hold must not report partial failures: {body}"
    );

    let (status, listed) = get_json(&app, "/admin/queues/paused").await;
    assert_eq!(status, StatusCode::OK);
    let entry = listed["paused_queues"]
        .as_array()
        .expect("paused_queues array")
        .iter()
        .find(|q| q["queue_name"] == "payments")
        .expect("the scoped hold must be listed");
    assert_eq!(
        entry["scope_shard_id"], 0,
        "the read endpoint must report the shard the hold was scoped to (AC7): {listed}"
    );
}

/// A *fleet-wide* hold that reaches only some shards is NOT in effect
/// fleet-wide, and must not be reported as an unqualified success.
///
/// The missed shards keep dispatching into the outage the operator is riding
/// out. A `200 {"ok": true}` here would silently fail the incident. The test
/// asserts the `207` / `ok: false` / `status: "partial"` shape instead.
#[tokio::test]
async fn a_partially_applied_fleet_wide_pause_is_reported_as_partial() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_two_shard_app(&pool);

    let (status, body) = post_json(
        &app,
        "/admin/queues/payments/pause",
        json!({ "reason": "provider outage" }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::MULTI_STATUS,
        "a hold that reached only some shards must NOT report 200: {body}"
    );
    assert_eq!(body["ok"], false, "partial application is not ok: {body}");
    assert_eq!(body["status"], "partial");
    assert!(
        body["partial_failures"]
            .as_str()
            .is_some_and(|s| s.contains("shard 1")),
        "the unreached shard must be named so the operator can act on it: {body}"
    );
}

/// A `shard_id` that no shard router knows is a `400`; the storage-pool guard
/// still answers `503`. Both are audited as failed attempts.
#[tokio::test]
async fn an_unknown_shard_id_is_rejected_and_audited() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_two_shard_app(&pool);

    let (status, body) = post_json(
        &app,
        "/admin/queues/payments/pause",
        json!({ "reason": "outage", "shard_id": 99 }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "an unknown shard id is a client error, not a 500: {body}"
    );

    // The rejected attempt on a fleet-wide dispatch kill switch must leave a
    // trail — an incident review needs the attempts, not only the successes.
    let rows = audit_rows(&pool, "queue.pause").await;
    assert!(
        rows.iter().any(|r| r.status == "failed"),
        "a rejected pause must be audited as failed: {rows:?}"
    );
}

/// A malformed body and a blank reason are likewise audited, not silently
/// dropped.
#[tokio::test]
async fn rejected_pause_attempts_are_audited() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);

    let (status, _) = post_json(
        &app,
        "/admin/queues/payments/pause",
        json!({ "shard_id": 0 }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "missing reason is a 400");

    let (status, _) = post_json(&app, "/admin/queues/%20%20/pause", json!({ "reason": "x" })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "blank queue name is a 400");

    let rows = audit_rows(&pool, "queue.pause").await;
    assert_eq!(
        rows.iter().filter(|r| r.status == "failed").count(),
        2,
        "both rejected attempts must be audited: {rows:?}"
    );
    assert!(
        rows.iter().all(|r| r.actor == TEST_ACTOR),
        "a rejected attempt must record WHO attempted it: {rows:?}"
    );
}

/// A partially-applied hold must READ BACK as `partial_fleet`, not `fleet`
/// (issue #619).
///
/// The `207` on the pause request only helps the operator watching that
/// request. Minutes later, for another operator, process or the Vantage
/// banner, the only surface is `GET /admin/queues/paused`. There the stored
/// `scope_shard_id: null` is byte-identical to a complete fleet-wide hold. The
/// missed shards persist **no row at all**. A read of intent would show a
/// half-open queue as fully held while it kept dispatching into the outage.
///
/// Exercises the real fan-out (`pools_by_shard` + `expected_shards`) that the
/// pure `effective_scope_reflects_real_coverage_not_stored_intent` unit test
/// mocks. Shard 1 is unreachable, so it is expected-but-not-holding.
#[tokio::test]
async fn a_partially_applied_hold_reads_back_as_partial_fleet_not_fleet_wide() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_two_shard_app(&pool);

    // Fleet-wide request that can only reach shard 0.
    let (status, body) = post_json(
        &app,
        "/admin/queues/payments/pause",
        json!({ "reason": "provider outage" }),
    )
    .await;
    assert_eq!(status, StatusCode::MULTI_STATUS, "partial write: {body}");

    let (status, body) = get_json(&app, "/admin/queues/paused").await;
    assert_eq!(status, StatusCode::OK, "the read must not 500: {body}");
    let entries = body["paused_queues"]
        .as_array()
        .expect("paused_queues array");
    let entry = entries
        .iter()
        .find(|e| e["queue_name"] == "payments")
        .unwrap_or_else(|| panic!("the held queue must be listed: {body}"));

    assert_eq!(
        entry["effective_scope"], "partial_fleet",
        "shard 1 never stopped dispatching, so this hold does not cover the \
         fleet -- reporting `fleet` here is the mis-read that lets an operator \
         believe an outage is contained when it is not: {body}"
    );
    // The recorded INTENT is still reported verbatim. It is null for both a
    // complete and a partial fleet-wide hold, so coverage must be derived.
    assert!(
        entry["scope_shard_id"].is_null(),
        "the stored intent is unchanged (fleet-wide request): {body}"
    );
}

/// The complementary case: a hold that really does cover every expected shard
/// reads back as `fleet`, so the partial signal above is not simply always-on.
#[tokio::test]
async fn a_complete_hold_reads_back_as_fleet_wide() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);

    let (status, body) = post_json(
        &app,
        "/admin/queues/payments/pause",
        json!({ "reason": "provider outage" }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "single-shard write is complete: {body}"
    );

    let (status, body) = get_json(&app, "/admin/queues/paused").await;
    assert_eq!(status, StatusCode::OK);
    let entry = body["paused_queues"]
        .as_array()
        .expect("paused_queues array")
        .iter()
        .find(|e| e["queue_name"] == "payments")
        .unwrap_or_else(|| panic!("the held queue must be listed: {body}"))
        .clone();
    assert_eq!(
        entry["effective_scope"], "fleet",
        "every expected shard holds the queue: {body}"
    );
}

/// A deliberately shard-scoped hold is not "partially applied" — the operator
/// asked for one shard and got one shard.
#[tokio::test]
async fn a_shard_scoped_hold_reads_back_as_shard_not_partial() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_two_shard_app(&pool);

    let (status, body) = post_json(
        &app,
        "/admin/queues/payments/pause",
        json!({ "reason": "shard-0 provider degraded", "shard_id": 0 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "a scoped write is complete: {body}");

    let (status, body) = get_json(&app, "/admin/queues/paused").await;
    assert_eq!(status, StatusCode::OK);
    let entry = body["paused_queues"]
        .as_array()
        .expect("paused_queues array")
        .iter()
        .find(|e| e["queue_name"] == "payments")
        .unwrap_or_else(|| panic!("the held queue must be listed: {body}"))
        .clone();
    assert_eq!(
        entry["effective_scope"], "shard",
        "an intentional shard-scoped hold must not be flagged as an incomplete \
         fleet-wide one -- that would train operators to ignore the signal: {body}"
    );
    assert_eq!(entry["scope_shard_id"], 0, "recorded intent: {body}");
}

/// A typo'd body field must not widen a scoped request to the whole fleet
/// (issue #619 review).
///
/// `shard_id`'s *absence* means fleet-wide, so serde's default leniency turns
/// `{"shard": 1}` into `shard_id: None` — and on resume that releases **every**
/// shard's hold while returning success. This drives the destructive direction
/// end to end: hold two shards, send the typo, and assert the holds survive.
#[tokio::test]
async fn a_typod_resume_field_is_rejected_and_the_hold_survives() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);

    let (status, body) = post_json(
        &app,
        "/admin/queues/payments/pause",
        json!({ "reason": "provider outage" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "pause must apply: {body}");

    // `shard` instead of `shard_id` — one character short of a scoped release.
    let (status, body) =
        post_json(&app, "/admin/queues/payments/resume", json!({ "shard": 0 })).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "an unknown field must be a 400, not a silent fleet-wide release: {body}"
    );

    // The hold is still in effect: the typo released nothing.
    let (status, body) = get_json(&app, "/admin/queues/paused").await;
    assert_eq!(status, StatusCode::OK, "read must not 500: {body}");
    let still_held = body["paused_queues"]
        .as_array()
        .expect("paused_queues array")
        .iter()
        .any(|e| e["queue_name"] == "payments");
    assert!(
        still_held,
        "the rejected resume must leave the hold untouched -- releasing it would \
         resume dispatch into the very outage the operator is riding out: {body}"
    );

    // The rejection is audited, like every other queue-control rejection.
    let resume_audits = audit_rows(&pool, "queue.resume").await;
    assert!(
        resume_audits.iter().any(|r| r.status == "failed"),
        "a rejected fleet-wide-kill-switch request must leave an audit trail: \
         {resume_audits:?}"
    );

    // The correctly-spelled field still works, so the guard is not over-broad.
    let (status, body) = post_json(
        &app,
        "/admin/queues/payments/resume",
        json!({ "shard_id": 0 }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "the legitimate scoped release must still be accepted: {body}"
    );
}

/// The operator `reason` is bounded at the API boundary. So it is never stored
/// at an unbounded size, or rendered at one on every Vantage Workers page load.
#[tokio::test]
async fn an_oversized_reason_is_truncated_not_stored_whole() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);

    let huge = "x".repeat(5_000);
    let (status, body) = post_json(
        &app,
        "/admin/queues/payments/pause",
        json!({ "reason": huge }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let stored = body["reason"].as_str().expect("reason echoed");
    assert!(
        stored.len() <= 500,
        "the durable operator reason must be capped at the API boundary, got {} bytes",
        stored.len()
    );
}

/// An idempotent re-pause must echo the hold that is actually in effect,
/// including its **scope** (issue #619).
///
/// `pause_queue` preserves the ORIGINAL provenance on a re-pause, by design.
/// The handler already echoes the preserved `reason`/`paused_by`/`paused_at`.
/// The scope must travel with them. A fleet-wide re-pause of a shard-scoped
/// hold once reported `scope_shard_id: null` with `newly_paused: false`. That
/// described a one-shard hold as fleet-wide. An operator could then believe an
/// outage was contained when it was not.
#[tokio::test]
async fn an_idempotent_repause_echoes_the_effective_scope_not_the_request() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);

    // Original hold: scoped to shard 0.
    let (status, body) = post_json(
        &app,
        "/admin/queues/payments/pause",
        json!({ "reason": "shard-0 provider degraded", "shard_id": 0 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "first pause must apply: {body}");
    assert_eq!(body["newly_paused"], true);
    assert_eq!(body["scope_shard_id"], 0);

    // Re-pause with NO shard_id (a fleet-wide request). The core preserves the
    // original row, so the response must describe THAT row, not this request.
    let (status, body) = post_json(
        &app,
        "/admin/queues/payments/pause",
        json!({ "reason": "different reason, ignored on a no-op" }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "re-pause is an idempotent no-op: {body}"
    );
    assert_eq!(
        body["newly_paused"], false,
        "the queue was already held, so nothing transitioned: {body}"
    );
    assert_eq!(
        body["reason"], "shard-0 provider degraded",
        "the ORIGINAL reason is preserved (pre-existing contract): {body}"
    );
    assert_eq!(
        body["scope_shard_id"], 0,
        "the effective scope must be preserved alongside the reason -- reporting \
         null here would describe a shard-scoped hold as fleet-wide: {body}"
    );
}

/// A pause-state lookup that FAILS must not be read as "no queues paused".
///
/// During an incident, the eligibility explainer answers "why is nothing being
/// claimed from this queue?". A database error read as an empty paused set
/// gives a confident, wrong "nothing is holding it". That is the most
/// misleading answer this endpoint can give. The sibling rate-limit read in the
/// same function already propagates, so this also restores consistency.
///
/// The test drops `harvest_queue_pauses` to inject the fault. That is the one
/// way to fail the lookup without reaching into the pool internals. The lookup
/// has no `to_regclass` guard, so a missing table is a genuine error.
#[tokio::test]
async fn a_failed_pause_lookup_surfaces_as_an_error_not_an_empty_paused_set() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);

    // A pending task so the explainer has something to reason about.
    seed_pending_tasks(&pool, "payments", 1).await;

    // Sanity: the explainer works before the fault is injected.
    let (status, _body) = get_json(&app, "/admin/queues/payments/eligibility").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "the explainer must be healthy before the fault is injected"
    );

    {
        let mut conn = pool.get().await.expect("pooled conn");
        diesel::sql_query("DROP TABLE harvest_queue_pauses")
            .execute(&mut conn)
            .await
            .expect("drop the pause table to fail the lookup");
    }

    let (status, body) = get_json(&app, "/admin/queues/payments/eligibility").await;
    assert!(
        status.is_server_error(),
        "a failed pause-state lookup must propagate, not be reported as \
         'no queues paused' with a 200: got {status} {body}"
    );
}

// ── POST /activities/{activity_name}/pause and /resume ───────────────────────

/// Enqueue one `PENDING` task of the activity type `activity`.
async fn seed_pending_activity_task(pool: &DbPool, activity: &str) {
    let mut conn = pool.get().await.expect("pooled conn");
    let exec_id = autumn_harvest::types::ExecutionId::new();
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions \
         (id, workflow_name, workflow_id, shard_id, input, queue_name) \
         VALUES ($1, 'ap_wf', $2, 0, '{}'::jsonb, 'default')",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>(exec_id.to_string())
    .execute(&mut conn)
    .await
    .expect("insert execution");
    diesel::sql_query(
        "INSERT INTO harvest_task_queue \
         (id, workflow_exec_id, task_type, activity_name, queue_name, state, scheduled_at, input) \
         VALUES (gen_random_uuid(), $1, 'activity', $2, 'default', 'PENDING', NOW(), '{}'::jsonb)",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>(activity)
    .execute(&mut conn)
    .await
    .expect("insert task");
}

/// The app of the activity list test: three registered activities, and an
/// admin gate when `boundary` is `false`.
fn build_catalog_app(pool: &DbPool, boundary: bool) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(boundary);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(
            vec![],
            vec![
                catalog::ops_hung_info(),
                catalog::ops_flaky_info(),
                catalog::ops_local_info(),
            ],
        )),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("queue-pause-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::default(),
    ));
    harvest_api_router(api_state)
}

/// The status of a `GET` of `uri` with no admin header.
async fn get_status_unauthenticated(app: &HarvestApiApp, uri: &str) -> StatusCode {
    app.clone()
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .expect("GET request")
        .status()
}

/// `GET /activities` merges the registered catalog with the holds, and a
/// hold of an unregistered name is listed too. `GET /activities/{name}`
/// answers one entry. Both reads need admin. The SQLite twin has the same
/// name.
#[tokio::test]
async fn the_activity_list_merges_the_catalog_with_the_holds() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_catalog_app(&pool, true);
    let (status, held) = post_json(
        &app,
        "/activities/ops_hung/pause",
        json!({ "reason": "downstream down" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{held}");
    let (status, ghost) = post_json(&app, "/activities/ghost/pause", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{ghost}");

    let (status, list) = get_json(&app, "/activities").await;
    assert_eq!(status, StatusCode::OK, "{list}");
    let names = wire_contract::activity_list_shape(&list);
    assert_eq!(names, ["ghost", "ops_flaky", "ops_hung", "ops_local"]);
    let entry = |name: &str| {
        list["activities"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["activity_name"] == name)
            .cloned()
            .unwrap()
    };
    let hung = entry("ops_hung");
    assert_eq!(hung["registered"], true);
    assert_eq!(hung["paused"], true);
    assert_eq!(hung["paused_reason"], "downstream down");
    assert_eq!(hung["effective_scope"], "fleet");
    assert_eq!(hung["queue_name"], "default");
    let flaky = entry("ops_flaky");
    assert_eq!(flaky["paused"], false);
    assert_eq!(flaky["held_task_count"], 0);
    assert_eq!(entry("ops_local")["is_local"], true);
    assert_eq!(entry("ghost")["registered"], false);

    let (status, one) = get_json(&app, "/activities/ops_hung").await;
    assert_eq!(status, StatusCode::OK, "{one}");
    wire_contract::activity_read_shape(&one);
    assert_eq!(one["activity"], hung);
    assert_eq!(one["status"], "complete");
    let (status, missing) = get_json(&app, "/activities/nope").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");
    let (status, padded) = get_json(&app, "/activities/%20ops_hung%20").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{padded}");

    let guarded = build_catalog_app(&pool, false);
    assert_eq!(
        get_status_unauthenticated(&guarded, "/activities").await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        get_status_unauthenticated(&guarded, "/activities/ops_hung").await,
        StatusCode::UNAUTHORIZED
    );
}

/// A pause holds an activity type until the resume. Both answers keep the
/// shared wire contract. The SQLite twin is
/// `an_activity_pause_holds_its_type_until_the_resume`.
#[tokio::test]
async fn an_activity_pause_holds_its_type_until_the_resume() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    seed_pending_activity_task(&pool, "charge").await;

    let (status, body) = post_json(&app, "/activities/charge/pause", json!({})).await;
    assert_eq!(status, StatusCode::OK, "pause body: {body}");
    wire_contract::activity_pause_shape(&body);
    assert_eq!(body["activity_name"], "charge");
    assert_eq!(body["newly_paused"], true);
    assert_eq!(body["reason"], "operator pause (no reason given)");
    assert_eq!(body["paused_by"], TEST_ACTOR);
    assert_eq!(body["held_task_count"], 1);
    assert_eq!(body["shards"][0]["shard_id"], 0);

    // A repeat keeps the first provenance.
    let (status, body) = post_json(
        &app,
        "/activities/charge/pause",
        json!({ "reason": "later", "actor": "oncall-bot" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "repeat body: {body}");
    assert_eq!(body["newly_paused"], false);
    assert_eq!(body["paused_by"], TEST_ACTOR);

    // A resume takes no field.
    let (status, body) =
        post_json(&app, "/activities/charge/resume", json!({ "actor": "x" })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "refused body: {body}");

    let (status, body) = post_json(&app, "/activities/charge/resume", json!({})).await;
    assert_eq!(status, StatusCode::OK, "resume body: {body}");
    wire_contract::activity_resume_shape(&body);
    assert_eq!(body["newly_resumed"], true);
    assert_eq!(body["released_task_count"], 1);
    assert_eq!(body["released_reason"], "operator pause (no reason given)");

    // A body label names the operator. The audit row keeps the caller.
    let (status, body) = post_json(
        &app,
        "/activities/charge/pause",
        json!({ "reason": "drill", "actor": "oncall-bot" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "labelled body: {body}");
    assert_eq!(body["paused_by"], "oncall-bot");
    let rows = audit_rows(&pool, "activity.pause").await;
    let last = rows.last().expect("an audit row");
    assert_eq!(last.actor, TEST_ACTOR);
    assert_eq!(last.target_type, "activity");
    let summary = last.error_summary.as_deref().unwrap_or_default();
    assert!(summary.contains("on behalf of: oncall-bot"), "{summary}");
    let resumes = audit_rows(&pool, "activity.resume").await;
    assert_eq!(
        resumes.len(),
        2,
        "the refused resume is audited: {resumes:?}"
    );
    assert_eq!(resumes[0].status, "failed");
}

/// A pause and a resume with no body take the defaults, as `{}` does. The
/// test above covers the `{}` shape. The SQLite test of the same name as
/// the test above sends a bare pause, and its twin
/// `an_activity_pause_takes_an_empty_json_object` sends `{}`.
#[tokio::test]
async fn an_activity_pause_and_resume_take_no_body() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    seed_pending_activity_task(&pool, "charge").await;

    let (status, body) = post_no_body(&app, "/activities/charge/pause").await;
    assert_eq!(status, StatusCode::OK, "pause body: {body}");
    wire_contract::activity_pause_shape(&body);
    assert_eq!(body["activity_name"], "charge");
    assert_eq!(body["newly_paused"], true);
    assert_eq!(body["reason"], "operator pause (no reason given)");
    assert_eq!(body["paused_by"], TEST_ACTOR);
    assert_eq!(body["held_task_count"], 1);

    let (status, body) = post_no_body(&app, "/activities/charge/resume").await;
    assert_eq!(status, StatusCode::OK, "resume body: {body}");
    wire_contract::activity_resume_shape(&body);
    assert_eq!(body["newly_resumed"], true);
    assert_eq!(body["released_task_count"], 1);

    let pauses = audit_rows(&pool, "activity.pause").await;
    assert_eq!(pauses.len(), 1, "{pauses:?}");
    assert_eq!(pauses[0].status, "succeeded");
    let resumes = audit_rows(&pool, "activity.resume").await;
    assert_eq!(resumes.len(), 1, "{resumes:?}");
    assert_eq!(resumes[0].status, "succeeded");
}
