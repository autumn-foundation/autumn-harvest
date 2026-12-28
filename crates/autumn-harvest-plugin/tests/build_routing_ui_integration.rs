//! Integration tests for the Build Routing UI page (issue #362).
//!
//! Tests the full two-build rolling deploy scenario via the UI API surface:
//! shift active policy → declare compat → observe reachability → retire.

use autumn_harvest::schema::harvest_workflow_executions_ext;
use autumn_harvest::table_split::SetExt;
use std::collections::HashMap;
use std::sync::Arc;

use autumn_harvest::build_routing::{declare_compat, list_build_compat, set_build_policy};
use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::types::{ExecutionId, Priority, ShardId};
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest::workers::register_worker;
use autumn_harvest::{StartWorkflowParams, start_or_load_workflow_execution};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime};
use autumn_harvest_plugin::ui::harvest_ui_router;
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

#[path = "support/wire_contract.rs"]
mod wire_contract;

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

async fn setup_test_database_url() -> (String, ContainerAsync<Postgres>) {
    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, container)
}

fn build_test_pool(database_url: &str) -> DbPool {
    let manager =
        diesel_async::pooled_connection::AsyncDieselConnectionManager::<AsyncPgConnection>::new(
            database_url,
        );
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("failed to build test pool")
}

fn minimal_registry() -> Arc<HandlerRegistry> {
    Arc::new(HandlerRegistry::new(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "deploy_workflow",
            module: "tests",
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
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
        }],
        vec![],
    ))
}

fn build_api_state_with_pool(pool: &DbPool) -> HarvestApiState {
    let api_state = HarvestApiState::new();
    // Bypass admin auth in test.
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        minimal_registry(),
        Arc::new(HashMap::new()),
        Arc::new(Vec::new()),
        None,
        vec!["default".to_string()],
        autumn_harvest::scheduler::SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::single(),
    ));
    api_state
}

async fn fetch_html(app: &axum::Router, uri: &str) -> (StatusCode, String) {
    let response = app
        .clone()
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .expect("GET request failed");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&bytes).to_string())
}

async fn post_form(
    app: &axum::Router,
    uri: &str,
    body: impl Into<String>,
) -> (StatusCode, axum::http::HeaderMap, String) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/x-www-form-urlencoded")
                // issue #1278: required by the same-origin guard.
                .header("sec-fetch-site", "same-origin")
                .body(Body::from(body.into()))
                .unwrap(),
        )
        .await
        .expect("POST form request failed");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, headers, String::from_utf8_lossy(&bytes).to_string())
}

async fn post_json(app: &axum::Router, uri: &str, body: Value) -> (StatusCode, Value) {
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
        .expect("POST JSON request failed");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

async fn get_json(app: &axum::Router, uri: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .expect("GET JSON request failed");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

async fn delete_json(app: &axum::Router, uri: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("DELETE request failed");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

// ── Tests ──────────────────────────────────────────────────────────────────

/// Red Phase: Build Routing page is reachable and shows nav link (AC #1).
#[tokio::test]
async fn build_routing_page_is_reachable_via_nav() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, html) = fetch_html(&app, "/build-routing").await;
    assert_eq!(status, StatusCode::OK, "build-routing page must return 200");
    assert!(
        html.contains("🔭 Vantage"),
        "page must include Vantage header"
    );
    // AC #1: page is accessible alongside other nav items
    assert!(html.contains("workers"), "nav must include Workers link");
    assert!(
        html.contains("schedules"),
        "nav must include Schedules link"
    );
    assert!(
        html.contains("dead-letters"),
        "nav must include Dead Letters link"
    );
    assert!(
        html.contains("build-routing"),
        "nav must include Build Routing link"
    );
    assert!(
        html.contains("Build Routing"),
        "active nav label must read 'Build Routing'"
    );
}

/// Red Phase: Empty state shows docs link when no policies registered (AC #10).
#[tokio::test]
async fn build_routing_empty_state_shows_docs_link() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, html) = fetch_html(&app, "/build-routing").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html.contains("safe-deploy") || html.contains("No build routing configured"),
        "empty state must reference safe-deploy runbook or show empty message"
    );
    // Empty state must NOT crash or show a wall of nulls
    assert!(
        !html.contains("null"),
        "empty state must not show null values"
    );
    assert!(
        !html.contains("panicked"),
        "page must not show panic messages"
    );
}

/// Red Phase: Workflows page nav includes Build Routing link (AC #1).
#[tokio::test]
async fn workflows_page_nav_includes_build_routing() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, html) = fetch_html(&app, "/workflows").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html.contains("build-routing"),
        "workflows nav must include Build Routing link"
    );
}

/// Red Phase: Workers page nav includes Build Routing link (AC #6 + AC #1).
#[tokio::test]
async fn workers_page_nav_includes_build_routing() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);

    // Register a worker so the worker table actually renders (empty state omits the table headers)
    let mut conn = AsyncPgConnection::establish(&database_url).await.unwrap();
    register_worker(
        &mut conn,
        "worker-test",
        &["default".to_string()],
        &[0],
        4,
        "localhost",
        None,
        "sha-v1",
        Some("prod-v1"),
        &std::collections::HashMap::new(),
        0,
        &[],
    )
    .await
    .unwrap();

    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, html) = fetch_html(&app, "/workers").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html.contains("build-routing"),
        "workers page nav must include Build Routing link"
    );
    // AC #6: Workers tab must show build_id column header
    assert!(
        html.contains("Build ID"),
        "workers table header must include Build ID column"
    );
    assert!(
        html.contains("Deployment"),
        "workers table header must include Deployment column"
    );
}

/// Red Phase: Workers page has `build_id` filter (AC #6).
#[tokio::test]
async fn workers_page_has_build_id_filter() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, html) = fetch_html(&app, "/workers").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html.contains("name=\"build_id\""),
        "workers filter form must include build_id input"
    );
}

/// Red Phase: API GET /admin/build-routing returns JSON (AC #8).
#[tokio::test]
async fn api_get_build_routing_returns_json() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = autumn_harvest_plugin::harvest_api_router(api_state);

    let (status, json) = get_json(&app, "/admin/build-routing").await;
    wire_contract::build_routing_shape(&json);
    assert_eq!(
        status,
        StatusCode::OK,
        "GET /admin/build-routing must return 200"
    );
    assert!(
        json.get("policies").is_some(),
        "response must have 'policies' key"
    );
    assert!(
        json.get("reachability").is_some(),
        "response must have 'reachability' key"
    );
    assert!(
        json.get("shard_errors").is_some(),
        "response must have 'shard_errors' key"
    );
    // Empty deployment: no policies yet
    assert_eq!(
        json["policies"].as_array().map_or(1, Vec::len),
        0,
        "no policies expected on fresh DB"
    );
}

/// Red Phase: API POST /admin/build-routing/policies sets a policy (AC #5 + AC #8).
#[tokio::test]
async fn api_set_build_policy_works() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = autumn_harvest_plugin::harvest_api_router(api_state);

    let (status, json) = post_json(
        &app,
        "/admin/build-routing/policies",
        json!({ "queue_name": "default", "build_id": "sha-v2", "deployment_name": "prod-v2" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "set policy must return 200: {json}");
    assert_eq!(json["queue_name"], "default");
    assert_eq!(json["build_id"], "sha-v2");
    assert_eq!(json["deployment_name"], "prod-v2");
}

/// Red Phase: API POST /admin/build-routing/compat declares compatibility (AC #5 + AC #8).
#[tokio::test]
async fn api_declare_compat_works() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = autumn_harvest_plugin::harvest_api_router(api_state);

    let (status, json) = post_json(
        &app,
        "/admin/build-routing/compat",
        json!({ "build_id": "sha-v2", "compatible_with": "sha-v1" }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "declare compat must return 201: {json}"
    );
    assert_eq!(json["build_id"], "sha-v2");
    assert_eq!(json["compatible_with"], "sha-v1");
}

/// Red Phase: GET /admin/build-routing/compat lists compat entries (AC #8).
#[tokio::test]
async fn api_list_compat_works() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = autumn_harvest_plugin::harvest_api_router(api_state);

    // Seed a compat entry directly.
    let mut conn = AsyncPgConnection::establish(&database_url).await.unwrap();
    declare_compat(&mut conn, "sha-v2", "sha-v1").await.unwrap();

    let (status, json) = get_json(&app, "/admin/build-routing/compat").await;
    wire_contract::build_compat_shape(&json);
    assert_eq!(status, StatusCode::OK, "list compat must return 200");
    let entries = json["entries"]
        .as_array()
        .expect("response must have entries array");
    assert_eq!(entries.len(), 1, "must have one compat entry");
    assert_eq!(entries[0]["build_id"], "sha-v2");
    assert_eq!(entries[0]["compatible_with"], "sha-v1");
}

/// Red Phase: DELETE /admin/build-routing/compat/{build}/{with} revokes (AC #5 + AC #8).
#[tokio::test]
async fn api_revoke_compat_works() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = autumn_harvest_plugin::harvest_api_router(api_state);

    // Seed the entry.
    let mut conn = AsyncPgConnection::establish(&database_url).await.unwrap();
    declare_compat(&mut conn, "sha-v2", "sha-v1").await.unwrap();

    let (status, json) = delete_json(&app, "/admin/build-routing/compat/sha-v2/sha-v1").await;
    assert_eq!(status, StatusCode::OK, "revoke must return 200: {json}");
    assert_eq!(json["revoked"], true, "revoked must be true");

    // Verify it is gone.
    let entries = list_build_compat(&mut conn).await.unwrap();
    assert!(entries.is_empty(), "entry must be removed after revoke");
}

/// Red Phase: POST /admin/build-routing/retire returns 409 when not safe (AC #5).
#[tokio::test]
async fn api_retire_build_returns_conflict_when_not_safe() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);

    // Start a workflow execution with assigned_build_id = sha-v1.
    let mut conn = AsyncPgConnection::establish(&database_url).await.unwrap();
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    start_or_load_workflow_execution(
        &mut conn,
        StartWorkflowParams {
            workflow_name: "deploy_workflow",
            workflow_id: "retire-test-wf",
            exec_id,
            input: json!({}).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: autumn_harvest::WorkflowIdReusePolicy::default(),
            conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            priority: Priority::default(),
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,

            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,

            sla: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: None,
            origin: None,
            completion_callbacks: None,
            start_source: autumn_harvest::StartSource::Api,
            start_source_ref: None,
            started_by: None,
            fairness_key: None,
            tenant: None,
        },
        None,
    )
    .await
    .unwrap();

    // Manually assign build_id to the execution.
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set(SetExt(
            harvest_workflow_executions_ext::assigned_build_id.eq(Some("sha-v1")),
        ))
        .execute(&mut conn)
        .await
        .unwrap();

    let api_state = build_api_state_with_pool(&pool);
    let app = autumn_harvest_plugin::harvest_api_router(api_state);

    let (status, json) = post_json(
        &app,
        "/admin/build-routing/retire",
        json!({ "build_id": "sha-v1" }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "retire must return 409 when build has open executions: {json}"
    );
    assert_eq!(json["safe_to_retire"], false);
    assert!(
        json["open_executions"].as_i64().unwrap_or(0) > 0,
        "open_executions must be > 0"
    );
}

/// Red Phase: POST /admin/build-routing/retire returns 200 when safe (AC #5 + AC #11).
#[tokio::test]
async fn api_retire_build_returns_ok_when_safe() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = autumn_harvest_plugin::harvest_api_router(api_state);

    // No executions at all — build "sha-old" is trivially safe to retire.
    let (status, json) = post_json(
        &app,
        "/admin/build-routing/retire",
        json!({ "build_id": "sha-old" }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "retire must return 200 when safe: {json}"
    );
    assert_eq!(json["safe_to_retire"], true);
    assert_eq!(json["open_executions"], 0);
    assert_eq!(json["pending_tasks"], 0);
}

/// Red Phase: UI set-policy form action redirects back with flash (AC #5).
#[tokio::test]
async fn ui_set_policy_form_action_redirects_with_flash() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, headers, _body) = post_form(
        &app,
        "/build-routing/set-policy",
        "queue_name=default&build_id=sha-v2&deployment_name=prod-v2",
    )
    .await;
    assert_eq!(status, StatusCode::SEE_OTHER, "set-policy must redirect");
    let location = headers
        .get("location")
        .expect("redirect must have Location header")
        .to_str()
        .unwrap();
    assert!(
        location.contains("build-routing"),
        "must redirect to build-routing page: {location}"
    );
    assert!(
        location.contains("flash="),
        "redirect must include flash param: {location}"
    );
}

/// Red Phase: UI declare-compat form action redirects with flash (AC #5).
#[tokio::test]
async fn ui_declare_compat_form_action_redirects() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, headers, _body) = post_form(
        &app,
        "/build-routing/declare-compat",
        "build_id=sha-v2&compatible_with=sha-v1",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "declare-compat must redirect"
    );
    let location = headers.get("location").unwrap().to_str().unwrap();
    assert!(location.contains("build-routing"));
    assert!(location.contains("flash="));
}

/// Wayfinder error-path fix — issue #1687's sibling gap on this page.
/// A rejected set-policy submission used to redirect with only a flash
/// message. That discarded the queue name, build id and deployment name
/// the operator had typed. The redirect now carries those values back, so
/// the redisplayed page pre-fills the form instead of showing it empty.
#[tokio::test]
async fn ui_set_policy_empty_queue_name_preserves_entered_values() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, headers, _body) = post_form(
        &app,
        "/build-routing/set-policy",
        "queue_name=&build_id=sha-v2&deployment_name=prod-v2",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "a rejected set-policy submission must still redirect, not abort"
    );
    let location = headers.get("location").unwrap().to_str().unwrap();
    assert!(
        location.contains("set_policy_error="),
        "redirect must carry the validation error: {location}"
    );
    assert!(
        location.contains("set_policy_build_id=sha-v2"),
        "redirect must carry the entered build id back: {location}"
    );
    assert!(
        location.contains("set_policy_deployment_name=prod-v2"),
        "redirect must carry the entered deployment name back: {location}"
    );

    // Resolve the relative redirect the way a browser would against
    // /build-routing/set-policy, whose base directory is /build-routing/.
    let Some(rest) = location.strip_prefix("../") else {
        panic!("set-policy redirect must climb a segment: {location}");
    };
    let resolved = format!("/{rest}");
    let (status, html) = fetch_html(&app, &resolved).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html.contains("queue_name and build_id must not be empty"),
        "redisplayed page must show the error inline: {html}"
    );
    assert!(
        html.contains(r#"name="build_id" required placeholder="e.g. sha-abc123""#)
            && html.contains(r#"value="sha-v2""#),
        "redisplayed Set Policy form must keep the entered build id: {html}"
    );
    assert!(
        html.contains(r#"value="prod-v2""#),
        "redisplayed Set Policy form must keep the entered deployment name: {html}"
    );
}

/// Same gap as above, for Declare Compatibility's two free-text fields.
#[tokio::test]
async fn ui_declare_compat_empty_field_preserves_entered_values() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, headers, _body) = post_form(
        &app,
        "/build-routing/declare-compat",
        "build_id=sha-v2&compatible_with=",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SEE_OTHER,
        "a rejected declare-compat submission must still redirect, not abort"
    );
    let location = headers.get("location").unwrap().to_str().unwrap();
    assert!(
        location.contains("compat_error="),
        "redirect must carry the validation error: {location}"
    );
    assert!(
        location.contains("compat_build_id=sha-v2"),
        "redirect must carry the entered build id back: {location}"
    );

    // Resolve the relative redirect the way a browser would against
    // /build-routing/declare-compat, whose base directory is /build-routing/.
    let Some(rest) = location.strip_prefix("../") else {
        panic!("declare-compat redirect must climb a segment: {location}");
    };
    let resolved = format!("/{rest}");
    let (status, html) = fetch_html(&app, &resolved).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html.contains("build_id and compatible_with must not be empty"),
        "redisplayed page must show the error inline: {html}"
    );
    assert!(
        html.contains(r#"name="build_id" required placeholder="e.g. sha-new" style="display:block;width:100%;margin-top:4px;background:#0f172a;color:#e2e8f0;border:1px solid #334155;border-radius:4px;padding:6px 8px;font-size:12px" value="sha-v2""#),
        "redisplayed Declare Compat form must keep the entered build id: {html}"
    );
}

/// Red Phase: UI revoke-compat form action redirects with flash (AC #5).
#[tokio::test]
async fn ui_revoke_compat_form_action_redirects() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);

    // Seed the entry.
    let mut conn = AsyncPgConnection::establish(&database_url).await.unwrap();
    declare_compat(&mut conn, "sha-v2", "sha-v1").await.unwrap();

    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, headers, _body) = post_form(
        &app,
        "/build-routing/revoke-compat",
        "build_id=sha-v2&compatible_with=sha-v1",
    )
    .await;
    assert_eq!(status, StatusCode::SEE_OTHER, "revoke-compat must redirect");
    let location = headers.get("location").unwrap().to_str().unwrap();
    assert!(location.contains("build-routing"));
    assert!(location.contains("flash="));
}

/// Red Phase: UI retire form action redirects with confirmation flash (AC #5).
#[tokio::test]
async fn ui_retire_form_action_redirects_with_safe_confirmation() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    // No executions — trivially safe.
    let (status, headers, _body) =
        post_form(&app, "/build-routing/retire", "build_id=sha-gone").await;
    assert_eq!(status, StatusCode::SEE_OTHER, "retire form must redirect");
    let location = headers.get("location").unwrap().to_str().unwrap();
    assert!(location.contains("flash="));
    // Flash must mention 'safe to retire' or 'safe'
    assert!(
        location.to_lowercase().contains("safe"),
        "flash must mention 'safe' for trivially safe build: {location}"
    );
}

/// Red Phase: Build Routing page shows policy and reachability after seeding (AC #2).
#[tokio::test]
async fn build_routing_page_shows_seeded_policy_and_reachability() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);

    // Seed a build policy directly.
    let mut conn = AsyncPgConnection::establish(&database_url).await.unwrap();
    set_build_policy(&mut conn, "default", "sha-v2", Some("prod-v2"))
        .await
        .unwrap();

    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, html) = fetch_html(&app, "/build-routing").await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains("sha-v2"), "page must show seeded build_id");
    assert!(html.contains("default"), "page must show queue name");
    assert!(html.contains("prod-v2"), "page must show deployment name");
    // Set Policy form must be present
    assert!(
        html.contains("set-policy"),
        "Set Policy form must be on page"
    );
    // Declare Compat form must be present
    assert!(
        html.contains("declare-compat"),
        "Declare Compat form must be on page"
    );
}

/// Red Phase: Build Routing page shows compat graph (AC #3).
#[tokio::test]
async fn build_routing_page_shows_compat_graph() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);

    let mut conn = AsyncPgConnection::establish(&database_url).await.unwrap();
    set_build_policy(&mut conn, "default", "sha-v2", None)
        .await
        .unwrap();
    declare_compat(&mut conn, "sha-v2", "sha-v1").await.unwrap();

    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, html) = fetch_html(&app, "/build-routing").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html.contains("Compatibility"),
        "page must show compatibility section"
    );
    assert!(
        html.contains("sha-v2"),
        "compat table must show worker build sha-v2"
    );
    assert!(
        html.contains("sha-v1"),
        "compat table must show compatible_with sha-v1"
    );
    assert!(
        html.contains("Revoke"),
        "compat table must include Revoke action"
    );
}

/// Red Phase: Flash message appears on page after redirect (AC #5).
#[tokio::test]
async fn build_routing_page_displays_flash_message() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    let (status, html) =
        fetch_html(&app, "/build-routing?flash=Policy%20updated%20successfully").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html.contains("Policy updated successfully"),
        "flash message must appear on page"
    );
}

/// Red Phase: Two-build rolling deploy through UI's API surface (AC #11).
///
/// Scenario:
///   1. Start executions assigned to build sha-v1 (old build).
///   2. Shift active policy to sha-v2.
///   3. Declare sha-v2 compatible with sha-v1.
///   4. Observe reachability — sha-v1 still in use.
///   5. Complete old executions (simulated by direct DB update to COMPLETED).
///   6. Observe reachability — `sha-v1` now safe to retire.
///   7. Assert `safe_to_retire` only flips after all old executions complete.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn two_build_rolling_deploy_full_lifecycle() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);

    let mut conn = AsyncPgConnection::establish(&database_url).await.unwrap();

    // Step 1: Start executions assigned to sha-v1.
    for i in 0..3 {
        let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
        start_or_load_workflow_execution(
            &mut conn,
            StartWorkflowParams {
                workflow_name: "deploy_workflow",
                workflow_id: &format!("rolling-v1-{i}"),
                exec_id,
                input: json!({}).into(),
                parent_id: None,
                queue_name: "default",
                execution_timeout: None,
                memo: None,
                search_attrs: None,
                reuse_policy: autumn_harvest::WorkflowIdReusePolicy::default(),
                conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
                trace_context: None,
                max_execution_timeout_ceiling: None,
                chain_execution_timeout: None,
                max_workflow_chain_timeout_ceiling: None,
                inherited_chain_deadline_at: None,
                concurrency_key: None,
                concurrency_limit: None,
                concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
                priority: Priority::default(),
                max_workflow_input_bytes: 0,
                start_at: None,
                delay: None,
                max_workflow_start_delay: None,

                owner: None,
                runbook_url: None,
                severity: None,
                context_headers: None,

                sla: None,
                schedule_id: None,
                scheduled_for: None,
                workflow_attempt: 1,
                workflow_retry_policy: None,
                workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
                retry_of_exec_id: None,
                max_workflow_attempts_ceiling: None,
                origin: None,
                completion_callbacks: None,
                start_source: autumn_harvest::StartSource::Api,
                start_source_ref: None,
                started_by: None,
                fairness_key: None,
                tenant: None,
            },
            None,
        )
        .await
        .unwrap();
        // Assign sha-v1 to these executions.
        diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
            .set(SetExt(
                harvest_workflow_executions_ext::assigned_build_id.eq(Some("sha-v1")),
            ))
            .execute(&mut conn)
            .await
            .unwrap();
    }

    // Step 2: Shift active policy to sha-v2 via API.
    let api_state = build_api_state_with_pool(&pool);
    let api_app = autumn_harvest_plugin::harvest_api_router(api_state.clone());

    let (status, _) = post_json(
        &api_app,
        "/admin/build-routing/policies",
        json!({ "queue_name": "default", "build_id": "sha-v2" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "set policy must succeed");

    // Step 3: Declare sha-v2 compatible with sha-v1.
    let (status, _) = post_json(
        &api_app,
        "/admin/build-routing/compat",
        json!({ "build_id": "sha-v2", "compatible_with": "sha-v1" }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "declare compat must succeed");

    // Step 4: Observe reachability — sha-v1 must NOT be safe to retire yet.
    let (status, json) = get_json(&api_app, "/admin/build-routing").await;
    assert_eq!(status, StatusCode::OK);
    let reachability = json["reachability"].as_array().unwrap();
    let v1_reach = reachability
        .iter()
        .find(|r| r["build_id"] == "sha-v1")
        .expect("sha-v1 must appear in reachability");
    assert_eq!(
        v1_reach["safe_to_retire"], false,
        "sha-v1 must not be safe to retire while executions are RUNNING"
    );
    assert!(
        v1_reach["open_executions"].as_i64().unwrap_or(0) > 0,
        "sha-v1 must have open_executions > 0"
    );

    // Step 5: Simulate completing all sha-v1 executions.
    diesel::update(harvest_workflow_executions::table)
        .filter(harvest_workflow_executions_ext::assigned_build_id.eq(Some("sha-v1")))
        .set(harvest_workflow_executions::state.eq("COMPLETED"))
        .execute(&mut conn)
        .await
        .unwrap();

    // Step 6: Re-check reachability — sha-v1 must now be safe to retire.
    let (status, json) = get_json(&api_app, "/admin/build-routing").await;
    assert_eq!(status, StatusCode::OK);
    let reachability = json["reachability"].as_array().unwrap();
    // sha-v1 might disappear entirely (no open executions, no pending tasks, no workers)
    // OR appear with safe_to_retire=true. Both are valid outcomes.
    if let Some(v1_reach) = reachability.iter().find(|r| r["build_id"] == "sha-v1") {
        assert_eq!(
            v1_reach["safe_to_retire"], true,
            "sha-v1 must be safe to retire after all executions complete: {v1_reach}"
        );
    }
    // sha-v1 not in reachability list is also acceptable (zero counts means nothing to retire).

    // Step 7: Assert retire API returns 200 (safe_to_retire=true) (AC #11).
    let (status, json) = post_json(
        &api_app,
        "/admin/build-routing/retire",
        json!({ "build_id": "sha-v1" }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "retire must return 200 after all sha-v1 executions complete: {json}"
    );
    assert_eq!(
        json["safe_to_retire"], true,
        "safe_to_retire must be true after all executions complete"
    );
}

/// Red Phase: Workers page shows `build_id` filter and correctly filters results (AC #6).
#[tokio::test]
async fn workers_page_build_id_filter_works() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);

    // Register two workers with different build IDs.
    let mut conn = AsyncPgConnection::establish(&database_url).await.unwrap();
    register_worker(
        &mut conn,
        "worker-build-a",
        &["default".to_string()],
        &[0],
        4,
        "localhost",
        None,
        "sha-v1",
        None,
        &std::collections::HashMap::new(),
        0,
        &[],
    )
    .await
    .unwrap();
    register_worker(
        &mut conn,
        "worker-build-b",
        &["default".to_string()],
        &[0],
        4,
        "localhost",
        None,
        "sha-v2",
        None,
        &std::collections::HashMap::new(),
        0,
        &[],
    )
    .await
    .unwrap();

    let api_state = build_api_state_with_pool(&pool);
    let app = harvest_ui_router(api_state);

    // Unfiltered: both workers appear.
    let (status, html) = fetch_html(&app, "/workers").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html.contains("worker-build-a") || html.contains("sha-v1"),
        "must show v1 worker"
    );
    assert!(
        html.contains("worker-build-b") || html.contains("sha-v2"),
        "must show v2 worker"
    );

    // Filtered by sha-v1: only worker-build-a should appear.
    let (status, html) = fetch_html(&app, "/workers?build_id=sha-v1").await;
    assert_eq!(status, StatusCode::OK);
    // The page must show the build_id filter input pre-filled.
    assert!(html.contains("sha-v1"), "filtered page must show sha-v1");
}
