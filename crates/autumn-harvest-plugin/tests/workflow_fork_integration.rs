//! HTTP integration tests for `POST /workflows/{id}/fork` (issue #2000).
//!
//! The route wraps `fork::fork_workflow_execution`. These tests check the HTTP
//! contract: the status codes, the response fields, the admin gate and the
//! provenance of the fork row. The engine suite `fork_tests.rs` checks what
//! a fork runs.
//!
//! Set `HARVEST_TEST_DATABASE_URL` to use a migrated Postgres. Otherwise the
//! suite starts a testcontainers Postgres 16.

#[path = "support/wire_contract.rs"]
mod wire_contract;

use autumn_harvest::schema::harvest_workflow_executions_ext;
use autumn_harvest::table_split::SetExt;
use jiff_diesel::ToDiesel;
use std::sync::Arc;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::models::{NewWorkflowExecution, WorkflowExecution};
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest::{ExecutionId, ShardId};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, harvest_api_router,
};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;
use uuid::Uuid;

async fn setup_database() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(autumn_harvest::test_init_sql().into_bytes())
        .with_tag("16")
        .start()
        .await
        .expect("postgres container should start");
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool should build")
}

/// A registry that holds the workflow type of the seeded runs. A fork of a
/// type that the node does not register is refused (issue #2000).
fn fork_registry() -> HandlerRegistry {
    let info = autumn_harvest::info::WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name: "fork_http_wf",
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
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
        owner: None,
        runbook_url: None,
        severity: None,
    };
    HandlerRegistry::new(vec![info], vec![])
}

fn build_app(pool: &DbPool, admin_boundary: bool) -> axum::Router {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(admin_boundary);
    // Issue #1802: with no admin boundary, the 401 must come from the admin
    // gate, not from the mutation gate.
    api_state.set_allow_unauthenticated_mutations(!admin_boundary);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        Arc::new(fork_registry()),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("fork-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::default(),
    ));
    harvest_api_router(api_state)
}

async fn post_fork(
    app: &axum::Router,
    exec_id: &str,
    body: Value,
    admin: bool,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method("POST")
        .uri(format!("/workflows/{exec_id}/fork"))
        .header("content-type", "application/json");
    if admin {
        request = request
            .header("x-harvest-admin", "true")
            .header("x-harvest-actor", "fork-operator");
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .expect("POST request");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, body)
}

/// Insert a `COMPLETED` run with a one-event history.
async fn seed_completed(conn: &mut AsyncPgConnection) -> ExecutionId {
    seed_completed_on(conn, 0).await
}

/// Insert a `COMPLETED` run with a one-event history on `shard`.
async fn seed_completed_on(conn: &mut AsyncPgConnection, shard: i32) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(ShardId::new(shard));
    let input = json!({ "order": 7 });
    let row = NewWorkflowExecution {
        quota_key: None,
        id: exec_id.as_uuid(),
        workflow_name: "fork_http_wf",
        workflow_id: &format!("wf-{}", Uuid::new_v4()),
        run_id: Uuid::new_v4(),
        shard_id: shard,
        input: input.clone().into(),
        parent_id: None,
        queue_name: "fork-http-unpolled",
        execution_timeout: None,
        deadline_at: None,
        chain_execution_timeout: None,
        chain_deadline_at: None,
        memo: None,
        search_attrs: None,
        assigned_build_id: None,
        parent_close_policy: None,
        owner: None,
        runbook_url: None,
        severity: None,
        context_headers: None,
        sla: None,
        sla_deadline_at: None,
        schedule_id: None,
        scheduled_for: None,
        workflow_attempt: 1,
        workflow_retry_policy: None,
        retry_of_exec_id: None,
        origin: None,
        completion_callbacks: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&row)
        .execute(conn)
        .await
        .expect("insert source");
    autumn_harvest::store::append_events(
        conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input,
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::WorkflowCompleted {
                output: json!("done"),
            },
        ],
        0,
    )
    .await
    .expect("append history");
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq("COMPLETED"),
            harvest_workflow_executions::output.eq(Some(json!("done"))),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
        ))
        .execute(conn)
        .await
        .expect("complete source");
    exec_id
}

async fn load(conn: &mut AsyncPgConnection, exec_id: &str) -> WorkflowExecution {
    harvest_workflow_executions::table
        .find(exec_id.parse::<Uuid>().expect("uuid"))
        .select(WorkflowExecution::as_select())
        .first(conn)
        .await
        .expect("load execution")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_route_creates_a_recorded_fork_and_leaves_the_source() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool, true);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();
    let source = seed_completed(&mut conn).await;
    let source_id = source.to_string();
    let before = load(&mut conn, &source_id).await;

    let (status, body) = post_fork(&app, &source_id, json!({ "reason": "what-if" }), true).await;
    wire_contract::fork_shape(&body);
    assert_eq!(status, StatusCode::CREATED, "body: {body}");
    for field in [
        "new_exec_id",
        "workflow_id",
        "forked_from_exec_id",
        "fork_event_id",
        "events_carried_over",
        "effects",
    ] {
        assert!(body.get(field).is_some(), "missing {field}: {body}");
    }
    assert_eq!(
        body["effects"],
        json!("recorded"),
        "recorded is the default"
    );
    assert_eq!(body["forked_from_exec_id"], json!(source_id));
    assert_eq!(body["fork_event_id"], json!(0));

    let fork = load(&mut conn, body["new_exec_id"].as_str().unwrap()).await;
    assert_eq!(fork.state, "RUNNING");
    assert_eq!(fork.start_source.as_deref(), Some("fork"));
    assert_eq!(fork.start_source_ref.as_deref(), Some(source_id.as_str()));
    assert_ne!(fork.workflow_id, before.workflow_id);

    let after = load(&mut conn, &source_id).await;
    assert_eq!(after.state, "COMPLETED");
    assert_eq!(after.output, before.output);
    assert_eq!(after.completed_at, before.completed_at);
}

/// With no admin auth boundary, `require_admin` refuses the caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_route_is_admin_only() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool, false);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();
    let source = seed_completed(&mut conn).await;

    let (status, _) = post_fork(&app, &source.to_string(), json!({}), false).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_route_maps_refusals() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool, true);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();

    // The terminal event is event 1, so fork point 1 carries it.
    let source = seed_completed(&mut conn).await.to_string();
    let at_terminal = json!({ "fork_point": { "type": "event_id", "event_id": 1 } });
    let (status, body) = post_fork(&app, &source, at_terminal, true).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");

    let bad_override = json!({
        "activity_overrides": [{ "activity_name": "charge", "occurrence": 0, "output": 1 }]
    });
    let (status, body) = post_fork(&app, &source, bad_override, true).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");

    let (status, _) = post_fork(&app, &Uuid::new_v4().to_string(), json!({}), true).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // An explicit empty id is refused, as on the start and rerun routes. It
    // never falls back to a derived id in silence.
    for id in ["", "   "] {
        let (status, body) = post_fork(&app, &source, json!({ "workflow_id": id }), true).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "id {id:?}, body: {body}");
    }

    // A typo or a bad mode never falls back to the default silently.
    for body in [json!({ "effects": "LIVE" }), json!({ "effect": "live" })] {
        let (status, _) = post_fork(&app, &source, body, true).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    }

    autumn_harvest::erase::erase_workflow_payloads(&mut conn, source.parse().unwrap(), "gdpr")
        .await
        .expect("erase the source");
    let live = json!({ "effects": "live" });
    let (status, body) = post_fork(&app, &source, live, true).await;
    assert_eq!(status, StatusCode::CONFLICT, "body: {body}");
    assert!(
        body["message"]
            .as_str()
            .unwrap_or_default()
            .contains("erased")
    );
}

/// A body that the JSON extractor rejects still writes one failed audit row.
/// The status stays the status of the extractor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_fork_body_is_audited() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool, true);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();
    let source = seed_completed(&mut conn).await.to_string();

    for body in [json!({ "effects": "LIVE" }), json!({ "effect": "live" })] {
        let (status, _) = post_fork(&app, &source, body, true).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    }
    assert_eq!(
        fork_audit_rows(&url, &source).await,
        2,
        "one row per refusal"
    );
    let failed: i64 = autumn_harvest::schema::harvest_audit_log::table
        .filter(autumn_harvest::schema::harvest_audit_log::operation.eq("workflow.fork"))
        .filter(autumn_harvest::schema::harvest_audit_log::target_id.eq(&source))
        .filter(autumn_harvest::schema::harvest_audit_log::status.eq("failed"))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count failed rows");
    assert_eq!(failed, 2, "each refusal is a failed row");
}

/// A live fork sends the completion callbacks of its source, so it checks
/// them against the current SSRF policy, as a rerun does. A target that the
/// policy no longer admits refuses the fork with `422`. A recorded fork sends
/// no callback, so it is not refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_fork_refuses_a_callback_target_the_policy_rejects() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    // The default SSRF policy has an empty allowlist, so it rejects any URL.
    let app = build_app(&pool, true);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();
    let source = seed_completed(&mut conn).await;
    let stale = vec![autumn_harvest::completion_callback::CallbackTarget::new(
        "https://stale-receiver.example.com/hook",
        autumn_harvest::completion_callback::EventFilter::AnyTerminal,
    )];
    diesel::update(harvest_workflow_executions::table.find(source.as_uuid()))
        .set(SetExt(
            harvest_workflow_executions_ext::completion_callbacks.eq(Some(json!(stale))),
        ))
        .execute(&mut conn)
        .await
        .expect("set the callback targets");
    let source = source.to_string();

    let (status, body) = post_fork(&app, &source, json!({ "effects": "live" }), true).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body: {body}");
    assert_eq!(body["error"], json!("completion callback target rejected"));
    assert_eq!(
        body["url"].as_str(),
        Some("https://stale-receiver.example.com/hook")
    );
    wire_contract::callback_target_rejected_shape(
        &wire_contract::Reply {
            status: status.as_u16(),
            retry_after: None,
            execution_id: None,
            body,
        },
        "https://stale-receiver.example.com/hook",
    );

    // A stored value that does not decode as a list of targets is a `400`.
    // The SQLite twin stores text that is not JSON. JSONB holds only JSON,
    // so this stores JSON of the wrong shape.
    let source_id: ExecutionId = source.parse().expect("the source id");
    diesel::update(harvest_workflow_executions::table.find(source_id.as_uuid()))
        .set(SetExt(
            harvest_workflow_executions_ext::completion_callbacks.eq(Some(json!("not a list"))),
        ))
        .execute(&mut conn)
        .await
        .expect("store unparseable callback targets");
    let (status, body) = post_fork(&app, &source, json!({ "effects": "live" }), true).await;
    wire_contract::unparseable_stored_callbacks_shape(&wire_contract::Reply {
        status: status.as_u16(),
        retry_after: None,
        execution_id: None,
        body,
    });

    let (status, body) = post_fork(&app, &source, json!({}), true).await;
    assert_eq!(status, StatusCode::CREATED, "body: {body}");
}

/// Create and migrate two shard databases next to the database at `url`.
async fn two_shard_urls(url: &str) -> (String, String) {
    use diesel_async::SimpleAsyncConnection as _;

    let mut admin = AsyncPgConnection::establish(url).await.expect("connect");
    let (base, query) = url
        .split_once('?')
        .map_or((url, None), |(b, q)| (b, Some(q)));
    let prefix = base.rsplit_once('/').map_or(base, |(prefix, _)| prefix);
    let mut urls = Vec::new();
    for _ in 0..2 {
        let name = format!("harvest_fork_shard_{}", Uuid::new_v4().simple());
        diesel::sql_query(format!("CREATE DATABASE {name}"))
            .execute(&mut admin)
            .await
            .expect("create shard database");
        let shard_url = query.map_or_else(
            || format!("{prefix}/{name}"),
            |q| format!("{prefix}/{name}?{q}"),
        );
        let mut conn = AsyncPgConnection::establish(&shard_url)
            .await
            .expect("connect shard");
        conn.batch_execute(&autumn_harvest::test_init_sql())
            .await
            .expect("migrate shard");
        urls.push(shard_url);
    }
    (urls[0].clone(), urls[1].clone())
}

async fn fork_audit_rows(url: &str, target: &str) -> i64 {
    let mut conn = AsyncPgConnection::establish(url).await.expect("connect");
    autumn_harvest::schema::harvest_audit_log::table
        .filter(autumn_harvest::schema::harvest_audit_log::operation.eq("workflow.fork"))
        .filter(autumn_harvest::schema::harvest_audit_log::target_id.eq(target))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count audit rows")
}

/// The fork commits on the shard of its source, so its audit row lands there
/// too, as for a reset. The default shard is not involved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_route_audits_on_the_source_shard() {
    let (url, _container) = setup_database().await;
    let (url_a, url_b) = two_shard_urls(&url).await;
    let mut pools = std::collections::BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url_a));
    pools.insert(ShardId::new(1), build_pool(&url_b));
    let storage = HarvestDbPool::sharded(autumn_harvest::shard::ShardedDbPool::from_map(
        pools,
        ShardId::new(0),
    ));
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(storage);
    api_state.install(HarvestApiRuntime::new(
        Arc::new(fork_registry()),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("fork-shard-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::new(
            vec![ShardId::new(0), ShardId::new(1)],
            vec![ShardId::new(0), ShardId::new(1)],
            ShardId::new(0),
        ),
    ));
    let app = harvest_api_router(api_state);

    let mut shard_b = AsyncPgConnection::establish(&url_b).await.expect("connect");
    let source = seed_completed_on(&mut shard_b, 1).await.to_string();
    let (status, body) = post_fork(&app, &source, json!({ "reason": "what-if" }), true).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    assert_eq!(
        fork_audit_rows(&url_b, &source).await,
        1,
        "audit on the source shard"
    );
    assert_eq!(
        fork_audit_rows(&url_a, &source).await,
        0,
        "no audit on the default shard"
    );
}

/// A fork whose source shard cannot give a connection is still audited. The
/// row lands on the default shard, as for the other refusals before the
/// source shard resolves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_with_no_source_shard_connection_is_audited() {
    let (url, _container) = setup_database().await;
    let (url_a, _url_b) = two_shard_urls(&url).await;
    let mut pools = std::collections::BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url_a));
    // Nothing listens on port 1, so every checkout from shard 1 fails.
    pools.insert(
        ShardId::new(1),
        build_pool("postgres://postgres:postgres@127.0.0.1:1/postgres"),
    );
    let storage = HarvestDbPool::sharded(autumn_harvest::shard::ShardedDbPool::from_map(
        pools,
        ShardId::new(0),
    ));
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(storage);
    api_state.install(HarvestApiRuntime::new(
        Arc::new(fork_registry()),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("fork-shard-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::new(
            vec![ShardId::new(0), ShardId::new(1)],
            vec![ShardId::new(0), ShardId::new(1)],
            ShardId::new(0),
        ),
    ));
    let app = harvest_api_router(api_state);

    let source = ExecutionId::new_for_shard(ShardId::new(1)).to_string();
    let (status, body) = post_fork(&app, &source, json!({ "reason": "what-if" }), true).await;
    assert!(status.is_server_error(), "{status}: {body}");

    let mut conn = AsyncPgConnection::establish(&url_a).await.expect("connect");
    let failed: i64 = autumn_harvest::schema::harvest_audit_log::table
        .filter(autumn_harvest::schema::harvest_audit_log::operation.eq("workflow.fork"))
        .filter(autumn_harvest::schema::harvest_audit_log::target_id.eq(&source))
        .filter(autumn_harvest::schema::harvest_audit_log::status.eq("failed"))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count failed audit rows");
    assert_eq!(failed, 1, "one failed audit row on the default shard");
}

/// A fork whose source shard is known to the router but has no pool on this
/// node fails closed with `503`. The default shard does not stand in for it,
/// so the route cannot answer a false `404`. The refusal is audited there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_of_a_shard_with_no_pool_here_fails_closed() {
    let (url, _container) = setup_database().await;
    let (url_a, _url_b) = two_shard_urls(&url).await;
    let mut pools = std::collections::BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url_a));
    let storage = HarvestDbPool::sharded(autumn_harvest::shard::ShardedDbPool::from_map(
        pools,
        ShardId::new(0),
    ));
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(storage);
    // A shard-add rollout: the router reads shard 1 before this node has its
    // pool.
    api_state.install(HarvestApiRuntime::new(
        Arc::new(fork_registry()),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("fork-shard-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::new(
            vec![ShardId::new(0), ShardId::new(1)],
            vec![ShardId::new(0)],
            ShardId::new(0),
        ),
    ));
    let app = harvest_api_router(api_state);

    let source = ExecutionId::new_for_shard(ShardId::new(1)).to_string();
    let (status, body) = post_fork(&app, &source, json!({ "reason": "what-if" }), true).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");

    let mut conn = AsyncPgConnection::establish(&url_a).await.expect("connect");
    let failed: i64 = autumn_harvest::schema::harvest_audit_log::table
        .filter(autumn_harvest::schema::harvest_audit_log::operation.eq("workflow.fork"))
        .filter(autumn_harvest::schema::harvest_audit_log::target_id.eq(&source))
        .filter(autumn_harvest::schema::harvest_audit_log::status.eq("failed"))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count failed audit rows");
    assert_eq!(failed, 1, "one failed audit row on the default shard");
}
