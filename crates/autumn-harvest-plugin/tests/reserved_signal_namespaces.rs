//! The generic signal ingresses refuse a reserved signal name (issue #2972).
//!
//! A reserved name answers an agent wait. So only the answer route of its
//! kind delivers it, under the answer grant. These tests drive the Postgres
//! management API through the token and session layers. They cover the
//! generic signal route, its by-id form, signal-with-start and the batch
//! submit. Each refusal is a `403` with the error code
//! `reserved_signal_namespace`. It delivers nothing and writes one failed
//! audit row that names the actor.
//!
//! The start ingresses refuse a reserved workflow type, such as
//! `agent_compensation`, with `403` and the error code
//! `reserved_workflow_type`. These are start, signal-with-start,
//! update-with-start, a batch start, a schedule create or update, a DAG
//! trigger, a completion trigger, a rerun and a fork. None of them starts a
//! run.
//!
//! The answer routes deliver a reserved name of their own kind only, under
//! the answer grant. Their tests live in `answers`. The route walk of
//! `route_walk` checks each route that carries a signal name, and each
//! route that can start a run of a named type. The walk of `vantage_walk`
//! checks each Vantage form that carries a signal name.
//!
//! The rows come from the test table of section 1.6 of
//! `docs/design/DESIGN-2972.md`. Set `HARVEST_TEST_DATABASE_URL` to a migrated
//! database to run directly. Otherwise a fresh testcontainers Postgres boots.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use autumn_harvest::audit::{
    AuditFilters, OP_BATCH_START, OP_BATCH_SUBMIT, OP_DAG_TRIGGER, OP_SCHEDULE_CREATE,
    OP_SCHEDULE_UPDATE, OP_WORKFLOW_FORK, OP_WORKFLOW_RERUN, OP_WORKFLOW_SIGNAL,
    OP_WORKFLOW_SIGNAL_WITH_START, OP_WORKFLOW_START, OP_WORKFLOW_UPDATE_WITH_START, SOURCE_API,
    STATUS_FAILED, STATUS_SUCCEEDED, TARGET_BATCH, TARGET_DAG, TARGET_SCHEDULE, TARGET_WORKFLOW,
    list_audit,
};
use autumn_harvest::context::WorkflowContext;
use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::models::AuditRecord;
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest_agent::{AGENT_COMPENSATION_WORKFLOW, AnswerKind, RESERVED_SIGNAL_PREFIXES};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, RESERVED_SIGNAL_NAMESPACE,
    RESERVED_WORKFLOW_TYPE, StandaloneAdminAuth, harvest_api_router,
};
use autumn_harvest_plugin::ui::harvest_ui_router;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::Next;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

#[path = "reserved_signal_namespaces/answers.rs"]
mod answers;
#[path = "reserved_signal_namespaces/compensation.rs"]
mod compensation;
#[path = "reserved_signal_namespaces/route_walk.rs"]
mod route_walk;
#[path = "support/start_walk.rs"]
mod start_walk;
#[path = "reserved_signal_namespaces/undo.rs"]
mod undo;
#[path = "reserved_signal_namespaces/vantage_walk.rs"]
mod vantage_walk;

/// The registered workflow that signal-with-start can start.
const SWS_WORKFLOW: &str = "reserved_sws_wf";

/// The header that the test layer reads to attach an admin session.
const ADMIN_SESSION_HEADER: &str = "x-test-admin-session";

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

async fn setup_database() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("postgres container should start");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool should build")
}

fn idle_workflow<'a>(
    _ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async { Ok(Value::Null) })
}

fn sws_info() -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name: SWS_WORKFLOW,
        module: "tests",
        handler: idle_workflow,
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

/// A handler of the reserved type, so a refusal is never a `404`.
///
/// A start of a registered type would succeed. So each refusal below shows
/// the reserved type check, not the registry check.
fn reserved_type_info() -> WorkflowInfo {
    WorkflowInfo {
        name: AGENT_COMPENSATION_WORKFLOW,
        ..sws_info()
    }
}

/// The management API state over `pool`, with two registered workflows.
fn api_state(pool: &DbPool) -> HarvestApiState {
    let state = HarvestApiState::new();
    state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(
            vec![sws_info(), reserved_type_info()],
            vec![],
        )),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("reserved-names-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::default(),
    ));
    state
}

/// The API behind the token layer, with no auth boundary.
///
/// A standalone token mount requires a token on each route that is not
/// public. So a token caller uses this app.
fn token_app(state: &HarvestApiState) -> axum::Router {
    StandaloneAdminAuth::new()
        .with_api_tokens()
        .mount(harvest_api_router(state.clone()), state)
}

/// The API behind the admin gate, with no token layer and no boundary.
///
/// The outer layer attaches an admin session when a request carries
/// [`ADMIN_SESSION_HEADER`], as host auth does. So a session caller uses
/// this app.
fn session_app(state: &HarvestApiState) -> axum::Router {
    StandaloneAdminAuth::new()
        .mount(harvest_api_router(state.clone()), state)
        .layer(axum::middleware::from_fn(attach_admin_session))
}

/// The Vantage dashboard, with the admin session layer of [`session_app`].
fn ui_app(state: &HarvestApiState) -> axum::Router {
    harvest_ui_router(state.clone()).layer(axum::middleware::from_fn(attach_admin_session))
}

/// Attach an admin session to a request that carries
/// [`ADMIN_SESSION_HEADER`], as host auth does.
async fn attach_admin_session(mut request: Request, next: Next) -> axum::response::Response {
    if request.headers().contains_key(ADMIN_SESSION_HEADER) {
        let mut data = HashMap::new();
        data.insert("is_harvest_admin".to_string(), "true".to_string());
        request
            .extensions_mut()
            .insert(Session::new_for_test("admin".to_string(), data));
    }
    next.run(request).await
}

/// One test database with the two apps and the three callers.
struct Fixture {
    pool: DbPool,
    state: HarvestApiState,
    token_app: axum::Router,
    session_app: axum::Router,
    ui_app: axum::Router,
    callers: Vec<Caller>,
    _container: Option<ContainerAsync<Postgres>>,
}

impl Fixture {
    async fn new() -> Self {
        let (url, container) = setup_database().await;
        let pool = build_pool(&url);
        let state = api_state(&pool);
        let callers = vec![
            Caller::token(&pool, "forger-mutate", "mutate").await,
            Caller::token(&pool, "forger-admin", "admin").await,
            Caller::Session {
                actor: "operator@example.test".to_string(),
            },
        ];
        Self {
            pool,
            token_app: token_app(&state),
            session_app: session_app(&state),
            ui_app: ui_app(&state),
            state,
            callers,
            _container: container,
        }
    }

    async fn conn(
        &self,
    ) -> deadpool::managed::Object<AsyncDieselConnectionManager<AsyncPgConnection>> {
        self.pool.get().await.expect("conn")
    }

    async fn send(&self, call: Call<'_>) -> (StatusCode, Value) {
        let mut builder = Request::builder()
            .method(call.method)
            .uri(call.uri)
            .header("content-type", "application/json");
        builder = match call.caller {
            Caller::Token { secret, .. } => {
                builder.header("authorization", format!("Bearer {secret}"))
            }
            Caller::Session { actor } => builder
                .header(ADMIN_SESSION_HEADER, "1")
                .header("x-harvest-actor", actor.as_str()),
        };
        if let Some(key) = call.key_header {
            builder = builder.header("idempotency-key", key);
        }
        let request = builder
            .body(Body::from(call.body.to_string()))
            .expect("request");
        let app = match call.caller {
            Caller::Token { .. } => &self.token_app,
            Caller::Session { .. } => &self.session_app,
        };
        let response = app.clone().oneshot(request).await.expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).to_string()))
        };
        (status, body)
    }

    /// The failed audit rows of `actor`, newest first.
    async fn failed_rows(&self, actor: &str) -> Vec<AuditRecord> {
        let mut conn = self.conn().await;
        list_audit(
            &mut conn,
            &AuditFilters {
                actor: Some(actor.to_string()),
                status: Some(STATUS_FAILED.to_string()),
                limit: 500,
                ..AuditFilters::default()
            },
        )
        .await
        .expect("audit list")
    }

    /// The audit rows of `actor` under `operation`, newest first.
    async fn rows(&self, actor: &str, operation: &str) -> Vec<AuditRecord> {
        let mut conn = self.conn().await;
        list_audit(
            &mut conn,
            &AuditFilters {
                actor: Some(actor.to_string()),
                operation: Some(operation.to_string()),
                limit: 500,
                ..AuditFilters::default()
            },
        )
        .await
        .expect("audit list")
    }

    async fn count(&self, sql: &str) -> i64 {
        #[derive(diesel::QueryableByName)]
        struct Count {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            n: i64,
        }
        let mut conn = self.conn().await;
        diesel::sql_query(sql)
            .get_result::<Count>(&mut conn)
            .await
            .expect("count")
            .n
    }

    async fn signal_rows(&self, exec_id: ExecutionId) -> i64 {
        self.count(&format!(
            "SELECT COUNT(*) AS n FROM harvest_signals WHERE workflow_exec_id = '{exec_id}'"
        ))
        .await
    }

    async fn runs_of(&self, workflow_id: &str) -> i64 {
        self.count(&format!(
            "SELECT COUNT(*) AS n FROM harvest_workflow_executions \
             WHERE workflow_name = '{SWS_WORKFLOW}' AND workflow_id = '{workflow_id}'"
        ))
        .await
    }

    /// The number of runs of `workflow_name`.
    async fn runs_of_type(&self, workflow_name: &str) -> i64 {
        self.count(&format!(
            "SELECT COUNT(*) AS n FROM harvest_workflow_executions \
             WHERE workflow_name = '{workflow_name}'"
        ))
        .await
    }

    /// Seed one run of `workflow_name` in `state`.
    async fn seed_run(&self, workflow_name: &str, workflow_id: &str, state: &str) -> ExecutionId {
        let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
        let mut conn = self.conn().await;
        diesel::sql_query(
            "INSERT INTO harvest_workflow_executions \
             (id, workflow_name, workflow_id, shard_id, input, queue_name, state) \
             VALUES ($1, $2, $3, 0, '{}'::jsonb, 'default', $4)",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .bind::<diesel::sql_types::Text, _>(workflow_name)
        .bind::<diesel::sql_types::Text, _>(workflow_id)
        .bind::<diesel::sql_types::Text, _>(state)
        .execute(&mut conn)
        .await
        .expect("seed run");
        exec_id
    }
}

/// A caller with a grant that passes the mutation gate.
enum Caller {
    /// An API token of one scope.
    Token { secret: String, actor: String },
    /// An admin session. Its actor comes from the actor header.
    Session { actor: String },
}

impl Caller {
    /// Seed a token of `scope`, as `harvest token bootstrap` does.
    async fn token(pool: &DbPool, name: &str, scope: &str) -> Self {
        #[derive(diesel::QueryableByName)]
        struct IdRow {
            #[diesel(sql_type = diesel::sql_types::Text)]
            id: String,
        }
        let secret = autumn_harvest::api_token::mint_secret();
        let hash = autumn_harvest::api_token::hash_secret(&secret);
        let mut conn = pool.get().await.expect("conn");
        let row: IdRow = diesel::sql_query(
            "INSERT INTO harvest_api_tokens (name, token_hash, scope, created_by) \
             VALUES ($1, $2, $3, 'test') RETURNING id::text AS id",
        )
        .bind::<diesel::sql_types::Text, _>(name)
        .bind::<diesel::sql_types::Text, _>(&hash)
        .bind::<diesel::sql_types::Text, _>(scope)
        .get_result(&mut conn)
        .await
        .expect("seed token");
        Self::Token {
            secret,
            actor: format!("token:{}", row.id),
        }
    }

    fn actor(&self) -> &str {
        match self {
            Self::Token { actor, .. } | Self::Session { actor } => actor,
        }
    }
}

/// One request. The method is `POST` unless the call sets another.
struct Call<'a> {
    method: &'a str,
    uri: &'a str,
    body: Value,
    caller: &'a Caller,
    key_header: Option<&'a str>,
}

impl<'a> Call<'a> {
    const fn new(uri: &'a str, body: Value, caller: &'a Caller) -> Self {
        Self {
            method: "POST",
            uri,
            body,
            caller,
            key_header: None,
        }
    }

    const fn method(mut self, method: &'a str) -> Self {
        self.method = method;
        self
    }

    const fn key(mut self, key: &'a str) -> Self {
        self.key_header = Some(key);
        self
    }
}

/// A sample name under `prefix`.
fn reserved_name(prefix: &str) -> String {
    format!("{prefix}0:0:c1")
}

/// Assert the body of a reserved name refusal.
///
/// The answer route of the kind appears in the form of the refusing route.
/// A prefix with no answer route has a `null` route.
fn assert_refusal_body(body: &Value, name: &str, by_id: bool) {
    assert_eq!(body["error_code"], RESERVED_SIGNAL_NAMESPACE, "{body}");
    let prefix = RESERVED_SIGNAL_PREFIXES
        .iter()
        .find(|p| name.starts_with(**p))
        .expect("a reserved name");
    assert_eq!(body["reserved_prefix"], *prefix, "{body}");
    match AnswerKind::for_signal(name) {
        Some(kind) => {
            let route = body["answer_route"].as_str().expect("an answer route");
            let segment = format!("/agent-answers/{}/{{signal_name}}", kind.route_segment());
            assert!(route.ends_with(&segment), "{body}");
            assert_eq!(route.contains("/by-id/"), by_id, "{body}");
            let message = body["error"].as_str().expect("a message");
            assert!(
                message.contains(route),
                "the message names the route: {body}"
            );
        }
        None => assert!(body["answer_route"].is_null(), "{body}"),
    }
}

/// Assert that `actor` has exactly `before + 1` failed rows, and the newest
/// one is the reserved name refusal of one generic ingress.
async fn assert_one_refusal_row(
    fixture: &Fixture,
    actor: &str,
    before: usize,
    operation: &str,
    target_type: &str,
    target_id: Option<&str>,
) {
    let expected = Refused {
        code: RESERVED_SIGNAL_NAMESPACE,
        operation,
        target_type,
        target_id,
    };
    assert_one_row_of(fixture, actor, before, &expected).await;
}

/// The failed audit row that one refusal writes.
struct Refused<'a> {
    code: &'a str,
    operation: &'a str,
    target_type: &'a str,
    target_id: Option<&'a str>,
}

/// Assert that `actor` has exactly `before + 1` failed rows, and one of
/// them is the `expected` refusal.
async fn assert_one_row_of(fixture: &Fixture, actor: &str, before: usize, expected: &Refused<'_>) {
    let Refused {
        code,
        operation,
        target_type,
        target_id,
    } = *expected;
    let rows = fixture.failed_rows(actor).await;
    assert_eq!(
        rows.len(),
        before + 1,
        "one failed row per refusal: {rows:?}"
    );
    let row = rows
        .iter()
        .find(|r| r.operation == operation && r.target_id.as_deref() == target_id)
        .unwrap_or_else(|| panic!("no refusal row for {operation} {target_id:?}: {rows:?}"));
    assert_eq!(row.actor, actor);
    assert_eq!(row.target_type, target_type);
    assert_eq!(row.status, STATUS_FAILED);
    assert_eq!(row.error_summary.as_deref(), Some(code));
    assert_eq!(row.source, SOURCE_API);
}

/// Each reserved prefix on the generic signal route gets `403` for a
/// `mutate` token, an `admin` token and an admin session. No signal row
/// lands, and each refusal writes one failed row that names the actor.
#[tokio::test]
async fn the_signal_route_refuses_each_reserved_prefix_for_each_caller() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run("plain_wf", "plain-1", "RUNNING").await;
    let exec = exec_id.to_string();

    for caller in &fixture.callers {
        for prefix in RESERVED_SIGNAL_PREFIXES {
            let name = reserved_name(prefix);
            let before = fixture.failed_rows(caller.actor()).await.len();
            let uri = format!("/workflows/{exec}/signal/{name}");
            let (status, body) = fixture
                .send(Call::new(&uri, json!({"decision": "approve"}), caller))
                .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{name}: {body}");
            assert_refusal_body(&body, &name, false);
            assert_one_refusal_row(
                &fixture,
                caller.actor(),
                before,
                OP_WORKFLOW_SIGNAL,
                TARGET_WORKFLOW,
                Some(&exec),
            )
            .await;
        }
    }
    assert_eq!(fixture.signal_rows(exec_id).await, 0, "no signal lands");
}

/// The by-id signal route refuses each reserved prefix the same way. Its
/// refusal names the by-id answer route.
#[tokio::test]
async fn the_by_id_signal_route_refuses_each_reserved_prefix_for_each_caller() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run("plain_wf", "plain-2", "RUNNING").await;

    for caller in &fixture.callers {
        for prefix in RESERVED_SIGNAL_PREFIXES {
            let name = reserved_name(prefix);
            let before = fixture.failed_rows(caller.actor()).await.len();
            let uri = format!("/workflows/by-id/plain_wf/plain-2/signal/{name}");
            let (status, body) = fixture
                .send(Call::new(&uri, json!({"decision": "approve"}), caller))
                .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{name}: {body}");
            assert_refusal_body(&body, &name, true);
            assert_one_refusal_row(
                &fixture,
                caller.actor(),
                before,
                OP_WORKFLOW_SIGNAL,
                TARGET_WORKFLOW,
                Some("plain_wf/plain-2"),
            )
            .await;
        }
    }
    assert_eq!(fixture.signal_rows(exec_id).await, 0, "no signal lands");
}

/// A forge against an unknown business id gets `403`, not `404`. The check
/// runs before the business id resolves.
#[tokio::test]
async fn a_by_id_forge_against_an_unknown_id_gets_403_not_404() {
    let fixture = Fixture::new().await;
    let caller = &fixture.callers[0];
    let uri = "/workflows/by-id/plain_wf/no-such-run/signal/tool_approval:0:0:c1";
    let (status, body) = fixture.send(Call::new(uri, json!({}), caller)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_refusal_body(&body, "tool_approval:0:0:c1", true);
    assert_one_refusal_row(
        &fixture,
        caller.actor(),
        0,
        OP_WORKFLOW_SIGNAL,
        TARGET_WORKFLOW,
        Some("plain_wf/no-such-run"),
    )
    .await;

    // An ordinary name against the same unknown id still gets `404`.
    let uri = "/workflows/by-id/plain_wf/no-such-run/signal/order_event";
    let (status, body) = fixture.send(Call::new(uri, json!({}), caller)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

/// The check runs on the decoded name. So a percent-encoded reserved name is
/// refused on both signal routes.
#[tokio::test]
async fn a_percent_encoded_reserved_name_is_refused() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run("plain_wf", "plain-3", "RUNNING").await;
    let caller = &fixture.callers[0];

    let uri = format!("/workflows/{exec_id}/signal/tool_approval%3A0%3A0%3Ac1");
    let (status, body) = fixture.send(Call::new(&uri, json!({}), caller)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_refusal_body(&body, "tool_approval:0:0:c1", false);

    let uri = "/workflows/by-id/plain_wf/plain-3/signal/tool_authorization%3A0%3A0%3Ac1";
    let (status, body) = fixture.send(Call::new(uri, json!({}), caller)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_refusal_body(&body, "tool_authorization:0:0:c1", true);

    assert_eq!(fixture.signal_rows(exec_id).await, 0, "no signal lands");
}

/// An ordinary name still lands, also one that only looks like a reserved
/// name. The match is case-sensitive and includes the colon.
#[tokio::test]
async fn an_ordinary_signal_name_still_lands() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run("plain_wf", "plain-4", "RUNNING").await;

    for (i, caller) in fixture.callers.iter().enumerate() {
        for name in ["order_event", "tool_approvals", "Tool_Approval:0:0:c1"] {
            let uri = format!("/workflows/{exec_id}/signal/{name}");
            let (status, body) = fixture.send(Call::new(&uri, json!({"n": i}), caller)).await;
            assert_eq!(status, StatusCode::ACCEPTED, "{name}: {body}");
            assert_eq!(body["signal_delivered"], json!(true), "{name}: {body}");
        }
        let succeeded = fixture
            .rows(caller.actor(), OP_WORKFLOW_SIGNAL)
            .await
            .into_iter()
            .filter(|r| r.status == STATUS_SUCCEEDED)
            .count();
        assert_eq!(succeeded, 3, "one success row per signal");
    }

    let uri = "/workflows/by-id/plain_wf/plain-4/signal/order_event";
    let (status, body) = fixture
        .send(Call::new(uri, json!({}), &fixture.callers[2]))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(fixture.signal_rows(exec_id).await, 10);
}

/// An ordinary signal with a key under `agent_answer:` gets `400` on each
/// generic ingress that takes a key. No signal lands and no run starts.
#[tokio::test]
async fn an_answer_route_key_is_refused_on_each_generic_ingress() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run("plain_wf", "plain-5", "RUNNING").await;
    let caller = &fixture.callers[0];
    let key = "agent_answer:20:tool_approval:0:0:c1:k1";

    let uri = format!("/workflows/{exec_id}/signal/order_event");
    let (status, body) = fixture
        .send(Call::new(&uri, json!({}), caller).key(key))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "header key: {body}");

    let uri = format!("/workflows/{exec_id}/signal/order_event?idempotency_key=agent_answer:k1");
    let (status, body) = fixture.send(Call::new(&uri, json!({}), caller)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "query key: {body}");

    let uri = "/workflows/by-id/plain_wf/plain-5/signal/order_event";
    let (status, body) = fixture
        .send(Call::new(uri, json!({}), caller).key(key))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "by-id key: {body}");

    let uri = format!("/workflows/{SWS_WORKFLOW}/signal-with-start");
    let (status, body) = fixture
        .send(Call::new(
            &uri,
            json!({
                "workflow_id": "sws-key",
                "signal_name": "order_event",
                "idempotency_key": key,
            }),
            caller,
        ))
        .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "signal-with-start key: {body}"
    );

    assert_eq!(fixture.signal_rows(exec_id).await, 0, "no signal lands");
    assert_eq!(fixture.runs_of("sws-key").await, 0, "no run starts");
}

/// Signal-with-start refuses a reserved name against a live run and against
/// a new id. No run starts. Each refusal writes one failed row under
/// `workflow.signal_with_start`.
#[tokio::test]
async fn signal_with_start_refuses_a_reserved_name_and_starts_nothing() {
    let fixture = Fixture::new().await;
    let live = fixture.seed_run(SWS_WORKFLOW, "sws-live", "RUNNING").await;
    let uri = format!("/workflows/{SWS_WORKFLOW}/signal-with-start");

    for caller in &fixture.callers {
        for (workflow_id, runs) in [("sws-live", 1), ("sws-new", 0)] {
            for prefix in RESERVED_SIGNAL_PREFIXES {
                let name = reserved_name(prefix);
                let before = fixture.failed_rows(caller.actor()).await.len();
                let (status, body) = fixture
                    .send(Call::new(
                        &uri,
                        json!({
                            "workflow_id": workflow_id,
                            "signal_name": name,
                            "signal_payload": {"decision": "approve"},
                            "idempotency_key": "k1",
                        }),
                        caller,
                    ))
                    .await;
                assert_eq!(
                    status,
                    StatusCode::FORBIDDEN,
                    "{workflow_id} {name}: {body}"
                );
                assert_refusal_body(&body, &name, true);
                assert_one_refusal_row(
                    &fixture,
                    caller.actor(),
                    before,
                    OP_WORKFLOW_SIGNAL_WITH_START,
                    TARGET_WORKFLOW,
                    Some(SWS_WORKFLOW),
                )
                .await;
                assert_eq!(fixture.runs_of(workflow_id).await, runs, "no run starts");
            }
        }
    }
    assert_eq!(fixture.signal_rows(live).await, 0, "no signal lands");

    // An ordinary name still starts a run.
    let (status, body) = fixture
        .send(Call::new(
            &uri,
            json!({"workflow_id": "sws-new", "signal_name": "order_event"}),
            &fixture.callers[0],
        ))
        .await;
    assert!(status.is_success(), "{status}: {body}");
    assert_eq!(fixture.runs_of("sws-new").await, 1);
}

/// A batch `Signal` action with a reserved name gets `403` at submit. No
/// job row exists, and the refusal writes one failed `batch.submit` row.
#[tokio::test]
async fn a_batch_signal_with_a_reserved_name_is_refused_at_submit() {
    let fixture = Fixture::new().await;
    fixture.seed_run("plain_wf", "plain-6", "RUNNING").await;

    for caller in &fixture.callers {
        for prefix in RESERVED_SIGNAL_PREFIXES {
            let name = reserved_name(prefix);
            let before = fixture.failed_rows(caller.actor()).await.len();
            let (status, body) = fixture
                .send(Call::new(
                    "/batch-operations",
                    json!({
                        "action": "Signal",
                        "filter": {"workflow_name": "plain_wf"},
                        "signal_name": name,
                        "signal_payload": {"decision": "approve"},
                    }),
                    caller,
                ))
                .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{name}: {body}");
            assert_refusal_body(&body, &name, false);
            assert_one_refusal_row(
                &fixture,
                caller.actor(),
                before,
                OP_BATCH_SUBMIT,
                TARGET_BATCH,
                None,
            )
            .await;
        }
    }
    let jobs = fixture
        .count("SELECT COUNT(*) AS n FROM harvest_batch_jobs")
        .await;
    assert_eq!(jobs, 0, "no batch job exists");

    // An ordinary name still submits.
    let (status, body) = fixture
        .send(Call::new(
            "/batch-operations",
            json!({
                "action": "Signal",
                "filter": {"workflow_name": "plain_wf"},
                "signal_name": "order_event",
            }),
            &fixture.callers[0],
        ))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

/// The check runs before the keyed replay probe. Signal dedupe ignores the
/// name, so a forge that reuses a stored key would otherwise get the `202`
/// replay of the stored signal.
#[tokio::test]
async fn a_keyed_forge_never_gets_the_replay_of_a_stored_key() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run(SWS_WORKFLOW, "sws-keyed", "RUNNING").await;
    let caller = &fixture.callers[0];
    let key = "k-shared";

    let uri = format!("/workflows/{exec_id}/signal/order_event");
    let (status, body) = fixture
        .send(Call::new(&uri, json!({}), caller).key(key))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["signal_delivered"], json!(true), "{body}");

    // A retry of the ordinary signal replays.
    let (status, body) = fixture
        .send(Call::new(&uri, json!({}), caller).key(key))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["signal_delivered"], json!(false), "{body}");

    let uri = format!("/workflows/{exec_id}/signal/tool_approval:0:0:c1");
    let (status, body) = fixture
        .send(Call::new(&uri, json!({}), caller).key(key))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    let uri = format!("/workflows/by-id/{SWS_WORKFLOW}/sws-keyed/signal/tool_approval:0:0:c1");
    let (status, body) = fixture
        .send(Call::new(&uri, json!({}), caller).key(key))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    let uri = format!("/workflows/{SWS_WORKFLOW}/signal-with-start");
    let (status, body) = fixture
        .send(Call::new(
            &uri,
            json!({
                "workflow_id": "sws-keyed",
                "signal_name": "tool_approval:0:0:c1",
                "idempotency_key": key,
            }),
            caller,
        ))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    assert_eq!(
        fixture.signal_rows(exec_id).await,
        1,
        "only the first signal"
    );
}

/// Assert the body of a reserved workflow type refusal.
fn assert_type_refusal_body(body: &Value) {
    assert_eq!(body["error_code"], RESERVED_WORKFLOW_TYPE, "{body}");
    assert_eq!(body["workflow_name"], AGENT_COMPENSATION_WORKFLOW, "{body}");
    assert!(body["error"].is_string(), "{body}");
}

/// Send `call`, then assert its `403` and its one failed audit row.
async fn assert_type_refused(fixture: &Fixture, call: Call<'_>, expected: &Refused<'_>) {
    let actor = call.caller.actor().to_string();
    let uri = call.uri.to_string();
    let before = fixture.failed_rows(&actor).await.len();
    let (status, body) = fixture.send(call).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
    assert_type_refusal_body(&body);
    assert_one_row_of(fixture, &actor, before, expected).await;
}

/// A refusal on a workflow target under `operation`.
const fn type_refused<'a>(operation: &'a str, target_id: Option<&'a str>) -> Refused<'a> {
    Refused {
        code: RESERVED_WORKFLOW_TYPE,
        operation,
        target_type: TARGET_WORKFLOW,
        target_id,
    }
}

/// Start, signal-with-start and update-with-start refuse the reserved type
/// for each caller. The type is registered, so each start would succeed.
/// No run starts, and each refusal writes one failed row under the
/// operation of its own ingress.
#[tokio::test]
async fn each_start_route_refuses_the_reserved_type_for_each_caller() {
    let fixture = Fixture::new().await;
    let start = format!("/workflows/{AGENT_COMPENSATION_WORKFLOW}/start");
    let sws = format!("/workflows/{AGENT_COMPENSATION_WORKFLOW}/signal-with-start");
    let uws = format!("/workflows/{AGENT_COMPENSATION_WORKFLOW}/update-with-start");
    let target = Some(AGENT_COMPENSATION_WORKFLOW);
    let forged_input = json!({"refs": ["run-1"], "requested_by": "forger"});
    // A shared database can hold runs of other tests, so compare counts.
    let runs = fixture.runs_of_type(AGENT_COMPENSATION_WORKFLOW).await;

    for caller in &fixture.callers {
        let body = json!({"workflow_id": "comp-1", "input": forged_input});
        assert_type_refused(
            &fixture,
            Call::new(&start, body, caller),
            &type_refused(OP_WORKFLOW_START, target),
        )
        .await;

        // A key on the body or the header does not reach the replay probe.
        let body = json!({"workflow_id": "comp-1", "idempotency_key": "k1"});
        assert_type_refused(
            &fixture,
            Call::new(&start, body, caller).key("k1"),
            &type_refused(OP_WORKFLOW_START, target),
        )
        .await;

        let body = json!({
            "workflow_id": "comp-1",
            "signal_name": "order_event",
            "signal_payload": forged_input,
        });
        assert_type_refused(
            &fixture,
            Call::new(&sws, body, caller),
            &type_refused(OP_WORKFLOW_SIGNAL_WITH_START, target),
        )
        .await;

        let body = json!({
            "workflow_id": "comp-1",
            "start_input": forged_input,
            "update_name": "set_refs",
        });
        assert_type_refused(
            &fixture,
            Call::new(&uws, body, caller),
            &type_refused(OP_WORKFLOW_UPDATE_WITH_START, target),
        )
        .await;
    }
    assert_eq!(
        fixture.runs_of_type(AGENT_COMPENSATION_WORKFLOW).await,
        runs,
        "no run starts"
    );

    // An ordinary type still starts on the same route.
    let uri = format!("/workflows/{SWS_WORKFLOW}/start");
    let (status, body) = fixture
        .send(Call::new(
            &uri,
            json!({"workflow_id": "plain-start"}),
            &fixture.callers[0],
        ))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(fixture.runs_of("plain-start").await, 1);
}

/// The admin start ingresses refuse the reserved type too: a batch start,
/// a schedule create, a DAG trigger and a completion trigger. Each caller
/// has the admin grant. None of them
/// stores a row or starts a run.
#[tokio::test]
async fn each_admin_start_ingress_refuses_the_reserved_type() {
    let fixture = Fixture::new().await;
    let target = Some(AGENT_COMPENSATION_WORKFLOW);
    // A shared database can hold rows of other tests, so compare counts.
    let schedules_sql = format!(
        "SELECT COUNT(*) AS n FROM harvest_schedules \
         WHERE workflow_name = '{AGENT_COMPENSATION_WORKFLOW}'"
    );
    let triggers_sql = format!(
        "SELECT COUNT(*) AS n FROM harvest_completion_triggers \
         WHERE target_workflow_name = '{AGENT_COMPENSATION_WORKFLOW}'"
    );
    let schedules = fixture.count(&schedules_sql).await;
    let triggers = fixture.count(&triggers_sql).await;
    let runs = fixture.runs_of_type(AGENT_COMPENSATION_WORKFLOW).await;

    // The batch start route admits an admin session only. One reserved item
    // refuses the whole batch, also its ordinary item.
    let body = json!({
        "items": [
            {"workflow_name": SWS_WORKFLOW, "workflow_id": "batch-plain"},
            {"workflow_name": AGENT_COMPENSATION_WORKFLOW, "workflow_id": "batch-comp"},
        ],
        "atomic": false,
    });
    assert_type_refused(
        &fixture,
        Call::new("/workflows/batch_start", body, &fixture.callers[2]),
        &Refused {
            code: RESERVED_WORKFLOW_TYPE,
            operation: OP_BATCH_START,
            target_type: TARGET_BATCH,
            target_id: None,
        },
    )
    .await;
    assert_eq!(fixture.runs_of("batch-plain").await, 0, "no item starts");

    for caller in &fixture.callers[1..] {
        let body = json!({
            "workflow_name": AGENT_COMPENSATION_WORKFLOW,
            "schedule_expr": "@every 1h",
            "input": {"refs": ["run-1"]},
        });
        assert_type_refused(
            &fixture,
            Call::new("/admin/schedules/workflow", body, caller),
            &Refused {
                code: RESERVED_WORKFLOW_TYPE,
                operation: OP_SCHEDULE_CREATE,
                target_type: TARGET_SCHEDULE,
                target_id: target,
            },
        )
        .await;

        // The check runs before the DAG lookup, so the refusal is not a `404`.
        let uri = format!("/dags/{AGENT_COMPENSATION_WORKFLOW}/trigger");
        assert_type_refused(
            &fixture,
            Call::new(&uri, json!({"conf": {"refs": ["run-1"]}}), caller),
            &Refused {
                code: RESERVED_WORKFLOW_TYPE,
                operation: OP_DAG_TRIGGER,
                target_type: TARGET_DAG,
                target_id: target,
            },
        )
        .await;

        // The completion trigger route has no audit operation, so it writes
        // no row.
        let before = fixture.failed_rows(caller.actor()).await.len();
        let (status, body) = fixture
            .send(Call::new(
                "/admin/completion-triggers",
                json!({
                    "source_workflow_name": SWS_WORKFLOW,
                    "target_workflow_name": AGENT_COMPENSATION_WORKFLOW,
                }),
                caller,
            ))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_type_refusal_body(&body);
        assert_eq!(fixture.failed_rows(caller.actor()).await.len(), before);
    }

    assert_eq!(
        fixture.count(&schedules_sql).await,
        schedules,
        "no schedule is stored"
    );
    assert_eq!(
        fixture.count(&triggers_sql).await,
        triggers,
        "no completion trigger is stored"
    );
    assert_eq!(
        fixture.runs_of_type(AGENT_COMPENSATION_WORKFLOW).await,
        runs,
        "no run starts"
    );
}

/// A rerun and a fork start a new run of the source type. So each refuses a
/// source of the reserved type. The generic routes cannot start one, so the
/// test seeds it in the database, as the engine call would.
#[tokio::test]
async fn a_rerun_and_a_fork_refuse_a_run_of_the_reserved_type() {
    let fixture = Fixture::new().await;
    let exec_id = fixture
        .seed_run(AGENT_COMPENSATION_WORKFLOW, "comp-seeded", "COMPLETED")
        .await;
    let exec = exec_id.to_string();
    let runs = fixture.runs_of_type(AGENT_COMPENSATION_WORKFLOW).await;

    for caller in &fixture.callers[1..] {
        let uri = format!("/workflows/{exec}/rerun");
        let body = json!({"input": {"refs": ["run-2"]}});
        assert_type_refused(
            &fixture,
            Call::new(&uri, body, caller),
            &type_refused(OP_WORKFLOW_RERUN, Some(&exec)),
        )
        .await;

        let uri = format!("/workflows/{exec}/fork");
        let body = json!({"workflow_id": "comp-fork", "effects": "live"});
        assert_type_refused(
            &fixture,
            Call::new(&uri, body, caller),
            &type_refused(OP_WORKFLOW_FORK, Some(&exec)),
        )
        .await;
    }
    assert_eq!(
        fixture.runs_of_type(AGENT_COMPENSATION_WORKFLOW).await,
        runs,
        "only the seeded run exists"
    );
}

/// A fork of a live compensation run with a new input or a new id would
/// start a second serializer of its tree (issue #3049). So the fork and the
/// rerun of a running run of the reserved type each get `403`, as for a
/// terminal one. No run starts.
#[tokio::test]
async fn a_fork_of_a_live_compensation_run_is_refused() {
    let fixture = Fixture::new().await;
    let workflow_id = format!("agent_compensation:{}", uuid::Uuid::new_v4());
    let exec_id = fixture
        .seed_run(AGENT_COMPENSATION_WORKFLOW, &workflow_id, "RUNNING")
        .await;
    let exec = exec_id.to_string();
    let runs = fixture.runs_of_type(AGENT_COMPENSATION_WORKFLOW).await;

    for caller in &fixture.callers[1..] {
        for body in [
            json!({"workflow_id": "comp-fork-live", "effects": "live"}),
            json!({"effects": "live", "input": {"root": exec}}),
        ] {
            let uri = format!("/workflows/{exec}/fork");
            assert_type_refused(
                &fixture,
                Call::new(&uri, body, caller),
                &type_refused(OP_WORKFLOW_FORK, Some(&exec)),
            )
            .await;
        }
        let uri = format!("/workflows/{exec}/rerun");
        assert_type_refused(
            &fixture,
            Call::new(&uri, json!({"input": {"root": exec}}), caller),
            &type_refused(OP_WORKFLOW_RERUN, Some(&exec)),
        )
        .await;
    }
    assert_eq!(
        fixture.runs_of_type(AGENT_COMPENSATION_WORKFLOW).await,
        runs,
        "only the seeded run exists"
    );
    assert_eq!(fixture.signal_rows(exec_id).await, 0, "nothing reaches it");
}

/// A patch of a schedule of the reserved type gets `403` and writes
/// nothing. Only engine code can store such a schedule.
#[tokio::test]
async fn a_schedule_update_refuses_a_schedule_of_the_reserved_type() {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        id: String,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        max_active_runs: i32,
    }

    let fixture = Fixture::new().await;
    let schedule = autumn_harvest::policy::WorkflowSchedule {
        workflow_name: AGENT_COMPENSATION_WORKFLOW.to_string(),
        dag_name: None,
        schedule: autumn_harvest::policy::Schedule::Manual,
        input: Value::Null,
        catchup: false,
        max_active_runs: 1,
        paused: true,
        queue_name: "default".to_string(),
        jitter: std::time::Duration::ZERO,
        overlap_policy: autumn_harvest::OverlapPolicy::Skip,
        buffer_all_max: 100,
        execution_timeout: None,
        chain_execution_timeout: None,
        calendar: None,
        skip_policy: autumn_harvest::policy::SkipPolicy::Skip,
        consecutive_failure_limit: None,
        end_at: None,
        max_runs: None,
        catchup_policy: None,
        retry_policy: None,
        all_writable_shards: false,
    };
    let read_row = || async {
        let mut conn = fixture.conn().await;
        diesel::sql_query(
            "SELECT id::text AS id, max_active_runs FROM harvest_schedules \
             WHERE workflow_name = $1",
        )
        .bind::<diesel::sql_types::Text, _>(AGENT_COMPENSATION_WORKFLOW)
        .get_result::<Row>(&mut conn)
        .await
        .expect("the seeded schedule")
    };
    {
        let mut conn = fixture.conn().await;
        autumn_harvest::scheduler::register_workflow_schedules(&mut conn, &[schedule])
            .await
            .expect("seed schedule");
    }
    let id = read_row().await.id;

    for caller in &fixture.callers[1..] {
        let uri = format!("/admin/schedules/{id}");
        let body = json!({"max_active_runs": 5, "input": {"refs": ["run-1"]}});
        assert_type_refused(
            &fixture,
            Call::new(&uri, body, caller).method("PATCH"),
            &Refused {
                code: RESERVED_WORKFLOW_TYPE,
                operation: OP_SCHEDULE_UPDATE,
                target_type: TARGET_SCHEDULE,
                target_id: Some(&id),
            },
        )
        .await;
    }
    assert_eq!(
        read_row().await.max_active_runs,
        1,
        "the patch writes nothing"
    );
}
