//! Tenant binding on a SQLite app (issue #1977).
//!
//! Each test mirrors one test of `tenant_binding_integration.rs`, with the
//! same routes and the same answers. Runs start in process, as on Postgres,
//! through the Harvest handle. A run that a test starts waits for a signal,
//! so it stays `RUNNING` like a Postgres run with no worker.

// The `#[workflow]` macro reads the unused `_input` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use autumn_harvest::ExecutionId;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::authz::{AuthzDecision, AuthzRequest};
use autumn_harvest_plugin::sqlite::{HarvestSqlite, StartOptions};
use autumn_harvest_plugin::tenant::VerifiedTenant;
use autumn_harvest_sqlite::{AuditFilter, NewToken, SqliteAuthStore};
use autumn_web::config::AutumnConfig;
use autumn_web::reexports::axum;
use autumn_web::test::TestApp;
use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::Next;
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;

/// Waits for `go`, so a run stays `RUNNING`.
#[workflow]
async fn tenant_wf(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

const PREFIX: &str = "/harvest";
const WORKFLOW: &str = "tenant_wf";

/// The `(tenant_key, tenant_verified)` pairs that an authorizer saw.
type Seen = Arc<Mutex<Vec<(Option<String>, bool)>>>;

/// How an app mounts the API.
enum Mount {
    /// Tokens only. No host auth and no authorizer.
    Standalone,
    /// A host auth layer that admits every caller, as a declared boundary
    /// does.
    Boundary,
    /// The boundary, and a host layer that verifies the tenant.
    Embedder(&'static str),
    /// Tokens and an authorizer.
    Authorized(Box<dyn Fn(&AuthzRequest<'_>) -> AuthzDecision + Send + Sync>),
}

/// One app on its own Harvest file.
struct Fixture {
    dir: TempDir,
    app: axum::Router,
    handle: HarvestSqlite,
}

impl Fixture {
    fn harvest_file(&self) -> PathBuf {
        self.dir.path().join("app.harvest.db")
    }

    fn store(&self) -> SqliteAuthStore {
        SqliteAuthStore::open(self.harvest_file()).unwrap()
    }

    /// Start one run in process, stamped with `tenant`.
    async fn start_run_for(&self, workflow_id: &str, tenant: Option<&str>) -> ExecutionId {
        let mut options = StartOptions::new();
        options.workflow_id = Some(workflow_id.to_owned());
        if let Some(tenant) = tenant {
            options = options.tenant(tenant);
        }
        self.handle
            .start(WORKFLOW, json!({}), options)
            .await
            .expect("start")
            .exec_id
    }

    /// The stored tenant of `exec`.
    async fn stored_tenant(&self, exec: ExecutionId) -> Option<String> {
        self.handle.run_tenant(exec).await.expect("run tenant")
    }

    /// The state of `exec`.
    async fn run_state(&self, exec: ExecutionId) -> String {
        self.handle
            .describe(exec)
            .await
            .expect("describe")
            .summary
            .state
            .value()
            .cloned()
            .unwrap_or_default()
    }

    /// The `error_summary` of each `authz.deny` row, oldest first.
    fn deny_summaries(&self) -> Vec<String> {
        let mut rows = self
            .store()
            .list_audit(&AuditFilter {
                operation: Some("authz.deny".to_owned()),
                limit: 500,
                ..AuditFilter::default()
            })
            .unwrap();
        rows.reverse();
        rows.into_iter()
            .map(|row| row.error_summary.unwrap_or_default())
            .collect()
    }

    /// Wait until the driver ends `exec`.
    async fn wait_until_ended(&self, exec: ExecutionId) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while self.run_state(exec).await == "RUNNING" {
            assert!(std::time::Instant::now() < deadline, "the run never ends");
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// Finish `exec` with its signal, then replay its history on the core
    /// replayer.
    async fn assert_replays(&self, exec: ExecutionId) {
        if self.run_state(exec).await == "RUNNING" {
            self.handle
                .signal(exec, "go", json!(null), None)
                .await
                .expect("signal");
        }
        self.wait_until_ended(exec).await;
        let events = self.handle.history(exec).await.expect("history");
        let report = WorkflowReplayer::new()
            .register(vec![tenant_wf_info()])
            .replay_from_events(events)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }
}

fn config(dir: &Path) -> AutumnConfig {
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", dir.join("app.db").display()));
    config
}

/// A host auth layer that admits every caller.
async fn pass(request: Request, next: Next) -> axum::response::Response {
    next.run(request).await
}

/// Boot an app with `mount` on a fresh directory.
fn boot(mount: Mount) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let plugin = HarvestPlugin::new()
        .workflows(workflows![tenant_wf])
        .sqlite_path(dir.path().join("app.harvest.db"))
        .enable_api_tokens();
    let mut verified = None;
    let plugin = match mount {
        Mount::Standalone => plugin.api(PREFIX),
        Mount::Boundary => plugin.api_with_auth(PREFIX, axum::middleware::from_fn(pass)),
        Mount::Embedder(tenant) => {
            verified = Some(tenant);
            plugin.api_with_auth(PREFIX, axum::middleware::from_fn(pass))
        }
        Mount::Authorized(authorizer) => plugin
            .with_authorizer(move |request: &AuthzRequest<'_>| authorizer(request))
            .api(PREFIX),
    };
    let mut app = TestApp::new()
        .config(config(dir.path()))
        .profile("dev")
        .plugin(plugin);
    if let Some(tenant) = verified {
        app = app.layer(axum::middleware::from_fn(
            move |mut request: Request, next: Next| async move {
                request
                    .extensions_mut()
                    .insert(VerifiedTenant::new(tenant).expect("valid tenant"));
                next.run(request).await
            },
        ));
    }
    let client = app.build();
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle")
        .as_ref()
        .clone();
    Fixture {
        dir,
        app: client.into_router(),
        handle,
    }
}

struct Call<'a> {
    method: &'a str,
    uri: &'a str,
    body: Option<Value>,
    bearer: Option<&'a str>,
    tenant: Option<&'a str>,
    key: Option<&'a str>,
}

impl<'a> Call<'a> {
    const fn new(method: &'a str, uri: &'a str) -> Self {
        Self {
            method,
            uri,
            body: None,
            bearer: None,
            tenant: None,
            key: None,
        }
    }

    const fn key(mut self, key: &'a str) -> Self {
        self.key = Some(key);
        self
    }

    fn body(mut self, body: Value) -> Self {
        self.body = Some(body);
        self
    }

    const fn bearer(mut self, bearer: &'a str) -> Self {
        self.bearer = Some(bearer);
        self
    }

    const fn tenant(mut self, tenant: &'a str) -> Self {
        self.tenant = Some(tenant);
        self
    }
}

async fn send(app: &axum::Router, call: Call<'_>) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(call.method)
        .uri(format!("{PREFIX}{}", call.uri));
    if call.body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    if let Some(bearer) = call.bearer {
        builder = builder.header("authorization", format!("Bearer {bearer}"));
    }
    if let Some(tenant) = call.tenant {
        builder = builder.header("x-harvest-tenant", tenant);
    }
    if let Some(key) = call.key {
        builder = builder.header("idempotency-key", key);
    }
    let body = call
        .body
        .map_or_else(Body::empty, |json| Body::from(json.to_string()));
    let response = app
        .clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .expect("request");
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

/// Mint a token with a tenant claim. Returns the secret.
async fn mint_for_tenant(app: &axum::Router, scope: &str, tenant: &str) -> String {
    let (status, resp) = send(
        app,
        Call::new("POST", "/admin/tokens").body(json!({
            "name": format!("{tenant}-{scope}"),
            "scope": scope,
            "tenant": tenant,
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "mint should 201: {resp:?}");
    resp["secret"].as_str().expect("secret").to_string()
}

fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", uuid::Uuid::new_v4())
}

/// The embedder's authorizer allows a request when the run belongs to the
/// header tenant. A caller with an `acme` token sets the header to `globex`.
/// It cannot read or cancel the `globex` run.
#[tokio::test(flavor = "multi_thread")]
async fn tenant_a_credential_cannot_reach_tenant_b_by_setting_the_header() {
    let owner: Arc<Mutex<String>> = Arc::default();
    let seen = Arc::clone(&owner);
    let fx = boot(Mount::Authorized(Box::new(move |req| {
        let owner = seen.lock().unwrap().clone();
        let target_is_globex = !owner.is_empty() && req.path.contains(&owner);
        match (target_is_globex, req.tenant_key) {
            (true, Some("globex")) | (false, _) => AuthzDecision::Allow,
            (true, _) => AuthzDecision::deny("run belongs to globex"),
        }
    })));
    let globex_run = fx.start_run_for(&unique("globex"), Some("globex")).await;
    *owner.lock().unwrap() = globex_run.to_string();
    let acme = mint_for_tenant(&fx.app, "mutate", "acme").await;

    let (status, body) = send(
        &fx.app,
        Call::new("GET", &format!("/workflows/{globex_run}"))
            .bearer(&acme)
            .tenant("globex"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "read: {body:?}");
    let (status, body) = send(
        &fx.app,
        Call::new("POST", &format!("/workflows/{globex_run}/cancel"))
            .bearer(&acme)
            .tenant("globex")
            .body(json!({ "reason": "cross-tenant" })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "cancel: {body:?}");
    // Without the header the row check refuses the run of another tenant.
    let (status, body) = send(
        &fx.app,
        Call::new("GET", &format!("/workflows/{globex_run}")).bearer(&acme),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body:?}");

    let summaries = fx.deny_summaries();
    assert_eq!(
        summaries.len(),
        3,
        "one audit row per refusal: {summaries:?}"
    );
    assert_eq!(fx.run_state(globex_run).await, "RUNNING");
    fx.assert_replays(globex_run).await;
}

/// With no authorizer, a tenant token reaches its own runs and no others. A
/// run of another tenant, a run with no tenant and an unknown id answer
/// `404`.
#[tokio::test(flavor = "multi_thread")]
async fn tenant_token_reaches_only_its_own_runs_without_an_authorizer() {
    let fx = boot(Mount::Standalone);
    let acme = mint_for_tenant(&fx.app, "mutate", "acme").await;
    let own = fx.start_run_for(&unique("acme"), Some("acme")).await;
    let other = fx.start_run_for(&unique("globex"), Some("globex")).await;
    let untenanted = fx.start_run_for(&unique("none"), None).await;
    let unknown = ExecutionId::new();

    let (status, body) = send(
        &fx.app,
        Call::new("GET", &format!("/workflows/{own}")).bearer(&acme),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["execution"]["tenant"], "acme", "{body:?}");

    for target in [other, untenanted, unknown] {
        for (method, path) in [
            ("GET", format!("/workflows/{target}")),
            ("GET", format!("/workflows/{target}/history")),
            ("POST", format!("/workflows/{target}/cancel")),
            ("POST", format!("/workflows/{target}/signal/go")),
        ] {
            let (status, body) = send(
                &fx.app,
                Call::new(method, &path).bearer(&acme).body(json!({})),
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}: {body:?}");
            assert!(
                !body.to_string().contains("globex"),
                "the answer must not name the other tenant: {body:?}"
            );
        }
    }
    let (status, _) = send(
        &fx.app,
        Call::new("POST", &format!("/workflows/{own}/cancel"))
            .bearer(&acme)
            .body(json!({ "reason": "mine" })),
    )
    .await;
    assert!(
        status.is_success(),
        "a tenant may cancel its own run: {status}"
    );
    assert_eq!(fx.stored_tenant(other).await.as_deref(), Some("globex"));

    // An untenanted token is not bound, so it reaches every run.
    let (status, resp) = send(
        &fx.app,
        Call::new("POST", "/admin/tokens").body(json!({ "name": "ops", "scope": "read" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{resp:?}");
    let operator = resp["secret"].as_str().unwrap().to_owned();
    let (status, _) = send(
        &fx.app,
        Call::new("GET", &format!("/workflows/{other}")).bearer(&operator),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    // The cancelled run ends without its signal.
    fx.wait_until_ended(own).await;
    assert_eq!(fx.run_state(own).await, "CANCELLED");
    for run in [own, other, untenanted] {
        fx.assert_replays(run).await;
    }
}

/// A tenant token reads the durable stream of its own run. The stream of a
/// run of another tenant answers `404`.
#[tokio::test(flavor = "multi_thread")]
async fn tenant_token_reads_the_durable_stream_of_its_own_run() {
    let fx = boot(Mount::Standalone);
    let acme = mint_for_tenant(&fx.app, "read", "acme").await;
    let own = fx.start_run_for(&unique("acme"), Some("acme")).await;
    let other = fx.start_run_for(&unique("globex"), Some("globex")).await;
    // A finished run streams its stored chunks and ends, so the body is finite.
    for run in [own, other] {
        fx.assert_replays(run).await;
    }

    let (status, body) = send(
        &fx.app,
        Call::new("GET", &format!("/workflows/{own}/stream/durable")).bearer(&acme),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let (status, body) = send(
        &fx.app,
        Call::new("GET", &format!("/workflows/{other}/stream/durable")).bearer(&acme),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body:?}");
}

/// A tenant token is refused, with an audit row, off the tenant-scoped
/// routes. A public route still answers.
#[tokio::test(flavor = "multi_thread")]
async fn tenant_token_is_refused_off_the_tenant_scoped_routes() {
    let fx = boot(Mount::Standalone);
    let admin = mint_for_tenant(&fx.app, "admin", "acme").await;
    let own = fx.start_run_for(&unique("acme"), Some("acme")).await;

    let refused = [
        ("GET", "/workflows".to_string(), None),
        (
            "POST",
            "/admin/tokens".to_string(),
            Some(json!({ "name": "escalate", "scope": "admin" })),
        ),
        ("GET", "/admin/tokens".to_string(), None),
        ("GET", "/dead-letters".to_string(), None),
        ("GET", format!("/ui/workflows/{own}"), None),
        (
            "POST",
            format!("/workflows/{WORKFLOW}/signal-with-start"),
            Some(json!({ "signal_name": "go" })),
        ),
        (
            "POST",
            format!("/workflows/{own}/legal-hold/release"),
            Some(json!({})),
        ),
        (
            "POST",
            format!("/workflows/{own}/erase-payloads"),
            Some(json!({})),
        ),
        ("GET", format!("/workflows/{own}/children"), None),
    ];
    for (method, path, body) in &refused {
        let mut call = Call::new(method, path).bearer(&admin);
        if let Some(body) = body {
            call = call.body(body.clone());
        }
        let (status, resp) = send(&fx.app, call).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {resp:?}");
    }
    assert_eq!(
        fx.store().list_tokens().unwrap().len(),
        1,
        "a tenant token must not mint another token"
    );
    let summaries = fx.deny_summaries();
    assert_eq!(summaries.len(), refused.len(), "{summaries:?}");
    assert!(
        summaries.iter().all(|s| s.contains("not tenant-scoped")),
        "{summaries:?}"
    );
    let (status, _) = send(&fx.app, Call::new("GET", "/health").bearer(&admin)).await;
    assert_eq!(status, StatusCode::OK, "a public route still answers");
}

/// A header that names another tenant is refused and audited. A header that
/// names the verified tenant passes.
#[tokio::test(flavor = "multi_thread")]
async fn header_naming_another_tenant_is_refused_and_audited() {
    let fx = boot(Mount::Standalone);
    let acme = mint_for_tenant(&fx.app, "mutate", "acme").await;
    let own = fx.start_run_for(&unique("acme"), Some("acme")).await;

    let (status, body) = send(
        &fx.app,
        Call::new("GET", &format!("/workflows/{own}"))
            .bearer(&acme)
            .tenant("globex"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
    assert!(!body.to_string().contains("acme"), "{body:?}");
    let (status, _) = send(
        &fx.app,
        Call::new("GET", &format!("/workflows/{own}"))
            .bearer(&acme)
            .tenant("acme"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let summaries = fx.deny_summaries();
    assert_eq!(summaries.len(), 1, "{summaries:?}");
    assert!(summaries[0].contains("tenant mismatch"), "{summaries:?}");
    assert!(
        summaries[0].contains(r#"declared="globex""#),
        "{summaries:?}"
    );
}

/// The authorizer sees the verified tenant and the `tenant_verified` flag. A
/// caller with no credential tenant still passes the header, unverified.
#[tokio::test(flavor = "multi_thread")]
async fn authorizer_sees_the_verified_tenant() {
    let seen: Seen = Arc::default();
    let sink = Arc::clone(&seen);
    let fx = boot(Mount::Authorized(Box::new(move |req| {
        sink.lock()
            .unwrap()
            .push((req.tenant_key.map(str::to_string), req.tenant_verified));
        AuthzDecision::Allow
    })));
    let acme = mint_for_tenant(&fx.app, "read", "acme").await;
    let own = fx.start_run_for(&unique("acme"), Some("acme")).await;
    // The mint passes the hook too. Only the calls below count.
    seen.lock().unwrap().clear();

    let (status, _) = send(
        &fx.app,
        Call::new("GET", &format!("/workflows/{own}")).bearer(&acme),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(&fx.app, Call::new("GET", "/workflows").tenant("initech")).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(&fx.app, Call::new("GET", "/health").bearer(&acme)).await;
    assert_eq!(status, StatusCode::OK);

    let seen = seen.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec![
            (Some("acme".to_string()), true),
            (Some("initech".to_string()), false),
            (Some("acme".to_string()), true),
        ]
    );
}

/// An HTTP start by a tenant token stamps the verified tenant. A start that
/// meets a run of another tenant answers `409` with no execution id. A start
/// that a policy would hold is refused, because a held start keeps no
/// tenant.
#[tokio::test(flavor = "multi_thread")]
async fn start_stamps_the_verified_tenant() {
    let fx = boot(Mount::Standalone);
    let acme = mint_for_tenant(&fx.app, "mutate", "acme").await;

    let (status, body) = send(
        &fx.app,
        Call::new("POST", &format!("/workflows/{WORKFLOW}/start"))
            .bearer(&acme)
            .body(json!({ "workflow_id": unique("acme"), "input": {} })),
    )
    .await;
    assert!(status.is_success(), "{status}: {body:?}");
    let started: ExecutionId = body["execution_id"].as_str().unwrap().parse().unwrap();
    assert_eq!(fx.stored_tenant(started).await.as_deref(), Some("acme"));
    let (status, _) = send(
        &fx.app,
        Call::new("GET", &format!("/workflows/{started}/result")).bearer(&acme),
    )
    .await;
    assert!(
        status == StatusCode::NO_CONTENT || status.is_success(),
        "the run is the caller's own: {status}"
    );

    let shared_id = unique("shared");
    fx.start_run_for(&shared_id, Some("globex")).await;
    let (status, body) = send(
        &fx.app,
        Call::new("POST", &format!("/workflows/{WORKFLOW}/start"))
            .bearer(&acme)
            .body(json!({ "workflow_id": shared_id, "input": {} })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body:?}");
    assert!(body.get("execution_id").is_none(), "{body:?}");

    // A start with no verified tenant stamps nothing, even with a header.
    let (status, body) = send(
        &fx.app,
        Call::new("POST", &format!("/workflows/{WORKFLOW}/start"))
            .tenant("acme")
            .body(json!({ "workflow_id": unique("open"), "input": {} })),
    )
    .await;
    assert!(status.is_success(), "{status}: {body:?}");
    let open: ExecutionId = body["execution_id"].as_str().unwrap().parse().unwrap();
    assert_eq!(fx.stored_tenant(open).await, None);
    fx.assert_replays(started).await;
    fx.assert_replays(open).await;
}

/// The embedder's own auth layer binds a tenant with `VerifiedTenant`, the
/// same way as a token tenant. A token of another tenant on the same request
/// is refused.
#[tokio::test(flavor = "multi_thread")]
async fn embedder_verified_tenant_binds_like_a_token_tenant() {
    let fx = boot(Mount::Embedder("acme"));
    let own = fx.start_run_for(&unique("acme"), Some("acme")).await;
    let other = fx.start_run_for(&unique("globex"), Some("globex")).await;

    let (status, _) = send(&fx.app, Call::new("GET", &format!("/workflows/{own}"))).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(&fx.app, Call::new("GET", &format!("/workflows/{other}"))).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(&fx.app, Call::new("GET", "/workflows")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // The embedder binds every request, so a token is seeded in the store.
    let secret = autumn_harvest::api_token::mint_secret();
    fx.store()
        .insert_token(&NewToken {
            id: uuid::Uuid::new_v4(),
            name: "globex",
            token_hash: &autumn_harvest::api_token::hash_secret(&secret),
            scope: "read",
            created_at: jiff::Timestamp::now(),
            expires_at: None,
            created_by: "bootstrap",
            tenant: Some("globex"),
        })
        .unwrap();
    let (status, _) = send(
        &fx.app,
        Call::new("GET", &format!("/workflows/{other}")).bearer(&secret),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "an embedder tenant and a token tenant that differ"
    );
    let summaries = fx.deny_summaries();
    assert_eq!(summaries.len(), 3, "{summaries:?}");
    assert!(
        summaries
            .last()
            .is_some_and(|s| s.contains("token tenant and embedder tenant differ")),
        "{summaries:?}"
    );
}

/// The mint route stores the tenant and the list route shows it. A blank, a
/// spaced or a long tenant is `400`.
#[tokio::test(flavor = "multi_thread")]
async fn mint_stores_lists_and_validates_the_tenant() {
    let fx = boot(Mount::Boundary);
    let (status, minted) = send(
        &fx.app,
        Call::new("POST", "/admin/tokens")
            .body(json!({ "name": "t", "scope": "read", "tenant": "acme" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{minted:?}");
    assert_eq!(minted["tenant"], "acme");

    let (status, untenanted) = send(
        &fx.app,
        Call::new("POST", "/admin/tokens").body(json!({ "name": "u", "scope": "read" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(untenanted["tenant"].is_null(), "{untenanted:?}");

    let (status, listed) = send(&fx.app, Call::new("GET", "/admin/tokens")).await;
    assert_eq!(status, StatusCode::OK);
    let tenants: Vec<Value> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["tenant"].clone())
        .collect();
    assert!(tenants.contains(&json!("acme")), "{listed:?}");
    assert!(tenants.contains(&Value::Null), "{listed:?}");

    for bad in [
        json!(""),
        json!("a b"),
        json!(" acme"),
        json!("t".repeat(129)),
    ] {
        let (status, body) = send(
            &fx.app,
            Call::new("POST", "/admin/tokens")
                .body(json!({ "name": "bad", "scope": "read", "tenant": bad })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body:?}");
    }
}

/// A tenant-bound start that reuses the workflow id of another tenant must
/// not cancel, replace or seal that run. The embedder boundary admits the
/// terminate policy, so this is the strongest caller.
#[tokio::test(flavor = "multi_thread")]
async fn tenant_start_cannot_terminate_or_replace_another_tenants_run() {
    let fx = boot(Mount::Embedder("acme"));
    for policy in [
        json!({ "reuse_policy": "terminate_if_running" }),
        json!({ "reuse_policy": "allow_duplicate" }),
    ] {
        let shared_id = unique("live");
        let globex = fx.start_run_for(&shared_id, Some("globex")).await;
        let mut body = json!({ "workflow_id": shared_id, "input": {} });
        body.as_object_mut()
            .unwrap()
            .extend(policy.as_object().unwrap().clone());
        let (status, resp) = send(
            &fx.app,
            Call::new("POST", &format!("/workflows/{WORKFLOW}/start")).body(body),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{policy}: {resp:?}");
        assert_eq!(
            fx.run_state(globex).await,
            "RUNNING",
            "{policy}: the globex run must survive"
        );
    }

    // A finished run of another tenant must not be replaced either.
    let finished_id = unique("done");
    let globex = fx.start_run_for(&finished_id, Some("globex")).await;
    fx.assert_replays(globex).await;
    assert_eq!(fx.run_state(globex).await, "COMPLETED");
    let (status, resp) = send(
        &fx.app,
        Call::new("POST", &format!("/workflows/{WORKFLOW}/start"))
            .body(json!({ "workflow_id": finished_id, "input": {} })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{resp:?}");
    assert_eq!(fx.run_state(globex).await, "COMPLETED");
}

/// Every `409` that a tenant-bound start gets names no execution and no
/// state, and writes one audit row.
#[tokio::test(flavor = "multi_thread")]
async fn tenant_start_conflict_leaks_no_execution() {
    let fx = boot(Mount::Standalone);
    let acme = mint_for_tenant(&fx.app, "mutate", "acme").await;

    let mut expected_rows = 0;
    for policy in [json!({ "reuse_policy": "reject_duplicate" }), json!({})] {
        let shared_id = unique("leak");
        let globex = fx.start_run_for(&shared_id, Some("globex")).await;
        let mut body = json!({ "workflow_id": shared_id, "input": {} });
        body.as_object_mut()
            .unwrap()
            .extend(policy.as_object().unwrap().clone());
        let (status, resp) = send(
            &fx.app,
            Call::new("POST", &format!("/workflows/{WORKFLOW}/start"))
                .bearer(&acme)
                .body(body),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{policy}: {resp:?}");
        let text = resp.to_string();
        assert!(
            !text.contains(&globex.to_string()) && !text.contains("existing"),
            "{policy}: the 409 must not name the run: {resp:?}"
        );
        expected_rows += 1;
        assert_eq!(fx.run_state(globex).await, "RUNNING");
    }
    assert_eq!(fx.deny_summaries().len(), expected_rows);
}

/// A keyed start does not replay a key that another tenant committed. A
/// replay writes a `succeeded` start audit row, so that row shows a leaked
/// replay.
#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_start_does_not_replay_another_tenants_idempotency_key() {
    let fx = boot(Mount::Standalone);
    let globex = mint_for_tenant(&fx.app, "mutate", "globex").await;
    let acme = mint_for_tenant(&fx.app, "mutate", "acme").await;
    let start = format!("/workflows/{WORKFLOW}/start");
    let key = unique("key");

    let (status, body) = send(
        &fx.app,
        Call::new("POST", &start)
            .bearer(&globex)
            .key(&key)
            .body(json!({ "input": {} })),
    )
    .await;
    assert!(status.is_success(), "{status}: {body:?}");
    let owned = body["execution_id"].as_str().unwrap().to_string();

    // A valid body and a malformed body take different paths.
    for request in [json!({ "input": {} }), json!("not a start request")] {
        let (status, resp) = send(
            &fx.app,
            Call::new("POST", &start)
                .bearer(&acme)
                .key(&key)
                .body(request.clone()),
        )
        .await;
        assert!(!status.is_success(), "{request}: {status}: {resp:?}");
        assert!(
            !resp.to_string().contains(&owned),
            "{request}: the answer must not name the run: {resp:?}"
        );
    }

    let replays = fx
        .store()
        .list_audit(&AuditFilter {
            operation: Some("workflow.start".to_owned()),
            limit: 500,
            ..AuditFilter::default()
        })
        .unwrap()
        .into_iter()
        .filter(|row| row.status == "succeeded" && row.target_id.as_deref() == Some(&owned))
        .count();
    assert_eq!(replays, 1, "only the globex start may succeed on its run");
    let exec: ExecutionId = owned.parse().expect("execution id");
    fx.assert_replays(exec).await;
}

/// A bad tenant header from a bound caller is `400`, before any lookup.
#[tokio::test(flavor = "multi_thread")]
async fn bad_tenant_header_from_a_bound_caller_is_400() {
    let fx = boot(Mount::Standalone);
    let acme = mint_for_tenant(&fx.app, "read", "acme").await;
    let own = fx.start_run_for(&unique("acme"), Some("acme")).await;
    let uri = format!("{PREFIX}/workflows/{own}");

    let long = "t".repeat(129);
    for values in [vec!["acme", "acme"], vec![" "], vec![long.as_str()]] {
        let mut builder = Request::builder()
            .method("GET")
            .uri(&uri)
            .header("authorization", format!("Bearer {acme}"));
        for value in &values {
            builder = builder.header("x-harvest-tenant", *value);
        }
        let response = fx
            .app
            .clone()
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{values:?}");
    }
}

/// A stored token tenant that breaks the key rule fails closed with `403`.
#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_stored_token_tenant_fails_closed() {
    let fx = boot(Mount::Standalone);
    let secret = autumn_harvest::api_token::mint_secret();
    fx.store()
        .insert_token(&NewToken {
            id: uuid::Uuid::new_v4(),
            name: "bad",
            token_hash: &autumn_harvest::api_token::hash_secret(&secret),
            scope: "read",
            created_at: jiff::Timestamp::now(),
            expires_at: None,
            created_by: "bootstrap",
            tenant: Some("ac me"),
        })
        .unwrap();
    let own = fx.start_run_for(&unique("acme"), None).await;

    let (status, body) = send(
        &fx.app,
        Call::new("GET", &format!("/workflows/{own}")).bearer(&secret),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
    let summaries = fx.deny_summaries();
    assert!(
        summaries
            .iter()
            .any(|s| s.contains("not a valid tenant key")),
        "{summaries:?}"
    );
}

/// A full mount writes one audit row per refusal.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_mount_audits_a_refusal_once() {
    let fx = boot(Mount::Embedder("acme"));
    let other = fx.start_run_for(&unique("globex"), Some("globex")).await;

    let (status, _) = send(&fx.app, Call::new("GET", &format!("/workflows/{other}"))).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(&fx.app, Call::new("GET", "/workflows")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let summaries = fx.deny_summaries();
    assert_eq!(summaries.len(), 2, "{summaries:?}");
}
