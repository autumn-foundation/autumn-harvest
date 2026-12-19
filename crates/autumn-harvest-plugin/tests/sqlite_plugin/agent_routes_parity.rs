//! The agent profile, refine policy and sampling policy routes on a SQLite
//! app.
//!
//! Each test mirrors one test of `agent_profile_integration.rs` or
//! `sampling_policy_integration.rs`. The app runs in the `prod` profile
//! behind the role layer. A host layer gives each request the role that its
//! test header names. The audit rows land in the Harvest file.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use autumn_harvest_agent::sampling::{
    SamplingPolicy, SamplingPolicyStore, SqliteSamplingPolicyStore,
};
use autumn_harvest_agent::{
    InMemoryOverlayStore, OverlayStoreError, OverlayValidator, OverlayVersion, ProfileOverlay,
    ProfileOverlayStore, Provenance, RefinePolicy,
};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::roles::{
    HarvestRoles, ROLE_DENIED_ERROR, ROLE_OPERATOR, ROLE_VIEWER, SESSION_ROLES_KEY,
};
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_harvest_sqlite::{AuditFilter, AuditRow, NewToken, SqliteAuthStore};
use autumn_web::config::AutumnConfig;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use autumn_web::test::TestApp;
use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::Next;
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;

const KIND: &str = "support";
const ROLE_HEADER: &str = "x-test-role";
const HOST: &str = "harvest.test";
const PREFIX: &str = "/harvest";

/// A validator that knows the kind `support` and accepts each overlay.
struct AnyOverlay;

impl OverlayValidator for AnyOverlay {
    fn validate(
        &self,
        kind: &str,
        _overlay: &ProfileOverlay,
        _policy: &RefinePolicy,
    ) -> Result<(), OverlayStoreError> {
        if kind == KIND {
            Ok(())
        } else {
            Err(OverlayStoreError::UnknownKind {
                kind: kind.to_owned(),
            })
        }
    }
}

/// One app on its own Harvest file.
struct Fixture {
    app: axum::Router,
    store: Arc<InMemoryOverlayStore>,
    handle: HarvestSqlite,
    dir: TempDir,
}

impl Fixture {
    fn harvest_file(&self) -> PathBuf {
        harvest_file(self.dir.path())
    }

    /// The audit rows of `operation`, oldest first.
    fn audit(&self, operation: &str) -> Vec<AuditRow> {
        audit_rows(&self.harvest_file(), operation)
    }
}

fn harvest_file(dir: &Path) -> PathBuf {
    dir.join("app.harvest.db")
}

fn config(dir: &Path) -> AutumnConfig {
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", dir.join("app.db").display()));
    config.security.trusted_hosts.hosts = vec![HOST.to_owned()];
    config
}

/// The audit rows of `operation` in the Harvest file at `path`, oldest
/// first.
fn audit_rows(path: &Path, operation: &str) -> Vec<AuditRow> {
    let mut rows = SqliteAuthStore::open(path)
        .unwrap()
        .list_audit(&AuditFilter {
            operation: Some(operation.to_owned()),
            limit: 100,
            ..AuditFilter::default()
        })
        .unwrap();
    rows.reverse();
    rows
}

/// Boot `plugin` in `prod` behind the role layer. The header
/// [`ROLE_HEADER`] picks the session role of a request.
fn boot_with_roles(dir: &Path, plugin: HarvestPlugin) -> (axum::Router, HarvestSqlite) {
    let roles = HarvestRoles::builder()
        .builtin_roles()
        .build()
        .expect("roles");
    let host_auth = axum::middleware::from_fn(|mut request: Request, next: Next| async move {
        let role = request
            .headers()
            .get(ROLE_HEADER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        if let Some(role) = role {
            let data = HashMap::from([(SESSION_ROLES_KEY.to_string(), role)]);
            request
                .extensions_mut()
                .insert(Session::new_for_test("roles".to_string(), data));
        }
        next.run(request).await
    });
    let client = TestApp::new()
        .config(config(dir))
        .profile("prod")
        .layer(host_auth)
        .plugin(
            plugin
                .sqlite_path(harvest_file(dir))
                .with_roles(roles)
                .api(PREFIX),
        )
        .build();
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle")
        .as_ref()
        .clone();
    (client.into_router(), handle)
}

/// The app with the overlay store when `with_store` is set.
fn fixture(with_store: bool) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(InMemoryOverlayStore::new(Arc::new(AnyOverlay)));
    let mut plugin = HarvestPlugin::new();
    if with_store {
        plugin = plugin.agent_overlay_store(store.clone());
    }
    let (app, handle) = boot_with_roles(dir.path(), plugin);
    Fixture {
        app,
        store,
        handle,
        dir,
    }
}

async fn call(
    app: &axum::Router,
    role: &str,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    call_as(app, "alice@example.com", role, method, uri, body).await
}

async fn call_as(
    app: &axum::Router,
    actor: &str,
    role: &str,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    send(
        app,
        method,
        uri,
        body,
        &[(ROLE_HEADER, role), ("x-harvest-actor", actor)],
    )
    .await
}

async fn send(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    let mut builder = axum::http::Request::builder()
        .method(method)
        .uri(format!("{PREFIX}{uri}"))
        .header("host", HOST);
    if body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let body = body.map_or_else(Body::empty, |body| Body::from(body.to_string()));
    let response = app
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("served");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    let json = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, json)
}

fn activate_body(version: u64, expected: Option<u64>) -> Value {
    json!({ "version": version, "expected_active": expected })
}

async fn activate(app: &axum::Router, version: u64, expected: Option<u64>) -> (StatusCode, Value) {
    call(
        app,
        ROLE_OPERATOR,
        "POST",
        "/agents/support/profile/activate",
        Some(activate_body(version, expected)),
    )
    .await
}

async fn rollback(app: &axum::Router) -> (StatusCode, Value) {
    call(
        app,
        ROLE_OPERATOR,
        "POST",
        "/agents/support/profile/rollback",
        Some(json!({})),
    )
    .await
}

fn prompt(system: &str) -> ProfileOverlay {
    ProfileOverlay {
        system: Some(system.to_owned()),
        max_steps: Some(4),
        ..ProfileOverlay::default()
    }
}

/// Put v1 and v2 with prompts that differ only in `system`.
async fn two_versions(store: &InMemoryOverlayStore) -> (OverlayVersion, OverlayVersion) {
    let ops = || Provenance::operator("ops");
    let v1 = store.put(KIND, &prompt("One."), ops()).await.expect("v1");
    let v2 = store.put(KIND, &prompt("Two."), ops()).await.expect("v2");
    (v1, v2)
}

async fn active(store: &InMemoryOverlayStore) -> Option<u64> {
    store
        .active(KIND)
        .await
        .expect("active")
        .map(|stored| stored.version().get())
}

fn error_text(body: &Value) -> String {
    body.to_string()
}

/// `rollback` after v1 then v2 makes v1 active. A second rollback restores
/// v2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rollback_after_v1_then_v2_makes_v1_active() {
    let fx = fixture(true);
    two_versions(&fx.store).await;
    assert_eq!(activate(&fx.app, 1, None).await.0, StatusCode::OK);
    assert_eq!(activate(&fx.app, 2, Some(1)).await.0, StatusCode::OK);

    let (status, body) = rollback(&fx.app).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({"kind": KIND, "from": 2, "to": 1, "actor": "alice@example.com"})
    );
    assert_eq!(active(&fx.store).await, Some(1));
    let last = fx.store.last_activation(KIND).await.expect("last");
    let last = last.expect("a move");
    assert_eq!(last.actor(), &Provenance::operator("alice@example.com"));

    let (status, body) = rollback(&fx.app).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(active(&fx.store).await, Some(2), "a second rollback undoes");

    let rows = fx.audit("agent_profile.rollback");
    let seen: Vec<(&str, Option<&str>)> = rows
        .iter()
        .map(|row| (row.status.as_str(), row.error_summary.as_deref()))
        .collect();
    assert_eq!(
        seen,
        [
            ("succeeded", Some("from v2 to v1")),
            ("succeeded", Some("from v1 to v2")),
        ]
    );
    for row in &rows {
        assert_eq!(row.target_type, "agent_profile");
        assert_eq!(row.target_id.as_deref(), Some(KIND));
        assert_eq!(row.actor, "alice@example.com");
    }
    fx.handle.shutdown().await.unwrap();
}

/// `rollback` with no earlier activation is a `409` with a message, and
/// changes nothing. The audit row records the refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rollback_with_no_earlier_activation_changes_nothing() {
    let fx = fixture(true);
    two_versions(&fx.store).await;
    let (status, body) = rollback(&fx.app).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        error_text(&body).contains("no earlier activation"),
        "{body}"
    );
    assert_eq!(active(&fx.store).await, None);

    assert_eq!(activate(&fx.app, 1, None).await.0, StatusCode::OK);
    let before = fx.store.last_activation(KIND).await.expect("last");
    let (status, body) = rollback(&fx.app).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(active(&fx.store).await, Some(1));
    assert_eq!(fx.store.last_activation(KIND).await.expect("last"), before);

    let rows = fx.audit("agent_profile.rollback");
    assert_eq!(rows.len(), 2, "{rows:?}");
    for row in &rows {
        assert_eq!(row.status, "failed");
        let error = row.error_summary.as_deref().unwrap_or_default();
        assert!(error.contains("no earlier activation"), "{error}");
    }
    fx.handle.shutdown().await.unwrap();
}

/// A diff of two versions that differ only in `system` holds only
/// `system`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diff_of_a_system_change_holds_only_system() {
    let fx = fixture(true);
    two_versions(&fx.store).await;
    let (status, body) = call(
        &fx.app,
        ROLE_VIEWER,
        "GET",
        "/agents/support/profile/diff?a=1&b=v2",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({
            "kind": KIND,
            "a": 1,
            "b": 2,
            "changes": [{"path": ["system"], "a": "One.", "b": "Two."}]
        })
    );
    let (status, _) = call(
        &fx.app,
        ROLE_VIEWER,
        "GET",
        "/agents/support/profile/diff?a=1&b=9",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = call(
        &fx.app,
        ROLE_VIEWER,
        "GET",
        "/agents/support/profile/diff?a=1",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    fx.handle.shutdown().await.unwrap();
}

/// `activate` and `rollback` without the operator role are `403`, and
/// `active` is unchanged. The viewer still reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_viewer_cannot_activate_or_roll_back() {
    let fx = fixture(true);
    two_versions(&fx.store).await;
    for (uri, body) in [
        ("/agents/support/profile/activate", activate_body(1, None)),
        ("/agents/support/profile/rollback", json!({})),
    ] {
        let (status, body) = call(&fx.app, ROLE_VIEWER, "POST", uri, Some(body)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
        assert!(error_text(&body).contains(ROLE_DENIED_ERROR), "{body}");
    }
    assert_eq!(active(&fx.store).await, None);
    assert_eq!(fx.store.last_activation(KIND).await.expect("last"), None);

    let (status, body) = call(
        &fx.app,
        ROLE_VIEWER,
        "GET",
        "/agents/support/profile/versions",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    fx.handle.shutdown().await.unwrap();
}

/// Two concurrent `activate` calls over the same pointer. One wins, and
/// the other is a `409` that names the actual active version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_concurrent_activates_have_one_winner() {
    let fx = fixture(true);
    two_versions(&fx.store).await;
    fx.store
        .put(KIND, &prompt("Three."), Provenance::operator("ops"))
        .await
        .expect("v3");
    assert_eq!(activate(&fx.app, 1, None).await.0, StatusCode::OK);
    for _ in 0..4 {
        let expected = active(&fx.store).await;
        let targets: Vec<u64> = [1, 2, 3]
            .into_iter()
            .filter(|v| Some(*v) != expected)
            .collect();
        let (left, right) = tokio::join!(
            activate(&fx.app, targets[0], expected),
            activate(&fx.app, targets[1], expected),
        );
        let (winner, loser) = match (left.0, right.0) {
            (StatusCode::OK, StatusCode::CONFLICT) => (targets[0], right.1),
            (StatusCode::CONFLICT, StatusCode::OK) => (targets[1], left.1),
            other => panic!("want one winner: {other:?} {left:?} {right:?}"),
        };
        assert!(
            error_text(&loser).contains(&format!("the active overlay is v{winner}")),
            "{loser}"
        );
        assert_eq!(active(&fx.store).await, Some(winner));
    }
    fx.handle.shutdown().await.unwrap();
}

/// `list` marks the active version, and `show` returns one overlay. A bad
/// or missing version is `400` or `404`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_marks_the_active_version_and_show_returns_the_overlay() {
    let fx = fixture(true);
    let (status, body) = call(&fx.app, ROLE_VIEWER, "GET", "/agents/support/profile", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "no active version: {body}");
    two_versions(&fx.store).await;
    assert_eq!(activate(&fx.app, 2, None).await.0, StatusCode::OK);

    let (status, body) = call(
        &fx.app,
        ROLE_VIEWER,
        "GET",
        "/agents/support/profile/versions",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["kind"], KIND);
    assert_eq!(body["active"], 2);
    let versions = body["versions"].as_array().expect("versions");
    assert_eq!(versions.len(), 2);
    assert_eq!(versions[0]["version"], 1);
    assert_eq!(versions[0]["active"], false);
    assert_eq!(versions[1]["active"], true);
    assert_eq!(
        versions[0]["provenance"],
        json!({"author": "operator", "id": "ops"})
    );
    assert!(versions[0]["created_at"].is_string());

    let (status, body) = call(
        &fx.app,
        ROLE_VIEWER,
        "GET",
        "/agents/support/profile/versions/1",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["overlay"], json!({"system": "One.", "max_steps": 4}));
    assert_eq!(body["active"], false);
    assert_eq!(body["digest"], prompt("One.").digest());

    let (status, body) = call(&fx.app, ROLE_VIEWER, "GET", "/agents/support/profile", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["version"], 2);
    assert_eq!(body["active"], true);

    for (uri, want) in [
        (
            "/agents/support/profile/versions/0",
            StatusCode::BAD_REQUEST,
        ),
        (
            "/agents/support/profile/versions/x",
            StatusCode::BAD_REQUEST,
        ),
        ("/agents/support/profile/versions/9", StatusCode::NOT_FOUND),
    ] {
        let (status, body) = call(&fx.app, ROLE_VIEWER, "GET", uri, None).await;
        assert_eq!(status, want, "{uri}: {body}");
    }
    fx.handle.shutdown().await.unwrap();
}

/// `expected_active` is required, and a bad body changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_activate_must_state_the_expected_pointer() {
    let fx = fixture(true);
    two_versions(&fx.store).await;
    for body in [
        json!({"version": 1}),
        json!({"version": 0, "expected_active": null}),
        json!({"version": 1, "expected_active": null, "force": true}),
    ] {
        let (status, reply) = call(
            &fx.app,
            ROLE_OPERATOR,
            "POST",
            "/agents/support/profile/activate",
            Some(body.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {reply}");
    }
    let (status, _) = activate(&fx.app, 9, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "an unknown version");
    let (status, body) = call(
        &fx.app,
        ROLE_OPERATOR,
        "POST",
        "/agents/other/profile/activate",
        Some(activate_body(1, None)),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(active(&fx.store).await, None);
    fx.handle.shutdown().await.unwrap();
}

/// With no store, each route is a `404` that names the builder method.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_route_is_404_without_a_store() {
    let fx = fixture(false);
    for (method, uri, body) in [
        ("GET", "/agents/support/profile", None),
        ("GET", "/agents/support/profile/versions", None),
        ("GET", "/agents/support/profile/versions/1", None),
        ("GET", "/agents/support/profile/diff?a=1&b=2", None),
        (
            "POST",
            "/agents/support/profile/activate",
            Some(activate_body(1, None)),
        ),
        ("POST", "/agents/support/profile/rollback", Some(json!({}))),
    ] {
        let (status, reply) = call(&fx.app, ROLE_OPERATOR, method, uri, body).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}: {reply}");
        assert!(
            error_text(&reply).contains("agent_overlay_store"),
            "{uri}: {reply}"
        );
    }
    fx.handle.shutdown().await.unwrap();
}

/// A padded operator id is a `400` with a failed audit row, and the
/// pointer does not move.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bad_operator_id_is_refused_and_audited() {
    let fx = fixture(true);
    two_versions(&fx.store).await;
    let (status, body) = call_as(
        &fx.app,
        " alice",
        ROLE_OPERATOR,
        "POST",
        "/agents/support/profile/activate",
        Some(activate_body(1, None)),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(error_text(&body).contains("operator id"), "{body}");
    assert_eq!(active(&fx.store).await, None);

    let rows = fx.audit("agent_profile.activate");
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].status, "failed");
    fx.handle.shutdown().await.unwrap();
}

const POLICY: &str = "/agents/support/profile/policy";

fn default_policy() -> Value {
    serde_json::to_value(RefinePolicy::default()).expect("encode")
}

async fn set_policy(
    app: &axum::Router,
    role: &str,
    policy: Value,
    expected: Option<u64>,
) -> (StatusCode, Value) {
    call(
        app,
        role,
        "PUT",
        POLICY,
        Some(json!({"policy": policy, "expected_revision": expected})),
    )
    .await
}

/// With no policy stored, the route reads every default. An operator sets
/// the policy, and the store and the route read it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_operator_sets_the_policy() {
    let fx = fixture(true);
    let (status, body) = call(&fx.app, ROLE_VIEWER, "GET", POLICY, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({"kind": KIND, "revision": null, "custom": false, "policy": default_policy()})
    );

    let (status, body) = set_policy(
        &fx.app,
        ROLE_OPERATOR,
        json!({"auto_adopt": {"parts": ["system"]}, "ceilings": {"max_steps": 40}}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["revision"], 1);
    assert_eq!(body["custom"], true);
    assert_eq!(body["actor"], "alice@example.com");
    assert_eq!(body["policy"]["auto_adopt"]["parts"], json!(["system"]));
    assert_eq!(body["policy"]["ceilings"]["max_steps"], 40);
    let state = fx.store.policy(KIND).await.expect("policy");
    assert_eq!(state.revision, Some(1));
    assert_eq!(
        state
            .policy
            .ceilings
            .max_steps
            .map(std::num::NonZeroU32::get),
        Some(40)
    );

    let (status, body) = call(&fx.app, ROLE_VIEWER, "GET", POLICY, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["revision"], 1);
    assert_eq!(body["policy"]["auto_adopt"]["parts"], json!(["system"]));
    fx.handle.shutdown().await.unwrap();
}

/// Setting the policy without the operator role returns `403`, and the
/// stored policy is unchanged. A viewer still reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_viewer_cannot_set_or_reset_the_policy() {
    let fx = fixture(true);
    let wide = json!({"auto_adopt": {"parts": ["system", "model"], "max_per_day": "unlimited"}});
    let (status, body) = set_policy(&fx.app, ROLE_VIEWER, wide, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(error_text(&body).contains(ROLE_DENIED_ERROR), "{body}");
    let (status, body) = call(
        &fx.app,
        ROLE_VIEWER,
        "POST",
        "/agents/support/profile/policy/reset",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let state = fx.store.policy(KIND).await.expect("policy");
    assert_eq!(state.policy, RefinePolicy::default());
    assert_eq!(state.revision, None);
    assert_eq!(fx.store.policy_log(KIND).await.expect("log"), []);
    for uri in [POLICY, "/agents/support/profile/policy/changes"] {
        let (status, body) = call(&fx.app, ROLE_VIEWER, "GET", uri, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
    }
    fx.handle.shutdown().await.unwrap();
}

/// A set needs `expected_revision`. A stale one is a `409`. A policy key
/// that does not exist, or a value out of range, is a `400`. Nothing
/// changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bad_or_stale_set_changes_nothing() {
    let fx = fixture(true);
    let (status, _) = set_policy(&fx.app, ROLE_OPERATOR, json!({}), None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = set_policy(&fx.app, ROLE_OPERATOR, json!({}), Some(5)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error_text(&body).contains("revision 1"), "{body}");
    for bad in [
        json!({"policy": {}}),
        json!({"policy": {"tools": ["shell"]}, "expected_revision": 1}),
        json!({"policy": {"auto_adopt": {"max_per_day": 5000}}, "expected_revision": 1}),
        json!({"policy": {"approval_timeout": "0s"}, "expected_revision": 1}),
        json!({"policy": {}, "expected_revision": 1, "actor": "root"}),
    ] {
        let (status, body) = call(&fx.app, ROLE_OPERATOR, "PUT", POLICY, Some(bad.clone())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body}");
    }
    assert_eq!(fx.store.policy_log(KIND).await.expect("log").len(), 1);
    fx.handle.shutdown().await.unwrap();
}

/// `reset` restores every default. Each change is in the store log with its
/// old and new value, and in the audit log with the keys that changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reset_restores_every_default_and_each_change_is_audited() {
    let fx = fixture(true);
    let (status, body) = set_policy(
        &fx.app,
        ROLE_OPERATOR,
        json!({"auto_adopt": {"parts": ["system"], "max_per_day": "unlimited"}}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = call_as(
        &fx.app,
        "bob@example.com",
        ROLE_OPERATOR,
        "POST",
        "/agents/support/profile/policy/reset",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["revision"], 2);
    assert_eq!(body["custom"], false);
    assert_eq!(body["policy"], default_policy());
    let state = fx.store.policy(KIND).await.expect("policy");
    assert_eq!(state.policy, RefinePolicy::default());
    assert!(!state.custom);

    let (status, body) = call(
        &fx.app,
        ROLE_VIEWER,
        "GET",
        "/agents/support/profile/policy/changes",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let changes = body["changes"].as_array().expect("changes");
    assert_eq!(changes.len(), 2, "{body}");
    assert_eq!(changes[0]["revision"], 1);
    assert_eq!(changes[0]["actor"], "alice@example.com");
    assert_eq!(changes[0]["old"], Value::Null);
    assert_eq!(changes[0]["new"]["auto_adopt"]["parts"], json!(["system"]));
    assert_eq!(changes[1]["revision"], 2);
    assert_eq!(changes[1]["actor"], "bob@example.com");
    assert_eq!(changes[1]["old"]["auto_adopt"]["max_per_day"], "unlimited");
    assert_eq!(changes[1]["new"], Value::Null);

    let set = fx.audit("agent_profile.policy_set");
    assert_eq!(set.len(), 1, "{set:?}");
    assert_eq!(set[0].status, "succeeded");
    assert_eq!(set[0].target_id.as_deref(), Some(KIND));
    assert_eq!(set[0].actor, "alice@example.com");
    let summary = set[0].error_summary.as_deref().unwrap_or_default();
    assert!(summary.contains("revision 1"), "{summary}");
    assert!(
        summary.contains(r#"auto_adopt.parts +["system"] -[]"#),
        "{summary}"
    );
    assert!(
        summary.contains(r#"auto_adopt.max_per_day 1 -> "unlimited""#),
        "{summary}"
    );
    let reset = fx.audit("agent_profile.policy_reset");
    assert_eq!(reset.len(), 1, "{reset:?}");
    assert_eq!(reset[0].actor, "bob@example.com");
    let summary = reset[0].error_summary.as_deref().unwrap_or_default();
    assert!(summary.contains("revision 2"), "{summary}");
    assert!(
        summary.contains(r#"auto_adopt.parts +[] -["system"]"#),
        "{summary}"
    );
    fx.handle.shutdown().await.unwrap();
}

/// With no store, each policy route is a `404` that names the builder
/// method.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_policy_routes_need_a_store() {
    let fx = fixture(false);
    let (status, body) = call(&fx.app, ROLE_VIEWER, "GET", POLICY, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(error_text(&body).contains("agent_overlay_store"), "{body}");
    let (status, _) = set_policy(&fx.app, ROLE_OPERATOR, json!({}), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    fx.handle.shutdown().await.unwrap();
}

// ── Sampling policy ──────────────────────────────────────────────────────────

const SAMPLING_KIND: &str = "researcher";
const ACTOR: &str = "ops-alice";
const OP_SET: &str = "agent.sampling_policy.set";
const OP_RESET: &str = "agent.sampling_policy.reset";

fn route(kind: &str) -> String {
    format!("/admin/agents/{kind}/sampling-policy")
}

/// A sampling policy call as `role`, by [`ACTOR`].
async fn sampling(
    app: &axum::Router,
    role: &str,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    call_as(app, ACTOR, role, method, uri, body).await
}

/// A policy with each setting away from its default.
fn wide_policy() -> Value {
    json!({
        "strategies": ["best_of_n", "vote"],
        "max_draws": 4,
        "max_concurrent_draws": 2,
        "draw_effects": ["read_only", "write"],
        "scorers": {"only": ["exact_match"]},
        "judge_models": ["small-judge"],
        "max_answer_retries": 3,
    })
}

fn default_sampling() -> Value {
    serde_json::to_value(SamplingPolicy::default()).expect("encode the default")
}

/// The `(operation, status, route, summary)` of each sampling audit row of
/// `kind`, oldest first.
fn sampling_audit(path: &Path, kind: &str) -> Vec<(String, String, String, Option<String>)> {
    let mut rows: Vec<AuditRow> = [OP_SET, OP_RESET]
        .into_iter()
        .flat_map(|operation| audit_rows(path, operation))
        .filter(|row| row.target_type == "agent_kind" && row.target_id.as_deref() == Some(kind))
        .collect();
    rows.sort_by_key(|row| (row.occurred_at, row.id));
    rows.into_iter()
        .map(|row| {
            (
                row.operation,
                row.status,
                row.route_or_command,
                row.error_summary,
            )
        })
        .collect()
}

/// The stored policy, read through the store as a strategy run reads it.
async fn stored(path: &Path) -> (Value, u64) {
    let read = SqliteSamplingPolicyStore::open(path)
        .unwrap()
        .read(SAMPLING_KIND)
        .await
        .expect("read the stored policy");
    (
        serde_json::to_value(read.policy).expect("encode"),
        read.revision,
    )
}

/// The number of policy audit rows of the sampling kind.
async fn policy_audit_count(path: &Path) -> usize {
    SqliteSamplingPolicyStore::open(path)
        .unwrap()
        .audit(SAMPLING_KIND, 100)
        .await
        .expect("policy audit")
        .len()
}

/// An operator sets the policy. The store and the audit log both record
/// the change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_operator_sets_the_policy_and_each_audit_records_it() {
    let fx = fixture(false);
    let (status, body) = sampling(
        &fx.app,
        ROLE_OPERATOR,
        "PUT",
        &route(SAMPLING_KIND),
        Some(json!({ "policy": wide_policy() })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["kind"], json!(SAMPLING_KIND));
    assert_eq!(body["revision"], json!(1));
    assert_eq!(body["old"], Value::Null);
    assert_eq!(body["new"], wide_policy());

    let (status, body) = sampling(&fx.app, ROLE_OPERATOR, "GET", &route(SAMPLING_KIND), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["revision"], json!(1));
    assert_eq!(body["policy"], wide_policy());
    let audit = body["audit"].as_array().expect("audit rows");
    assert_eq!(audit.len(), 1, "{body}");
    assert_eq!(audit[0]["revision"], json!(1));
    assert_eq!(audit[0]["action"], json!("set"));
    assert_eq!(audit[0]["actor"], json!(ACTOR));
    assert_eq!(audit[0]["old"], Value::Null);
    assert_eq!(audit[0]["new"], wide_policy());

    // A strategy run reads the same policy through the store.
    assert_eq!(stored(&fx.harvest_file()).await, (wide_policy(), 1));
    assert_eq!(
        sampling_audit(&fx.harvest_file(), SAMPLING_KIND),
        [(
            OP_SET.to_owned(),
            "succeeded".to_owned(),
            "PUT /admin/agents/{kind}/sampling-policy".to_owned(),
            Some("revision 1".to_owned()),
        )]
    );
    let rows = audit_rows(&fx.harvest_file(), OP_SET);
    assert_eq!(rows[0].actor, ACTOR);
    fx.handle.shutdown().await.unwrap();
}

/// A set or a reset without the operator role returns 403, and the stored
/// policy is unchanged. A viewer and a read token still read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_viewer_or_a_read_token_cannot_set_or_reset_the_policy() {
    let fx = fixture(false);
    let (status, body) = sampling(
        &fx.app,
        ROLE_OPERATOR,
        "PUT",
        &route(SAMPLING_KIND),
        Some(json!({ "policy": wide_policy() })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let log_before = sampling_audit(&fx.harvest_file(), SAMPLING_KIND);

    let narrow = json!({ "policy": { "max_draws": 1 } });
    let (status, body) = sampling(
        &fx.app,
        ROLE_VIEWER,
        "PUT",
        &route(SAMPLING_KIND),
        Some(narrow.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "viewer PUT: {body}");
    let (status, body) =
        sampling(&fx.app, ROLE_VIEWER, "DELETE", &route(SAMPLING_KIND), None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "viewer DELETE: {body}");
    let (status, body) = sampling(&fx.app, ROLE_VIEWER, "GET", &route(SAMPLING_KIND), None).await;
    assert_eq!(status, StatusCode::OK, "viewer GET: {body}");
    assert_eq!(body["revision"], json!(1));
    assert_eq!(body["policy"], wide_policy());

    // The token app takes the Harvest file after the role app stops.
    fx.handle.shutdown().await.unwrap();
    let secret = "hvst_read_sampling_secret";
    SqliteAuthStore::open(fx.harvest_file())
        .unwrap()
        .insert_token(&NewToken {
            id: uuid::Uuid::new_v4(),
            name: "dash",
            token_hash: &autumn_harvest::api_token::hash_secret(secret),
            scope: "read",
            created_at: jiff::Timestamp::now(),
            expires_at: None,
            created_by: "bootstrap",
            tenant: None,
        })
        .unwrap();
    let client = TestApp::new()
        .config(config(fx.dir.path()))
        .profile("prod")
        .plugin(
            HarvestPlugin::new()
                .sqlite_path(fx.harvest_file())
                .enable_api_tokens()
                .api(PREFIX),
        )
        .build();
    let tokens_handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the handle")
        .as_ref()
        .clone();
    let tokens = client.into_router();
    let bearer = format!("Bearer {secret}");
    let headers = [
        ("authorization", bearer.as_str()),
        ("x-harvest-actor", ACTOR),
    ];
    let (status, body) = send(
        &tokens,
        "PUT",
        &route(SAMPLING_KIND),
        Some(narrow.clone()),
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "read token PUT: {body}");
    let (status, body) = send(&tokens, "DELETE", &route(SAMPLING_KIND), None, &headers).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "read token DELETE: {body}");
    let (status, body) = send(&tokens, "GET", &route(SAMPLING_KIND), None, &headers).await;
    assert_eq!(status, StatusCode::OK, "read token GET: {body}");
    assert_eq!(body["revision"], json!(1));
    assert_eq!(body["policy"], wide_policy());

    // Nothing changed: the policy, its revision and both audit trails.
    assert_eq!(stored(&fx.harvest_file()).await, (wide_policy(), 1));
    assert_eq!(policy_audit_count(&fx.harvest_file()).await, 1);
    assert_eq!(
        sampling_audit(&fx.harvest_file(), SAMPLING_KIND),
        log_before
    );
    tokens_handle.shutdown().await.unwrap();
}

/// An operator reset restores every default, keeps the revision going, and
/// is audited.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_operator_reset_restores_every_default_and_is_audited() {
    let fx = fixture(false);
    let (status, body) = sampling(
        &fx.app,
        ROLE_OPERATOR,
        "PUT",
        &route(SAMPLING_KIND),
        Some(json!({ "policy": wide_policy() })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = sampling(
        &fx.app,
        ROLE_OPERATOR,
        "DELETE",
        &route(SAMPLING_KIND),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["kind"], json!(SAMPLING_KIND));
    assert_eq!(body["revision"], json!(2));
    assert_eq!(body["old"], wide_policy());
    assert_eq!(body["new"], Value::Null);

    let (status, body) = sampling(&fx.app, ROLE_OPERATOR, "GET", &route(SAMPLING_KIND), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["revision"], json!(2));
    assert_eq!(body["policy"], default_sampling());
    let audit = body["audit"].as_array().expect("audit rows");
    assert_eq!(audit.len(), 2, "{body}");
    assert_eq!(audit[0]["action"], json!("reset"));
    assert_eq!(audit[0]["old"], wide_policy());
    assert_eq!(audit[0]["new"], Value::Null);
    assert_eq!(audit[1]["action"], json!("set"));

    assert_eq!(stored(&fx.harvest_file()).await, (default_sampling(), 2));
    let log = sampling_audit(&fx.harvest_file(), SAMPLING_KIND);
    assert_eq!(log.len(), 2, "{log:?}");
    assert_eq!(log[1].0, OP_RESET);
    assert_eq!(log[1].1, "succeeded");
    assert_eq!(log[1].2, "DELETE /admin/agents/{kind}/sampling-policy");
    assert_eq!(log[1].3.as_deref(), Some("revision 2"));
    fx.handle.shutdown().await.unwrap();
}

/// A body that does not decode or validate is an audited 400, and nothing
/// is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bad_body_is_an_audited_400_and_stores_nothing() {
    let fx = fixture(false);
    for body in [
        json!({ "policy": { "max_drawz": 2 } }),
        json!({ "policy": { "max_draws": 0 } }),
        json!({ "policy": { "max_concurrent_draws": 17 } }),
        json!({ "policy": { "strategies": ["guess"] } }),
        json!({ "max_draws": 2 }),
        json!({ "policy": {}, "reason": "x" }),
    ] {
        let (status, answer) = sampling(
            &fx.app,
            ROLE_OPERATOR,
            "PUT",
            &route(SAMPLING_KIND),
            Some(body.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {answer}");
    }

    let (status, body) = sampling(&fx.app, ROLE_OPERATOR, "GET", &route(SAMPLING_KIND), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["revision"], json!(0));
    assert_eq!(body["policy"], default_sampling());
    assert_eq!(body["audit"], json!([]));

    assert_eq!(policy_audit_count(&fx.harvest_file()).await, 0);
    let log = sampling_audit(&fx.harvest_file(), SAMPLING_KIND);
    assert_eq!(log.len(), 6, "{log:?}");
    for row in &log {
        assert_eq!(row.0, OP_SET);
        assert_eq!(row.1, "failed");
        assert!(row.3.is_some(), "{row:?}");
    }
    fx.handle.shutdown().await.unwrap();
}

/// A kind that is not a valid agent kind is a 400 on each route.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_invalid_kind_is_a_400() {
    let fx = fixture(false);
    let bad = "Not%20A%20Kind";

    let (status, body) = sampling(&fx.app, ROLE_OPERATOR, "GET", &route(bad), None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, body) = sampling(
        &fx.app,
        ROLE_OPERATOR,
        "PUT",
        &route(bad),
        Some(json!({ "policy": {} })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, body) = sampling(&fx.app, ROLE_OPERATOR, "DELETE", &route(bad), None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let log = sampling_audit(&fx.harvest_file(), "Not A Kind");
    assert_eq!(log.len(), 2, "{log:?}");
    assert!(log.iter().all(|row| row.1 == "failed"), "{log:?}");
    fx.handle.shutdown().await.unwrap();
}
