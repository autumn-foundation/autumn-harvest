//! The TLS key exchange policy routes on a SQLite app.
//!
//! Each test mirrors one test of `tls_policy_integration.rs`, or of the core
//! `tls_policy_db_tests.rs`. `GET`, `PUT` and `DELETE
//! /admin/tls/key-exchange-policy` read, store and reset the policy in the
//! control file. The app runs in the `prod` profile behind the role layer,
//! and the audit rows land in the control file.
//!
//! A second process reads the stored row with its own connection. An
//! `IsolatedPolicy` applies that row, as the refresh of a peer does.
//!
//! A `PUT` moves the policy of this test process. So each test runs under
//! [`SERIAL`], and restores the config policy at its end. The route probe
//! of `route_parity.rs` takes the same lock, because its `DELETE` probe
//! resets the policy of the process.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use autumn_harvest::pq_tls::store::StoredKxPolicy;
use autumn_harvest::pq_tls::testing::IsolatedPolicy;
use autumn_harvest::pq_tls::{self, KxPolicy, KxStats};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::roles::{HarvestRoles, ROLE_OPERATOR, ROLE_VIEWER, SESSION_ROLES_KEY};
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_harvest_sqlite::{AuditFilter, NewToken, SqliteAuthStore};
use autumn_web::config::AutumnConfig;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use autumn_web::test::TestApp;
use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::Next;
use rustls::crypto::{CryptoProvider, SupportedKxGroup, aws_lc_rs};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{ClientConnection, NamedGroup, RootCertStore, ServerConnection};
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;

use super::wire_contract;

const ROUTE: &str = "/admin/tls/key-exchange-policy";
const ACTOR: &str = "ops-alice";
const OP_SET: &str = "tls.key_exchange_policy.set";
const OP_RESET: &str = "tls.key_exchange_policy.reset";
const ROLE_HEADER: &str = "x-test-role";
const HOST: &str = "harvest.test";
const PREFIX: &str = "/harvest";

/// A `PUT` moves the policy of this process, so the tests run one at a time.
pub static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Restore the config policy of this process when a test ends.
pub struct RestorePolicy;

impl Drop for RestorePolicy {
    fn drop(&mut self) {
        pq_tls::set_config_policy(KxPolicy::PreferHybrid);
    }
}

type Fallible<T> = Result<T, Box<dyn std::error::Error>>;

/// One app on its own control file.
struct Fixture {
    app: axum::Router,
    handle: HarvestSqlite,
    dir: TempDir,
}

impl Fixture {
    fn harvest_file(&self) -> PathBuf {
        harvest_file(self.dir.path())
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

/// Boot an app in `prod` behind the role layer. The header [`ROLE_HEADER`]
/// picks the session role of a request.
fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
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
        .config(config(dir.path()))
        .profile("prod")
        .layer(host_auth)
        .plugin(
            HarvestPlugin::new()
                .sqlite_path(harvest_file(dir.path()))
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
    Fixture {
        app: client.into_router(),
        handle,
        dir,
    }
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

/// Send one request as `role`, with the actor [`ACTOR`].
async fn call(
    app: &axum::Router,
    role: &str,
    method: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    call_at(app, role, method, ROUTE, body).await
}

async fn call_at(
    app: &axum::Router,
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
        &[(ROLE_HEADER, role), ("x-harvest-actor", ACTOR)],
    )
    .await
}

/// One audit row of the TLS policy, as the Postgres test reads it.
#[derive(Debug, PartialEq, Eq)]
struct AuditLogRow {
    operation: String,
    status: String,
    actor: String,
    route_or_command: String,
    error_summary: Option<String>,
}

/// The audit rows of the TLS policy in the file at `path`, oldest first.
fn audit_log(path: &Path) -> Vec<AuditLogRow> {
    let mut rows = SqliteAuthStore::open(path)
        .unwrap()
        .list_audit(&AuditFilter {
            target_type: Some("tls_policy".to_owned()),
            limit: 100,
            ..AuditFilter::default()
        })
        .unwrap();
    rows.reverse();
    rows.into_iter()
        .map(|row| AuditLogRow {
            operation: row.operation,
            status: row.status,
            actor: row.actor,
            route_or_command: row.route_or_command,
            error_summary: row.error_summary,
        })
        .collect()
}

/// The row that another process reads with its own connection.
fn peer_read(path: &Path) -> Option<StoredKxPolicy> {
    let row = SqliteAuthStore::open(path)
        .expect("open the peer store")
        .tls_policy()
        .expect("the peer reads the row")?;
    Some(StoredKxPolicy {
        policy: row
            .key_exchange
            .map(|value| value.parse().expect("a stored policy")),
        revision: row.revision,
        updated_by: row.updated_by,
        updated_at: row.updated_at,
    })
}

/// AC: a `PUT` to `require-pq` reaches a second process within one
/// refresh, with no restart. A `DELETE` returns it to its config.
#[tokio::test(flavor = "multi_thread")]
async fn a_put_reaches_a_second_process_and_a_delete_returns_it_to_its_config() {
    let _serial = SERIAL.lock().await;
    let _restore = RestorePolicy;
    let fx = fixture();
    let second = IsolatedPolicy::new(KxPolicy::PreferHybrid);

    let body = json!({ "key_exchange": "require-pq" });
    let (status, body) = call(&fx.app, ROLE_OPERATOR, "PUT", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(pq_tls::policy(), KxPolicy::RequirePq, "the serving process");
    wire_contract::tls_policy_change_shape(&body);
    assert_eq!(
        body,
        json!({ "old": null, "new": "require-pq", "revision": 1, "key_exchange": "require-pq" })
    );

    // One refresh of the second process applies the stored policy.
    assert_eq!(second.policy(), KxPolicy::PreferHybrid);
    assert_eq!(
        second.apply_stored(peer_read(&fx.harvest_file()).as_ref()),
        KxPolicy::RequirePq
    );
    assert_eq!(second.policy(), KxPolicy::RequirePq);

    let (status, body) = call(&fx.app, ROLE_OPERATOR, "GET", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    wire_contract::tls_policy_view_shape(&body);
    assert_eq!(body["config"], json!("prefer-hybrid"));
    assert_eq!(body["stored"]["policy"], json!("require-pq"));
    assert_eq!(body["stored"]["revision"], json!(1));
    assert_eq!(body["stored"]["updated_by"], json!(ACTOR));

    let (status, body) = call(&fx.app, ROLE_OPERATOR, "DELETE", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(pq_tls::policy(), KxPolicy::PreferHybrid);
    wire_contract::tls_policy_change_shape(&body);
    assert_eq!(
        body,
        json!({ "old": "require-pq", "new": null, "revision": 2, "key_exchange": "prefer-hybrid" })
    );
    assert_eq!(
        second.apply_stored(peer_read(&fx.harvest_file()).as_ref()),
        KxPolicy::PreferHybrid
    );
    assert_eq!(second.policy(), KxPolicy::PreferHybrid);

    let (status, body) = call(&fx.app, ROLE_OPERATOR, "GET", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    wire_contract::tls_policy_view_shape(&body);
    assert_eq!(
        body["stored"]["policy"],
        Value::Null,
        "a reset keeps its row"
    );
    assert_eq!(body["stored"]["revision"], json!(2));

    assert_eq!(
        audit_log(&fx.harvest_file()),
        vec![
            AuditLogRow {
                operation: OP_SET.to_owned(),
                status: "succeeded".to_owned(),
                actor: ACTOR.to_owned(),
                route_or_command: "PUT /admin/tls/key-exchange-policy".to_owned(),
                error_summary: Some("from config to require-pq, revision 1".to_owned()),
            },
            AuditLogRow {
                operation: OP_RESET.to_owned(),
                status: "succeeded".to_owned(),
                actor: ACTOR.to_owned(),
                route_or_command: "DELETE /admin/tls/key-exchange-policy".to_owned(),
                error_summary: Some("from require-pq to config, revision 2".to_owned()),
            },
        ]
    );
    fx.handle.shutdown().await.unwrap();
}

/// AC: a write without the operator role returns 403, and the policy does
/// not change.
#[tokio::test(flavor = "multi_thread")]
async fn a_viewer_or_a_read_token_cannot_change_the_policy() {
    let _serial = SERIAL.lock().await;
    let _restore = RestorePolicy;
    let fx = fixture();
    let put = json!({ "key_exchange": "require-pq" });

    let (status, body) = call(&fx.app, ROLE_VIEWER, "PUT", Some(put.clone())).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "viewer PUT: {body}");
    let (status, body) = call(&fx.app, ROLE_VIEWER, "DELETE", None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "viewer DELETE: {body}");

    // The token app takes the control file after the role app stops.
    fx.handle.shutdown().await.unwrap();
    let secret = "hvst_read_tls_policy_secret";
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
    let (status, body) = send(&tokens, "PUT", ROUTE, Some(put), &headers).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "read token PUT: {body}");
    let (status, body) = send(&tokens, "DELETE", ROUTE, None, &headers).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "read token DELETE: {body}");

    assert_eq!(pq_tls::policy(), KxPolicy::PreferHybrid);
    let second = IsolatedPolicy::new(KxPolicy::PreferHybrid);
    assert_eq!(
        second.apply_stored(peer_read(&fx.harvest_file()).as_ref()),
        KxPolicy::PreferHybrid
    );
    assert_eq!(second.policy(), KxPolicy::PreferHybrid);
    assert_eq!(peer_read(&fx.harvest_file()), None, "nothing is stored");
    assert_eq!(audit_log(&fx.harvest_file()), vec![]);
    tokens_handle.shutdown().await.unwrap();
}

/// A body that does not decode is an audited 400, and nothing is stored.
#[tokio::test(flavor = "multi_thread")]
async fn a_bad_body_is_an_audited_400() {
    let _serial = SERIAL.lock().await;
    let _restore = RestorePolicy;
    let fx = fixture();

    for body in [
        json!({ "key_exchange": "classical" }),
        json!({ "key_exchange": "require-pq", "reason": "x" }),
        json!({}),
    ] {
        let (status, answer) = call(&fx.app, ROLE_OPERATOR, "PUT", Some(body.clone())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {answer}");
    }
    assert_eq!(pq_tls::policy(), KxPolicy::PreferHybrid);

    let (status, body) = call(&fx.app, ROLE_OPERATOR, "GET", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    wire_contract::tls_policy_view_shape(&body);
    assert_eq!(body["stored"], Value::Null);

    let log = audit_log(&fx.harvest_file());
    assert_eq!(log.len(), 3, "{log:?}");
    assert!(
        log.iter()
            .all(|row| row.operation == OP_SET && row.status == "failed"),
        "{log:?}"
    );
    assert!(
        log.iter().all(|row| row
            .error_summary
            .as_deref()
            .is_some_and(|summary| summary.starts_with("invalid request body: "))),
        "{log:?}"
    );
    fx.handle.shutdown().await.unwrap();
}

/// A blank actor is refused by the store with a 400, as on Postgres. The
/// refusal is audited, and nothing is stored.
#[tokio::test(flavor = "multi_thread")]
async fn a_blank_actor_is_an_audited_400() {
    let _serial = SERIAL.lock().await;
    let _restore = RestorePolicy;
    let fx = fixture();

    let (status, body) = send(
        &fx.app,
        "PUT",
        ROUTE,
        Some(json!({ "key_exchange": "require-pq" })),
        &[(ROLE_HEADER, ROLE_OPERATOR), ("x-harvest-actor", "  ")],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.to_string()
            .contains("a TLS key exchange policy change needs an actor"),
        "{body}"
    );
    assert_eq!(pq_tls::policy(), KxPolicy::PreferHybrid);
    assert_eq!(peer_read(&fx.harvest_file()), None, "nothing is stored");
    let log = audit_log(&fx.harvest_file());
    assert_eq!(log.len(), 1, "{log:?}");
    assert_eq!(log[0].status, "failed", "{log:?}");
    assert!(
        log[0]
            .error_summary
            .as_deref()
            .is_some_and(|summary| summary.contains("needs an actor")),
        "{log:?}"
    );
    fx.handle.shutdown().await.unwrap();
}

/// AC: `GET /admin/config` carries the policy and the counters.
///
/// Another app of this test process can boot between the `PUT` and the
/// read, and its boot sets the config policy of the process again. So the
/// test stores the policy again until one read sees it.
#[tokio::test(flavor = "multi_thread")]
async fn the_admin_config_carries_the_policy_and_the_counters() {
    let _serial = SERIAL.lock().await;
    let _restore = RestorePolicy;
    let fx = fixture();

    let mut tls = Value::Null;
    for _ in 0..5 {
        let put = json!({ "key_exchange": "require-pq" });
        let (status, body) = call(&fx.app, ROLE_OPERATOR, "PUT", Some(put)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) = call_at(&fx.app, ROLE_OPERATOR, "GET", "/admin/config", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        tls = body["tls"].clone();
        if tls["key_exchange"] == json!("require-pq") {
            break;
        }
    }
    wire_contract::tls_policy_view_shape(&tls);
    assert_eq!(tls["key_exchange"], json!("require-pq"), "{tls}");
    assert_eq!(tls["config"], json!("prefer-hybrid"));
    assert_eq!(tls["stored"]["policy"], json!("require-pq"));
    assert!(tls["stored"]["revision"].as_u64().is_some_and(|r| r >= 1));
    let counters = pq_tls::kx_stats();
    assert_eq!(
        tls["stats"],
        json!({
            "post_quantum": counters.post_quantum,
            "classical": counters.classical,
            "refused": counters.refused,
        })
    );
    fx.handle.shutdown().await.unwrap();
}

/// Run one in-memory handshake from `client` to a server that offers only
/// `groups`. Returns the negotiated group.
fn handshake(
    client: Arc<CryptoProvider>,
    groups: &[&'static dyn SupportedKxGroup],
) -> Fallible<NamedGroup> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])?;
    let der = cert.cert.der().clone();
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()));
    let server_provider = CryptoProvider {
        kx_groups: groups.to_vec(),
        ..aws_lc_rs::default_provider()
    };
    let server = rustls::ServerConfig::builder_with_provider(Arc::new(server_provider))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(vec![der.clone()], key)?;
    let mut roots = RootCertStore::empty();
    roots.add(der)?;
    let client = rustls::ClientConfig::builder_with_provider(client)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let mut server = ServerConnection::new(Arc::new(server))?;
    let mut client = ClientConnection::new(Arc::new(client), ServerName::try_from("localhost")?)?;
    let mut buf = Vec::new();
    for _ in 0..16 {
        if !client.is_handshaking() && !server.is_handshaking() {
            break;
        }
        buf.clear();
        while client.wants_write() {
            client.write_tls(&mut buf)?;
        }
        let mut read = buf.as_slice();
        while !read.is_empty() {
            server.read_tls(&mut read)?;
        }
        server.process_new_packets()?;
        buf.clear();
        while server.wants_write() {
            server.write_tls(&mut buf)?;
        }
        let mut read = buf.as_slice();
        while !read.is_empty() {
            client.read_tls(&mut read)?;
        }
        client.process_new_packets()?;
    }
    if client.is_handshaking() {
        return Err("the handshake did not finish".into());
    }
    client
        .negotiated_key_exchange_group()
        .map(SupportedKxGroup::name)
        .ok_or_else(|| "no group was negotiated".into())
}

/// AC: a stored `require-pq` makes a second process refuse a classical-only
/// server after one refresh, with no restart.
#[tokio::test(flavor = "multi_thread")]
async fn a_stored_require_pq_reaches_a_second_process_within_one_refresh() -> Fallible<()> {
    let _serial = SERIAL.lock().await;
    let _restore = RestorePolicy;
    let fx = fixture();
    let peer = IsolatedPolicy::new(KxPolicy::PreferHybrid);
    let classical = [aws_lc_rs::kx_group::SECP384R1];

    assert_eq!(
        peer.apply_stored(peer_read(&fx.harvest_file()).as_ref()),
        KxPolicy::PreferHybrid
    );
    assert_eq!(
        handshake(peer.provider(), &classical)?,
        NamedGroup::secp384r1
    );

    let put = json!({ "key_exchange": "require-pq" });
    let (status, body) = call(&fx.app, ROLE_OPERATOR, "PUT", Some(put)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // Before its refresh the peer still applies its own config.
    assert_eq!(peer.policy(), KxPolicy::PreferHybrid);

    assert_eq!(
        peer.apply_stored(peer_read(&fx.harvest_file()).as_ref()),
        KxPolicy::RequirePq
    );
    assert!(handshake(peer.provider(), &classical).is_err());
    assert_eq!(
        handshake(peer.provider(), &[aws_lc_rs::kx_group::X25519MLKEM768])?,
        NamedGroup::X25519MLKEM768
    );
    assert_eq!(
        peer.stats(),
        KxStats {
            post_quantum: 1,
            classical: 1,
            refused: 0,
        }
    );
    fx.handle.shutdown().await?;
    Ok(())
}
