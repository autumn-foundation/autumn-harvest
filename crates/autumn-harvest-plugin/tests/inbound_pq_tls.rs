//! Post-quantum key exchange on the inbound management API (issue #2868).
//!
//! autumn-web terminates `[server.tls]`, so Harvest cannot choose the
//! server groups itself. autumn-web 0.12 builds its listener provider with
//! `autumn_web::tls::crypto_provider_for`. That provider is `aws-lc-rs`
//! with `X25519MLKEM768` first.
//!
//! Each test boots the real `HarvestPlugin` router on SQLite, with no
//! Postgres and no Docker. It serves the router through the autumn-web
//! `TlsListener`, built the way autumn-web builds it for `[server.tls]`.
//! A TLS client then reads `GET /harvest/health` and reports the group that
//! the handshake took.
//!
//! Run it with `cargo test -p autumn-harvest-plugin --features sqlite --test
//! inbound_pq_tls`.

#![cfg(feature = "sqlite")]

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::pq_tls::KxPolicy;
use autumn_harvest::pq_tls::testing::IsolatedPolicy;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::config::{AutumnConfig, KeyExchange};
use autumn_web::reexports::axum;
use autumn_web::test::TestApp;
use autumn_web::tls::{CertReloader, ServerTlsParts, TlsConnectInfo, TlsListener};
use rustls::client::KeyShareSelector;
use rustls::crypto::{CryptoProvider, SupportedKxGroup, aws_lc_rs};
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{NamedGroup, RootCertStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

type Fallible<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// A management API served over TLS, as `[server.tls]` serves it.
struct Server {
    addr: SocketAddr,
    cert: CertificateDer<'static>,
    shutdown: CancellationToken,
    _dir: tempfile::TempDir,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

/// The SQLite app config: the app database in `dir`.
fn config(dir: &Path) -> AutumnConfig {
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", dir.join("app.db").display()));
    config
}

/// Boot `HarvestPlugin` and serve it over TLS with `key_exchange`.
///
/// The provider, the certificate reloader and the server config come from
/// the same public autumn-web calls that its `[server.tls]` bind makes.
async fn serve(key_exchange: KeyExchange) -> Fallible<Server> {
    let dir = tempfile::tempdir()?;
    let router = TestApp::new()
        .config(config(dir.path()))
        .profile("dev")
        .plugin(HarvestPlugin::new().api("/harvest"))
        .build()
        .into_router();

    let issued = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])?;
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    std::fs::write(&cert_path, issued.cert.pem())?;
    std::fs::write(&key_path, issued.signing_key.serialize_pem())?;

    let provider = autumn_web::tls::crypto_provider_for(key_exchange);
    let (resolver, _reload) = CertReloader::load(
        cert_path,
        key_path,
        Arc::clone(&provider),
        unix_now()?,
        Duration::from_secs(60),
    )?;
    let parts = ServerTlsParts {
        provider,
        resolver,
        client_verifier: None,
    };
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = tcp.local_addr()?;
    let shutdown = CancellationToken::new();
    let listener = TlsListener::new(
        tcp,
        parts.tcp_config()?,
        Duration::from_secs(5),
        shutdown.clone(),
    );
    let stop = shutdown.clone();
    tokio::spawn(async move {
        let service = router.into_make_service_with_connect_info::<TlsConnectInfo>();
        let _ = axum::serve(listener, service)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await;
    });
    Ok(Server {
        addr,
        cert: issued.cert.der().clone(),
        shutdown,
        _dir: dir,
    })
}

/// The wall clock in Unix seconds, for the certificate validity check.
fn unix_now() -> Fallible<i64> {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
    Ok(i64::try_from(since.as_secs())?)
}

/// A provider that offers only `groups`, as an older client does.
fn client_offering(groups: &[&'static dyn SupportedKxGroup]) -> Arc<CryptoProvider> {
    Arc::new(CryptoProvider {
        kx_groups: groups.to_vec(),
        ..aws_lc_rs::default_provider()
    })
}

/// What one HTTPS request saw: the group, and the HTTP status line.
struct Reply {
    group: Option<NamedGroup>,
    status_line: String,
    body: String,
}

/// Read `GET /harvest/health` from `server` with `provider`.
async fn get_health(
    server: &Server,
    provider: Arc<CryptoProvider>,
    selector: &'static dyn KeyShareSelector,
) -> Fallible<Reply> {
    let mut roots = RootCertStore::empty();
    roots.add(server.cert.clone())?;
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.kx_selector = selector;
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let tcp = tokio::net::TcpStream::connect(server.addr).await?;
    let mut tls = connector
        .connect(ServerName::try_from("localhost")?, tcp)
        .await?;
    let group = tls
        .get_ref()
        .1
        .negotiated_key_exchange_group()
        .map(SupportedKxGroup::name);
    tls.write_all(b"GET /harvest/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await?;
    let mut raw = Vec::new();
    tls.read_to_end(&mut raw).await?;
    let text = String::from_utf8(raw)?;
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status_line = head.lines().next().unwrap_or_default().to_owned();
    Ok(Reply {
        group,
        status_line,
        body: body.to_owned(),
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn the_management_api_negotiates_x25519mlkem768_by_default() -> Fallible<()> {
    let server = serve(KeyExchange::default()).await?;

    let reply = get_health(
        &server,
        autumn_harvest::pq_tls::shared_crypto_provider(),
        autumn_harvest::pq_tls::kx_selector(),
    )
    .await?;

    assert_eq!(reply.group, Some(NamedGroup::X25519MLKEM768));
    assert!(
        reply.status_line.contains(" 200 "),
        "status: {}",
        reply.status_line
    );
    assert!(reply.body.contains("sqlite"), "body: {}", reply.body);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_require_pq_harvest_client_reaches_the_management_api() -> Fallible<()> {
    let server = serve(KeyExchange::default()).await?;
    let client = IsolatedPolicy::new(KxPolicy::RequirePq);

    let reply = get_health(&server, client.provider(), client.kx_selector()).await?;

    assert_eq!(reply.group, Some(NamedGroup::X25519MLKEM768));
    assert!(
        reply.status_line.contains(" 200 "),
        "status: {}",
        reply.status_line
    );
    assert_eq!(client.stats().post_quantum, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_classical_client_still_reaches_the_default_listener() -> Fallible<()> {
    let server = serve(KeyExchange::default()).await?;

    let reply = get_health(
        &server,
        client_offering(&[aws_lc_rs::kx_group::X25519]),
        autumn_harvest::pq_tls::kx_selector(),
    )
    .await?;

    assert_eq!(reply.group, Some(NamedGroup::X25519));
    assert!(
        reply.status_line.contains(" 200 "),
        "status: {}",
        reply.status_line
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_post_quantum_only_listener_refuses_a_classical_client() -> Fallible<()> {
    let server = serve(KeyExchange::PostQuantumOnly).await?;

    let classical = client_offering(&[
        aws_lc_rs::kx_group::X25519,
        aws_lc_rs::kx_group::SECP256R1,
        aws_lc_rs::kx_group::SECP384R1,
    ]);
    assert!(
        get_health(&server, classical, autumn_harvest::pq_tls::kx_selector())
            .await
            .is_err(),
        "a classical-only client must not complete a handshake"
    );

    let reply = get_health(
        &server,
        autumn_harvest::pq_tls::shared_crypto_provider(),
        autumn_harvest::pq_tls::kx_selector(),
    )
    .await?;
    assert_eq!(reply.group, Some(NamedGroup::X25519MLKEM768));
    assert!(
        reply.status_line.contains(" 200 "),
        "status: {}",
        reply.status_line
    );
    Ok(())
}

#[test]
fn the_documented_key_exchange_values_parse() -> Fallible<()> {
    assert_eq!(KeyExchange::default(), KeyExchange::Hybrid);
    assert_eq!("hybrid".parse::<KeyExchange>()?, KeyExchange::Hybrid);
    assert_eq!(
        "post_quantum_only".parse::<KeyExchange>()?,
        KeyExchange::PostQuantumOnly
    );
    assert!("require-pq".parse::<KeyExchange>().is_err());
    Ok(())
}
