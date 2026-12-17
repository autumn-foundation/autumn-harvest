#![cfg(all(feature = "db", feature = "pq-tls", feature = "testing"))]
//! The stored TLS key exchange policy (issue #2920).
//!
//! An operator stores a policy on the default shard. Each process reads it
//! within one refresh, with no restart. Each test models the second process
//! with an `IsolatedPolicy`, so the policy of this test process never moves.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! these against a shared local cluster. Otherwise each test starts a fresh
//! testcontainers Postgres 16. The tests share one table, so they run under
//! one lock.

use std::sync::Arc;

use autumn_harvest::pq_tls::store::{self, KxPolicyChange};
use autumn_harvest::pq_tls::testing::IsolatedPolicy;
use autumn_harvest::pq_tls::{KxPolicy, KxStats};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use rustls::client::KeyShareSelector;
use rustls::crypto::{CryptoProvider, SupportedKxGroup, aws_lc_rs};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{ClientConnection, NamedGroup, RootCertStore, ServerConnection};

use crate::integration_e2e::setup_test_database_url_or_env;

type Fallible<T> = Result<T, Box<dyn std::error::Error>>;

/// The tests share the singleton row.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn connect(url: &str) -> Fallible<AsyncPgConnection> {
    let mut conn = AsyncPgConnection::establish(url).await?;
    diesel::sql_query("DELETE FROM harvest_tls_policy")
        .execute(&mut conn)
        .await?;
    Ok(conn)
}

/// Run one in-memory handshake from `client` to a server that offers only
/// `groups`. Returns the negotiated group.
fn handshake(
    client: Arc<CryptoProvider>,
    selector: &'static dyn KeyShareSelector,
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
    let mut client = rustls::ClientConfig::builder_with_provider(client)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    client.kx_selector = selector;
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
#[tokio::test]
async fn a_stored_require_pq_reaches_a_second_process_within_one_refresh() -> Fallible<()> {
    let _serial = SERIAL.lock().await;
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut operator = connect(&url).await?;
    let mut peer_conn = AsyncPgConnection::establish(&url).await?;
    let peer = IsolatedPolicy::new(KxPolicy::PreferHybrid);
    let classical = [aws_lc_rs::kx_group::SECP384R1];

    assert_eq!(peer.refresh(&mut peer_conn).await?, KxPolicy::PreferHybrid);
    assert_eq!(
        handshake(peer.provider(), peer.kx_selector(), &classical)?,
        NamedGroup::secp384r1
    );

    let change = store::store(&mut operator, Some(KxPolicy::RequirePq), "ops").await?;
    assert_eq!(
        change,
        KxPolicyChange {
            old: None,
            new: Some(KxPolicy::RequirePq),
            revision: 1,
        }
    );
    // Before its refresh the peer still applies its own config.
    assert_eq!(peer.policy(), KxPolicy::PreferHybrid);

    assert_eq!(peer.refresh(&mut peer_conn).await?, KxPolicy::RequirePq);
    assert!(handshake(peer.provider(), peer.kx_selector(), &classical).is_err());
    assert_eq!(
        handshake(
            peer.provider(),
            peer.kx_selector(),
            &[aws_lc_rs::kx_group::X25519MLKEM768]
        )?,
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
    Ok(())
}

/// A reset gives the decision back to the config of each process, and the
/// revision never goes back.
#[tokio::test]
async fn a_reset_returns_each_process_to_its_config() -> Fallible<()> {
    let _serial = SERIAL.lock().await;
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await?;
    let strict = IsolatedPolicy::new(KxPolicy::RequirePq);
    let lenient = IsolatedPolicy::new(KxPolicy::PreferHybrid);

    store::store(&mut conn, Some(KxPolicy::PreferHybrid), "ops").await?;
    assert_eq!(strict.refresh(&mut conn).await?, KxPolicy::PreferHybrid);

    let change = store::store(&mut conn, None, "ops-2").await?;
    assert_eq!(
        change,
        KxPolicyChange {
            old: Some(KxPolicy::PreferHybrid),
            new: None,
            revision: 2,
        }
    );
    assert_eq!(strict.refresh(&mut conn).await?, KxPolicy::RequirePq);
    assert_eq!(lenient.refresh(&mut conn).await?, KxPolicy::PreferHybrid);

    let stored = store::read(&mut conn)
        .await?
        .ok_or("the reset keeps its row")?;
    assert_eq!(stored.policy, None);
    assert_eq!(stored.revision, 2);
    assert_eq!(stored.updated_by, "ops-2");
    Ok(())
}

/// An unreadable table keeps the last policy that a process read. An
/// outage must never turn `require-pq` off.
#[tokio::test]
async fn an_unreadable_table_keeps_the_last_policy() -> Fallible<()> {
    let _serial = SERIAL.lock().await;
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await?;
    let peer = IsolatedPolicy::new(KxPolicy::PreferHybrid);
    store::store(&mut conn, Some(KxPolicy::RequirePq), "ops").await?;
    assert_eq!(peer.refresh(&mut conn).await?, KxPolicy::RequirePq);

    let mut broken = AsyncPgConnection::establish(&url).await?;
    diesel::sql_query("BEGIN").execute(&mut broken).await?;
    // An aborted transaction refuses each later statement.
    let _ = diesel::sql_query("SELECT 1/0").execute(&mut broken).await;
    assert!(peer.refresh(&mut broken).await.is_err());
    assert_eq!(peer.policy(), KxPolicy::RequirePq);
    Ok(())
}

/// A change with no actor is refused, and the row does not move.
#[tokio::test]
async fn a_change_needs_an_actor() -> Fallible<()> {
    let _serial = SERIAL.lock().await;
    let (url, _container) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await?;
    assert!(
        store::store(&mut conn, Some(KxPolicy::RequirePq), "  ")
            .await
            .is_err()
    );
    assert_eq!(store::read(&mut conn).await?, None);
    Ok(())
}
