//! The post-quantum TLS crypto provider for every connection Harvest opens
//! (issue #2865).
//!
//! A quantum adversary breaks classical ECDHE. Traffic recorded today can be
//! decrypted later. So every TLS client in this workspace offers the hybrid
//! `X25519MLKEM768` group first. That group combines X25519 with ML-KEM-768
//! (FIPS 203). A recorded session stays secret while either part holds.
//!
//! A peer without ML-KEM answers with a `HelloRetryRequest` and picks a
//! classical group. So no existing server breaks. Issue #2866 adds an operator
//! policy that refuses that fallback.
//!
//! The provider is `aws-lc-rs`, the backend that rustls ships its post-quantum
//! groups on. The `ring` provider offers no post-quantum group.
//!
//! # Two ways a client gets the provider
//!
//! - A client that builds its own `ClientConfig` passes [`crypto_provider`]
//!   to `ClientConfig::builder_with_provider`. `pg_tls` and the CLI do so.
//! - A library that reads only the process default, such as `reqwest` and
//!   `redis`, gets [`install_default`] before its first client.

use std::sync::Arc;

use rustls::NamedGroup;
use rustls::crypto::{CryptoProvider, SupportedKxGroup, aws_lc_rs};

/// The key exchange groups, most preferred first.
///
/// A client sends a key share for the first group only. The rest are listed
/// in `supported_groups`, so a server can ask for one of them with a
/// `HelloRetryRequest`.
///
/// - `X25519MLKEM768` is the hybrid group that browsers, Cloudflare and
///   OpenSSL 3.5 deploy.
/// - `MLKEM1024` is the CNSA 2.0 parameter set. Few servers offer it, so it
///   is second.
/// - The classical groups keep the connection to a server without ML-KEM.
pub static KX_GROUPS: &[&dyn SupportedKxGroup] = &[
    aws_lc_rs::kx_group::X25519MLKEM768,
    aws_lc_rs::kx_group::MLKEM1024,
    aws_lc_rs::kx_group::X25519,
    aws_lc_rs::kx_group::SECP256R1,
    aws_lc_rs::kx_group::SECP384R1,
];

/// The groups that resist a quantum adversary.
pub const POST_QUANTUM_GROUPS: &[NamedGroup] = &[
    NamedGroup::X25519MLKEM768,
    NamedGroup::secp256r1MLKEM768,
    NamedGroup::MLKEM768,
    NamedGroup::MLKEM1024,
];

/// The crypto provider for a TLS client that Harvest opens.
///
/// It is the `aws-lc-rs` default provider with [`KX_GROUPS`] as its key
/// exchange groups.
#[must_use]
pub fn crypto_provider() -> CryptoProvider {
    CryptoProvider {
        kx_groups: KX_GROUPS.to_vec(),
        ..aws_lc_rs::default_provider()
    }
}

/// [`crypto_provider`] in an `Arc`, for `ClientConfig::builder_with_provider`.
#[must_use]
pub fn shared_crypto_provider() -> Arc<CryptoProvider> {
    Arc::new(crypto_provider())
}

/// Whether `provider` offers a post-quantum group first.
///
/// A client sends its key share for the first group. When that group is
/// classical, a server that supports ML-KEM still gets a classical share,
/// and many servers accept it without a retry.
#[must_use]
pub fn prefers_post_quantum(provider: &CryptoProvider) -> bool {
    provider
        .kx_groups
        .first()
        .is_some_and(|group| POST_QUANTUM_GROUPS.contains(&group.name()))
}

/// Install [`crypto_provider`] as the process default when none is set.
///
/// A provider that the application installed first stays in place, for
/// example a FIPS provider. When that provider does not prefer a
/// post-quantum group, this logs a warning, because each connection that
/// uses it is open to later decryption.
///
/// Returns whether the process default prefers a post-quantum group.
pub fn install_default() -> bool {
    // An `Err` means that a provider is already installed.
    let _ = crypto_provider().install_default();
    let prefers = CryptoProvider::get_default().is_some_and(|p| prefers_post_quantum(p));
    if !prefers {
        tracing::warn!(
            "the process TLS crypto provider does not prefer a post-quantum key \
             exchange group, so recorded TLS traffic is open to later decryption \
             (issue #2865)"
        );
    }
    prefers
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustls::crypto::{CryptoProvider, SupportedKxGroup, aws_lc_rs};
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
    use rustls::{ClientConnection, NamedGroup, RootCertStore, ServerConnection};

    use super::{KX_GROUPS, crypto_provider, prefers_post_quantum};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    /// A server that offers only `groups`, and a client config that trusts it.
    fn server_and_client(
        groups: &[&'static dyn SupportedKxGroup],
    ) -> Result<(ServerConnection, rustls::ClientConfig), Box<dyn std::error::Error>> {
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
        let client = rustls::ClientConfig::builder_with_provider(super::shared_crypto_provider())
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok((ServerConnection::new(Arc::new(server))?, client))
    }

    /// Run a handshake in memory and return the group the client negotiated.
    fn negotiate(
        groups: &[&'static dyn SupportedKxGroup],
    ) -> Result<NamedGroup, Box<dyn std::error::Error>> {
        let (mut server, client_config) = server_and_client(groups)?;
        let mut client =
            ClientConnection::new(Arc::new(client_config), ServerName::try_from("localhost")?)?;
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
        let group = client
            .negotiated_key_exchange_group()
            .ok_or("the handshake did not finish")?;
        Ok(group.name())
    }

    #[test]
    fn a_post_quantum_only_server_negotiates_the_hybrid_group() -> TestResult {
        let group = negotiate(&[aws_lc_rs::kx_group::X25519MLKEM768])?;
        assert_eq!(group, NamedGroup::X25519MLKEM768);
        Ok(())
    }

    #[test]
    fn a_server_with_every_group_picks_the_hybrid_group() -> TestResult {
        let group = negotiate(KX_GROUPS)?;
        assert_eq!(group, NamedGroup::X25519MLKEM768);
        Ok(())
    }

    #[test]
    fn a_cnsa_mlkem1024_only_server_still_connects() -> TestResult {
        let group = negotiate(&[aws_lc_rs::kx_group::MLKEM1024])?;
        assert_eq!(group, NamedGroup::MLKEM1024);
        Ok(())
    }

    #[test]
    fn a_classical_only_server_still_connects() -> TestResult {
        let group = negotiate(&[aws_lc_rs::kx_group::SECP384R1])?;
        assert_eq!(group, NamedGroup::secp384r1);
        Ok(())
    }

    #[test]
    fn the_provider_prefers_a_post_quantum_group() {
        assert!(prefers_post_quantum(&crypto_provider()));
        let classical = CryptoProvider {
            kx_groups: vec![
                aws_lc_rs::kx_group::X25519,
                aws_lc_rs::kx_group::X25519MLKEM768,
            ],
            ..aws_lc_rs::default_provider()
        };
        assert!(!prefers_post_quantum(&classical));
    }

    /// Each Rust source under `crates/` and `examples/`, except this file.
    fn workspace_sources() -> Vec<std::path::PathBuf> {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let mut pending = vec![root.join("crates"), root.join("examples")];
        let mut sources = Vec::new();
        while let Some(dir) = pending.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    if path.file_name().is_some_and(|name| name != "target") {
                        pending.push(path);
                    }
                } else if path.extension().is_some_and(|ext| ext == "rs")
                    && !path.ends_with("src/pq_tls.rs")
                {
                    sources.push(path);
                }
            }
        }
        sources
    }

    /// No source selects the `ring` provider, which has no post-quantum group.
    ///
    /// The needle is split, so this test does not match itself.
    #[test]
    fn no_workspace_source_selects_the_classical_ring_provider() {
        let needle = ["crypto::ring::", "default_provider"].concat();
        let offenders: Vec<_> = workspace_sources()
            .into_iter()
            .filter(|path| std::fs::read_to_string(path).is_ok_and(|text| text.contains(&needle)))
            .collect();
        assert!(
            offenders.is_empty(),
            "use autumn_harvest::pq_tls instead of the ring provider in {offenders:?}"
        );
    }
}
