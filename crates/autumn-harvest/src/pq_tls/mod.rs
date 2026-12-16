//! The post-quantum TLS crypto provider for every connection Harvest opens
//! (issue #2865).
//!
//! A quantum adversary breaks classical ECDHE. Traffic recorded today can be
//! decrypted later. So every TLS client in this workspace offers the hybrid
//! `X25519MLKEM768` group first. That group combines X25519 with ML-KEM-768
//! (FIPS 203). A recorded session stays secret while either part holds.
//!
//! A peer without ML-KEM answers with a `HelloRetryRequest` and picks a
//! classical group. So no existing server breaks. The operator policy in
//! [`policy`] can refuse that fallback (issue #2866). [`set_policy`] changes it
//! for every later handshake of the process.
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

pub mod policy;
#[cfg(feature = "db")]
pub mod store;

use std::sync::{Arc, LazyLock};

use rustls::client::{KeyShareSelection, KeyShareSelector, PostQuantumAndClassical};
use rustls::crypto::{CryptoProvider, SupportedKxGroup, aws_lc_rs};
use rustls::{CipherSuiteCommon, NamedGroup, SupportedCipherSuite, Tls12CipherSuite};

use policy::{Gated, GatedTls12Aead, PolicyCell};
pub use policy::{KxPolicy, KxStats, UnknownKxPolicy};

/// The policy and the counters of the process.
static PROCESS_POLICY: PolicyCell = PolicyCell::new();

/// The policy from the config of the process, under any stored policy.
static CONFIG_POLICY: PolicyCell = PolicyCell::new();

/// The provider parts behind the gate of [`PROCESS_POLICY`].
static PROCESS_PARTS: LazyLock<GatedParts> = LazyLock::new(|| GatedParts::new(&PROCESS_POLICY));

/// The process key-share selector behind the gate of [`PROCESS_POLICY`].
static PROCESS_SELECTOR: PolicyAwareSelector = PolicyAwareSelector {
    cell: &PROCESS_POLICY,
};

/// Set the key exchange policy of the process.
///
/// The policy applies to each handshake that starts after the call, on every
/// client that uses [`crypto_provider`] or the default from
/// [`install_default`]. A connection that is already open keeps its keys.
pub fn set_policy(policy: KxPolicy) {
    let previous = PROCESS_POLICY.policy();
    PROCESS_POLICY.set_policy(policy);
    if previous != policy {
        tracing::info!(%previous, %policy, "TLS key exchange policy changed (issue #2866)");
    }
}

/// Set the key exchange policy that the config of the process names.
///
/// It applies at once, as [`set_policy`] does. A policy that an operator
/// stored beats it at the next refresh (issue #2920). A reset of the stored
/// policy brings it back.
pub fn set_config_policy(policy: KxPolicy) {
    CONFIG_POLICY.set_policy(policy);
    set_policy(policy);
}

/// The key exchange policy that the config of the process names.
#[must_use]
pub fn config_policy() -> KxPolicy {
    CONFIG_POLICY.policy()
}

/// The environment variable that sets the key exchange policy.
///
/// The plugin config reads it as `[harvest.tls] key_exchange`. A binary
/// without that config reads it through [`policy_from_env`].
pub const POLICY_ENV: &str = "AUTUMN_HARVEST_TLS__KEY_EXCHANGE";

/// The key exchange policy that [`POLICY_ENV`] sets, if it is set.
///
/// # Errors
///
/// Returns [`UnknownKxPolicy`] when the variable holds an unknown value.
/// A caller must fail at start then, and never fall back to the default.
pub fn policy_from_env() -> Result<Option<KxPolicy>, UnknownKxPolicy> {
    parse_policy_env(std::env::var(POLICY_ENV).ok().as_deref())
}

fn parse_policy_env(value: Option<&str>) -> Result<Option<KxPolicy>, UnknownKxPolicy> {
    value.map(str::parse).transpose()
}

/// The key exchange policy of the process.
#[must_use]
pub fn policy() -> KxPolicy {
    PROCESS_POLICY.policy()
}

/// The key exchange counters of the process.
#[must_use]
pub fn kx_stats() -> KxStats {
    PROCESS_POLICY.stats()
}

/// The key exchange groups and the cipher suites behind the gate of one cell.
struct GatedParts {
    kx_groups: Vec<&'static dyn SupportedKxGroup>,
    cipher_suites: Vec<SupportedCipherSuite>,
}

impl GatedParts {
    /// [`KX_GROUPS`] and the `aws-lc-rs` cipher suites, each gated by `cell`.
    ///
    /// Each gate lives for the whole process. The process builds one set,
    /// and each test builds one.
    fn new(cell: &'static PolicyCell) -> Self {
        let kx_groups = KX_GROUPS
            .iter()
            .map(|&inner| -> &'static dyn SupportedKxGroup {
                Box::leak(Box::new(Gated { inner, cell }))
            })
            .collect();
        let cipher_suites = aws_lc_rs::default_provider()
            .cipher_suites
            .into_iter()
            .map(|suite| match suite {
                SupportedCipherSuite::Tls12(inner) => {
                    let aead_alg = Box::leak(Box::new(GatedTls12Aead {
                        inner: inner.aead_alg,
                        cell,
                    }));
                    let gated: &'static Tls12CipherSuite = Box::leak(Box::new(Tls12CipherSuite {
                        common: CipherSuiteCommon {
                            suite: inner.common.suite,
                            hash_provider: inner.common.hash_provider,
                            confidentiality_limit: inner.common.confidentiality_limit,
                        },
                        aead_alg,
                        ..*inner
                    }));
                    SupportedCipherSuite::Tls12(gated)
                }
                tls13 @ SupportedCipherSuite::Tls13(_) => tls13,
            })
            .collect();
        Self {
            kx_groups,
            cipher_suites,
        }
    }

    fn provider(&self) -> CryptoProvider {
        CryptoProvider {
            kx_groups: self.kx_groups.clone(),
            cipher_suites: self.cipher_suites.clone(),
            ..aws_lc_rs::default_provider()
        }
    }
}

/// The Harvest provider behind the gates of `cell`.
#[cfg(test)]
fn gated_provider(cell: &'static PolicyCell) -> CryptoProvider {
    GatedParts::new(cell).provider()
}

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
/// exchange groups. Each group reads the process policy of [`set_policy`].
#[must_use]
pub fn crypto_provider() -> CryptoProvider {
    PROCESS_PARTS.provider()
}

/// [`crypto_provider`] in an `Arc`, for `ClientConfig::builder_with_provider`.
#[must_use]
pub fn shared_crypto_provider() -> Arc<CryptoProvider> {
    Arc::new(crypto_provider())
}

/// The key-share selector for clients that use [`shared_crypto_provider`].
#[must_use]
pub fn kx_selector() -> &'static dyn KeyShareSelector {
    &PROCESS_SELECTOR
}

/// Apply the process key-share selector to a rustls client config.
///
/// The selector keeps `require-pq` from offering a classical key share,
/// including when rustls has a cached classical hint.
pub fn configure_client_config(config: &mut rustls::ClientConfig) {
    config.kx_selector = kx_selector();
}

/// A key-share selector that applies one [`PolicyCell`] to rustls selection.
#[derive(Debug)]
struct PolicyAwareSelector {
    cell: &'static PolicyCell,
}

impl KeyShareSelector for PolicyAwareSelector {
    fn select_key_shares(
        &self,
        hint: Option<usize>,
        supported: &[&'static dyn SupportedKxGroup],
    ) -> KeyShareSelection {
        if self.cell.policy() != KxPolicy::RequirePq {
            return PostQuantumAndClassical.select_key_shares(hint, supported);
        }
        // Under `require-pq`, ignore a classical cache hint and never add a
        // classical share.
        if let Some(index) = hint.filter(|&index| {
            supported
                .get(index)
                .is_some_and(|group| group.name().post_quantum_secure())
        }) {
            return KeyShareSelection::new().with(index);
        }
        if let Some(index) = supported
            .iter()
            .position(|group| group.name().post_quantum_secure())
        {
            return KeyShareSelection::new().with(index);
        }
        KeyShareSelection::new()
    }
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

/// Whether `provider` holds the gated groups of the process policy.
///
/// Each gate is a leaked object of this process, so a pointer compare finds
/// it. A provider with the same group names, such as the one that autumn-web
/// 0.12 installs, does not match. The process policy does not reach it.
#[must_use]
pub fn is_harvest_provider(provider: &CryptoProvider) -> bool {
    let ours = &PROCESS_PARTS.kx_groups;
    provider.kx_groups.len() == ours.len()
        && provider
            .kx_groups
            .iter()
            .zip(ours)
            .all(|(theirs, ours)| std::ptr::addr_eq(*theirs, *ours))
}

/// What [`install_default`] reports about the process default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DefaultVerdict {
    /// The default prefers a post-quantum group, and the policy reaches it.
    Covered,
    /// The policy is `require-pq`, and the default is not the Harvest
    /// provider. A provider that prefers a post-quantum group still accepts a
    /// classical one, so the policy does not hold there.
    PolicyNotReached,
    /// The default does not prefer a post-quantum group.
    Classical,
}

/// Judge the process default from its two properties and the policy.
fn judge_default(prefers: bool, is_harvest: bool, policy: KxPolicy) -> DefaultVerdict {
    if policy == KxPolicy::RequirePq && !is_harvest {
        DefaultVerdict::PolicyNotReached
    } else if prefers {
        DefaultVerdict::Covered
    } else {
        DefaultVerdict::Classical
    }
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
    let installed = CryptoProvider::get_default();
    let prefers = installed.is_some_and(|p| prefers_post_quantum(p));
    let is_harvest = installed.is_some_and(|p| is_harvest_provider(p));
    match judge_default(prefers, is_harvest, policy()) {
        DefaultVerdict::Covered => {}
        DefaultVerdict::PolicyNotReached => tracing::error!(
            "the TLS key exchange policy is require-pq, but the process TLS crypto \
             provider is not the Harvest one, so the policy does not reach it (issue #2866)"
        ),
        DefaultVerdict::Classical => tracing::warn!(
            "the process TLS crypto provider does not prefer a post-quantum key \
             exchange group, so recorded TLS traffic is open to later decryption \
             (issue #2865)"
        ),
    }
    prefers
}

/// A policy apart from the process, as a second process would hold it.
///
/// A test runs two processes in one: the admin API writes the stored row,
/// and an [`IsolatedPolicy`] refreshes from it as a peer would. Its handshakes
/// leave the policy of the process alone.
#[cfg(all(feature = "testing", feature = "db"))]
pub mod testing {
    use std::sync::Arc;

    use diesel_async::AsyncPgConnection;
    use rustls::client::KeyShareSelector;
    use rustls::crypto::CryptoProvider;

    use super::policy::PolicyCell;
    use super::{GatedParts, KxPolicy, KxStats, PolicyAwareSelector};
    use crate::error::HarvestResult;

    /// The policy, the counters and the provider of one simulated process.
    pub struct IsolatedPolicy {
        cell: &'static PolicyCell,
        parts: GatedParts,
        selector: &'static dyn KeyShareSelector,
        config: KxPolicy,
    }

    impl IsolatedPolicy {
        /// A process whose config names `config`.
        ///
        /// Each one leaks a few small allocations, as the process does once.
        #[must_use]
        pub fn new(config: KxPolicy) -> Self {
            let cell: &'static PolicyCell = Box::leak(Box::new(PolicyCell::new()));
            cell.set_policy(config);
            let selector: &'static dyn KeyShareSelector =
                Box::leak(Box::new(PolicyAwareSelector { cell }));
            Self {
                cell,
                parts: GatedParts::new(cell),
                selector,
                config,
            }
        }

        /// Read the stored row and apply it, as the refresh loop does.
        ///
        /// # Errors
        ///
        /// As [`super::store::read`]. The policy then stays as it was.
        pub async fn refresh(&self, conn: &mut AsyncPgConnection) -> HarvestResult<KxPolicy> {
            super::store::refresh_cell(conn, self.cell, self.config).await
        }

        /// The policy that this process applies now.
        #[must_use]
        pub fn policy(&self) -> KxPolicy {
            self.cell.policy()
        }

        /// The counters of this process.
        #[must_use]
        pub fn stats(&self) -> KxStats {
            self.cell.stats()
        }

        /// The provider of this process, behind its own gate.
        #[must_use]
        pub fn provider(&self) -> Arc<CryptoProvider> {
            Arc::new(self.parts.provider())
        }

        /// Apply this process policy to a rustls client config.
        pub fn configure_client_config(&self, config: &mut rustls::ClientConfig) {
            config.kx_selector = self.selector;
        }

        /// The key-share selector of this simulated process.
        #[must_use]
        pub fn kx_selector(&self) -> &'static dyn KeyShareSelector {
            self.selector
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustls::client::KeyShareSelector;
    use rustls::crypto::cipher::{AeadKey, InboundOpaqueMessage};
    use rustls::crypto::{CryptoProvider, SupportedKxGroup, aws_lc_rs};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
    use rustls::{
        ClientConnection, ContentType, NamedGroup, ProtocolVersion, RootCertStore,
        ServerConnection, SupportedCipherSuite,
    };

    use super::policy::PolicyCell;
    use super::{
        GatedParts, KX_GROUPS, KxPolicy, KxStats, crypto_provider, gated_provider,
        is_harvest_provider, parse_policy_env, prefers_post_quantum,
    };

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    type Fallible<T> = Result<T, Box<dyn std::error::Error>>;

    /// A server config that offers only `groups` and `versions`, and a client
    /// config on `client_provider` that trusts it.
    struct Pair {
        server: Arc<rustls::ServerConfig>,
        client: Arc<rustls::ClientConfig>,
        cert: CertificateDer<'static>,
        key: Vec<u8>,
    }

    /// A server config on `cert` and `key` that offers only `groups` and
    /// `versions`.
    fn server_config(
        cert: &CertificateDer<'static>,
        key: &[u8],
        groups: &[&'static dyn SupportedKxGroup],
        versions: &[&'static rustls::SupportedProtocolVersion],
    ) -> Fallible<Arc<rustls::ServerConfig>> {
        let provider = CryptoProvider {
            kx_groups: groups.to_vec(),
            ..aws_lc_rs::default_provider()
        };
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.to_vec()));
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(versions)?
            .with_no_client_auth()
            .with_single_cert(vec![cert.clone()], key)?;
        Ok(Arc::new(config))
    }

    impl Pair {
        fn new(
            client_provider: Arc<CryptoProvider>,
            selector: &'static dyn KeyShareSelector,
            groups: &[&'static dyn SupportedKxGroup],
            versions: &[&'static rustls::SupportedProtocolVersion],
        ) -> Fallible<Self> {
            let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])?;
            let der = cert.cert.der().clone();
            let key = cert.signing_key.serialize_der();
            let server = server_config(&der, &key, groups, versions)?;
            let mut roots = RootCertStore::empty();
            roots.add(der.clone())?;
            let mut client = rustls::ClientConfig::builder_with_provider(client_provider)
                .with_safe_default_protocol_versions()?
                .with_root_certificates(roots)
                .with_no_client_auth();
            client.kx_selector = selector;
            Ok(Self {
                server,
                client: Arc::new(client),
                cert: der,
                key,
            })
        }

        /// The same client config and certificate against a server that
        /// offers only `groups` and `versions`.
        fn with_server(
            &self,
            groups: &[&'static dyn SupportedKxGroup],
            versions: &[&'static rustls::SupportedProtocolVersion],
        ) -> Fallible<Self> {
            Ok(Self {
                server: server_config(&self.cert, &self.key, groups, versions)?,
                client: Arc::clone(&self.client),
                cert: self.cert.clone(),
                key: self.key.clone(),
            })
        }

        /// Run one handshake in memory and return the negotiated group.
        ///
        /// A resumed TLS 1.2 session negotiates no group, so it gives `None`.
        fn handshake(&self) -> Fallible<Option<NamedGroup>> {
            let mut server = ServerConnection::new(Arc::clone(&self.server))?;
            let mut client = ClientConnection::new(
                Arc::clone(&self.client),
                ServerName::try_from("localhost")?,
            )?;
            let mut buf = Vec::new();
            for _ in 0..16 {
                if !client.is_handshaking() && !server.is_handshaking() && !client.wants_write() {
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
            Ok(client
                .negotiated_key_exchange_group()
                .map(rustls::crypto::SupportedKxGroup::name))
        }
    }

    /// Run a handshake with the process provider.
    fn negotiate(groups: &[&'static dyn SupportedKxGroup]) -> Fallible<NamedGroup> {
        negotiate_with(
            super::shared_crypto_provider(),
            super::kx_selector(),
            groups,
            rustls::ALL_VERSIONS,
        )
    }

    /// Run a fresh handshake and return the group the client negotiated.
    fn negotiate_with(
        client_provider: Arc<CryptoProvider>,
        selector: &'static dyn KeyShareSelector,
        groups: &[&'static dyn SupportedKxGroup],
        versions: &[&'static rustls::SupportedProtocolVersion],
    ) -> Fallible<NamedGroup> {
        Pair::new(client_provider, selector, groups, versions)?
            .handshake()?
            .ok_or_else(|| "the handshake negotiated no group".into())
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

    #[test]
    fn only_the_process_provider_is_the_harvest_provider() {
        assert!(is_harvest_provider(&crypto_provider()));
        // The same group names without the gates, as autumn-web 0.12 builds
        // its own provider.
        let look_alike = CryptoProvider {
            kx_groups: KX_GROUPS.to_vec(),
            ..aws_lc_rs::default_provider()
        };
        assert!(prefers_post_quantum(&look_alike));
        assert!(!is_harvest_provider(&look_alike));
        // The gates of another cell are not the gates of the process.
        assert!(!is_harvest_provider(&gated_provider(cell(
            KxPolicy::PreferHybrid
        ))));
        assert!(!is_harvest_provider(&aws_lc_rs::default_provider()));
    }

    #[test]
    fn require_pq_reports_a_post_quantum_default_that_is_not_ours() {
        use super::{DefaultVerdict, judge_default};
        // Before issue #2868, a default that prefers ML-KEM passed this check.
        assert_eq!(
            judge_default(true, false, KxPolicy::RequirePq),
            DefaultVerdict::PolicyNotReached
        );
        assert_eq!(
            judge_default(false, false, KxPolicy::RequirePq),
            DefaultVerdict::PolicyNotReached
        );
        assert_eq!(
            judge_default(true, true, KxPolicy::RequirePq),
            DefaultVerdict::Covered
        );
        assert_eq!(
            judge_default(true, false, KxPolicy::PreferHybrid),
            DefaultVerdict::Covered
        );
        assert_eq!(
            judge_default(false, false, KxPolicy::PreferHybrid),
            DefaultVerdict::Classical
        );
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
                    && !path.ends_with("src/pq_tls/mod.rs")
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

    /// A cell of its own, so tests do not share the process policy.
    fn cell(policy: KxPolicy) -> &'static PolicyCell {
        let cell: &'static PolicyCell = Box::leak(Box::new(PolicyCell::new()));
        cell.set_policy(policy);
        cell
    }

    /// The Harvest client provider behind the gate of `cell`.
    fn provider_for(cell: &'static PolicyCell) -> Arc<CryptoProvider> {
        Arc::new(super::gated_provider(cell))
    }

    fn selector_for(cell: &'static PolicyCell) -> &'static dyn KeyShareSelector {
        Box::leak(Box::new(super::PolicyAwareSelector { cell }))
    }

    /// Assert that `result` is a failed handshake.
    ///
    /// Under `RequirePq` the client offers no classical group. So a
    /// classical-only server ends the handshake itself, and the error text
    /// comes from that server.
    fn assert_refused<T: std::fmt::Debug>(result: &Fallible<T>) {
        assert!(result.is_err(), "the handshake must fail, got {result:?}");
    }

    #[test]
    fn require_pq_refuses_a_classical_only_server() {
        let cell = cell(KxPolicy::RequirePq);
        assert_refused(&negotiate_with(
            provider_for(cell),
            selector_for(cell),
            &[aws_lc_rs::kx_group::SECP384R1],
            rustls::ALL_VERSIONS,
        ));
        assert_eq!(cell.stats().classical, 0);
    }

    /// An X25519-only server accepts the X25519 part of the hybrid share
    /// with no retry. The policy must refuse that path too.
    #[test]
    fn require_pq_refuses_an_x25519_only_server() {
        let cell = cell(KxPolicy::RequirePq);
        assert_refused(&negotiate_with(
            provider_for(cell),
            selector_for(cell),
            &[aws_lc_rs::kx_group::X25519],
            rustls::ALL_VERSIONS,
        ));
        assert_eq!(cell.stats().classical, 0);
    }

    #[test]
    fn require_pq_refuses_a_tls12_only_server() {
        let cell = cell(KxPolicy::RequirePq);
        assert_refused(&negotiate_with(
            provider_for(cell),
            selector_for(cell),
            KX_GROUPS,
            &[&rustls::version::TLS12],
        ));
        assert_eq!(cell.stats().classical, 0);
    }

    /// A rustls client starts with the group of its last handshake to a
    /// server. After a move to `RequirePq`, a cached classical group must not
    /// fail the handshake with a server that now offers the hybrid group.
    #[test]
    fn a_cached_classical_group_does_not_block_the_hybrid_group() -> TestResult {
        let cell = cell(KxPolicy::PreferHybrid);
        let classical = Pair::new(
            provider_for(cell),
            selector_for(cell),
            &[aws_lc_rs::kx_group::SECP256R1],
            rustls::ALL_VERSIONS,
        )?;
        assert_eq!(classical.handshake()?, Some(NamedGroup::secp256r1));
        cell.set_policy(KxPolicy::RequirePq);
        let hybrid = classical.with_server(KX_GROUPS, rustls::ALL_VERSIONS)?;
        let group = hybrid.handshake()?;
        assert_eq!(group, Some(NamedGroup::X25519MLKEM768));
        Ok(())
    }

    /// A TLS 1.2 session resumes from its cached master secret, which came
    /// from a classical exchange. `RequirePq` must refuse that resumption.
    ///
    /// The client offers no TLS 1.2 group under `RequirePq`. So a rustls
    /// server ends the handshake before it resumes. The record gate below
    /// covers a server that resumes all the same.
    #[test]
    fn require_pq_refuses_a_resumed_tls12_session() -> TestResult {
        let cell = cell(KxPolicy::PreferHybrid);
        let pair = Pair::new(
            provider_for(cell),
            selector_for(cell),
            KX_GROUPS,
            &[&rustls::version::TLS12],
        )?;
        assert!(
            pair.handshake()?
                .is_some_and(|group| !group.post_quantum_secure()),
            "the first TLS 1.2 handshake must be classical"
        );
        // The second handshake resumes, so it negotiates no new group.
        assert_eq!(pair.handshake()?, None);
        cell.set_policy(KxPolicy::RequirePq);
        assert!(
            pair.handshake().is_err(),
            "a resumed TLS 1.2 session must fail"
        );
        assert_eq!(cell.stats().classical, 1);
        Ok(())
    }

    /// A TLS 1.2 record layer refuses each record under `RequirePq`.
    ///
    /// A resumed TLS 1.2 session runs no key exchange. This gate is the
    /// last one that sees it.
    #[test]
    fn require_pq_refuses_tls12_records() -> TestResult {
        let cell = cell(KxPolicy::RequirePq);
        let parts = GatedParts::new(cell);
        let suite = parts
            .cipher_suites
            .iter()
            .find_map(|suite| match suite {
                SupportedCipherSuite::Tls12(suite) => Some(*suite),
                SupportedCipherSuite::Tls13(_) => None,
            })
            .ok_or("the provider has no TLS 1.2 suite")?;
        let mut decrypter = suite.aead_alg.decrypter(AeadKey::from([0; 32]), &[0; 4]);
        let mut payload = vec![0; 64];
        let record = InboundOpaqueMessage::new(
            ContentType::ApplicationData,
            ProtocolVersion::TLSv1_2,
            &mut payload,
        );
        let Err(error) = decrypter.decrypt(record, 0) else {
            return Err("a TLS 1.2 record must fail under require-pq".into());
        };
        assert!(error.to_string().contains("require-pq"), "{error}");
        let keys = suite
            .aead_alg
            .extract_keys(AeadKey::from([0; 32]), &[0; 4], &[0; 8]);
        assert!(keys.is_err());
        assert_eq!(cell.stats().refused, 1);
        Ok(())
    }

    #[test]
    fn require_pq_connects_to_a_hybrid_server() -> TestResult {
        let cell = cell(KxPolicy::RequirePq);
        let group = negotiate_with(
            provider_for(cell),
            selector_for(cell),
            KX_GROUPS,
            rustls::ALL_VERSIONS,
        )?;
        assert_eq!(group, NamedGroup::X25519MLKEM768);
        assert_eq!(
            cell.stats(),
            KxStats {
                post_quantum: 1,
                classical: 0,
                refused: 0
            }
        );
        Ok(())
    }

    #[test]
    fn prefer_hybrid_connects_to_a_classical_server_and_counts_it() -> TestResult {
        let cell = cell(KxPolicy::PreferHybrid);
        let provider = provider_for(cell);
        let group = negotiate_with(
            Arc::clone(&provider),
            selector_for(cell),
            &[aws_lc_rs::kx_group::X25519],
            rustls::ALL_VERSIONS,
        )?;
        assert_eq!(group, NamedGroup::X25519);
        let group = negotiate_with(
            provider,
            selector_for(cell),
            &[aws_lc_rs::kx_group::SECP384R1],
            rustls::ALL_VERSIONS,
        )?;
        assert_eq!(group, NamedGroup::secp384r1);
        assert_eq!(cell.stats().classical, 2);
        assert_eq!(cell.stats().refused, 0);
        Ok(())
    }

    /// A policy change reaches the next handshake of a provider that exists.
    #[test]
    fn a_policy_change_needs_no_new_provider() -> TestResult {
        let cell = cell(KxPolicy::PreferHybrid);
        let provider = provider_for(cell);
        let classical = [aws_lc_rs::kx_group::SECP256R1];
        negotiate_with(
            Arc::clone(&provider),
            selector_for(cell),
            &classical,
            rustls::ALL_VERSIONS,
        )?;
        cell.set_policy(KxPolicy::RequirePq);
        assert_refused(&negotiate_with(
            Arc::clone(&provider),
            selector_for(cell),
            &classical,
            rustls::ALL_VERSIONS,
        ));
        cell.set_policy(KxPolicy::PreferHybrid);
        negotiate_with(
            provider,
            selector_for(cell),
            &classical,
            rustls::ALL_VERSIONS,
        )?;
        Ok(())
    }

    #[test]
    fn the_policy_parses_its_config_values() {
        for policy in [KxPolicy::PreferHybrid, KxPolicy::RequirePq] {
            assert_eq!(policy.as_str().parse::<KxPolicy>(), Ok(policy));
        }
        assert_eq!("Require-PQ".parse::<KxPolicy>(), Ok(KxPolicy::RequirePq));
        assert!("require_pq".parse::<KxPolicy>().is_err());
        assert_eq!(KxPolicy::default(), KxPolicy::PreferHybrid);
    }

    #[test]
    fn the_policy_serializes_as_its_config_value() -> TestResult {
        for policy in [KxPolicy::PreferHybrid, KxPolicy::RequirePq] {
            let json = serde_json::to_string(&policy)?;
            assert_eq!(json, format!("\"{}\"", policy.as_str()));
            assert_eq!(serde_json::from_str::<KxPolicy>(&json)?, policy);
        }
        assert!(serde_json::from_str::<KxPolicy>("\"required\"").is_err());
        Ok(())
    }

    #[test]
    fn the_policy_env_value_is_optional_but_never_ignored() {
        assert_eq!(parse_policy_env(None), Ok(None));
        assert_eq!(
            parse_policy_env(Some("require-pq")),
            Ok(Some(KxPolicy::RequirePq))
        );
        assert!(parse_policy_env(Some("required")).is_err());
    }
}
