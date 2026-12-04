//! The operator policy for TLS key exchange (issue #2866).
//!
//! [`KxPolicy::PreferHybrid`] is the default. A client offers the hybrid
//! post-quantum group first and accepts a classical group from a server
//! without ML-KEM. [`KxPolicy::RequirePq`] refuses that classical group, so a
//! handshake with a classical-only server fails with an error that names the
//! policy.
//!
//! # Why a gate and not a shorter group list
//!
//! `reqwest` and `redis` read the process default provider, and rustls
//! installs that provider once. A shorter group list would therefore need a
//! restart to change. So each group is wrapped in a gate that reads the
//! policy at the start of each key exchange. [`super::set_policy`] then
//! changes every later handshake of the process, with no restart.
//!
//! The gate also closes a shortcut. A rustls client sends the X25519 part of
//! its hybrid share as a second share. A classical-only server can accept
//! that share with no `HelloRetryRequest`. Under `RequirePq`, the gate
//! withdraws that second share and refuses to complete it.
//!
//! # Counters
//!
//! Each completed exchange adds one to the post-quantum or the classical
//! counter. Each refusal adds one to the refused counter. An operator reads
//! the counters with [`super::kx_stats`] before turning on `RequirePq`.

use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use rustls::crypto::{ActiveKeyExchange, CompletedKeyExchange, SharedSecret, SupportedKxGroup};
use rustls::ffdhe_groups::FfdheGroup;
use rustls::{Error, NamedGroup, ProtocolVersion};

use super::POST_QUANTUM_GROUPS;

/// What a TLS client does when a server offers no post-quantum group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum KxPolicy {
    /// Offer the hybrid group first, and accept a classical group. The
    /// default, because no existing server breaks.
    #[default]
    PreferHybrid,
    /// Refuse each classical group. A classical-only server fails the
    /// handshake.
    RequirePq,
}

impl KxPolicy {
    /// The config value, as an operator writes it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PreferHybrid => "prefer-hybrid",
            Self::RequirePq => "require-pq",
        }
    }

    const fn to_u8(self) -> u8 {
        match self {
            Self::PreferHybrid => 0,
            Self::RequirePq => 1,
        }
    }

    const fn from_u8(value: u8) -> Self {
        if value == 1 {
            Self::RequirePq
        } else {
            Self::PreferHybrid
        }
    }
}

impl fmt::Display for KxPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A value that names no [`KxPolicy`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown TLS key exchange policy {0:?}; expected one of: prefer-hybrid, require-pq")]
pub struct UnknownKxPolicy(pub String);

impl FromStr for KxPolicy {
    type Err = UnknownKxPolicy;

    /// Parse a config value. The match ignores ASCII case.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "prefer-hybrid" => Ok(Self::PreferHybrid),
            "require-pq" => Ok(Self::RequirePq),
            _ => Err(UnknownKxPolicy(value.to_owned())),
        }
    }
}

/// The key exchange counters of a process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct KxStats {
    /// Completed exchanges over a post-quantum or hybrid group.
    pub post_quantum: u64,
    /// Completed exchanges over a classical group.
    pub classical: u64,
    /// Classical exchanges that `RequirePq` refused.
    pub refused: u64,
}

/// The policy and the counters that a set of gates reads.
///
/// The process has one cell. A test makes its own, so tests can run at the
/// same time.
#[derive(Debug, Default)]
pub(crate) struct PolicyCell {
    policy: AtomicU8,
    post_quantum: AtomicU64,
    classical: AtomicU64,
    refused: AtomicU64,
}

impl PolicyCell {
    /// A cell with the default policy and zero counters.
    pub(crate) const fn new() -> Self {
        Self {
            policy: AtomicU8::new(0),
            post_quantum: AtomicU64::new(0),
            classical: AtomicU64::new(0),
            refused: AtomicU64::new(0),
        }
    }

    pub(crate) fn policy(&self) -> KxPolicy {
        KxPolicy::from_u8(self.policy.load(Ordering::Relaxed))
    }

    pub(crate) fn set_policy(&self, policy: KxPolicy) {
        self.policy.store(policy.to_u8(), Ordering::Relaxed);
    }

    pub(crate) fn stats(&self) -> KxStats {
        KxStats {
            post_quantum: self.post_quantum.load(Ordering::Relaxed),
            classical: self.classical.load(Ordering::Relaxed),
            refused: self.refused.load(Ordering::Relaxed),
        }
    }

    fn count(&self, group: NamedGroup) {
        let counter = if is_post_quantum(group) {
            &self.post_quantum
        } else {
            &self.classical
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Refuse a classical `group` under `RequirePq`.
    fn refuse(&self, group: NamedGroup) -> Error {
        self.refused.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            group = ?group,
            "TLS key exchange policy require-pq refused a classical group (issue #2866)"
        );
        Error::General(format!(
            "TLS key exchange policy require-pq refuses the classical group {group:?} (issue #2866)"
        ))
    }
}

fn is_post_quantum(group: NamedGroup) -> bool {
    POST_QUANTUM_GROUPS.contains(&group)
}

/// A key exchange group behind the policy gate.
#[derive(Debug)]
pub(crate) struct Gated {
    pub(crate) inner: &'static dyn SupportedKxGroup,
    pub(crate) cell: &'static PolicyCell,
}

impl SupportedKxGroup for Gated {
    fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
        let name = self.inner.name();
        let policy = self.cell.policy();
        if policy == KxPolicy::RequirePq && !is_post_quantum(name) {
            return Err(self.cell.refuse(name));
        }
        Ok(Box::new(ActiveGated {
            inner: self.inner.start()?,
            cell: self.cell,
            policy,
        }))
    }

    fn start_and_complete(&self, peer_share: &[u8]) -> Result<CompletedKeyExchange, Error> {
        let name = self.inner.name();
        if self.cell.policy() == KxPolicy::RequirePq && !is_post_quantum(name) {
            return Err(self.cell.refuse(name));
        }
        let completed = self.inner.start_and_complete(peer_share)?;
        self.cell.count(name);
        Ok(completed)
    }

    fn ffdhe_group(&self) -> Option<FfdheGroup<'static>> {
        self.inner.ffdhe_group()
    }

    fn name(&self) -> NamedGroup {
        self.inner.name()
    }

    fn fips(&self) -> bool {
        self.inner.fips()
    }

    fn usable_for_version(&self, version: ProtocolVersion) -> bool {
        self.inner.usable_for_version(version)
    }
}

/// A started key exchange behind the policy gate.
///
/// It keeps the policy of its start, so one handshake sees one policy.
struct ActiveGated {
    inner: Box<dyn ActiveKeyExchange>,
    cell: &'static PolicyCell,
    policy: KxPolicy,
}

impl ActiveKeyExchange for ActiveGated {
    fn complete(self: Box<Self>, peer_pub_key: &[u8]) -> Result<SharedSecret, Error> {
        let group = self.inner.group();
        let secret = self.inner.complete(peer_pub_key)?;
        self.cell.count(group);
        Ok(secret)
    }

    fn complete_for_tls_version(
        self: Box<Self>,
        peer_pub_key: &[u8],
        tls_version: &rustls::SupportedProtocolVersion,
    ) -> Result<SharedSecret, Error> {
        let group = self.inner.group();
        let secret = self
            .inner
            .complete_for_tls_version(peer_pub_key, tls_version)?;
        self.cell.count(group);
        Ok(secret)
    }

    fn hybrid_component(&self) -> Option<(NamedGroup, &[u8])> {
        match self.policy {
            KxPolicy::RequirePq => None,
            KxPolicy::PreferHybrid => self.inner.hybrid_component(),
        }
    }

    fn complete_hybrid_component(
        self: Box<Self>,
        peer_pub_key: &[u8],
    ) -> Result<SharedSecret, Error> {
        let Some((group, _)) = self.inner.hybrid_component() else {
            return Err(Error::General(
                "the key exchange has no classical component".to_owned(),
            ));
        };
        if self.policy == KxPolicy::RequirePq {
            return Err(self.cell.refuse(group));
        }
        let secret = self.inner.complete_hybrid_component(peer_pub_key)?;
        self.cell.count(group);
        Ok(secret)
    }

    fn pub_key(&self) -> &[u8] {
        self.inner.pub_key()
    }

    fn ffdhe_group(&self) -> Option<FfdheGroup<'static>> {
        self.inner.ffdhe_group()
    }

    fn group(&self) -> NamedGroup {
        self.inner.group()
    }
}
