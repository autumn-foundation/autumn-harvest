//! The stored key exchange policy, apart from its backend.
//!
//! Postgres reads the row in [`super::store`]. SQLite reads it in its own
//! crate, which has no TLS provider, and returns the raw columns. The
//! plugin decodes those columns with [`StoredKxPolicy::decode`]. So the two
//! backends decode a row, and choose the policy of a process, with one rule.

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use jiff::Timestamp;
use serde::Serialize;

use super::KxPolicy;
use crate::error::{HarvestError, HarvestResult};

/// How often each process reads the stored policy.
pub const REFRESH_TTL: Duration = Duration::from_secs(5);

/// The stored row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StoredKxPolicy {
    /// The stored policy. `None` after a reset: the config decides.
    pub policy: Option<KxPolicy>,
    /// The number of sets and resets so far.
    pub revision: u64,
    /// The actor of the last change.
    pub updated_by: String,
    /// The time of the last change.
    pub updated_at: Timestamp,
}

impl StoredKxPolicy {
    /// Decode the columns of a stored row. An unknown value is an error,
    /// never a default.
    ///
    /// # Errors
    ///
    /// [`HarvestError::Config`] for a value that names no policy.
    pub fn decode(
        key_exchange: Option<&str>,
        revision: u64,
        updated_by: String,
        updated_at: Timestamp,
    ) -> HarvestResult<Self> {
        Ok(Self {
            policy: decode_policy(key_exchange)?,
            revision,
            updated_by,
            updated_at,
        })
    }
}

/// One set or reset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct KxPolicyChange {
    /// The stored policy before the change.
    pub old: Option<KxPolicy>,
    /// The stored policy after the change. `None` after a reset.
    pub new: Option<KxPolicy>,
    /// The revision after the change.
    pub revision: u64,
}

impl KxPolicyChange {
    /// Decode the stored values of one change.
    ///
    /// # Errors
    ///
    /// [`HarvestError::Config`] for a value that names no policy.
    pub fn decode(old: Option<&str>, new: Option<&str>, revision: u64) -> HarvestResult<Self> {
        Ok(Self {
            old: decode_policy(old)?,
            new: decode_policy(new)?,
            revision,
        })
    }

    /// The `error_summary` of the audit row of a change that succeeded.
    #[must_use]
    pub fn audit_summary(&self) -> String {
        format!(
            "from {} to {}, revision {}",
            stored_name(self.old),
            stored_name(self.new),
            self.revision
        )
    }
}

/// The name of a stored policy in an audit summary.
fn stored_name(policy: Option<KxPolicy>) -> &'static str {
    policy.map_or("config", KxPolicy::as_str)
}

/// Decode one stored policy value.
fn decode_policy(value: Option<&str>) -> HarvestResult<Option<KxPolicy>> {
    value
        .map(str::parse::<KxPolicy>)
        .transpose()
        .map_err(|error| HarvestError::Config(format!("harvest_tls_policy: {error}")))
}

/// The policy that a process applies: the stored one, else `config`.
#[must_use]
pub fn effective(config: KxPolicy, stored: Option<&StoredKxPolicy>) -> KxPolicy {
    stored.and_then(|row| row.policy).unwrap_or(config)
}

/// The newest revision of one store that the process applied.
///
/// A handler applies its change after the commit, and a refresh applies
/// the row after the read. Two of them can apply out of commit order. So
/// each one applies through the fence of its store. The fence refuses a
/// revision older than the newest one that it applied. A stale apply then
/// can never undo a newer stored policy.
///
/// The revisions count per store. So each store has its own fence, and an
/// app that installs a new store also makes a new fence. Many apps can
/// share one process. The fence of one app never blocks another app.
#[derive(Debug, Default)]
pub struct RevisionFence {
    /// The newest revision that the fence applied. A missing row is `0`.
    newest: Mutex<u64>,
}

impl RevisionFence {
    /// Run `apply` with `policy`, unless the fence applied a newer
    /// revision. Returns `true` when `apply` ran.
    ///
    /// The same revision applies again, so a refresh can repeat a change
    /// that its handler applied. `apply` runs under the lock of the fence.
    /// So two applies always run in revision order.
    pub fn apply(&self, revision: u64, policy: KxPolicy, apply: impl FnOnce(KxPolicy)) -> bool {
        let mut newest = self.newest.lock().unwrap_or_else(PoisonError::into_inner);
        if revision < *newest {
            return false;
        }
        *newest = revision;
        apply(policy);
        // The guard drops only after `apply`. An earlier drop lets an
        // older revision apply last.
        drop(newest);
        true
    }

    /// Apply a committed change, as the handler that served it does.
    pub fn apply_change(
        &self,
        change: &KxPolicyChange,
        config: KxPolicy,
        apply: impl FnOnce(KxPolicy),
    ) -> bool {
        self.apply(change.revision, change.new.unwrap_or(config), apply)
    }

    /// Apply a row that a refresh read. A missing row is revision `0`.
    pub fn apply_stored(
        &self,
        stored: Option<&StoredKxPolicy>,
        config: KxPolicy,
        apply: impl FnOnce(KxPolicy),
    ) -> bool {
        let revision = stored.map_or(0, |row| row.revision);
        self.apply(revision, effective(config, stored), apply)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::{KxPolicy, KxPolicyChange, RevisionFence, StoredKxPolicy, effective};

    fn stored(policy: Option<KxPolicy>) -> StoredKxPolicy {
        StoredKxPolicy {
            policy,
            revision: 1,
            updated_by: "ops".to_owned(),
            updated_at: jiff::Timestamp::UNIX_EPOCH,
        }
    }

    #[test]
    fn a_stored_policy_beats_the_config() {
        let row = stored(Some(KxPolicy::RequirePq));
        assert_eq!(
            effective(KxPolicy::PreferHybrid, Some(&row)),
            KxPolicy::RequirePq
        );
        let row = stored(Some(KxPolicy::PreferHybrid));
        assert_eq!(
            effective(KxPolicy::RequirePq, Some(&row)),
            KxPolicy::PreferHybrid
        );
    }

    #[test]
    fn a_reset_or_a_missing_row_leaves_the_config() {
        let row = stored(None);
        assert_eq!(
            effective(KxPolicy::RequirePq, Some(&row)),
            KxPolicy::RequirePq
        );
        assert_eq!(
            effective(KxPolicy::PreferHybrid, None),
            KxPolicy::PreferHybrid
        );
    }

    #[test]
    fn a_row_decodes_its_policy_and_refuses_an_unknown_one() {
        let at = jiff::Timestamp::UNIX_EPOCH;
        let row =
            StoredKxPolicy::decode(Some("require-pq"), 2, "ops".to_owned(), at).expect("decodes");
        assert_eq!(row.policy, Some(KxPolicy::RequirePq));
        let row = StoredKxPolicy::decode(None, 3, "ops".to_owned(), at).expect("a reset");
        assert_eq!(row.policy, None);
        let error = StoredKxPolicy::decode(Some("classical"), 1, "ops".to_owned(), at)
            .expect_err("an unknown policy");
        assert!(error.to_string().contains("harvest_tls_policy"), "{error}");
    }

    #[test]
    fn an_audit_summary_names_a_reset_as_the_config() {
        let change = KxPolicyChange::decode(None, Some("require-pq"), 1).expect("decodes");
        assert_eq!(
            change.audit_summary(),
            "from config to require-pq, revision 1"
        );
        let change = KxPolicyChange::decode(Some("require-pq"), None, 2).expect("decodes");
        assert_eq!(
            change.audit_summary(),
            "from require-pq to config, revision 2"
        );
    }

    /// A handler that applies after a newer refresh changes nothing. The
    /// process keeps the newest stored policy.
    #[test]
    fn a_late_change_never_undoes_a_newer_revision() {
        let fence = RevisionFence::default();
        let process = Cell::new(KxPolicy::PreferHybrid);
        let first = KxPolicyChange::decode(None, Some("prefer-hybrid"), 1).expect("decodes");
        let mut row = stored(Some(KxPolicy::RequirePq));
        row.revision = 2;

        assert!(fence.apply_stored(Some(&row), KxPolicy::PreferHybrid, |p| process.set(p)));
        assert_eq!(process.get(), KxPolicy::RequirePq);
        assert!(!fence.apply_change(&first, KxPolicy::PreferHybrid, |p| process.set(p)));
        assert_eq!(process.get(), KxPolicy::RequirePq);
    }

    /// The same revision applies again. A missing row applies only to a
    /// fence that applied no row.
    #[test]
    fn the_same_revision_applies_again() {
        let fence = RevisionFence::default();
        let process = Cell::new(KxPolicy::PreferHybrid);
        assert!(fence.apply_stored(None, KxPolicy::RequirePq, |p| process.set(p)));
        assert_eq!(process.get(), KxPolicy::RequirePq);

        let change = KxPolicyChange::decode(None, Some("prefer-hybrid"), 1).expect("decodes");
        assert!(fence.apply_change(&change, KxPolicy::RequirePq, |p| process.set(p)));
        let mut row = stored(Some(KxPolicy::PreferHybrid));
        row.revision = 1;
        assert!(fence.apply_stored(Some(&row), KxPolicy::RequirePq, |p| process.set(p)));
        assert!(!fence.apply_stored(None, KxPolicy::RequirePq, |p| process.set(p)));
        assert_eq!(process.get(), KxPolicy::PreferHybrid);
    }
}
