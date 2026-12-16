//! The stored key exchange policy, apart from its backend.
//!
//! Postgres reads the row in [`super::store`]. SQLite reads it in its own
//! crate, which has no TLS provider, and returns the raw columns. The
//! plugin decodes those columns with [`StoredKxPolicy::decode`]. So the two
//! backends decode a row, and choose the policy of a process, with one rule.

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

#[cfg(test)]
mod tests {
    use super::{KxPolicy, KxPolicyChange, StoredKxPolicy, effective};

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
}
