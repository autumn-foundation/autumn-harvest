//! The key exchange policy that an operator stored (issue #2920).
//!
//! `[harvest.tls] key_exchange` sets the policy of a process at boot (issue
//! #2866). An operator can store a policy in `harvest_tls_policy` on the
//! default shard. A stored policy beats the config. Each process reads the
//! row every [`REFRESH_TTL`] and applies it with no restart.
//!
//! A reset stores no policy, so the config decides again. Every set and
//! reset adds one to the revision, so a revision never goes back.
//!
//! A refresh that cannot read the row keeps the policy that the process has.
//! A database outage then never turns `require-pq` off.

use std::time::Duration;

use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use serde::Serialize;

use super::KxPolicy;
#[cfg(feature = "testing")]
use super::policy::PolicyCell;
use crate::error::{HarvestError, HarvestResult, database_error};
use crate::schema::harvest_tls_policy::dsl;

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

#[derive(Debug, Queryable, Selectable)]
#[diesel(table_name = crate::schema::harvest_tls_policy)]
#[diesel(check_for_backend(diesel::pg::Pg))]
struct Row {
    key_exchange: Option<String>,
    revision: i64,
    updated_by: String,
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    updated_at: Timestamp,
}

impl Row {
    /// Decode a stored row. An unknown value is an error, never a default.
    fn decode(self) -> HarvestResult<StoredKxPolicy> {
        let policy = self
            .key_exchange
            .map(|value| value.parse::<KxPolicy>())
            .transpose()
            .map_err(|error| HarvestError::Config(format!("harvest_tls_policy: {error}")))?;
        let revision = u64::try_from(self.revision).map_err(|_| {
            HarvestError::Config(format!(
                "harvest_tls_policy holds an unreadable revision ({})",
                self.revision
            ))
        })?;
        Ok(StoredKxPolicy {
            policy,
            revision,
            updated_by: self.updated_by,
            updated_at: self.updated_at,
        })
    }
}

/// Read the stored row. `None` when no operator ever set a policy.
///
/// # Errors
///
/// [`HarvestError::Database`] when the read fails, and
/// [`HarvestError::Config`] for a row that does not decode.
pub async fn read(conn: &mut AsyncPgConnection) -> HarvestResult<Option<StoredKxPolicy>> {
    select_row(conn, false).await
}

async fn select_row(
    conn: &mut AsyncPgConnection,
    for_update: bool,
) -> HarvestResult<Option<StoredKxPolicy>> {
    let query = dsl::harvest_tls_policy.select(Row::as_select());
    let row = if for_update {
        query.for_update().first::<Row>(conn).await
    } else {
        query.first::<Row>(conn).await
    }
    .optional()
    .map_err(database_error)?;
    row.map(Row::decode).transpose()
}

/// Store `policy`, or reset with `None`, as `actor`.
///
/// # Errors
///
/// [`HarvestError::Config`] for an empty actor or a corrupt row, and
/// [`HarvestError::Database`] when a read or write fails.
pub async fn store(
    conn: &mut AsyncPgConnection,
    policy: Option<KxPolicy>,
    actor: &str,
) -> HarvestResult<KxPolicyChange> {
    if actor.trim().is_empty() {
        return Err(HarvestError::Config(
            "a TLS key exchange policy change needs an actor".to_owned(),
        ));
    }
    Box::pin(conn.transaction(async |conn| {
        // A first change has no row for FOR UPDATE to lock. The advisory
        // lock serializes two first changes, so each one reads the other.
        diesel::sql_query("SELECT pg_advisory_xact_lock(hashtext('harvest:tls_policy')::int8)")
            .execute(conn)
            .await
            .map_err(database_error)?;
        let stored = select_row(conn, true).await?;
        let old = stored.as_ref().and_then(|row| row.policy);
        let revision = stored.map_or(0, |row| row.revision) + 1;
        let revision_sql = i64::try_from(revision).map_err(|_| {
            HarvestError::Config("the TLS key exchange policy revision is full".to_owned())
        })?;
        let values = (
            dsl::singleton.eq(true),
            dsl::key_exchange.eq(policy.map(KxPolicy::as_str)),
            dsl::revision.eq(revision_sql),
            dsl::updated_by.eq(actor),
            dsl::updated_at.eq(Timestamp::now().to_diesel()),
        );
        diesel::insert_into(dsl::harvest_tls_policy)
            .values(values)
            .on_conflict(dsl::singleton)
            .do_update()
            .set(values)
            .execute(conn)
            .await
            .map_err(database_error)?;
        Ok(KxPolicyChange {
            old,
            new: policy,
            revision,
        })
    }))
    .await
}

/// The policy that a process applies: the stored one, else `config`.
#[must_use]
pub fn effective(config: KxPolicy, stored: Option<&StoredKxPolicy>) -> KxPolicy {
    stored.and_then(|row| row.policy).unwrap_or(config)
}

/// Read the stored row and apply it to the process.
///
/// Returns the policy that the process applies now.
///
/// # Errors
///
/// As [`read`]. The process then keeps the policy that it has.
pub async fn refresh(conn: &mut AsyncPgConnection) -> HarvestResult<KxPolicy> {
    let stored = read(conn).await?;
    let policy = effective(super::config_policy(), stored.as_ref());
    super::set_policy(policy);
    Ok(policy)
}

/// Read the stored row and apply it to `cell`, over the config `config`.
#[cfg(feature = "testing")]
pub(crate) async fn refresh_cell(
    conn: &mut AsyncPgConnection,
    cell: &PolicyCell,
    config: KxPolicy,
) -> HarvestResult<KxPolicy> {
    let stored = read(conn).await?;
    let policy = effective(config, stored.as_ref());
    cell.set_policy(policy);
    Ok(policy)
}

#[cfg(test)]
mod tests {
    use super::{KxPolicy, StoredKxPolicy, effective};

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
}
