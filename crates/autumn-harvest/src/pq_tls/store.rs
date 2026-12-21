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

use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

use super::KxPolicy;
#[cfg(feature = "testing")]
use super::policy::PolicyCell;
pub use super::stored::{KxPolicyChange, REFRESH_TTL, RevisionFence, StoredKxPolicy, effective};
use crate::error::{HarvestResult, database_error};
use crate::schema::harvest_tls_policy::dsl;
use crate::tls_policy_rules::{check_actor, decode_revision, next_revision, revision_column};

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
        StoredKxPolicy::decode(
            self.key_exchange.as_deref(),
            decode_revision(self.revision)?,
            self.updated_by,
            self.updated_at,
        )
    }
}

/// Read the stored row. `None` when no operator ever set a policy.
///
/// # Errors
///
/// [`HarvestError::Database`] when the read fails, and
/// [`HarvestError::Config`] for a row that does not decode.
///
/// [`HarvestError::Database`]: crate::error::HarvestError::Database
/// [`HarvestError::Config`]: crate::error::HarvestError::Config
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
///
/// [`HarvestError::Database`]: crate::error::HarvestError::Database
/// [`HarvestError::Config`]: crate::error::HarvestError::Config
pub async fn store(
    conn: &mut AsyncPgConnection,
    policy: Option<KxPolicy>,
    actor: &str,
) -> HarvestResult<KxPolicyChange> {
    check_actor(actor)?;
    Box::pin(conn.transaction(async |conn| {
        // A first change has no row for FOR UPDATE to lock. The advisory
        // lock serializes two first changes, so each one reads the other.
        diesel::sql_query("SELECT pg_advisory_xact_lock(hashtext('harvest:tls_policy')::int8)")
            .execute(conn)
            .await
            .map_err(database_error)?;
        let stored = select_row(conn, true).await?;
        let old = stored.as_ref().and_then(|row| row.policy);
        let revision = next_revision(stored.map(|row| row.revision))?;
        let revision_sql = revision_column(revision)?;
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

/// Read the stored row and apply it to the process through `fence`.
///
/// A process that also serves the admin routes applies each change through
/// the same fence. So a refresh never undoes a newer change, and a late
/// change never undoes a newer refresh.
///
/// Returns the policy that the process applies now.
///
/// # Errors
///
/// As [`read`]. The process then keeps the policy that it has.
pub async fn refresh_fenced(
    conn: &mut AsyncPgConnection,
    fence: &RevisionFence,
) -> HarvestResult<KxPolicy> {
    let stored = read(conn).await?;
    fence.apply_stored(stored.as_ref(), super::config_policy(), super::set_policy);
    Ok(super::policy())
}

/// Read the stored row and apply it to `cell` through `fence`.
#[cfg(feature = "testing")]
pub(crate) async fn refresh_cell_fenced(
    conn: &mut AsyncPgConnection,
    cell: &PolicyCell,
    config: KxPolicy,
    fence: &RevisionFence,
) -> HarvestResult<KxPolicy> {
    let stored = read(conn).await?;
    fence.apply_stored(stored.as_ref(), config, |policy| cell.set_policy(policy));
    Ok(cell.policy())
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
