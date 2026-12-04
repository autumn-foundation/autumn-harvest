//! The DR marker probe and the admin write check.

use diesel::sql_types::{BigInt, Bool, Integer, Text};
use diesel_async::{AsyncPgConnection, RunQueryDsl};

use crate::error::{HarvestResult, database_error};
use crate::types::ShardId;

use super::super::{DrMarkers, ShardGeneration};
use super::assert_generation;

#[derive(diesel::QueryableByName)]
pub(super) struct TableRow {
    #[diesel(sql_type = Bool)]
    pub(super) present: bool,
}

#[derive(diesel::QueryableByName)]
struct MarkerRow {
    #[diesel(sql_type = diesel::sql_types::Array<Integer>)]
    generation_shards: Vec<i32>,
    #[diesel(sql_type = BigInt)]
    dr_slots: i64,
    #[diesel(sql_type = BigInt)]
    dr_subscriptions: i64,
    #[diesel(sql_type = BigInt)]
    subscriptions: i64,
    #[diesel(sql_type = Bool)]
    in_recovery: bool,
}

/// Probe this database for DR markers (issue #1823).
///
/// The slot test uses the same scope as the RPO metric. A logical slot
/// counts for its own database. A physical slot has no database, so it
/// counts for every database on the cluster. Physical replication copies
/// the whole cluster, so that is the correct answer. The query uses
/// `starts_with`, not `LIKE`, because `_` is a wildcard in `LIKE`.
///
/// Every catalog read here needs no special grant. `pg_subscription`
/// hides only its connection string from ordinary roles.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn probe_dr_markers(
    conn: &mut AsyncPgConnection,
    slot_prefix: &str,
) -> HarvestResult<DrMarkers> {
    // A database without the fence table has no generation row. Before
    // issue #1823 an unfenced process issued no DR query at all, so a
    // missing table must not fail its start now.
    let has_table: TableRow =
        diesel::sql_query("SELECT to_regclass('harvest_shard_generation') IS NOT NULL AS present")
            .get_result(conn)
            .await
            .map_err(database_error)?;
    let generation_shards = if has_table.present {
        "ARRAY(SELECT shard_id FROM harvest_shard_generation ORDER BY shard_id)"
    } else {
        "ARRAY[]::integer[]"
    };
    let row: MarkerRow = diesel::sql_query(format!(
        "SELECT \
             {generation_shards} AS generation_shards, \
             (SELECT COUNT(*) FROM pg_replication_slots s \
              WHERE (s.database IS NULL OR s.database = current_database()) \
                AND starts_with(s.slot_name, $1)) AS dr_slots, \
             (SELECT COUNT(*) FROM pg_subscription s \
              JOIN pg_database d ON d.oid = s.subdbid \
              WHERE d.datname = current_database() \
                AND (starts_with(s.subname::text, $1) \
                     OR starts_with(COALESCE(s.subslotname::text, ''), $1))) \
                 AS dr_subscriptions, \
             (SELECT COUNT(*) FROM pg_subscription s \
              JOIN pg_database d ON d.oid = s.subdbid \
              WHERE d.datname = current_database()) AS subscriptions, \
             pg_is_in_recovery() AS in_recovery"
    ))
    .bind::<Text, _>(slot_prefix)
    .get_result(conn)
    .await
    .map_err(database_error)?;
    Ok(DrMarkers {
        generation_shards: row
            .generation_shards
            .into_iter()
            .map(ShardId::new)
            .collect(),
        dr_slots: row.dr_slots,
        dr_subscriptions: row.dr_subscriptions,
        subscriptions: row.subscriptions,
        in_recovery: row.in_recovery,
    })
}

/// How many times startup probes one shard before it refuses to start.
const PROBE_ATTEMPTS: u32 = 5;

/// Probe one pool, and retry a failure with backoff (issue #1823).
///
/// Before the default became `Auto`, an unfenced worker issued no probe.
/// A shard that is briefly unreachable at boot must not stop it at once.
/// After the last attempt the error stands, and the process refuses to
/// start. An unknown shard could carry a DR marker, so running unfenced
/// would fail open.
pub(super) async fn probe_pool(
    pool: &crate::worker::DbPool,
    slot_prefix: &str,
) -> HarvestResult<DrMarkers> {
    let mut delay = std::time::Duration::from_millis(500);
    let mut attempt = 1;
    loop {
        let probed = async {
            let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
            probe_dr_markers(&mut conn, slot_prefix).await
        }
        .await;
        match probed {
            Ok(markers) => return Ok(markers),
            Err(error) if attempt < PROBE_ATTEMPTS => {
                tracing::warn!(
                    attempt,
                    error = %error,
                    "DR marker probe failed; retrying before startup refuses"
                );
                tokio::time::sleep(delay).await;
                delay *= 2;
                attempt += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

/// Check that a direct-database admin write may run on `shard`
/// (issue #1823).
///
/// A CLI process pins nothing, so [`assert_fence`](super::assert_fence) cannot help it. A pin
/// taken at connect time would match a demoted primary too. The operator
/// therefore states the epoch that holds authority, as `expected`.
///
/// - `Some(expected)`: the shard must be at exactly that generation.
/// - `None`: allowed only on a database with no DR marker.
///
/// A logical standby carries the replicated row at the primary's
/// generation, so a matching epoch does not prove authority there. The
/// probe therefore always runs. A server in recovery refuses every write.
/// Any subscription in the database refuses an [`AdminWrite::Data`](super::super::AdminWrite::Data)
/// write, whatever its name. The CLI cannot know a custom DR prefix.
///
/// The check is a preflight read, not a commit-order barrier.
///
/// # Errors
///
/// [`crate::error::HarvestError::ShardFenced`] when the shard is at another
/// generation, or has no row. [`crate::error::HarvestError::Config`] when
/// `expected` is `None` on a DR database, or the write may not run on this
/// standby.
/// [`crate::error::HarvestError::Database`] on query failure.
pub async fn assert_admin_write_authority(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    expected: Option<ShardGeneration>,
    slot_prefix: &str,
    kind: super::super::AdminWrite,
) -> HarvestResult<()> {
    let markers = probe_dr_markers(conn, slot_prefix).await?;
    let standby_refuses = markers.in_recovery
        || (kind == super::super::AdminWrite::Data && markers.subscriptions > 0);
    if standby_refuses {
        return Err(crate::error::HarvestError::Config(format!(
            "shard {} is a DR standby, so this admin write may not run here. Point it at \
             the primary, or promote this database first.",
            shard.as_i32()
        )));
    }
    if let Some(expected) = expected {
        return assert_generation(conn, shard, expected).await;
    }
    if markers.is_dr() {
        return Err(crate::error::HarvestError::Config(format!(
            "shard {} is a DR database, so an admin write must state the generation that \
             holds write authority. Read it from the promoted primary.",
            shard.as_i32()
        )));
    }
    Ok(())
}
