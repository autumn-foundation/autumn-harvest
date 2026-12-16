//! The standby and slot views and the replication status read.

use diesel::sql_types::{BigInt, Bool, Double, Nullable, Text};
use diesel_async::{AsyncPgConnection, RunQueryDsl};

use crate::error::HarvestResult;
use crate::types::ShardId;

use super::super::{ReplicationStatus, SlotLag, StandbyLag, WatermarkReading};
use super::measure_rpo;

#[derive(diesel::QueryableByName)]
struct StandbyRow {
    #[diesel(sql_type = Text)]
    state: String,
    #[diesel(sql_type = Nullable<Double>)]
    replay_lag_seconds: Option<f64>,
    #[diesel(sql_type = Nullable<BigInt>)]
    lag_bytes: Option<i64>,
}

#[derive(diesel::QueryableByName)]
struct SlotRow {
    #[diesel(sql_type = Text)]
    slot_name: String,
    #[diesel(sql_type = Bool)]
    active: bool,
    #[diesel(sql_type = Nullable<BigInt>)]
    lag_bytes: Option<i64>,
}

// ── Scoping a cluster-wide view to one shard ───────────────────────
//
// `pg_replication_slots` and `pg_stat_replication` are CLUSTER-wide, but a
// Harvest shard is a *database*. Every query below therefore carries
// `(s.database IS NULL OR s.database = current_database())`. Without it a
// cluster hosting two shards reports the lag of each shard as the worst of
// both. A cluster hosting anything else pegs the RPO of every shard to a
// stranger. That stranger is a slot of another application, or a leftover
// slot of a decommissioned standby.
//
// Logical slots carry their database. Physical slots have `database IS
// NULL` because physical replication ships the whole cluster, so they
// genuinely do apply to every shard in it and are deliberately kept.

/// `pg_stat_replication`, reduced to what an RPO reading needs.
///
/// Two ways for a walsender to be recognised as **this shard's DR sender**,
/// because the two supported topologies identify themselves differently.
///
/// * It holds a slot for this database whose name carries the DR prefix.
///   `pg_stat_replication` has no database column of its own, so the join
///   is also what stops a sibling shard's walsender being counted here.
/// * It holds **no slot at all** and its `application_name` carries the
///   prefix. A physical standby without `primary_slot_name` (WAL archiving,
///   `wal_keep_size`) is a supported topology. It appears in
///   `pg_stat_replication` with no slot row. An inner join dropped it, and
///   `connected_standbys()` returned `0`, the "replication is down" value.
///   The starter alert then paged permanently on healthy replication.
///
/// The prefix makes this a *DR* count, not a walsender count. Without it an
/// unrelated logical-decoding consumer, such as a CDC pipeline, reads as a
/// connected standby. A shard whose real cross-region subscriber had
/// disconnected would then report itself protected. And
/// `harvest_replication_down` would stay silent.
///
/// `replay_lag` stays `NULL`, not coerced. Postgres reports NULL until a
/// feedback round-trip completes. "This standby is not measured yet" must
/// not read as "this standby is caught up".
///
/// `starts_with($1)`, not `LIKE $1 || '%'` (finding 7). `LIKE` treats `_`
/// and `%` as wildcards, and the shipped default prefix `harvest_dr`
/// contains an underscore. So on the default configuration `LIKE` also
/// matched an unrelated slot or `application_name` such as
/// `harvestXdr_shard0`. `starts_with` is a literal prefix comparison.
const STANDBY_SQL: &str = "SELECT \
        r.state::text AS state, \
        EXTRACT(EPOCH FROM r.replay_lag)::double precision AS replay_lag_seconds, \
        CASE WHEN r.replay_lsn IS NULL THEN NULL \
             ELSE (pg_current_wal_lsn() - r.replay_lsn)::bigint END AS lag_bytes \
     FROM pg_stat_replication r \
     LEFT JOIN pg_replication_slots s ON s.active_pid = r.pid \
     WHERE ( \
             s.slot_name IS NOT NULL \
             AND (s.database IS NULL OR s.database = current_database()) \
             AND starts_with(s.slot_name, $1) \
           ) \
        OR (s.slot_name IS NULL AND starts_with(r.application_name, $1))";

/// `pg_replication_slots`, which outlives the walsender.
///
/// Physical slots track `restart_lsn`; logical slots track
/// `confirmed_flush_lsn`. `COALESCE` picks whichever the slot has, so one
/// query covers both replication styles the topology doc offers.
///
/// `starts_with($1)`, not `LIKE $1 || '%'`. See [`STANDBY_SQL`] (finding 7).
pub(super) const SLOT_SQL: &str = "SELECT \
        s.slot_name::text AS slot_name, \
        s.active, \
        CASE WHEN COALESCE(s.confirmed_flush_lsn, s.restart_lsn) IS NULL THEN NULL \
             ELSE (pg_current_wal_lsn() \
                   - COALESCE(s.confirmed_flush_lsn, s.restart_lsn))::bigint END AS lag_bytes \
     FROM pg_replication_slots s \
     WHERE (s.database IS NULL OR s.database = current_database()) \
       AND starts_with(s.slot_name, $1)";

/// Read this primary's replication position views.
///
/// A permission or availability failure is reported as
/// [`ReplicationStatus::Unavailable`], not as an `Err`. Reading these views
/// needs `pg_monitor`. A deployment without that `GRANT` must lose the RPO
/// *signal*, not its metrics sampler. The runbook names the grant.
///
/// # Errors
///
/// Never returns `Err` for a view-read failure — see above. The signature
/// stays fallible for future non-degradable failures.
pub async fn query_replication_status(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    slot_prefix: &str,
) -> HarvestResult<ReplicationStatus> {
    let standbys: Vec<StandbyRow> = match diesel::sql_query(STANDBY_SQL)
        .bind::<Text, _>(slot_prefix)
        .load(conn)
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            return Ok(ReplicationStatus::Unavailable {
                reason: format!("pg_stat_replication unreadable: {error}"),
            });
        }
    };
    let slots: Vec<SlotRow> = match diesel::sql_query(SLOT_SQL)
        .bind::<Text, _>(slot_prefix)
        .load(conn)
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            return Ok(ReplicationStatus::Unavailable {
                reason: format!("pg_replication_slots unreadable: {error}"),
            });
        }
    };

    // A watermark-read failure degrades the same way a view-read failure
    // does: lose the number, never the sampler. `Failed`, not `Unknown`
    // (finding 12) — `Unknown` is fallback-eligible, and a failed read
    // is precisely the moment `replay_lag` is least trustworthy. It is
    // frozen or NULL whenever a logical apply worker is stuck, which is
    // the incident this trail exists to measure.
    let heartbeat = measure_rpo(conn, shard, slot_prefix)
        .await
        .unwrap_or(WatermarkReading::Failed);

    Ok(ReplicationStatus::Observed {
        heartbeat,
        standbys: standbys
            .into_iter()
            .map(|r| StandbyLag {
                state: r.state,
                replay_lag_seconds: r.replay_lag_seconds,
                lag_bytes: r.lag_bytes,
            })
            .collect(),
        slots: slots
            .into_iter()
            .map(|r| SlotLag {
                slot_name: r.slot_name,
                active: r.active,
                lag_bytes: r.lag_bytes,
            })
            .collect(),
    })
}
