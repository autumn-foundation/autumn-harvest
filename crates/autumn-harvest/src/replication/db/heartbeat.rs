//! The replication watermark trail and the measured RPO.

use diesel::sql_types::{BigInt, Bool, Double, Integer, Nullable, Text};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};

use crate::error::{HarvestResult, database_error};
use crate::types::ShardId;

use super::super::WatermarkReading;
use super::assert_fence_group;

/// Write one replication watermark for `shard` and prune the trail.
///
/// `(NOW(), pg_current_wal_lsn())` — a wall-clock instant stamped against
/// the WAL position current at that instant. [`measure_rpo`] later reads
/// the trail backwards from a standby's confirmed position to turn "how far
/// behind in bytes" into "how far behind in seconds".
///
/// The write is also load-bearing on an **idle** primary. With no other
/// traffic, WAL does not advance and the standby has nothing to confirm.
/// Any position-based lag reading would then drift upward on a healthy
/// system. A beat keeps the position moving, so an idle deployment reports
/// a live RPO.
///
/// `ON CONFLICT DO NOTHING` because the primary key is
/// `(shard_id, beat_lsn)`. Two beats within a single WAL position are the
/// same observation, not a conflict worth failing on.
///
/// `interval` is the sampler cadence. It makes the beat rate **per shard**,
/// not per worker: a beat is written only when the newest one is older than
/// half an interval. The advisory lock alone stops only simultaneous
/// writers. Staggered workers would each still beat once per interval, and
/// the trail would scale with fleet size.
///
/// The prune keeps `retain` of trailing history. That window is the ceiling
/// on the lag this can *measure*. A standby further behind than the oldest
/// retained watermark reports [`WatermarkReading::BeyondTrail`]. Its floor
/// is the age of the oldest retained watermark, a lower bound on the loss.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
/// Also returns the errors of [`assert_fence_group`], for example when
/// this process pins a superseded generation (issue #1823). It then
/// writes no beat.
pub async fn record_replication_heartbeat(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    retain: std::time::Duration,
    interval: std::time::Duration,
) -> HarvestResult<()> {
    let retain_secs = i64::try_from(retain.as_secs()).unwrap_or(i64::MAX);
    // Half an interval of slack (see the INSERT's predicate).
    let min_gap_secs = interval.as_secs_f64() / 2.0;
    let shard_id = shard.as_i32();

    Box::pin(
        conn.transaction::<(), crate::error::HarvestError, _>(async move |conn| {
            // One writer per shard per tick, whatever the fleet size. Every
            // worker runs this sampler, because each needs its own
            // self-fence check. Without the gate a 200-worker fleet writes
            // 200 watermarks and 200 prunes per tick per shard. The trail
            // then holds `N x retention` rows, not the `retention` the
            // migration comment assumes. `measure_rpo` must scan them all.
            //
            // **`_xact_` is load-bearing.** Only an explicit unlock
            // releases a session-scoped `pg_try_advisory_lock`. So any `?`
            // between acquire and release leaks it. On a pooled connection
            // it then leaks *permanently*. Every other sampler skips its
            // beat forever. Re-acquiring on the same session only bumps the
            // lock count. The measured RPO goes stale during exactly the
            // database trouble it exists to measure. The commit *and* the
            // rollback release a transaction-scoped lock, so no error path
            // can get it wrong.
            let locked: Vec<LockRow> =
                diesel::sql_query("SELECT pg_try_advisory_xact_lock($1) AS locked")
                    .bind::<BigInt, _>(heartbeat_lock_key(shard_id))
                    .load(conn)
                    .await
                    .map_err(database_error)?;
            if !locked.into_iter().next().is_some_and(|r| r.locked) {
                // Another worker holds the beat this tick. Its own fence
                // check and gauges still ran; only the write is skipped.
                return Ok(());
            }
            // Check the fence in this transaction (issue #1823). The
            // check holds each pinned row `FOR SHARE`, so a bump cannot
            // commit between the check and the beat.
            assert_fence_group(conn, shard).await?;

            // The lock alone only prevents SIMULTANEOUS writers. Workers
            // on staggered schedules each take it uncontended a moment
            // apart. Without this predicate every worker still writes and
            // prunes once per interval, and the trail scales with fleet
            // size. That is the exact cost the lock was added to remove.
            //
            // `WHERE NOT EXISTS (a beat newer than one interval)` makes the
            // cadence per SHARD, not per worker. The first sampler in a
            // window writes, and the rest no-op. The statement enforces
            // it, not Rust. The fleet has no shared clock, and all workers
            // agree on the `NOW()` of Postgres.
            //
            // Half an interval of slack, so ordinary scheduling jitter does
            // not skip a window outright and halve the effective cadence.
            // `fence_generation` stamps the write-authority epoch in
            // force when this beat was written (finding 10).
            // `docs/cross-region-dr.md`'s setup SQL replicates this table
            // with `FOR ALL TABLES`. So after a promotion the standby can
            // carry pre-promotion beats whose LSNs belong to the OLD
            // cluster's WAL stream. Those numbers are not comparable to
            // the new primary's. `measure_rpo` filters on this column, so
            // a beat from a superseded generation is never read back as
            // if it were in the current WAL stream. Defaults to `0` (no
            // fencing row yet) via `COALESCE`, matching the pre-#954
            // behaviour on a shard where fencing was never enabled.
            diesel::sql_query(
                "INSERT INTO harvest_replication_heartbeat \
                     (shard_id, beat_lsn, beat_at, fence_generation) \
                 SELECT $1, pg_current_wal_lsn(), NOW(), \
                        COALESCE( \
                            (SELECT generation FROM harvest_shard_generation \
                             WHERE shard_id = $1), \
                            0) \
                 WHERE NOT EXISTS ( \
                     SELECT 1 FROM harvest_replication_heartbeat h \
                     WHERE h.shard_id = $1 \
                       AND h.beat_at > NOW() \
                           - make_interval(secs => $3::double precision) \
                 ) \
                 ON CONFLICT (shard_id, beat_lsn) DO NOTHING",
            )
            .bind::<Integer, _>(shard_id)
            .bind::<BigInt, _>(retain_secs)
            .bind::<Double, _>(min_gap_secs)
            .execute(conn)
            .await
            .map_err(database_error)?;

            diesel::sql_query(
                "DELETE FROM harvest_replication_heartbeat \
                 WHERE shard_id = $1 \
                   AND beat_at < NOW() - make_interval(secs => $2::double precision)",
            )
            .bind::<Integer, _>(shard_id)
            .bind::<BigInt, _>(retain_secs)
            .execute(conn)
            .await
            .map_err(database_error)?;

            Ok(())
        }),
    )
    .await
}

/// The single-argument advisory key for a shard's watermark writer.
///
/// **Single-argument by requirement, not preference.** `queue_pause` owns
/// the two-argument `(classid, objid)` keyspace outright. Its keys spend
/// all 64 bits on a SHA-256 of the queue name and reserve no class id. So a
/// second user there could silently stall queue dispatch. That ownership is
/// enforced by `queue_pause::tests::queue_pause_owns_the_two_argument_advisory_keyspace`,
/// which walks every other source file in the crate.
///
/// The single-argument space is shared with the concurrency-key locks, but
/// those are `hashtext(key)::bigint` and `hashtext` returns `int4`. So
/// they occupy only `i32::MIN..=i32::MAX`. Shifting the issue number into
/// the high word puts these keys far outside that range. A collision is
/// then impossible by construction, not by luck. The shard id occupies
/// the low word, so two shards never contend with each other either.
#[allow(clippy::cast_sign_loss)]
pub const fn heartbeat_lock_key(shard_id: i32) -> i64 {
    (954_i64 << 32) | (shard_id as u32 as i64)
}

#[derive(diesel::QueryableByName)]
struct LockRow {
    #[diesel(sql_type = Bool)]
    locked: bool,
}

#[derive(diesel::QueryableByName)]
struct StandbyPositionRow {
    #[diesel(sql_type = Nullable<Text>)]
    position: Option<String>,
    #[diesel(sql_type = BigInt)]
    unmeasurable_slots: i64,
    #[diesel(sql_type = BigInt)]
    total_slots: i64,
}

#[derive(diesel::QueryableByName)]
struct RpoRow {
    #[diesel(sql_type = Nullable<Double>)]
    lag_seconds: Option<f64>,
    #[diesel(sql_type = Nullable<Double>)]
    oldest_seconds: Option<f64>,
}

/// Measure the RPO for `shard` in seconds from the watermark trail.
///
/// Two steps, deliberately not one query.
///
/// **Step 1 — the standbys' positions.** `MIN(COALESCE(confirmed_flush_lsn,
/// replay_lsn, restart_lsn))` over every replication slot scoped to this
/// shard's database — the worst standby sets the RPO. `COALESCE` covers
/// logical (`confirmed_flush_lsn`) and physical (`restart_lsn`) slots
/// with one query. The `MIN` is taken only over slots that DO have a
/// position. Slots that do not are counted separately as
/// `unmeasurable_slots` rather than dropped silently. Folding "one slot
/// unmeasurable" into "nothing consumed anywhere" would let an abandoned
/// slot hide behind a healthy peer's small lag. That is precisely the
/// "report a perfect RPO for replication that is dead" outcome this
/// module exists to avoid (finding 1). An abandoned slot is retaining
/// WAL and is exactly what an operator must be told about; see
/// [`ReplicationStatus::inactive_slots`](super::super::ReplicationStatus::inactive_slots) and
/// [`ReplicationStatus::unmeasurable_slot_count`](super::super::ReplicationStatus::unmeasurable_slot_count).
///
/// **Step 2 — the watermark.** Only issued when step 1 produced a
/// position for at least one slot. Doing it in a separate statement
/// matters: with no slot the predicate was never true. The index scan
/// then walked the *entire* retained trail to return nothing (measured:
/// 200k rows, 2646 buffers, 22 ms). That happened on every sampler tick
/// of every worker of a deployment that has not finished wiring up
/// replication.
///
/// Returns [`WatermarkReading::Unknown`] when there is no slot at all,
/// or when every slot lacks a position. Nothing has consumed anything
/// yet in that case, so `replay_lag` is still a fair fallback there.
/// Returns [`WatermarkReading::PartiallyMeasured`] when some slots have
/// a position and others do not — never fallback-eligible. Otherwise
/// returns [`WatermarkReading::Measured`] or
/// [`WatermarkReading::BeyondTrail`] from the confirmed slots'
/// watermark.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn measure_rpo(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    slot_prefix: &str,
) -> HarvestResult<WatermarkReading> {
    // Position precedence, and each rung is load-bearing:
    //
    //   1. `s.confirmed_flush_lsn` — LOGICAL slots. The position the
    //      subscriber has durably confirmed, which is the conservative and
    //      correct answer for an RPO.
    //   2. `r.replay_lsn` — PHYSICAL standbys, via the walsender. Physical
    //      slots leave `confirmed_flush_lsn` NULL.
    //   3. `s.restart_lsn` — a physical slot with no walsender attached.
    //
    // `restart_lsn` is deliberately LAST and never preferred. It is the
    // oldest WAL the slot still needs *retained*, not the replay position
    // of the standby. It can sit far behind a fully caught-up standby. As
    // the progress signal it reported an inflated RPO for the physical
    // topology this feature supports. It stays the right input for the
    // byte backlog (`SLOT_SQL`). That is a retention and disk-pressure
    // signal, which is exactly what `restart_lsn` measures.
    //
    // `starts_with($1)`, not `LIKE $1 || '%'` (finding 7). `LIKE` treats
    // `_` and `%` as wildcards, and the shipped default prefix
    // `harvest_dr` contains an underscore. So on the default
    // configuration `LIKE` matched an unrelated slot such as
    // `harvestXdr_shard0`. `starts_with` is a literal prefix comparison.
    let positions: Vec<StandbyPositionRow> = diesel::sql_query(
        "SELECT (MIN(pos) FILTER (WHERE pos IS NOT NULL))::text AS position, \
                COUNT(*) FILTER (WHERE pos IS NULL) AS unmeasurable_slots, \
                COUNT(*) AS total_slots \
         FROM ( \
             SELECT COALESCE(s.confirmed_flush_lsn, r.replay_lsn, s.restart_lsn) AS pos \
             FROM pg_replication_slots s \
             LEFT JOIN pg_stat_replication r ON r.pid = s.active_pid \
             WHERE (s.database IS NULL OR s.database = current_database()) \
               AND starts_with(s.slot_name, $1) \
         ) matched",
    )
    .bind::<Text, _>(slot_prefix)
    .load(conn)
    .await
    .map_err(database_error)?;

    let Some(row) = positions.into_iter().next() else {
        return Ok(WatermarkReading::Unknown);
    };
    if row.total_slots == 0 {
        // No DR slot for this shard at all.
        return Ok(WatermarkReading::Unknown);
    }
    let unmeasurable_slots = usize::try_from(row.unmeasurable_slots).unwrap_or(usize::MAX);
    let Some(position) = row.position else {
        // Every matching slot lacks a position: nothing has consumed
        // anything yet, which is not the same as an abandoned slot beside
        // a healthy one. `replay_lag` is still a fair fallback here.
        return Ok(WatermarkReading::Unknown);
    };

    let heartbeat = heartbeat_reading(conn, shard, position).await?;
    if unmeasurable_slots == 0 {
        return Ok(heartbeat);
    }
    // At least one matching slot has no position: flag as partial and
    // never let this fall back to `replay_lag` (finding 1).
    Ok(WatermarkReading::PartiallyMeasured {
        measured_seconds: heartbeat.measured_or_floor_seconds(),
        unmeasurable_slots,
    })
}

/// Step 2 of [`measure_rpo`]: translate a confirmed standby position into
/// a watermark reading.
///
/// Split out so [`measure_rpo`] can share it between the ordinary path
/// (every slot measurable) and the partial path (finding 1). The caller
/// decides whether the result may stand on its own, or must be wrapped
/// as [`WatermarkReading::PartiallyMeasured`].
async fn heartbeat_reading(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    position: String,
) -> HarvestResult<WatermarkReading> {
    // One query, two answers, so the two cannot disagree across a round
    // trip. The first is the age of the newest CONSUMED watermark (the
    // reading). The second is the age of the OLDEST retained one (the
    // floor). The floor applies only when nothing is consumed but the
    // trail is non-empty: the standby has fallen off the end of it.
    //
    // Both are single index probes on `(shard_id, beat_lsn)` /
    // `(shard_id, beat_at DESC)`; neither aggregates the trail.
    //
    // Both branches of `current_gen` are also filtered to the shard's
    // CURRENT fence generation (finding 10). The setup SQL in
    // `docs/cross-region-dr.md` replicates this table with `FOR ALL
    // TABLES`, so a standby can carry beats from a superseded
    // generation. Those beats' LSNs belong to a different WAL stream —
    // comparable neither to each other nor to the new primary's
    // positions. Restricting to the current generation keeps every
    // comparison inside one WAL stream.
    //
    // `LEFT JOIN ... ON true`, not a comma join. A shard with no
    // `harvest_shard_generation` row makes `current_gen` empty. That
    // happens when fencing was never enabled for it, or when this trail
    // was written directly rather than through the fencing-gated
    // sampler. A comma join against an empty CTE returns no rows at
    // all, regardless of the `WHERE` clause. That silently made every
    // reading `Unknown`.
    // `COALESCE(current_gen.generation, 0)` matches this table's own
    // default: every beat is stamped `fence_generation = 0` when no
    // fencing row exists at write time. An absent row still compares
    // equal, so the trail reads exactly as it did before this column
    // existed.
    let rows: Vec<RpoRow> = diesel::sql_query(
        "WITH current_gen AS ( \
             SELECT generation FROM harvest_shard_generation WHERE shard_id = $1 \
         ) \
         SELECT ( \
             SELECT EXTRACT(EPOCH FROM (NOW() - h.beat_at))::double precision \
             FROM harvest_replication_heartbeat h \
             LEFT JOIN current_gen ON true \
             WHERE h.shard_id = $1 AND h.beat_lsn <= $2::pg_lsn \
               AND h.fence_generation = COALESCE(current_gen.generation, 0) \
             ORDER BY h.beat_lsn DESC LIMIT 1 \
         ) AS lag_seconds, \
         ( \
             SELECT EXTRACT(EPOCH FROM (NOW() - h.beat_at))::double precision \
             FROM harvest_replication_heartbeat h \
             LEFT JOIN current_gen ON true \
             WHERE h.shard_id = $1 \
               AND h.fence_generation = COALESCE(current_gen.generation, 0) \
             ORDER BY h.beat_at ASC LIMIT 1 \
         ) AS oldest_seconds",
    )
    .bind::<Integer, _>(shard.as_i32())
    .bind::<Text, _>(position)
    .load(conn)
    .await
    .map_err(database_error)?;

    let Some(row) = rows.into_iter().next() else {
        return Ok(WatermarkReading::Unknown);
    };

    // A negative reading is impossible in principle, because `NOW()` is
    // monotonic relative to a committed row. A clock adjustment could
    // still cause one, so it clamps to `0.0`, not a negative RPO.
    Ok(match (row.lag_seconds, row.oldest_seconds) {
        (Some(lag), _) => WatermarkReading::Measured(lag.max(0.0)),
        // Nothing consumed, but the trail is NOT empty: the standby is
        // behind every retained watermark. The RPO is at least the age of
        // the oldest one, which is at least the retention window. It is
        // unbounded above.
        (None, Some(oldest)) => WatermarkReading::BeyondTrail {
            floor_seconds: oldest.max(0.0),
        },
        // No trail at all: the sampler has not written a beat yet.
        (None, None) => WatermarkReading::Unknown,
    })
}
