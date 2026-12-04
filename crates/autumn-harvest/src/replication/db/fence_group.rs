//! Fence checks and guards for a group of colocated shards.

use diesel::sql_types::{BigInt, Integer};
use diesel_async::{AsyncPgConnection, RunQueryDsl};

use crate::error::{HarvestResult, database_error};
use crate::types::ShardId;

use super::super::{FenceRegistry, ShardGeneration};
use super::{FencePassGuard, assert_generation, connect_guard, guard_slots, lock_checked_pass};

/// [`assert_fence`](super::assert_fence) for `shard` and each pinned shard colocated with it
/// (issue #1823). The sampler uses it, so a bump of a colocated peer
/// stops this process too.
///
/// # Errors
///
/// As [`assert_fence`](super::assert_fence).
pub async fn assert_fence_group(conn: &mut AsyncPgConnection, shard: ShardId) -> HarvestResult<()> {
    let bindings = FenceRegistry::claim_bindings(shard).unwrap_or_default();
    for (pinned, generation) in &bindings {
        assert_generation(conn, *pinned, *generation).await?;
    }
    if !bindings.is_empty() {
        assert_no_unpinned_rows(conn, &bindings).await?;
    }
    Ok(())
}

#[derive(diesel::QueryableByName)]
struct PinnedRow {
    #[diesel(sql_type = Integer)]
    shard_id: i32,
    #[diesel(sql_type = BigInt)]
    generation: i64,
}

/// Fail when this database holds a generation row that this process does
/// not pin at that generation (issue #1823).
///
/// It needs no shard, so a write that cannot name its shard uses it. An
/// audit row is one. It reads every row `FOR SHARE`. Run it in the
/// write's own transaction, so a bump cannot commit in between. A process
/// that pins nothing pays one atomic load.
///
/// # Errors
///
/// [`crate::error::HarvestError::ShardFenced`] for a superseded or held
/// row. [`crate::error::HarvestError::Config`] for a row this process did
/// not pin. [`crate::error::HarvestError::Database`] on query failure.
pub async fn assert_database_fence(conn: &mut AsyncPgConnection) -> HarvestResult<()> {
    if !FenceRegistry::is_enabled() {
        return Ok(());
    }
    let _phase = crate::worker::PersistPhaseTimer::start(crate::telemetry::PersistPhase::Fence);
    let rows: Vec<PinnedRow> = diesel::sql_query(
        "SELECT shard_id, generation FROM harvest_shard_generation \
         ORDER BY shard_id FOR SHARE",
    )
    .load(conn)
    .await
    .map_err(database_error)?;
    // A restored or edited database can lose a row. With no row, nothing
    // proves authority, so the write fails closed. See the per-shard
    // `assert_generation`, which does the same. A held-only process pins
    // no generation. A plain database then has no row, and that is not
    // a lost row, so its write goes ahead.
    let present: std::collections::BTreeSet<i32> = rows.iter().map(|r| r.shard_id).collect();
    if present.is_empty() {
        if !FenceRegistry::has_real_pin() {
            return Ok(());
        }
        return Err(match FenceRegistry::binding(ShardId::UNENCODED) {
            Some((shard, pinned)) => crate::error::HarvestError::ShardFenced {
                shard_id: shard.as_i32(),
                pinned: pinned.as_i64(),
                current: None,
            },
            None => crate::error::HarvestError::Config(
                "this database holds no generation row, so this process cannot prove \
                 write authority on it."
                    .to_string(),
            ),
        });
    }
    for row in rows {
        match FenceRegistry::expected(ShardId::new(row.shard_id)) {
            Some(pinned) if pinned.as_i64() == row.generation => {}
            Some(pinned) => {
                return Err(crate::error::HarvestError::ShardFenced {
                    shard_id: row.shard_id,
                    pinned: pinned.as_i64(),
                    current: Some(row.generation),
                });
            }
            None => {
                return Err(crate::error::HarvestError::Config(format!(
                    "this database holds the generation row of shard {}, which this \
                     process did not pin. Restart the process to pin it.",
                    row.shard_id
                )));
            }
        }
    }
    // Each pinned shard colocated with a row here must have its own row.
    // An incomplete set fails closed like an empty one.
    for shard in &present {
        let bindings = FenceRegistry::claim_bindings(ShardId::new(*shard)).unwrap_or_default();
        for (peer, pinned) in bindings {
            if !present.contains(&peer.as_i32()) {
                return Err(crate::error::HarvestError::ShardFenced {
                    shard_id: peer.as_i32(),
                    pinned: pinned.as_i64(),
                    current: None,
                });
            }
        }
    }
    Ok(())
}

/// Open a [`FencePassGuard`] for `shard` and each pinned shard colocated
/// with it on `pool` (issue #1823). A pass whose work is not filtered by
/// shard holds them all. See [`FenceRegistry::claim_bindings`].
///
/// # Errors
///
/// As [`begin_fenced_pass`](super::begin_fenced_pass). A held shard counts as fenced.
pub async fn begin_fenced_group(
    pool: &crate::worker::DbPool,
    shard: ShardId,
) -> HarvestResult<Vec<FencePassGuard>> {
    begin_fenced_groups(&[(pool, shard)]).await
}

/// [`begin_fenced_group`] for each `(pool, shard)` in `groups`, as one
/// operation (issue #1823).
///
/// The operation takes one slot of [`FENCE_GUARD_LIMIT`](super::FENCE_GUARD_LIMIT) per guard, all
/// at once, before it opens any guard. It therefore never waits for a
/// slot while it holds one. A shard that an earlier group already guards
/// is not guarded twice. With no pin, this opens no connection.
///
/// # Errors
///
/// As [`begin_fenced_group`].
pub async fn begin_fenced_groups(
    groups: &[(&crate::worker::DbPool, ShardId)],
) -> HarvestResult<Vec<FencePassGuard>> {
    let mut guarded: Vec<ShardId> = Vec::new();
    let mut plan = Vec::new();
    for (pool, shard) in groups {
        let bindings = FenceRegistry::claim_bindings(*shard).unwrap_or_default();
        let fresh: Vec<(ShardId, ShardGeneration)> = bindings
            .iter()
            .filter(|(pinned, _)| !guarded.contains(pinned))
            .copied()
            .collect();
        if fresh.is_empty() {
            continue;
        }
        guarded.extend(fresh.iter().map(|(pinned, _)| *pinned));
        plan.push((*pool, fresh, bindings));
    }
    if plan.is_empty() {
        return Ok(Vec::new());
    }
    let slot = guard_slots(plan.len()).await?;
    // Every connection opens first, together. A slow or unreachable
    // database then fails the operation before any pass lock is held, so
    // it cannot hold a bump off on another database.
    let conns =
        futures::future::try_join_all(plan.iter().map(|(pool, _, _)| connect_guard(pool))).await?;
    // The locks are taken on every database together. One that waits holds
    // the others for at most its own bounded wait. One guard per database
    // holds the barrier of every shard there, and checks for rows this
    // process did not pin.
    futures::future::try_join_all(conns.into_iter().zip(&plan).map(
        |(conn, (_, fresh, bindings))| {
            lock_checked_pass(conn, fresh, bindings, std::sync::Arc::clone(&slot))
        },
    ))
    .await
}

/// The shard of every generation row on this database (issue #1823).
pub(super) async fn generation_shard_ids(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<Vec<ShardId>> {
    #[derive(diesel::QueryableByName)]
    struct ShardRow {
        #[diesel(sql_type = Integer)]
        shard_id: i32,
    }
    let rows: Vec<ShardRow> =
        diesel::sql_query("SELECT shard_id FROM harvest_shard_generation ORDER BY shard_id")
            .load(conn)
            .await
            .map_err(database_error)?;
    Ok(rows
        .into_iter()
        .map(|row| ShardId::new(row.shard_id))
        .collect())
}

/// Fail when the database holds a generation row that this process did
/// not pin at startup (issue #1823).
///
/// Such a row belongs to a logical shard that started on this database
/// later. This process cannot tell whether that shard was fenced, and its
/// database-wide work reaches that shard's rows. So it stops writing here
/// until a restart pins the row.
pub(super) async fn assert_no_unpinned_rows(
    conn: &mut AsyncPgConnection,
    pinned: &[(ShardId, ShardGeneration)],
) -> HarvestResult<()> {
    #[derive(diesel::QueryableByName)]
    struct ShardRow {
        #[diesel(sql_type = Integer)]
        shard_id: i32,
    }
    let rows: Vec<ShardRow> = diesel::sql_query("SELECT shard_id FROM harvest_shard_generation")
        .load(conn)
        .await
        .map_err(database_error)?;
    let unpinned: Vec<i32> = rows
        .into_iter()
        .map(|row| row.shard_id)
        .filter(|row| !pinned.iter().any(|(shard, _)| shard.as_i32() == *row))
        .collect();
    if unpinned.is_empty() {
        return Ok(());
    }
    Err(crate::error::HarvestError::Config(format!(
        "this database holds generation rows for shard(s) {unpinned:?} that this process \
         did not pin at startup. It cannot tell whether those shards were fenced, so it \
         stops writing here. Restart the process to pin them."
    )))
}

/// Open a [`FencePassGuard`] for each shard of `pool` that this process
/// pins (issue #1823). A background tick holds them, so a bump cannot
/// commit while the tick writes.
///
/// A single pool names its shard through the default pin, as the
/// scheduler does. A tick's work is not filtered by shard, so each pool
/// also guards every pinned shard colocated on it. See
/// [`FenceRegistry::claim_bindings`]. With no pin, this opens no
/// connection.
///
/// # Errors
///
/// As [`begin_fenced_pass`](super::begin_fenced_pass). A held shard counts as fenced, because it
/// can be an unpromoted standby.
pub async fn begin_fenced_tick(
    pool: &crate::shard::ShardedDbPool,
) -> HarvestResult<Vec<FencePassGuard>> {
    if !FenceRegistry::is_enabled() {
        return Ok(Vec::new());
    }
    let single = pool.len() == 1;
    let groups: Vec<(&crate::worker::DbPool, ShardId)> = pool
        .iter_shards()
        .map(|(shard, shard_pool)| (shard_pool, if single { ShardId::UNENCODED } else { shard }))
        .collect();
    // The tick takes all of its slots at once. See `FENCE_GUARD_LIMIT`.
    begin_fenced_groups(&groups).await
}
