//! Startup pinning of the process fence.

use diesel_async::AsyncPgConnection;

use crate::error::HarvestResult;
use crate::types::ShardId;

use super::super::{DrMarkers, FenceRegistry, ShardGeneration};
use super::{
    current_generation, ensure_generation_row, generation_shard_ids, probe_dr_markers, probe_pool,
};

/// Resolve this process's fencing mode and pin every shard it serves
/// (issue #1823).
///
/// Workers and the management API both call this at startup, before
/// they write anything.
///
/// `targets` is the `(shard, pool)` set and the default shard, when the
/// caller knows its shard identity. With `None`, the probe runs on
/// `fallback_pool`. If the fence turns on, exactly one
/// `harvest_shard_generation` row there names the shard. That row is how
/// an operator addressed this database with `harvest dr fence`.
///
/// Returns the fenced targets, or `None` when the process runs unfenced.
///
/// # Errors
///
/// [`crate::error::HarvestError::Config`] when the process must refuse to
/// start. Three causes: the mode disagrees with the database, the shard
/// cannot be named, or a pin conflicts with one already in this process.
/// A database error also refuses the start. A fenced process never falls
/// back to unfenced.
pub async fn pin_process_fence(
    mode: super::super::DrFencing,
    slot_prefix: &str,
    targets: Option<(Vec<(ShardId, crate::worker::DbPool)>, ShardId)>,
    fallback_pool: &crate::worker::DbPool,
) -> HarvestResult<Option<Vec<(ShardId, crate::worker::DbPool)>>> {
    pin_fence(mode, slot_prefix, targets, fallback_pool, None)
        .await
        .map(|(fenced, _)| fenced)
}

/// [`pin_process_fence`] for a worker, which holds a shard it cannot
/// probe instead of refusing to start (issue #1823).
///
/// A worker tolerates an unreachable shard at boot (issue #961). It
/// registers, retries and serves the other shards. A shard it cannot
/// probe might carry a DR marker, so running it unfenced would fail
/// open. The worker therefore pins it to a sentinel generation that no
/// row holds. The claim gate selects nothing there, and the persist
/// assert fails closed. [`resolve_held`] later releases or refuses it.
///
/// Returns the fenced targets and the held `(shard, pool)` pairs. With no
/// shard identity, the held shard is [`ShardId::UNENCODED`].
///
/// # Errors
///
/// As [`pin_process_fence`]. In addition, a fenced worker refuses to
/// start when it cannot probe an assigned shard: it cannot pin that
/// shard. An unassigned shard is held instead, so an outage there does
/// not stop the worker. `assigned` empty means every target is assigned.
#[allow(clippy::type_complexity)]
pub async fn pin_worker_fence(
    mode: super::super::DrFencing,
    slot_prefix: &str,
    targets: Option<(Vec<(ShardId, crate::worker::DbPool)>, ShardId)>,
    fallback_pool: &crate::worker::DbPool,
    assigned: &[ShardId],
) -> HarvestResult<(
    Option<Vec<(ShardId, crate::worker::DbPool)>>,
    Vec<(ShardId, crate::worker::DbPool)>,
)> {
    pin_fence(mode, slot_prefix, targets, fallback_pool, Some(assigned)).await
}

/// The pool type a pin records.
type PinPool = deadpool::managed::WeakPool<
    diesel_async::pooled_connection::AsyncDieselConnectionManager<AsyncPgConnection>,
>;

/// The pools this process took each pin through (issue #1823).
///
/// A worker that cannot probe a pinned shard reuses the pin only
/// through one of these pools. Another pool can reach another
/// database. The handles are weak, so a pin does not keep a pool open.
static PIN_POOLS: std::sync::Mutex<Vec<(i32, PinPool)>> = std::sync::Mutex::new(Vec::new());

/// Record that this process pinned `shard` through `pool`.
fn record_pin_pool(shard: ShardId, pool: &crate::worker::DbPool) {
    let mut pools = PIN_POOLS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    pools.retain(|(_, weak)| weak.upgrade().is_some());
    if !pools.iter().any(|(key, weak)| {
        *key == shard.as_i32() && weak.upgrade().is_some_and(|known| same_pool(&known, pool))
    }) {
        pools.push((shard.as_i32(), pool.weak()));
    }
    drop(pools);
}

/// Whether this process pinned `shard` through `pool`.
fn pinned_through(shard: ShardId, pool: &crate::worker::DbPool) -> bool {
    let pools = PIN_POOLS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let found = pools.iter().any(|(key, weak)| {
        *key == shard.as_i32() && weak.upgrade().is_some_and(|known| same_pool(&known, pool))
    });
    drop(pools);
    found
}

/// Whether two handles share one pool. Clones share one manager.
fn same_pool(a: &crate::worker::DbPool, b: &crate::worker::DbPool) -> bool {
    std::ptr::eq(a.manager(), b.manager())
}

/// Re-probe the shards [`pin_worker_fence`] held (issue #1823).
///
/// A shard that still cannot be probed stays held. A shard with no DR
/// marker is released, and its claims resume unfenced. A shard with a
/// marker cannot be pinned now. A pin is fixed for the life of a process.
/// So the process must restart, and the startup pin then covers the
/// shard.
///
/// # Errors
///
/// [`crate::error::HarvestError::Config`] when a held shard now carries a
/// DR marker. The caller stops the process.
pub async fn resolve_held(
    held: &mut Vec<(ShardId, crate::worker::DbPool)>,
    slot_prefix: &str,
) -> HarvestResult<()> {
    let mut index = 0;
    while index < held.len() {
        let (shard, pool) = &held[index];
        let probed = async {
            let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
            probe_dr_markers(&mut conn, slot_prefix).await
        }
        .await;
        match probed {
            Err(_) => index += 1,
            // A fencing process must pin a returning shard. A pin is
            // taken only at startup, so the process restarts.
            Ok(markers) if markers.is_dr() || FenceRegistry::has_real_pin() => {
                return Err(crate::error::HarvestError::Config(format!(
                    "shard {} was unreachable at startup and must now be pinned. A pin \
                     is fixed for the life of a process, so this process stops. Restart \
                     it to pin the shard.",
                    shard.as_i32()
                )));
            }
            Ok(_) => {
                FenceRegistry::release_held(*shard);
                tracing::info!(
                    shard_id = shard.as_i32(),
                    "held shard has no DR marker; it runs unfenced"
                );
                held.swap_remove(index);
            }
        }
    }
    Ok(())
}

/// The shared startup path. `worker` is the worker's shard assignment,
/// or `None` for a process pin. A worker tolerates a shard it cannot
/// probe. See [`pin_worker_fence`].
#[allow(clippy::type_complexity, clippy::too_many_lines)]
async fn pin_fence(
    mode: super::super::DrFencing,
    slot_prefix: &str,
    targets: Option<(Vec<(ShardId, crate::worker::DbPool)>, ShardId)>,
    fallback_pool: &crate::worker::DbPool,
    worker: Option<&[ShardId]>,
) -> HarvestResult<(
    Option<Vec<(ShardId, crate::worker::DbPool)>>,
    Vec<(ShardId, crate::worker::DbPool)>,
)> {
    let probe_targets: Vec<(ShardId, &crate::worker::DbPool)> = targets.as_ref().map_or_else(
        || vec![(ShardId::UNENCODED, fallback_pool)],
        |(targets, _)| targets.iter().map(|(shard, pool)| (*shard, pool)).collect(),
    );
    // `None` marks a shard this worker could not probe. Only a worker
    // tolerates that; every other caller refuses to start.
    let mut probed: Vec<Option<DrMarkers>> = Vec::with_capacity(probe_targets.len());
    let mut held: Vec<(ShardId, crate::worker::DbPool)> = Vec::new();
    // Shards this process pinned before, keyed by their position. A
    // worker reuses such a pin when its probe fails, so a brief outage
    // does not hold a shard the process already fences. It must probe
    // through the pool that took the pin.
    let mut reused: Vec<(usize, ShardId, ShardGeneration)> = Vec::new();
    // Pinned shards whose probe failed on another pool.
    let mut unproven: Vec<ShardId> = Vec::new();
    for (index, (shard, pool)) in probe_targets.iter().enumerate() {
        if worker.is_some() {
            let once = async {
                let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
                probe_dr_markers(&mut conn, slot_prefix).await
            }
            .await;
            let pinned =
                FenceRegistry::binding(*shard).filter(|(_, pin)| *pin != super::super::HELD);
            match (once, pinned) {
                (Ok(markers), _) => probed.push(Some(markers)),
                (Err(_), Some((resolved, _))) if !pinned_through(resolved, pool) => {
                    probed.push(None);
                    unproven.push(resolved);
                }
                (Err(error), Some((resolved, generation))) => {
                    tracing::warn!(
                        shard_id = resolved.as_i32(),
                        generation = generation.as_i64(),
                        error = %error,
                        "DR marker probe failed; the worker reuses this process's pin"
                    );
                    probed.push(None);
                    reused.push((index, resolved, generation));
                }
                (Err(error), None) => {
                    tracing::warn!(
                        shard_id = shard.as_i32(),
                        error = %error,
                        "DR marker probe failed; the worker holds this shard until it can \
                         probe it"
                    );
                    probed.push(None);
                    held.push((*shard, (*pool).clone()));
                }
            }
        } else {
            probed.push(Some(probe_pool(pool, slot_prefix).await?));
        }
    }
    // This process fences the shard, but nothing proves this pool
    // reaches the pinned database. It can be a logical standby.
    if !unproven.is_empty() {
        return Err(crate::error::HarvestError::Config(format!(
            "this process pins shard(s) {:?}, but this worker cannot probe them, and its \
             pool is not the pool that took the pin. Nothing proves that the pool reaches \
             the pinned database. Refusing to start. Start the worker when the shard is \
             reachable.",
            unproven
                .iter()
                .map(|shard| shard.as_i32())
                .collect::<Vec<_>>()
        )));
    }
    let dr_configured = !reused.is_empty() || probed.iter().flatten().any(DrMarkers::is_dr);
    let fence = mode
        .resolve(dr_configured)
        .map_err(crate::error::HarvestError::Config)?;
    // This process already fences another database. The registry is
    // process-wide, so one process cannot mix fenced and unfenced workers.
    // The check and the reservation are one atomic step.
    // A failed startup drops the reservation, so the mode is free again.
    let reservation =
        FenceRegistry::reserve_mode(fence).map_err(crate::error::HarvestError::Config)?;
    if !fence {
        if !held.is_empty() {
            let default_shard = targets
                .as_ref()
                .map_or(ShardId::UNENCODED, |(_, default)| *default);
            let shards: Vec<ShardId> = held.iter().map(|(shard, _)| *shard).collect();
            FenceRegistry::hold(&shards, default_shard)
                .map_err(|conflict| crate::error::HarvestError::Config(conflict.to_string()))?;
        }
        reservation.keep();
        return Ok((None, held));
    }
    // A shard outside this worker's assignment does not block it. The
    // worker holds that shard, so a cross-shard write there fails closed.
    // An assigned shard, or a worker with no explicit assignment, refuses.
    let assigned_held = held
        .iter()
        .filter(|(shard, _)| match (worker, targets.as_ref()) {
            (Some(assigned), Some(_)) if !assigned.is_empty() => assigned.contains(shard),
            _ => true,
        })
        .count();
    if assigned_held > 0 {
        return Err(crate::error::HarvestError::Config(format!(
            "DR fencing is on, but {assigned_held} assigned shard(s) could not be \
             probed, so they cannot be pinned. Refusing to start rather than run them \
             unfenced."
        )));
    }
    if probed.iter().flatten().any(DrMarkers::is_standby) {
        return Err(crate::error::HarvestError::Config(
            "this database is a DR standby: it has a logical subscription or is in recovery. \
             No Harvest process may write to a standby. Promote it first (runbook step 2), \
             or point this process at the primary."
                .to_string(),
        ));
    }

    let (targets, default_shard) = match targets {
        Some(targets) => targets,
        // The fallback pool was not probed, but the process pin names
        // its shard.
        None if !reused.is_empty() => {
            let shard = reused[0].1;
            (vec![(shard, fallback_pool.clone())], shard)
        }
        None => match probed[0]
            .as_ref()
            .map_or(&[][..], |markers| markers.generation_shards.as_slice())
        {
            [shard] => (vec![(*shard, fallback_pool.clone())], *shard),
            rows => {
                return Err(crate::error::HarvestError::Config(format!(
                    "DR fencing is on, but this process has no shard identity and the \
                     database names {} shards in harvest_shard_generation. Set \
                     WorkerConfig::with_shard_assignments([shard]) or use a sharded pool. \
                     Refusing to start rather than pin a guessed shard.",
                    rows.len()
                )));
            }
        },
    };

    // A shard database holds its own row only. A row for another shard
    // means this process names the database wrongly. Pinning would add a
    // second row, and `harvest dr fence` on the real shard would then
    // fence nothing this process checks.
    //
    // Logical shards that share one pool share one database. A row for
    // any of them is then expected there.
    //
    // A process on one database may share it with processes for other
    // logical shards. Their rows are expected there, so it only warns.
    let single_database = targets
        .iter()
        .all(|(_, pool)| std::ptr::eq(pool.manager(), fallback_pool.manager()));
    for ((shard, pool), markers) in targets.iter().zip(&probed) {
        let Some(markers) = markers else { continue };
        if single_database {
            if !markers.generation_shards.is_empty() && !markers.generation_shards.contains(shard) {
                tracing::warn!(
                    shard_id = shard.as_i32(),
                    rows = ?markers
                        .generation_shards
                        .iter()
                        .map(|s| s.as_i32())
                        .collect::<Vec<_>>(),
                    "this database holds the rows of other logical shards; this process \
                     provisions its own row beside them"
                );
            }
            continue;
        }
        let colocated = |row: &ShardId| {
            targets.iter().any(|(peer, peer_pool)| {
                peer == row && std::ptr::eq(peer_pool.manager(), pool.manager())
            })
        };
        if !markers.generation_shards.is_empty()
            && !markers.generation_shards.contains(shard)
            && !markers.generation_shards.iter().any(colocated)
        {
            return Err(crate::error::HarvestError::Config(format!(
                "this process serves shard {} on a database whose harvest_shard_generation \
                 names shard(s) {:?}. Configure the shard number the operator fences with \
                 `harvest dr fence`. Refusing to start.",
                shard.as_i32(),
                markers
                    .generation_shards
                    .iter()
                    .map(|s| s.as_i32())
                    .collect::<Vec<_>>()
            )));
        }
    }

    let held_shards: Vec<ShardId> = held.iter().map(|(shard, _)| *shard).collect();
    let mut pins = Vec::with_capacity(targets.len());
    for (index, (shard, pool)) in targets.iter().enumerate() {
        if held_shards.contains(shard) {
            continue;
        }
        if let Some((_, _, generation)) = reused.iter().find(|(at, ..)| *at == index) {
            pins.push((*shard, *generation));
            continue;
        }
        let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
        pins.push((*shard, ensure_generation_row(&mut conn, *shard).await?));
    }
    // A database that another process's logical shards share holds
    // their rows too. A claim scan there is not filtered by shard, so
    // this process pins those rows as it finds them. A bump of any of
    // them then stops this process too. Each peer is (row, target).
    //
    // The probe ran before this process provisioned its own rows. A peer
    // that started at the same moment may have provisioned since, so the
    // rows are read again. Of two processes that start together, the
    // later one then pins the earlier one's row, as in a sequential
    // start. A held or unprobed target is skipped.
    let mut peers: Vec<(ShardId, ShardId)> = Vec::new();
    for ((shard, pool), markers) in targets.iter().zip(&probed) {
        if markers.is_none() || held_shards.contains(shard) {
            continue;
        }
        let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
        for row in generation_shard_ids(&mut conn).await? {
            if pins.iter().any(|(pinned, _)| *pinned == row)
                || targets.iter().any(|(target, _)| *target == row)
            {
                continue;
            }
            if let Some(generation) = current_generation(&mut conn, row).await? {
                pins.push((row, generation));
                peers.push((row, *shard));
            }
        }
    }
    // Held first, so the default shard is never briefly unpinned.
    if !held_shards.is_empty() {
        FenceRegistry::hold(&held_shards, default_shard)
            .map_err(|conflict| crate::error::HarvestError::Config(conflict.to_string()))?;
    }
    if let Err(conflict) = FenceRegistry::publish(&pins, default_shard) {
        // This startup fails, so it drops the holds it just added.
        // Otherwise the sentinel stays, and every worker in this process
        // treats the shard as unwritable.
        for shard in &held_shards {
            FenceRegistry::release_held(*shard);
        }
        return Err(crate::error::HarvestError::Config(conflict.to_string()));
    }
    // Logical shards that share one database share one claim scan.
    for (shard, pool) in &targets {
        let group: Vec<ShardId> = targets
            .iter()
            .filter(|(_, peer_pool)| same_pool(peer_pool, pool))
            .map(|(peer, _)| *peer)
            .collect();
        if group[0] != *shard {
            continue;
        }
        let rows = peers
            .iter()
            .filter(|(_, target)| group.contains(target))
            .map(|(row, _)| *row);
        let group: Vec<ShardId> = group.iter().copied().chain(rows).collect();
        if group.len() > 1 {
            FenceRegistry::colocate(&group);
        }
    }
    for (shard, generation) in &pins {
        tracing::info!(
            shard_id = shard.as_i32(),
            generation = generation.as_i64(),
            "pinned shard write-authority generation for cross-region DR fencing"
        );
    }
    let fenced: Vec<_> = targets
        .into_iter()
        .filter(|(shard, _)| !held_shards.contains(shard))
        .collect();
    for (shard, pool) in &fenced {
        record_pin_pool(*shard, pool);
    }
    // A peer row was pinned through the pool of the target that found it.
    // A later worker that targets the peer can then reuse the pin there.
    for (row, target) in &peers {
        if let Some((_, pool)) = fenced.iter().find(|(shard, _)| shard == target) {
            record_pin_pool(*row, pool);
        }
    }
    reservation.keep();
    Ok((Some(fenced), held))
}
