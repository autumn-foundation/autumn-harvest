//! The process-global fence registry and its pin conflicts.

use std::collections::BTreeMap;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::types::ShardId;

use super::ShardGeneration;

/// The generations this process pinned at startup, one per shard.
static PINNED: RwLock<Option<Pinned>> = RwLock::new(None);

/// Whether a worker must skip writes to `shard` (issue #1823).
///
/// A held shard may be an unpromoted logical standby, so no worker task
/// writes there until the resolver releases it. `None` names a single-pool
/// worker's database, which resolves through the default shard. With no
/// fence on, this is one atomic load.
#[must_use]
pub fn shard_writes_held(shard: Option<ShardId>) -> bool {
    FenceRegistry::is_held(shard.unwrap_or(ShardId::UNENCODED))
}

/// One worker's reservation of fenced or unfenced mode (issue #1823). See
/// [`FenceRegistry::reserve_mode`].
///
/// A startup that fails drops the reservation, and the drop gives the mode
/// back. Each reservation counts on its own. A failed startup therefore
/// never frees a mode that another worker still holds. A worker that starts
/// calls [`Self::keep`].
#[derive(Debug)]
#[must_use = "dropping a reservation gives the mode back"]
pub struct ModeReservation {
    fenced: bool,
    kept: bool,
}

impl ModeReservation {
    /// Keep the mode for the life of the process.
    pub fn keep(mut self) {
        self.kept = true;
    }
}

impl Drop for ModeReservation {
    fn drop(&mut self) {
        if !self.kept {
            FenceRegistry::release_mode(self.fenced);
        }
    }
}

/// The sentinel a held shard is pinned to (issue #1823). No row holds it,
/// so the claim gate selects nothing and the persist assert fails closed.
pub(super) const HELD: ShardGeneration = ShardGeneration(i64::MIN);

/// Fast, lock-free "is fencing on at all" gate.
///
/// Every persist consults this. Keeping it an atomic means a deployment that
/// never enables DR pays one acquire load per persist rather than an `RwLock`
/// acquisition.
static ENABLED: AtomicBool = AtomicBool::new(false);

/// The shutdown tokens of the workers in this process (issue #1823). See
/// [`FenceRegistry::register_worker_shutdown`].
static WORKER_SHUTDOWNS: std::sync::Mutex<Vec<tokio_util::sync::CancellationToken>> =
    std::sync::Mutex::new(Vec::new());

#[derive(Debug, Default)]
pub(super) struct Pinned {
    generations: BTreeMap<i32, ShardGeneration>,
    default_shard: Option<ShardId>,
    /// How many holders each held shard has (issue #1823). Two workers in one
    /// process can hold the same shard. The sentinel goes only when the last
    /// one releases it.
    holders: BTreeMap<i32, usize>,
    /// The other pinned shards that share each shard's database (issue
    /// #1823). A claim scan there is not filtered by shard, so it checks
    /// them all.
    colocated: BTreeMap<i32, Vec<i32>>,
    /// How many workers in this process reserved unfenced mode (issue
    /// #1823). A later pin would apply to their databases too, so a fenced
    /// worker then refuses to start.
    unfenced_workers: usize,
    /// How many workers in this process reserved fenced mode (issue #1823).
    fenced_workers: usize,
    /// Whether this process found one of its pins superseded (issue #1823).
    /// Shutdown then skips its database bookkeeping. Another region owns
    /// those rows now.
    fenced_out: bool,
}

/// A [`FenceRegistry::publish`] rejected because the shard is already pinned at
/// a different generation.
///
/// The fencing unit is the process: a worker started after a fence must not be
/// able to re-authorize a worker the fence already stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PinConflict {
    /// The shard whose pin was already set.
    pub shard_id: i32,
    /// The generation this process is already pinned to.
    pub pinned: i64,
    /// The generation the rejected publish tried to install.
    pub attempted: i64,
}

impl std::fmt::Display for PinConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "shard {} is already pinned to generation {} in this process; refusing to re-pin it \
             to {}. A process cannot host workers at two different write-authority epochs — \
             re-pinning would hand authority back to a worker the fence already stopped. Restart \
             the process.",
            self.shard_id, self.pinned, self.attempted
        )
    }
}

/// A [`FenceRegistry::set_default_shard`] rejected because this process is
/// already pinned to a different default shard.
///
/// Same shape as [`PinConflict`], one level up. The default shard resolves
/// every [`ShardId::UNENCODED`] execution id. Two workers in one process
/// disagreeing about it is the same "write once per process" hazard as a
/// generation conflict (finding 13).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DefaultShardConflict {
    /// The default shard this process is already pinned to.
    pub pinned: i32,
    /// The default shard the rejected call tried to install.
    pub attempted: i32,
}

impl std::fmt::Display for DefaultShardConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "this process is already pinned to default shard {}; refusing to re-pin the \
             default shard to {}. A process cannot resolve UNENCODED execution ids to two \
             different shards. Restart the process.",
            self.pinned, self.attempted
        )
    }
}

/// A [`FenceRegistry::publish`] rejected: either a shard's generation
/// conflicted, or the default shard did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishConflict {
    /// A shard's generation conflicted with one already pinned.
    Generation(PinConflict),
    /// The default shard conflicted with one already pinned.
    DefaultShard(DefaultShardConflict),
}

impl std::fmt::Display for PublishConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Generation(conflict) => write!(f, "{conflict}"),
            Self::DefaultShard(conflict) => write!(f, "{conflict}"),
        }
    }
}

impl From<PinConflict> for PublishConflict {
    fn from(conflict: PinConflict) -> Self {
        Self::Generation(conflict)
    }
}

impl From<DefaultShardConflict> for PublishConflict {
    fn from(conflict: DefaultShardConflict) -> Self {
        Self::DefaultShard(conflict)
    }
}

/// Process-global record of the write-authority epoch this process pinned for
/// each shard.
///
/// Populated once by the worker at startup (before its first poll) and never
/// mutated afterwards. **A worker must never re-read and adopt a newer
/// generation**. Adopting is exactly the split-brain the epoch prevents. So
/// only a fleet restart resolves a bump. That asymmetry is the whole
/// mechanism, and it makes this a pin, not a cache.
///
/// Global, not threaded through call sites, because the persist assert must
/// reach 100+ `store::append_events*` call sites. [`crate::chaos`] uses the
/// same shape for its injection state.
pub struct FenceRegistry;

impl FenceRegistry {
    /// Pin `shard` at `generation` for the lifetime of this process.
    ///
    /// Conflict-checked exactly like [`Self::publish`] (finding 3):
    /// re-pinning an already-pinned shard to a *different* generation is
    /// refused rather than silently overwriting it. Without this check a
    /// worker started after a fence could call this directly. It could then
    /// hand write authority back to a worker the fence already stopped — the
    /// same split-brain [`Self::publish`]'s conflict check exists to prevent.
    /// Re-registering the *same* generation is fine and idempotent.
    ///
    /// # Errors
    ///
    /// Returns [`PinConflict`] when `shard` is already pinned at a different
    /// generation. Nothing is mutated.
    pub fn register(shard: ShardId, generation: ShardGeneration) -> Result<(), PinConflict> {
        {
            let mut guard = PINNED
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let pinned = guard.get_or_insert_with(Pinned::default);
            if let Some(existing) = pinned.generations.get(&shard.as_i32())
                && *existing != generation
            {
                let conflict = PinConflict {
                    shard_id: shard.as_i32(),
                    pinned: existing.as_i64(),
                    attempted: generation.as_i64(),
                };
                drop(guard);
                return Err(conflict);
            }
            pinned.generations.insert(shard.as_i32(), generation);
            // Stored under the write lock, after the map. A reader that sees
            // `true` then waits on the lock, so it never finds an empty
            // registry. A release cannot clear the flag between the two steps.
            ENABLED.store(true, Ordering::Release);
            drop(guard);
        }
        Ok(())
    }

    /// Publish a complete set of pins in **one** write.
    ///
    /// The whole registry becomes visible at once, default shard included.
    /// [`Self::register`] plus a trailing [`Self::set_default_shard`] is not
    /// equivalent. A startup that failed partway through that sequence left
    /// `ENABLED` true with a partial map and *no* default shard. Then
    /// [`Self::expected`] returns `None` for [`ShardId::UNENCODED`]. Every
    /// pre-sharding execution id in the process then persists **unfenced**.
    /// A worker pins every shard it can reach or none of them, so it publishes
    /// once.
    ///
    /// # A pin is immutable once published
    ///
    /// Publishing a *different* generation for a shard this process has already
    /// pinned is **refused**. That refusal makes the "never adopt a newer
    /// epoch" invariant structural, not only documented.
    ///
    /// Without it, a process hosting more than one worker had a hole straight
    /// through the fence. A worker started *after* a fence would publish the
    /// new generation and overwrite the shared pin. The already-running worker
    /// is the one the fence was for. It would read the replacement in its claim
    /// gate and its persist assert, and silently **regain write authority**. It
    /// would go on appending to a history another region owns. That is exactly
    /// the split-brain this module exists to prevent.
    ///
    /// So the fencing unit is the **process**, not the worker, and the error
    /// says so. A process cannot host workers at two different epochs, and the
    /// remedy is to restart it. Re-publishing the *same* generation is fine and
    /// idempotent. That is two workers covering the same shards at the same
    /// epoch, which is ordinary.
    ///
    /// # Errors
    ///
    /// Returns the conflicting generation or default shard when either is
    /// already pinned to a different value. Finding 13 covers the default
    /// shard: it is validated in the same pre-flight pass as the
    /// generations, so a rejected publish mutates neither. The caller must
    /// refuse to start; nothing is published.
    pub fn publish(
        pins: &[(ShardId, ShardGeneration)],
        default_shard: ShardId,
    ) -> Result<(), PublishConflict> {
        {
            let mut guard = PINNED
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let pinned = guard.get_or_insert_with(Pinned::default);

            // Validate every pin AND the default shard BEFORE mutating
            // anything, so a rejected publish leaves the running workers'
            // registry exactly as it was.
            for (shard, generation) in pins {
                if let Some(existing) = pinned.generations.get(&shard.as_i32())
                    && *existing != *generation
                {
                    let conflict = PinConflict {
                        shard_id: shard.as_i32(),
                        pinned: existing.as_i64(),
                        attempted: generation.as_i64(),
                    };
                    drop(guard);
                    return Err(conflict.into());
                }
            }
            if let Some(existing) = pinned.default_shard
                && existing != default_shard
            {
                let conflict = DefaultShardConflict {
                    pinned: existing.as_i32(),
                    attempted: default_shard.as_i32(),
                };
                drop(guard);
                return Err(conflict.into());
            }

            for (shard, generation) in pins {
                pinned.generations.insert(shard.as_i32(), *generation);
            }
            pinned.default_shard = Some(default_shard);
            // Stored under the write lock, after the map AND the default
            // shard. A reader that observes `is_enabled()` then waits on the
            // lock, so it never finds a half-built registry.
            ENABLED.store(true, Ordering::Release);
            drop(guard);
        }
        Ok(())
    }

    /// Hold `shards`: pin each to a sentinel generation that no row holds
    /// (issue #1823).
    ///
    /// A worker holds a shard it could not probe at startup. The claim gate
    /// then selects nothing on it, and the persist assert fails closed. A
    /// shard this process already pinned keeps its pin. Each call adds one
    /// holder to each held shard; [`Self::release_held`] removes one.
    ///
    /// # Errors
    ///
    /// The default shard conflicts with one already pinned.
    pub fn hold(shards: &[ShardId], default_shard: ShardId) -> Result<(), PublishConflict> {
        // One write lock covers the check, the sentinel and the holder count.
        // A release between two locks could drop the sentinel before the new
        // holder was counted, and leave an unprobed shard unfenced.
        let mut guard = PINNED
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let pinned = guard.get_or_insert_with(Pinned::default);
        if let Some(existing) = pinned.default_shard
            && existing != default_shard
        {
            let conflict = DefaultShardConflict {
                pinned: existing.as_i32(),
                attempted: default_shard.as_i32(),
            };
            drop(guard);
            return Err(conflict.into());
        }
        pinned.default_shard = Some(default_shard);
        // Stored before the sentinel, under the write lock. A reader that
        // sees `true` waits on the lock, so it finds the sentinel.
        if !shards.is_empty() || !pinned.generations.is_empty() {
            ENABLED.store(true, Ordering::Release);
        }
        for shard in shards {
            let key = shard.as_i32();
            // A shard this process already pinned keeps its real pin.
            let generation = *pinned.generations.entry(key).or_insert(HELD);
            if generation == HELD {
                *pinned.holders.entry(key).or_insert(0) += 1;
            }
        }
        drop(guard);
        Ok(())
    }

    /// Remove one holder from a held shard (issue #1823). When the last
    /// holder goes, the shard runs unfenced.
    ///
    /// Only a sentinel pin is removed. A real pin is fixed for the life of the
    /// process, so this never touches one.
    pub fn release_held(shard: ShardId) {
        let mut guard = PINNED
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let empty = guard.as_mut().is_none_or(|pinned| {
            let key = shard.as_i32();
            let remaining = pinned.holders.get_mut(&key).map_or(0, |count| {
                *count = count.saturating_sub(1);
                *count
            });
            if remaining == 0 {
                pinned.holders.remove(&key);
                if pinned.generations.get(&key) == Some(&HELD) {
                    pinned.generations.remove(&key);
                }
            }
            pinned.generations.is_empty()
        });
        // Stored under the write lock. A publisher waits on the lock, so its
        // `true` always lands after this `false` and never before it.
        if empty {
            ENABLED.store(false, Ordering::Release);
        }
        drop(guard);
    }

    /// Whether this process pins any shard to a real generation.
    #[must_use]
    pub fn has_real_pin() -> bool {
        if !Self::is_enabled() {
            return false;
        }
        let guard = PINNED
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let found = guard
            .as_ref()
            .is_some_and(|pinned| pinned.generations.values().any(|pin| *pin != HELD));
        drop(guard);
        found
    }

    /// Whether `shard` is held: pinned to the sentinel, waiting for a probe.
    #[must_use]
    pub fn is_held(shard: ShardId) -> bool {
        Self::expected(shard) == Some(HELD)
    }

    /// Set the shard that [`ShardId::UNENCODED`] execution ids resolve to.
    ///
    /// Execution ids minted before sharding carry no shard bits. They still
    /// live in a real database and must still be fenced, so they resolve to
    /// the pool's default shard exactly as [`crate::shard::ShardedDbPool`]
    /// routes them.
    ///
    /// Conflict-checked like [`Self::publish`] (finding 13):
    /// re-pinning an already-pinned default shard to a *different* shard is
    /// refused. Two workers in one process could otherwise disagree about
    /// the default shard. The later one would then silently redirect every
    /// `UNENCODED` execution id the earlier one resolves. That is a
    /// spurious fence, or a check against the wrong epoch. Re-setting the
    /// *same* default shard is fine and idempotent.
    ///
    /// # Errors
    ///
    /// Returns [`DefaultShardConflict`] when the default shard is already
    /// pinned to a different value. Nothing is mutated.
    pub fn set_default_shard(shard: ShardId) -> Result<(), DefaultShardConflict> {
        let mut guard = PINNED
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let pinned = guard.get_or_insert_with(Pinned::default);
        if let Some(existing) = pinned.default_shard
            && existing != shard
        {
            let conflict = DefaultShardConflict {
                pinned: existing.as_i32(),
                attempted: shard.as_i32(),
            };
            drop(guard);
            return Err(conflict);
        }
        pinned.default_shard = Some(shard);
        drop(guard);
        Ok(())
    }

    /// The generation pinned for `shard`, or `None` when this shard is not
    /// fenced.
    #[must_use]
    pub fn expected(shard: ShardId) -> Option<ShardGeneration> {
        if !Self::is_enabled() {
            return None;
        }
        let guard = PINNED
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let found = guard.as_ref().and_then(|pinned| {
            let key = if shard.is_unencoded() {
                pinned.default_shard?.as_i32()
            } else {
                shard.as_i32()
            };
            pinned.generations.get(&key).copied()
        });
        drop(guard);
        found
    }

    /// The `(shard, generation)` this process is pinned to for `shard`, in one
    /// lock acquisition.
    ///
    /// The claim hot path's entry point. Resolving the shard and reading its
    /// generation separately would take the read lock twice and put the
    /// `UNENCODED` → default-shard rule in two modules.
    #[must_use]
    pub fn binding(shard: ShardId) -> Option<(ShardId, ShardGeneration)> {
        if !Self::is_enabled() {
            return None;
        }
        let guard = PINNED
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let found = guard.as_ref().and_then(|pinned| {
            let resolved = if shard.is_unencoded() {
                pinned.default_shard?
            } else {
                shard
            };
            pinned
                .generations
                .get(&resolved.as_i32())
                .map(|g| (resolved, *g))
        });
        drop(guard);
        found
    }

    /// Record that this process lost write authority (issue #1823). The
    /// sampler calls it before it stops the worker.
    ///
    /// The pins are process-wide, so every worker in this process stops:
    /// each registered shutdown token is cancelled. See
    /// [`Self::register_worker_shutdown`].
    pub fn mark_fenced_out() {
        let mut guard = PINNED
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get_or_insert_with(Pinned::default).fenced_out = true;
        drop(guard);
        let tokens = WORKER_SHUTDOWNS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for token in tokens.iter() {
            token.cancel();
        }
        drop(tokens);
    }

    /// Register a worker's shutdown token (issue #1823). When this process
    /// is fenced out, every registered worker stops, not only the one whose
    /// sampler saw the bump. A token registered after that is cancelled at
    /// once. An activity heartbeat flusher registers its stop token too,
    /// because it outlives a drain.
    pub fn register_worker_shutdown(token: &tokio_util::sync::CancellationToken) {
        let mut tokens = WORKER_SHUTDOWNS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        tokens.retain(|known| !known.is_cancelled());
        tokens.push(token.clone());
        drop(tokens);
        if Self::is_fenced_out() {
            token.cancel();
        }
    }

    /// Whether this process lost write authority (issue #1823). Shutdown
    /// writes check it and skip, because another region owns the rows.
    #[must_use]
    pub fn is_fenced_out() -> bool {
        if !Self::is_enabled() {
            return false;
        }
        let guard = PINNED
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let found = guard.as_ref().is_some_and(|pinned| pinned.fenced_out);
        drop(guard);
        found
    }

    /// Reserve fenced or unfenced mode for a starting worker (issue #1823).
    ///
    /// The registry is process-wide, so one process cannot run fenced and
    /// unfenced workers side by side. The check and the reservation happen
    /// under one write lock, so two workers that start at once cannot both
    /// pass the check. A worker that starts keeps its reservation for the
    /// life of the process. A startup that fails drops it, and the mode is
    /// free again. See [`ModeReservation`].
    ///
    /// # Errors
    ///
    /// A message for the operator when the process already runs a worker in
    /// the other mode.
    pub fn reserve_mode(fenced: bool) -> Result<ModeReservation, String> {
        let mut guard = PINNED
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let pinned = guard.get_or_insert_with(Pinned::default);
        let refusal = if fenced && pinned.unfenced_workers > 0 {
            Some(
                "this process already runs a worker whose databases carry no DR marker. The \
                 fence registry is process-wide, so pinning DR shards now would check that \
                 worker's writes against another database. Run this worker in its own \
                 process, or set DrFencing::Enabled on both.",
            )
        } else if !fenced
            && (pinned.fenced_workers > 0 || pinned.generations.values().any(|pin| *pin != HELD))
        {
            Some(
                "this process already pins DR shard generations, but this worker's databases \
                 carry no DR marker. The fence registry is process-wide, so the worker would \
                 check its writes against another database's pins. Run it in its own process, \
                 or set DrFencing::Enabled to fence its databases too.",
            )
        } else {
            None
        };
        if refusal.is_none() {
            if fenced {
                pinned.fenced_workers += 1;
            } else {
                pinned.unfenced_workers += 1;
            }
        }
        drop(guard);
        refusal.map_or_else(
            || {
                Ok(ModeReservation {
                    fenced,
                    kept: false,
                })
            },
            |message| Err(message.to_string()),
        )
    }

    /// Give back one reservation of `fenced` mode. See [`ModeReservation`].
    fn release_mode(fenced: bool) {
        let mut guard = PINNED
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(pinned) = guard.as_mut() {
            let count = if fenced {
                &mut pinned.fenced_workers
            } else {
                &mut pinned.unfenced_workers
            };
            *count = count.saturating_sub(1);
        }
        drop(guard);
    }

    /// Record that `shards` share one database (issue #1823).
    ///
    /// A claim on one of them then checks the pins of all of them. See
    /// [`Self::claim_bindings`].
    pub fn colocate(shards: &[ShardId]) {
        let mut guard = PINNED
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let pinned = guard.get_or_insert_with(Pinned::default);
        for shard in shards {
            let peers = pinned.colocated.entry(shard.as_i32()).or_default();
            for peer in shards {
                if peer != shard && !peers.contains(&peer.as_i32()) {
                    peers.push(peer.as_i32());
                }
            }
        }
        drop(guard);
    }

    /// The pins a claim on `shard` checks (issue #1823): the shard's own
    /// [`Self::binding`], then each pinned shard colocated with it.
    ///
    /// `None` when `shard` itself is not pinned.
    #[must_use]
    pub fn claim_bindings(shard: ShardId) -> Option<Vec<(ShardId, ShardGeneration)>> {
        if !Self::is_enabled() {
            return None;
        }
        let guard = PINNED
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let found = guard.as_ref().and_then(|pinned| {
            let resolved = if shard.is_unencoded() {
                pinned.default_shard?
            } else {
                shard
            };
            let own = *pinned.generations.get(&resolved.as_i32())?;
            let mut bindings = vec![(resolved, own)];
            for peer in pinned
                .colocated
                .get(&resolved.as_i32())
                .map_or(&[][..], Vec::as_slice)
            {
                if let Some(generation) = pinned.generations.get(peer) {
                    bindings.push((ShardId::new(*peer), *generation));
                }
            }
            Some(bindings)
        });
        drop(guard);
        found
    }

    /// The shard whose fencing row backs `shard`, resolving
    /// [`ShardId::UNENCODED`] through the default shard.
    #[must_use]
    pub fn resolve_shard(shard: ShardId) -> Option<ShardId> {
        if !shard.is_unencoded() {
            return Some(shard);
        }
        let guard = PINNED
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let found = guard.as_ref().and_then(|p| p.default_shard);
        drop(guard);
        found
    }

    /// Whether any shard is fenced in this process.
    ///
    /// The hot-path gate: `false` means every fencing check compiles down to
    /// this single acquire load.
    #[must_use]
    pub fn is_enabled() -> bool {
        ENABLED.load(Ordering::Acquire)
    }

    /// Every pinned `(shard, generation)` pair, for diagnostics and the admin
    /// surface.
    #[must_use]
    pub fn snapshot() -> Vec<(ShardId, ShardGeneration)> {
        let guard = PINNED
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let snapshot = guard.as_ref().map_or_else(Vec::new, |p| {
            p.generations
                .iter()
                .map(|(k, v)| (ShardId::new(*k), *v))
                .collect()
        });
        drop(guard);
        snapshot
    }

    /// Drop every pin, returning the process to the unfenced default.
    ///
    /// For tests and for a CLI process that pinned a generation only to run one
    /// command. A *worker* must never call this: see the type docs.
    pub fn clear() {
        {
            let mut guard = PINNED
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *guard = None;
            ENABLED.store(false, Ordering::Release);
            drop(guard);
        }
    }
}
