//! The replica of the shared control file (`shared_control`).
//!
//! With a shared control file, one host drives the control Harvest file of
//! the fleet. It is the host that holds the control slot, the default slot
//! of the slot set. The file ships under the epoch of that slot, beside the
//! slot files:
//!
//! ```text
//! <slot fleet base>/control/harvest ◄── ship ── control file (owner)
//!                     │
//!                     └── restore ──► control file (new owner of the slot)
//! ```
//!
//! A new owner of the slot restores the file before it opens it. It
//! restores when its local file is missing, or when its local file is from
//! an older epoch than the replica holds. The ship follows the slot rules:
//! a host that lost the slot ships nothing, and a newer epoch at the
//! replica fences the shipper.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::replication::restore::{self, RestoreError};
use autumn_web::replication::{ReplicationSettings, ReplicationStatus, Replicator, segment};

use super::{
    Hold, REPLICA_ENGINE, Replicas, Shipper, claim_for_close, discard, fence, publish, set_aside,
    ship_until_caught_up, staging_of,
};

/// The folder of the shared control file under the replica base of the
/// slot fleet. A slot key never has this name.
const CONTROL_FOLDER: &str = "control";

/// The shipper of the shared control file, with the key of its slot.
pub(super) struct ControlShip {
    slot: FleetDbKey,
    shipper: Arc<Shipper>,
}

impl Replicas {
    fn control_ship(&self) -> std::sync::MutexGuard<'_, Option<ControlShip>> {
        self.control.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The replica prefix of the shared control file.
    #[must_use]
    pub fn control_root(&self) -> String {
        format!(
            "{}/{CONTROL_FOLDER}/{REPLICA_ENGINE}",
            self.replica.settings.root
        )
    }

    /// Make the shared control file at `path` current before this host
    /// opens it under the epoch `epoch` of the control slot `slot`.
    ///
    /// - A missing file restores from the replica. With no replica, the
    ///   file starts empty, as in a new deployment.
    /// - A file from an older epoch of another owner is replaced.
    ///
    /// It blocks the thread.
    ///
    /// # Errors
    ///
    /// Returns a message when the replica cannot be read, or when a needed
    /// restore fails. The open is then refused, so no stale file serves.
    pub fn prepare_control(
        &self,
        slot: &FleetDbKey,
        path: &Path,
        epoch: u64,
    ) -> Result<(), String> {
        let root = self.control_root();
        let exists = path.exists();
        if exists {
            let stamp = autumn_harvest_sqlite::fleet_epoch::read(path)
                .map_err(|error| format!("cannot read the epoch of {}: {error}", path.display()))?;
            let newest = self.newest_epoch_at(&root)?;
            // An epoch belongs to one owner, so a replica at `epoch` comes
            // from this host.
            if stamp >= epoch || !newest.is_some_and(|newest| newest > stamp && newest != epoch) {
                return Ok(());
            }
        } else {
            // A missing file can leave stray sidecars. They go aside first,
            // so no open starts a new file beside an old WAL.
            set_aside(slot, path)?;
        }
        self.drop_control();
        let plan = match restore::plan(self.destination(), &root, None) {
            Ok(plan) => plan,
            Err(RestoreError::NoReplica { .. }) if !exists => return Ok(()),
            Err(error) => {
                return Err(format!(
                    "cannot plan the restore of the shared control file: {error}"
                ));
            }
        };
        tracing::warn!(
            file = %path.display(),
            epoch,
            "this host holds the control slot: the shared control file is restored from the replica"
        );
        let staging = staging_of(path);
        if let Err(error) = restore::apply(self.destination(), &plan, &staging) {
            discard(&staging);
            return Err(format!("cannot restore the shared control file: {error}"));
        }
        let published = publish(&staging, path, exists);
        discard(&staging);
        published.map_err(|error| format!("cannot publish the shared control file: {error}"))
    }

    /// The newest epoch that any host recorded under `root`.
    pub(super) fn newest_epoch_at(&self, root: &str) -> Result<Option<u64>, String> {
        let listed = self
            .destination()
            .list(&segment::epochs_prefix(root))
            .map_err(|error| format!("cannot read the replica epochs of {root}: {error}"))?;
        Ok(listed
            .iter()
            .filter_map(|marker| segment::parse_epoch_marker_key(root, marker))
            .max())
    }

    /// Ship the open shared control file at `path` under the epoch `epoch`
    /// of the control slot `slot`. Call it after the runtime opened the
    /// file with `SqliteRuntime::open_replicated_fenced`.
    pub fn attach_control(&self, slot: FleetDbKey, path: &Path, epoch: u64) {
        let settings = ReplicationSettings {
            database_path: path.to_path_buf(),
            root: self.control_root(),
            verify_interval: None,
            ..self.replica.settings.clone()
        };
        let status = Arc::new(ReplicationStatus::new(self.destination().describe()));
        let replicator = Replicator::new(settings, Arc::clone(&self.replica.destination), status)
            .with_clock(Arc::clone(&self.clock))
            .with_epoch(Some(epoch));
        let shipper = Arc::new(Shipper {
            replicator: Mutex::new(replicator),
            lock: Mutex::new(None),
            path: path.to_path_buf(),
            epoch: Some(epoch),
            fenced: AtomicBool::new(false),
            retired: AtomicBool::new(false),
        });
        shipper.claim();
        *self.control_ship() = Some(ControlShip { slot, shipper });
    }

    /// One tick of the shared control file. A host that lost the control
    /// slot ships nothing.
    pub(super) fn tick_control(&self) {
        let Some((slot, shipper)) = self
            .control_ship()
            .as_ref()
            .map(|ship| (ship.slot.clone(), Arc::clone(&ship.shipper)))
        else {
            return;
        };
        if shipper.fenced() || shipper.retired.load(Ordering::Acquire) {
            return;
        }
        match self.hold(&slot, shipper.epoch) {
            Hold::Held => {}
            Hold::Lost => {
                fence(&slot, &shipper, "another owner holds the control slot");
                return;
            }
            Hold::Unknown => return,
        }
        if !shipper.claim() {
            return;
        }
        let Ok(mut replicator) = shipper.replicator.try_lock() else {
            return;
        };
        if let Err(error) = replicator.tick() {
            tracing::debug!(%error, "the shared control file replication tick failed");
        }
        if let Some(newest) = replicator.fenced_by() {
            fence(&slot, &shipper, &format!("epoch {newest} took over"));
        }
    }

    /// Ship the shared control file until the replica holds each frame that
    /// it committed. It blocks the thread. A write that waits for the
    /// replica calls it before it answers.
    ///
    /// # Errors
    ///
    /// Returns a message when this host does not hold the control slot at
    /// the epoch of the shipper, or when the ship fails.
    pub fn ship_control_now(&self) -> Result<(), String> {
        let (slot, shipper) = self
            .control_ship()
            .as_ref()
            .map(|ship| (ship.slot.clone(), Arc::clone(&ship.shipper)))
            .ok_or_else(|| "the shared control file has no open replica".to_owned())?;
        if shipper.fenced() || shipper.retired.load(Ordering::Acquire) {
            return Err(format!("{slot}: the control file replica has stopped"));
        }
        match self.hold(&slot, shipper.epoch) {
            Hold::Held => {}
            Hold::Lost => {
                fence(&slot, &shipper, "another owner holds the control slot");
                return Err(format!("{slot}: another owner holds the control slot"));
            }
            Hold::Unknown => {
                return Err(format!(
                    "{slot}: the local lease of the control slot ran out"
                ));
            }
        }
        if !shipper.claim() {
            return Err(format!(
                "{slot}: another process holds the control replicator lock"
            ));
        }
        let (outcome, newest) = {
            let mut replicator = shipper
                .replicator
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let outcome = ship_until_caught_up(&mut replicator, &|| shipper.fenced());
            (outcome, replicator.fenced_by())
        };
        if let Some(newest) = newest {
            fence(&slot, &shipper, &format!("epoch {newest} took over"));
            return Err(format!("{slot}: epoch {newest} took over"));
        }
        outcome.map_err(|error| format!("{slot}: the control file replica ship failed: {error}"))
    }

    /// Ship what the shared control file committed, then stop its shipper.
    /// It blocks the thread. The shutdown calls it.
    pub fn close_control(&self) {
        let Some(ControlShip { slot, shipper }) = self.control_ship().take() else {
            return;
        };
        shipper.retired.store(true, Ordering::Release);
        if !self.may_ship_closed(&slot, &shipper) || !claim_for_close(&shipper) {
            return;
        }
        let mut replicator = shipper
            .replicator
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let outcome = ship_until_caught_up(&mut replicator, &|| shipper.fenced());
        if let Some(newest) = replicator.fenced_by() {
            drop(replicator);
            fence(&slot, &shipper, &format!("epoch {newest} took over"));
            return;
        }
        drop(replicator);
        if let Err(error) = outcome {
            tracing::warn!(%error, "the close-time ship of the shared control file did not catch up: a takeover can lose its last writes");
        }
    }

    /// Refresh the follower copy of the shared control file at `follower`.
    ///
    /// A host that does not drive the shared control file reads this copy.
    /// The refresh restores the newest state of the replica into a staging
    /// file, then puts it in place of the copy. It skips the restore when
    /// the replica has not changed since the last refresh. So a read of the
    /// copy lags the driver by the ship interval and one tick.
    ///
    /// Returns `true` when the copy changed. With no replica yet, it
    /// returns `false` and makes no copy.
    ///
    /// It blocks the thread.
    ///
    /// # Errors
    ///
    /// Returns a message when the replica cannot be read, or when the
    /// restore fails. The old copy then stays.
    pub fn refresh_control_follower(&self, follower: &Path) -> Result<bool, String> {
        let plan = match restore::plan(self.destination(), &self.control_root(), None) {
            Ok(plan) => plan,
            Err(RestoreError::NoReplica { .. }) => return Ok(false),
            Err(error) => {
                return Err(format!(
                    "cannot plan the follower copy of the shared control file: {error}"
                ));
            }
        };
        let mut last = self.follower.lock().unwrap_or_else(PoisonError::into_inner);
        if follower.exists() && last.as_ref() == Some(&plan) {
            return Ok(false);
        }
        let staging = staging_of(follower);
        if let Err(error) = restore::apply(self.destination(), &plan, &staging) {
            discard(&staging);
            return Err(format!(
                "cannot restore the follower copy of the shared control file: {error}"
            ));
        }
        let published = publish(&staging, follower, true);
        discard(&staging);
        published.map_err(|error| {
            format!("cannot publish the follower copy of the shared control file: {error}")
        })?;
        *last = Some(plan);
        drop(last);
        Ok(true)
    }

    /// Stop the shipper of the shared control file without a ship. A
    /// restore replaces the file next, or this host lost the control slot.
    pub fn drop_control(&self) {
        let ship = self.control_ship().take();
        if let Some(ship) = ship {
            ship.shipper.fenced.store(true, Ordering::Release);
        }
    }
}
