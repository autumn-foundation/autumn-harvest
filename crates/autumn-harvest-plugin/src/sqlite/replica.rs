//! The replica of each tenant Harvest file.
//!
//! Fleet replication ships `acme.db`. This module ships `acme.harvest.db`
//! under the same tenant prefix, with the same engine, destination and
//! epoch. A takeover then restores the runs of the tenant with its data.
//!
//! ```text
//! <base>/fleet/tenant/<id>/generations/..           the tenant database
//! <base>/fleet/tenant/<id>/harvest/generations/..   its Harvest file
//! ```
//!
//! Slot mode ships each slot Harvest file in the same way. The slot fleet
//! `harvest` installs its own fleet replication, under the base
//! `<base>/fleets/harvest`. So a slot file ships under the epoch of its
//! slot, and a host that takes the slot over restores the file. See
//! [`TenantReplica::for_fleet`].
//!
//! The fleet purge lists `<base>/fleet/tenant/<id>/` and the delete marker
//! sits there. So one tombstone covers both files, and one purge removes
//! both. The fleet restore reads `generations/` and `epochs/` of the tenant
//! prefix only, so it never reads a Harvest key.
//!
//! The Harvest file records the identity of its tenant database file. A
//! restore, a re-create or an import of the database gives a new file, and
//! so a new identity. The next open then makes the Harvest file follow it.
//!
//! A restore target also names the database file that it belongs to. It
//! applies only while that file is current, so a later restore of the
//! database supersedes it. `resolve_target` holds the rule.
//!
//! ```text
//! on_open   ─► restore or replace the file ─► open it ─► raise its epoch
//!              ─► record the database identity ─► attach a shipper
//! loop      ─► each tick: check the ownership epoch, then ship
//! on_close  ─► ship until caught up, or park the shipper and retry
//! release   ─► drop a parked shipper, write or bind the restore target
//! on_delete ─► forget the tenant
//! ```
//!
//! Autumn ADR 0040 plans a destination for a lifecycle hook, scoped to
//! `<key prefix>/<engine name>/`. This module uses that layout now, on the
//! public parts of autumn-web 0.12.

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use autumn_web::db::fleet::DatabaseFleet;
use autumn_web::db::fleet_replication::{FleetReplication, replica_root};
use autumn_web::db::fleet_tombstones::restore_allowed;
use autumn_web::fleet_layout::{FleetDbKey, FleetName, replica_base};
use autumn_web::replication::restore::{self, RestoreError, RestorePlan};
use autumn_web::replication::{
    ReplicaDestination, ReplicationSettings, ReplicationStatus, Replicator, TickReport, segment,
};
use autumn_web::time::ClockSource;
use jiff::Timestamp;

/// The engine name of the Harvest file under the prefix of its tenant.
pub const REPLICA_ENGINE: &str = "harvest";

mod control;

/// The sync intervals without a ship after which the health of a fleet
/// replication that the plugin builds turns down.
const LAG_ALERT_SYNCS: u32 = 3;

/// Most ticks that a close-time ship takes. One tick ships one segment.
const FINAL_SHIP_MAX_TICKS: usize = 64;

/// The longest that a close waits for another process to free the lock.
const CLAIM_WAIT: Duration = Duration::from_secs(2);

/// The pause between two claims at a close.
const CLAIM_POLL: Duration = Duration::from_millis(25);

/// The pause of the loop between two checks of its stop flag.
const STOP_POLL: Duration = Duration::from_millis(100);

/// The pause between two flush passes at shutdown.
const FLUSH_RETRY: Duration = Duration::from_millis(100);

/// The SQLite sidecars of a database file.
const SIDECARS: [&str; 3] = ["-wal", "-shm", "-journal"];

/// The suffix of the file that holds the tenant database identity.
pub const IDENTITY_SUFFIX: &str = ".tenant-db";

/// The suffix of the file that holds the target of a tenant restore.
pub const TARGET_SUFFIX: &str = ".restore-target";

/// The suffix of the lock around each change of the restore target.
const TARGET_LOCK_SUFFIX: &str = ".restore-target.lock";

/// The suffix of the lock held while a file is published.
const PUBLISH_LOCK_SUFFIX: &str = ".publish.lock";

/// The text of a restore target that asks for the latest state.
const LATEST: &str = "latest";

/// The text of a missing database file, or of no previous target.
const NONE: &str = "-";

/// The replica prefix of the Harvest file of `key`, under the replication
/// root `base`.
///
/// ```rust,ignore
/// // "app/prod/fleet/tenant/<id>/harvest"
/// let root = tenant_harvest_replica_root("app/prod", &key);
/// ```
#[must_use]
pub fn tenant_harvest_replica_root(base: &str, key: &FleetDbKey) -> String {
    format!("{}/{REPLICA_ENGINE}", replica_root(base, key))
}

/// Where the tenant Harvest files ship.
///
/// Give it the destination and the settings that the fleet replication
/// uses. `settings.root` is the replication root. Each tenant file ships
/// under [`tenant_harvest_replica_root`]. The plugin ignores
/// `database_path` and `verify_interval`.
///
/// The plugin builds one from `[replication]` when the fleet replicates.
/// Pass one to `HarvestPlugin::sqlite_tenant_replica` to set it in code.
#[derive(Clone)]
pub struct TenantReplica {
    destination: Arc<dyn ReplicaDestination>,
    settings: ReplicationSettings,
    /// Whether each write waits for its WAL frames to reach the replica
    /// before the call answers. See [`TenantReplica::ship_before_ack`].
    ship_before_ack: bool,
    /// Whether the hosts share one control Harvest file. See
    /// [`TenantReplica::share_control`].
    shared_control: bool,
}

impl std::fmt::Debug for TenantReplica {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantReplica")
            .field("destination", &self.destination.describe())
            .field("root", &self.settings.root)
            .field("ship_before_ack", &self.ship_before_ack)
            .field("shared_control", &self.shared_control)
            .finish_non_exhaustive()
    }
}

impl TenantReplica {
    /// Ship to `destination`, under the replication root `settings.root`.
    #[must_use]
    pub fn new(destination: Arc<dyn ReplicaDestination>, settings: ReplicationSettings) -> Self {
        Self {
            destination,
            settings,
            ship_before_ack: false,
            shared_control: false,
        }
    }

    /// Hold the answer of each write until its WAL frames reach the replica.
    ///
    /// Without it, a file ships on the sync interval. A takeover across
    /// hosts then loses up to `rpo_secs` of acknowledged writes. With it, a
    /// write answers only after the replica holds it. So a takeover loses no
    /// acknowledged write, as on Postgres. Each write then waits for one
    /// upload. A ship that fails answers `503`: the write is in the local
    /// file, but a takeover can lose it, so the client retries. It is off by
    /// default. `[harvest.sqlite] ship_before_ack = true` turns it on too.
    #[must_use]
    pub const fn ship_before_ack(mut self, on: bool) -> Self {
        self.ship_before_ack = on;
        self
    }

    /// Whether each write waits for the replica. See
    /// [`Self::ship_before_ack`].
    #[must_use]
    pub const fn ships_before_ack(&self) -> bool {
        self.ship_before_ack
    }

    /// Share one control Harvest file between the hosts of a slot fleet.
    ///
    /// The host that holds the control slot, the default slot, drives the
    /// control file. The file ships to this replica under the epoch of that
    /// slot. A new owner of the slot restores the file before it drives it.
    /// Without it, each host drives the control file of its own volume. It
    /// is off by default. `[harvest.sqlite] shared_control = true` turns it
    /// on too. It needs slot mode and `[database.fleet.ownership]`.
    #[must_use]
    pub const fn share_control(mut self, on: bool) -> Self {
        self.shared_control = on;
        self
    }

    /// Whether the hosts share one control file. See
    /// [`Self::share_control`].
    #[must_use]
    pub const fn shares_control(&self) -> bool {
        self.shared_control
    }

    /// The replication root that each tenant prefix hangs off.
    #[must_use]
    pub fn root(&self) -> &str {
        &self.settings.root
    }

    /// The replica prefix of the Harvest file of `key`.
    #[must_use]
    pub fn root_for(&self, key: &FleetDbKey) -> String {
        tenant_harvest_replica_root(&self.settings.root, key)
    }

    /// This replica under the replica base of the named fleet `name`. Core
    /// ships a named fleet there, so its keys never meet the keys of the app
    /// fleet.
    pub(crate) fn for_fleet(&self, name: &FleetName) -> Self {
        let mut settings = self.settings.clone();
        settings.root = replica_base(&settings.root, Some(name));
        Self {
            destination: Arc::clone(&self.destination),
            settings,
            ship_before_ack: self.ship_before_ack,
            shared_control: self.shared_control,
        }
    }

    /// A fleet replication to this replica.
    ///
    /// The plugin builds the slot fleet, so app code cannot install its
    /// replication. The plugin builds it from this replica. Its health turns
    /// down after [`LAG_ALERT_SYNCS`] sync intervals without a ship.
    pub(crate) fn fleet_replication(
        &self,
        restore_missing: bool,
        clock: Arc<dyn ClockSource>,
    ) -> FleetReplication {
        FleetReplication::new(
            Arc::clone(&self.destination),
            self.settings.clone(),
            self.settings.sync_interval.saturating_mul(LAG_ALERT_SYNCS),
            restore_missing,
            clock,
        )
    }
}

/// What this host knows about its range of a tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hold {
    /// This host holds the range at the epoch of the file.
    Held,
    /// This host holds the range at another epoch, so another owner came.
    Lost,
    /// The local lease ran out. A renewal can bring it back.
    Unknown,
}

/// The replicator of one open Harvest file.
struct Shipper {
    replicator: Mutex<Replicator>,
    /// The OS lock `<file>.replicator.lock`. One process ships a file.
    lock: Mutex<Option<File>>,
    path: PathBuf,
    /// The ownership epoch that the file opened under.
    epoch: Option<u64>,
    /// Set once the shipper must ship nothing more.
    fenced: AtomicBool,
    /// Set when the tenant closes. A tick that took the shipper before the
    /// close then ships nothing.
    retired: AtomicBool,
}

impl Shipper {
    /// Take the replicator lock. `true` when this process holds it.
    fn claim(&self) -> bool {
        let mut lock = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        if lock.is_none() {
            *lock = self.try_lock_file();
        }
        lock.is_some()
    }

    /// Take the OS lock, or `None` when another process holds it.
    fn try_lock_file(&self) -> Option<File> {
        let opened = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(suffixed(&self.path, ".replicator.lock"));
        match opened {
            Ok(file) => file.try_lock().is_ok().then_some(file),
            Err(error) => {
                tracing::warn!(file = %self.path.display(), %error, "cannot open the Harvest replicator lock");
                None
            }
        }
    }

    fn replicator(&self) -> MutexGuard<'_, Replicator> {
        self.replicator
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }
}

/// A `HarvestFleet::restore` call in flight.
struct Requested {
    target: Target,
    /// The pending entry that the last release of this restore wrote.
    written: Option<Entry>,
    /// Set once a release ran for this restore, even when its write failed.
    released: bool,
    /// Set once the fleet restore returned. A later release is not ours.
    returned: bool,
}

/// What the replica holds for a restore request.
enum Planned {
    /// A generation to restore.
    Plan(Box<RestorePlan>),
    /// The replica has no file.
    NoReplica,
    /// The replica no longer reaches the requested time.
    TooOld(String),
}

/// The shippers of the open tenant Harvest files.
pub struct Replicas {
    replica: TenantReplica,
    clock: Arc<dyn ClockSource>,
    fleet: DatabaseFleet,
    open: Mutex<HashMap<FleetDbKey, Arc<Shipper>>>,
    /// Shippers of closed tenants whose last ship failed. Each keeps its
    /// connection, so no checkpoint drops the frames that it did not ship.
    parked: Mutex<HashMap<FleetDbKey, Arc<Shipper>>>,
    /// The targets of `HarvestFleet::restore` calls in flight. The `release`
    /// hook writes each one to disk, after the fleet drained the tenant.
    requested: Mutex<HashMap<FleetDbKey, Requested>>,
    /// The shipper of the shared control file, on the host that drives it.
    control: Mutex<Option<control::ControlShip>>,
    /// The restore plan of the last follower copy of the shared control
    /// file, on a host that does not drive it.
    follower: Mutex<Option<autumn_web::replication::restore::RestorePlan>>,
    stopped: AtomicBool,
}

impl Replicas {
    /// The shippers of the Harvest files of `fleet`, to `replica`.
    pub fn new(replica: TenantReplica, clock: Arc<dyn ClockSource>, fleet: DatabaseFleet) -> Self {
        Self {
            replica,
            clock,
            fleet,
            open: Mutex::new(HashMap::new()),
            parked: Mutex::new(HashMap::new()),
            requested: Mutex::new(HashMap::new()),
            control: Mutex::new(None),
            follower: Mutex::new(None),
            stopped: AtomicBool::new(false),
        }
    }

    fn open_map(&self) -> MutexGuard<'_, HashMap<FleetDbKey, Arc<Shipper>>> {
        self.open.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn parked_map(&self) -> MutexGuard<'_, HashMap<FleetDbKey, Arc<Shipper>>> {
        self.parked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn requested_map(&self) -> MutexGuard<'_, HashMap<FleetDbKey, Requested>> {
        self.requested
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn destination(&self) -> &dyn ReplicaDestination {
        self.replica.destination.as_ref()
    }

    /// What this host knows about its range of `key` at `epoch`.
    fn hold(&self, key: &FleetDbKey, epoch: Option<u64>) -> Hold {
        let Some(ownership) = self.fleet.ownership() else {
            return Hold::Held;
        };
        match ownership.epoch_for(key.routing_slot()) {
            Some(held) if Some(held.get()) == epoch => Hold::Held,
            Some(_) => Hold::Lost,
            None => Hold::Unknown,
        }
    }

    /// Whether a close or a parked shipper may ship.
    ///
    /// A local lease that ran out is not a lost range. The destination then
    /// decides: a newer epoch there fences the shipper.
    fn may_ship_closed(&self, key: &FleetDbKey, shipper: &Shipper) -> bool {
        if shipper.fenced() {
            return false;
        }
        match self.hold(key, shipper.epoch) {
            Hold::Held => true,
            Hold::Lost => {
                fence(key, shipper, "another owner holds the range");
                false
            }
            Hold::Unknown => match (self.newest_epoch(key), shipper.epoch) {
                (Ok(Some(newest)), Some(epoch)) if newest > epoch => {
                    fence(key, shipper, &format!("epoch {newest} took over"));
                    false
                }
                _ => true,
            },
        }
    }

    /// Make the Harvest file of `key` current before its runtime opens it.
    ///
    /// - A missing file restores from the replica, as the fleet restores a
    ///   missing database.
    /// - When the tenant database is a new file, the Harvest file follows
    ///   it. `HarvestFleet::restore` sets the point in time, until a later
    ///   restore of the database supersedes it.
    /// - A file from an older epoch of another owner is replaced.
    ///
    /// It blocks the thread.
    ///
    /// # Errors
    ///
    /// Returns a message when the replica cannot be read, or when a needed
    /// restore fails. The open is then refused, so no stale file serves.
    pub fn prepare(
        &self,
        key: &FleetDbKey,
        path: &Path,
        database: &Path,
        epoch: Option<u64>,
    ) -> Result<(), String> {
        // The open holds this lock until it ends. So a late `end_restore`
        // never writes back a target that this open used.
        let _target_lock = SideLock::acquire(path, TARGET_LOCK_SUFFIX)?;
        let current = database_identity(database)?;
        let recorded = std::fs::read_to_string(suffixed(path, IDENTITY_SUFFIX)).ok();
        let entry = read_entry(path)?;
        // A restore of this process that did not return can still publish.
        // Its pending entry does not apply yet, so the open reads the entry
        // from before the request, and keeps the pending entry.
        let unreturned = entry
            .as_ref()
            .filter(|entry| self.unreturned(key).as_ref() == Some(*entry))
            .cloned();
        // The database moved after the release, so a publish ran. It can be
        // the restore itself, before it returned, or a stale-epoch open. The
        // pending target cannot tell them apart, so the open waits for the
        // return. A refused open of a stale-epoch open also frees the drain.
        if let Some(Entry::Pending { from, .. }) = &unreturned
            && !same_file(from, &current)
        {
            return Err(format!(
                "a restore of {key} is ending: open the tenant again once it returns"
            ));
        }
        let seen = unreturned.as_ref().map_or(entry, before_request);
        let resolution = resolve_target(held(seen, &current));
        // A file with no record predates the record. Its record did not move.
        let moved = recorded.is_some_and(|recorded| !same_file(recorded.trim(), &current));
        let replaced = replaced(&resolution, moved);
        let target = match resolution {
            Resolution::Apply(target) => Some(target),
            Resolution::Nothing | Resolution::Superseded => None,
        };
        if !path.exists() || replaced {
            self.drop_parked(key);
            // A missing file can leave stray sidecars. They go aside first,
            // so no open starts a new file beside an old WAL (issue #2759).
            if !path.exists() {
                set_aside(key, path)?;
            }
            match target {
                Some(target) => self.restore_explicit(key, path, target.time())?,
                None if replaced => self.follow_replaced(key, path)?,
                None => self.restore_missing(key, path)?,
            }
            // Before the target goes: an open that stops after this point
            // keeps the restored file.
            record_database(path, database)?;
        } else if let Some(epoch) = epoch {
            self.replace_if_stale(key, path, epoch)?;
        }
        match unreturned {
            // The open used the earlier target, so the pending entry drops it.
            Some(Entry::Pending { target, from, .. }) => {
                let kept = Entry::Pending {
                    target,
                    from,
                    previous: None,
                };
                write_entry(path, Some(&kept))?;
                if let Some(requested) = self.requested_map().get_mut(key) {
                    requested.written = Some(kept);
                }
            }
            // The open used the target, or the target does not apply to
            // this database. It goes in both cases. A target that stays
            // applies again at the next open, so a failed removal refuses
            // this open. The runtime then writes no run that the next open
            // rolls back (issue #2753).
            _ => write_entry(path, None).map_err(|error| {
                format!(
                    "the Harvest file of {key} is at its restore target, but the target \
                     stays, so the open refuses: {error}. Open the tenant again once the \
                     target file can be removed"
                )
            })?,
        }
        Ok(())
    }

    /// The pending entry of a restore of `key` that did not return.
    fn unreturned(&self, key: &FleetDbKey) -> Option<Entry> {
        self.requested_map()
            .get(key)
            .filter(|requested| !requested.returned)
            .and_then(|requested| requested.written.clone())
    }

    /// What the replica of `key` holds at `target`, or at its latest state.
    fn plan(&self, key: &FleetDbKey, target: Option<Timestamp>) -> Result<Planned, String> {
        let root = self.replica.root_for(key);
        match restore::plan(self.destination(), &root, target) {
            Ok(plan) => Ok(Planned::Plan(Box::new(plan))),
            Err(RestoreError::NoReplica { .. }) => Ok(Planned::NoReplica),
            Err(error @ RestoreError::TargetBeforeRetention { .. }) => {
                Ok(Planned::TooOld(error.to_string()))
            }
            Err(error) => Err(format!("cannot plan the Harvest restore of {key}: {error}")),
        }
    }

    /// Restore the file to `target`, as `HarvestFleet::restore` asked. The
    /// fleet already restored the tenant database.
    fn restore_explicit(
        &self,
        key: &FleetDbKey,
        path: &Path,
        target: Option<Timestamp>,
    ) -> Result<(), String> {
        match self.plan(key, target)? {
            Planned::Plan(plan) => self.publish_plan(key, path, &plan, true),
            Planned::NoReplica => {
                tracing::warn!(tenant = %key, "the tenant database was restored, but its Harvest file has no replica: the Harvest file starts empty");
                set_aside(key, path)
            }
            // The target file stays, so each open refuses until an operator
            // restores the tenant again.
            Planned::TooOld(why) => Err(format!(
                "the Harvest replica of {key} cannot reach the restore target: {why}. \
                 Restore the tenant again with a target that both replicas hold"
            )),
        }
    }

    /// The tenant database is a new file, with no requested target. A
    /// restore or a stale-epoch replacement keeps its replica, so the
    /// Harvest file takes the latest one. A re-created or a deleted tenant
    /// has a tombstone, so its old Harvest file goes aside.
    fn follow_replaced(&self, key: &FleetDbKey, path: &Path) -> Result<(), String> {
        let plan = match self.plan(key, None)? {
            Planned::Plan(plan) => plan,
            Planned::NoReplica | Planned::TooOld(_) => return set_aside(key, path),
        };
        if !self.restore_allowed_for(key, &plan)? {
            return set_aside(key, path);
        }
        tracing::warn!(tenant = %key, "the tenant database is a new file: its Harvest file is restored from the replica");
        self.publish_plan(key, path, &plan, true)
    }

    /// Restore a missing file from its replica, under the fleet's rules.
    fn restore_missing(&self, key: &FleetDbKey, path: &Path) -> Result<(), String> {
        if !self
            .fleet
            .replication()
            .is_some_and(|replication| replication.restores_missing())
        {
            return Ok(());
        }
        let Planned::Plan(plan) = self.plan(key, None)? else {
            return Ok(());
        };
        if !self.restore_allowed_for(key, &plan)? {
            tracing::info!(tenant = %key, "the tenant was deleted: its Harvest file is not restored");
            return Ok(());
        }
        self.publish_plan(key, path, &plan, false)?;
        tracing::info!(tenant = %key, "tenant Harvest file restored from its replica");
        Ok(())
    }

    /// Whether the tombstone row and the delete marker allow `plan`.
    fn restore_allowed_for(&self, key: &FleetDbKey, plan: &RestorePlan) -> Result<bool, String> {
        let Some(replication) = self.fleet.replication() else {
            return Ok(true);
        };
        let row = tombstone_row(replication, key)?;
        let marker = replication.marker(key)?.map(|marker| marker.deleted_at());
        Ok(restore_allowed(row, marker, plan.generation_started_at))
    }

    /// Replace the file when another owner shipped a newer epoch of it.
    fn replace_if_stale(&self, key: &FleetDbKey, path: &Path, epoch: u64) -> Result<(), String> {
        let stamp = autumn_harvest_sqlite::fleet_epoch::read(path)
            .map_err(|error| format!("cannot read the epoch of {}: {error}", path.display()))?;
        if stamp >= epoch {
            return Ok(());
        }
        let newest = self.newest_epoch(key)?;
        // An epoch belongs to one owner, so a replica at `epoch` comes from
        // this host.
        if !newest.is_some_and(|newest| newest > stamp && newest != epoch) {
            return Ok(());
        }
        tracing::warn!(
            tenant = %key,
            stamp,
            newest = newest.unwrap_or_default(),
            epoch,
            "the tenant Harvest file is older than its replica: another host owned it; it is restored from the replica"
        );
        self.drop_parked(key);
        match self.plan(key, None)? {
            Planned::Plan(plan) => self.publish_plan(key, path, &plan, true),
            Planned::NoReplica | Planned::TooOld(_) => Err(format!(
                "the Harvest file of {key} is stale, and its replica has no file to replace it"
            )),
        }
    }

    /// The newest epoch that any host recorded at the replica of `key`.
    fn newest_epoch(&self, key: &FleetDbKey) -> Result<Option<u64>, String> {
        self.newest_epoch_at(&self.replica.root_for(key))
            .map_err(|error| format!("{key}: {error}"))
    }

    /// Build `plan` in a private file, then publish it at `path`.
    ///
    /// Each publisher holds `<file>.publish.lock`. With `replace`, it also
    /// holds the Harvest writer lock, so it never replaces a file that a
    /// runtime has open. Without `replace`, a file that another opener
    /// published stays.
    fn publish_plan(
        &self,
        key: &FleetDbKey,
        path: &Path,
        plan: &RestorePlan,
        replace: bool,
    ) -> Result<(), String> {
        let staging = staging_of(path);
        if let Err(error) = restore::apply(self.destination(), plan, &staging) {
            discard(&staging);
            return Err(format!("cannot restore the Harvest file of {key}: {error}"));
        }
        let published = publish(&staging, path, replace);
        discard(&staging);
        published
            .map_err(|error| format!("cannot publish the restored Harvest file of {key}: {error}"))
    }

    /// Ship the open Harvest file of `key`. Call it after the runtime opened
    /// the file with `SqliteRuntime::open_replicated`.
    pub fn attach(&self, key: &FleetDbKey, path: &Path, epoch: Option<u64>) {
        let parked = self.parked_map().remove(key);
        if let Some(parked) = parked
            && !parked.fenced()
            && parked.epoch == epoch
        {
            // It still holds the frames that it did not ship.
            parked.retired.store(false, Ordering::Release);
            self.open_map().insert(key.clone(), parked);
            return;
        }
        let settings = ReplicationSettings {
            database_path: path.to_path_buf(),
            root: self.replica.root_for(key),
            // A verification restores the whole file. An operator starts
            // it. No timer starts it.
            verify_interval: None,
            ..self.replica.settings.clone()
        };
        let status = Arc::new(ReplicationStatus::new(self.destination().describe()));
        let replicator = Replicator::new(settings, Arc::clone(&self.replica.destination), status)
            .with_clock(Arc::clone(&self.clock))
            .with_epoch(epoch);
        let shipper = Arc::new(Shipper {
            replicator: Mutex::new(replicator),
            lock: Mutex::new(None),
            path: path.to_path_buf(),
            epoch,
            fenced: AtomicBool::new(false),
            retired: AtomicBool::new(false),
        });
        shipper.claim();
        self.open_map().insert(key.clone(), shipper);
    }

    /// Whether a write to a file of this fleet waits for the replica. See
    /// [`TenantReplica::ship_before_ack`].
    pub const fn ships_before_ack(&self) -> bool {
        self.replica.ship_before_ack
    }

    /// Ship the open file of `key` until the replica holds each frame that
    /// it committed. It blocks the thread.
    ///
    /// A write that waits for the replica calls it before it answers. It
    /// waits for a tick in flight, so the frames of that tick count too.
    ///
    /// # Errors
    ///
    /// Returns a message when this host does not hold the range at the epoch
    /// of the file. A newer epoch that fenced the file and a failed ship also
    /// return a message. The write is then in the local file only.
    pub fn ship_now(&self, key: &FleetDbKey) -> Result<(), String> {
        let shipper = self
            .open_map()
            .get(key)
            .cloned()
            .ok_or_else(|| format!("{key} has no open Harvest replica"))?;
        if shipper.fenced() {
            return Err(format!("{key}: a newer owner fenced the Harvest replica"));
        }
        match self.hold(key, shipper.epoch) {
            Hold::Held => {}
            Hold::Lost => {
                fence(key, &shipper, "another owner holds the range");
                return Err(format!("{key}: another owner holds the range"));
            }
            Hold::Unknown => {
                return Err(format!("{key}: the local lease of the range ran out"));
            }
        }
        if !shipper.claim() {
            return Err(format!(
                "{key}: another process holds the Harvest replicator lock"
            ));
        }
        let (outcome, newest) = {
            let mut replicator = shipper.replicator();
            let outcome = ship_committed(&mut replicator, &|| shipper.fenced());
            (outcome, replicator.fenced_by())
        };
        if let Some(newest) = newest {
            fence(key, &shipper, &format!("epoch {newest} took over"));
            return Err(format!("{key}: epoch {newest} took over"));
        }
        outcome.map_err(|error| format!("{key}: the Harvest replica ship failed: {error}"))
    }

    /// Ship each open file once, and retry each parked one. It blocks the
    /// thread.
    pub fn tick_all(&self) {
        let open: Vec<(FleetDbKey, Arc<Shipper>)> = self
            .open_map()
            .iter()
            .map(|(key, shipper)| (key.clone(), Arc::clone(shipper)))
            .collect();
        for (key, shipper) in open {
            self.tick(&key, &shipper);
        }
        let parked: Vec<(FleetDbKey, Arc<Shipper>)> = self
            .parked_map()
            .iter()
            .map(|(key, shipper)| (key.clone(), Arc::clone(shipper)))
            .collect();
        for (key, shipper) in parked {
            self.tick_parked(&key, &shipper, None);
        }
        self.tick_control();
    }

    /// One tick of an open file. A host that lost the range ships nothing.
    fn tick(&self, key: &FleetDbKey, shipper: &Arc<Shipper>) {
        if shipper.fenced() || shipper.retired.load(Ordering::Acquire) {
            return;
        }
        match self.hold(key, shipper.epoch) {
            Hold::Held => {}
            Hold::Lost => {
                fence(key, shipper, "another owner holds the range");
                return;
            }
            // A renewal can bring the lease back. Ship nothing until then.
            Hold::Unknown => return,
        }
        if !shipper.claim() {
            return;
        }
        // A close or another tick has it. The next tick ships.
        let Ok(mut replicator) = shipper.replicator.try_lock() else {
            return;
        };
        // The tenant closed since the snapshot of the map.
        let current = self
            .open_map()
            .get(key)
            .is_some_and(|open| Arc::ptr_eq(open, shipper));
        if !current || shipper.retired.load(Ordering::Acquire) {
            return;
        }
        if let Err(error) = replicator.tick() {
            tracing::debug!(tenant = %key, %error, "tenant Harvest replication tick failed");
        }
        if let Some(newest) = replicator.fenced_by() {
            fence(key, shipper, &format!("epoch {newest} took over"));
        }
    }

    /// Ship the backlog of a closed file. Drop its shipper once it caught
    /// up or is fenced. `deadline` bounds a shutdown flush.
    fn tick_parked(&self, key: &FleetDbKey, shipper: &Arc<Shipper>, deadline: Option<Instant>) {
        let caught_up = self.may_ship_closed(key, shipper) && {
            let mut replicator = shipper.replicator();
            let stop = || shipper.fenced() || deadline.is_some_and(|at| Instant::now() >= at);
            let caught_up = ship_committed(&mut replicator, &stop).is_ok();
            if let Some(newest) = replicator.fenced_by() {
                fence(key, shipper, &format!("epoch {newest} took over"));
            }
            drop(replicator);
            caught_up
        };
        if caught_up || shipper.fenced() {
            let mut parked = self.parked_map();
            if parked
                .get(key)
                .is_some_and(|current| Arc::ptr_eq(current, shipper))
            {
                parked.remove(key);
            }
        }
    }

    /// The tenant closed. Ship what its runs committed. It blocks the
    /// thread.
    ///
    /// The fleet stopped the driver first, so no new frame comes.
    pub fn close(&self, key: &FleetDbKey) {
        let Some(shipper) = self.open_map().remove(key) else {
            return;
        };
        shipper.retired.store(true, Ordering::Release);
        if !self.may_ship_closed(key, &shipper) {
            return;
        }
        if !claim_for_close(&shipper) {
            tracing::warn!(tenant = %key, "another process holds the Harvest replicator lock: it ships the last frames");
            return;
        }
        let mut replicator = shipper.replicator();
        let outcome = ship_committed(&mut replicator, &|| shipper.fenced());
        let newest = replicator.fenced_by();
        drop(replicator);
        if let Some(newest) = newest {
            fence(key, &shipper, &format!("epoch {newest} took over"));
            return;
        }
        if let Err(error) = outcome {
            tracing::warn!(tenant = %key, %error, "the close-time ship of the tenant Harvest file did not catch up; it keeps shipping");
            self.parked_map().insert(key.clone(), shipper);
        }
    }

    /// A delete or a restore of the tenant database starts. Let go of the
    /// file, and bind the restore target to the database file.
    ///
    /// Each release before a `HarvestFleet::restore` returns writes its
    /// pending target. The last one comes from the drain of that restore, so
    /// it names the file that the restore replaces. Each other release binds
    /// the target that applies now to the current database file, or drops
    /// it. A later restore of the database then supersedes the target.
    pub fn release(&self, key: &FleetDbKey) {
        self.drop_parked(key);
        let database = self.fleet.path_of(key);
        let path = super::fleet::tenant_harvest_file(&database);
        // The fleet calls this hook from a task. The lock can wait for an
        // open that restores the Harvest file.
        if let Err(error) = blocking(|| self.rebind(key, &path, &database)) {
            tracing::error!(tenant = %key, %error, "cannot keep the restore target of the tenant Harvest file");
        }
    }

    /// Bind the target beside `path` to the current file at `database`,
    /// under the target lock. A restore of `key` that did not return writes
    /// its pending target.
    fn rebind(&self, key: &FleetDbKey, path: &Path, database: &Path) -> Result<(), String> {
        let asked = self.unreturned_target(key).is_some();
        if !asked && !suffixed(path, TARGET_SUFFIX).exists() {
            return Ok(());
        }
        if asked && let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| format!("cannot create {}: {error}", parent.display()))?;
        }
        let _lock = SideLock::acquire(path, TARGET_LOCK_SUFFIX)?;
        // Read the request under the lock, as an open can change it.
        let request = self
            .requested_map()
            .get_mut(key)
            .filter(|requested| !requested.returned)
            .map(|requested| {
                requested.released = true;
                (requested.target, requested.written.clone())
            });
        let current = identity_or_none(database)?;
        let (entry, unreadable) = match read_entry(path) {
            Ok(entry) => (entry, false),
            Err(error) => {
                tracing::warn!(tenant = %key, %error, "the release replaces an unreadable restore target");
                (None, true)
            }
        };
        let next = match &request {
            Some((target, written)) => {
                // An earlier release of this restore wrote the entry. Read
                // the entry from before the request.
                let before = match entry.clone() {
                    Some(entry) if written.as_ref() == Some(&entry) => before_request(&entry),
                    other => other,
                };
                Some(Entry::Pending {
                    target: *target,
                    from: current.clone(),
                    previous: settle(before, &current).as_ref().map(Entry::target),
                })
            }
            None => settle(entry.clone(), &current),
        };
        if unreadable || next != entry {
            write_entry(path, next.as_ref())?;
        }
        if request.is_some()
            && let Some(requested) = self.requested_map().get_mut(key)
            && !requested.returned
        {
            requested.written = next;
        }
        Ok(())
    }

    /// The target of a restore of `key` that did not return.
    fn unreturned_target(&self, key: &FleetDbKey) -> Option<Target> {
        self.requested_map()
            .get(key)
            .filter(|requested| !requested.returned)
            .map(|requested| requested.target)
    }

    /// The tenant is deleted.
    pub fn forget(&self, key: &FleetDbKey) {
        self.drop_parked(key);
    }

    /// `HarvestFleet::restore` starts a restore of `key` to `target`.
    pub fn request_restore(&self, key: &FleetDbKey, target: Option<Timestamp>) {
        self.requested_map().insert(
            key.clone(),
            Requested {
                target: Target::of(target),
                written: None,
                released: false,
                returned: false,
            },
        );
    }

    /// The fleet restore that [`request_restore`](Self::request_restore)
    /// started returned. Its drain ended, so a later release is not ours.
    pub fn restore_returned(&self, key: &FleetDbKey) {
        if let Some(requested) = self.requested_map().get_mut(key) {
            requested.returned = true;
        }
    }

    /// The restore that [`request_restore`](Self::request_restore) started
    /// ended. It blocks the thread.
    ///
    /// A finished restore binds its target to the new database file. A
    /// failed one leaves the database as it was, so the earlier target
    /// comes back. When an open or another release already took the
    /// pending target, nothing changes.
    pub fn end_restore(&self, key: &FleetDbKey, restored: bool) {
        let Some(requested) = self.requested_map().remove(key) else {
            return;
        };
        // The fleet refused the restore before its drain.
        if !requested.released {
            return;
        }
        let database = self.fleet.path_of(key);
        let path = super::fleet::tenant_harvest_file(&database);
        let ended = match &requested.written {
            Some(written) => finish(&path, &database, written, restored),
            // The release could not write the target. Keep it now.
            None if restored => commit_lost(&path, &database, requested.target),
            None => Ok(()),
        };
        if let Err(error) = ended {
            tracing::error!(tenant = %key, %error, "cannot commit the restore target of the tenant Harvest file");
        }
    }

    /// Stop the parked shipper of `key`. A tick in flight stops after its
    /// current step.
    fn drop_parked(&self, key: &FleetDbKey) {
        let parked = self.parked_map().remove(key);
        if let Some(parked) = parked {
            parked.fenced.store(true, Ordering::Release);
            drop(parked.replicator());
        }
    }

    /// Ship the parked backlog until it caught up or `within` passed. It
    /// blocks the thread. Each tenant still behind is logged.
    pub fn flush_parked(&self, within: Duration) {
        let deadline = Instant::now() + within;
        loop {
            let parked: Vec<(FleetDbKey, Arc<Shipper>)> = self
                .parked_map()
                .iter()
                .map(|(key, shipper)| (key.clone(), Arc::clone(shipper)))
                .collect();
            if parked.is_empty() || Instant::now() >= deadline {
                break;
            }
            for (key, shipper) in parked {
                self.tick_parked(&key, &shipper, Some(deadline));
            }
            std::thread::sleep(FLUSH_RETRY.min(deadline.saturating_duration_since(Instant::now())));
        }
        for key in self.parked_map().keys() {
            tracing::error!(tenant = %key, "shutdown: frames of the tenant Harvest file are not shipped and stay on this volume");
        }
    }

    /// Tick every sync interval on a thread, until [`stop`](Self::stop).
    ///
    /// # Errors
    ///
    /// The OS refused to start the thread.
    pub fn spawn_loop(self: &Arc<Self>) -> std::io::Result<std::thread::JoinHandle<()>> {
        let this = Arc::clone(self);
        let interval = self.replica.settings.sync_interval;
        std::thread::Builder::new()
            .name("harvest-tenant-replica".to_owned())
            .spawn(move || {
                while !this.stopped.load(Ordering::Acquire) {
                    let started = Instant::now();
                    this.tick_all();
                    let pause = interval.saturating_sub(started.elapsed());
                    let mut slept = Duration::ZERO;
                    while slept < pause && !this.stopped.load(Ordering::Acquire) {
                        let step = STOP_POLL.min(pause.saturating_sub(slept));
                        std::thread::sleep(step);
                        slept += step;
                    }
                }
            })
    }

    /// Stop the loop after its current pass. A close still ships.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }
}

/// Record that the Harvest file at `path` belongs to `database`. Call it
/// once the runtime opened the file.
///
/// # Errors
///
/// Returns a message when the record cannot be written.
pub fn record_database(path: &Path, database: &Path) -> Result<(), String> {
    write_atomic(
        &suffixed(path, IDENTITY_SUFFIX),
        &database_identity(database)?,
    )
}

fn fence(key: &FleetDbKey, shipper: &Shipper, why: &str) {
    if !shipper.fenced.swap(true, Ordering::AcqRel) {
        tracing::warn!(tenant = %key, why, "the tenant Harvest file ships nothing more");
    }
}

/// Claim at a close. Another process can hold the lock while it ships.
fn claim_for_close(shipper: &Shipper) -> bool {
    let limit = Instant::now() + CLAIM_WAIT;
    loop {
        if shipper.claim() {
            return true;
        }
        if Instant::now() >= limit {
            return false;
        }
        std::thread::sleep(CLAIM_POLL);
    }
}

/// Whether the replica holds each commit that the file had when the tick of
/// `report` started.
///
/// A tick ships up to the last commit that it reads. Only the segment limit
/// cuts that read. A cut tick leaves more than the limit in `bytes` and
/// `pending_bytes` together. The tick measures `pending_bytes` at its end.
/// So after each other tick, the pending bytes are newer than the tick, or
/// they belong to a transaction that did not commit.
const fn ships_all_before_it(report: &TickReport) -> bool {
    report.pending_bytes == 0
        || report.bytes.saturating_add(report.pending_bytes) <= segment::MAX_SEGMENT_BYTES
}

/// Tick until the replica holds each commit that the file had at the call,
/// or until `stop` is true.
///
/// Another writer can commit during a tick. That commit is not a part of
/// this ship, so it never delays or fails the ship.
fn ship_committed(replicator: &mut Replicator, stop: &dyn Fn() -> bool) -> Result<(), String> {
    for _ in 0..FINAL_SHIP_MAX_TICKS {
        if stop() {
            return Err("the ship stopped".to_owned());
        }
        let report = replicator.tick().map_err(|error| error.to_string())?;
        if ships_all_before_it(&report) {
            return Ok(());
        }
        if report.segments == 0 && !report.snapshot_taken && !report.checkpointed {
            return Err(format!(
                "{} WAL bytes are pending and the last tick shipped nothing",
                report.pending_bytes
            ));
        }
    }
    Err(format!("still behind after {FINAL_SHIP_MAX_TICKS} ticks"))
}

/// Whether the control database holds a tombstone row for `key`.
fn tombstone_row(
    replication: &autumn_web::db::fleet_replication::FleetReplication,
    key: &FleetDbKey,
) -> Result<bool, String> {
    let Some(tombstones) = replication.tombstones() else {
        return Ok(false);
    };
    let runtime = tokio::runtime::Handle::try_current()
        .map_err(|error| format!("no Tokio runtime to read the tombstone of {key}: {error}"))?;
    runtime
        .block_on(tombstones.get(&key.name()))
        .map(|row| row.is_some())
        .map_err(|error| format!("cannot read the tombstone of {key}: {error}"))
}

/// The identity of the tenant database file. A restore, a re-create or an
/// import publishes a new file, so the identity changes.
fn database_identity(database: &Path) -> Result<String, String> {
    file_identity(database).map_err(|error| format!("cannot read {}: {error}", database.display()))
}

/// The identity of the tenant database file, or [`NONE`] when it is gone.
fn identity_or_none(database: &Path) -> Result<String, String> {
    match file_identity(database) {
        Ok(identity) => Ok(identity),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(NONE.to_owned()),
        Err(error) => Err(format!("cannot read {}: {error}", database.display())),
    }
}

/// The identity of the file at `database`. Not the length or the mtime: an
/// ordinary write changes them.
fn file_identity(database: &Path) -> std::io::Result<String> {
    let meta = std::fs::metadata(database)?;
    let born = meta.created().map(|born| {
        born.duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos())
    });
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        Ok(unix_identity(meta.dev(), meta.ino(), born.ok()))
    }
    #[cfg(not(unix))]
    {
        Ok(born?.to_string())
    }
}

/// The Unix identity `<dev>:<ino>:<birth ns>`. A new file can reuse the
/// inode of a removed file. The birth time tells the two files apart
/// (issue #2721). A file system with no birth time gives `<dev>:<ino>`.
#[cfg(unix)]
fn unix_identity(dev: u64, ino: u64, born: Option<u128>) -> String {
    born.map_or_else(
        || format!("{dev}:{ino}"),
        |born| format!("{dev}:{ino}:{born}"),
    )
}

/// Whether the identities `a` and `b` name one database file. Each field
/// that both hold must be equal. A record from before issue #2721 holds no
/// birth time, so it compares the device and the inode only.
fn same_file(a: &str, b: &str) -> bool {
    a.split(':').zip(b.split(':')).all(|(a, b)| a == b)
}

/// The point in time of a requested restore.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target {
    /// The latest state of the replica.
    Latest,
    /// The state at this time.
    At(Timestamp),
}

impl Target {
    const fn of(time: Option<Timestamp>) -> Self {
        match time {
            Some(at) => Self::At(at),
            None => Self::Latest,
        }
    }

    const fn time(self) -> Option<Timestamp> {
        match self {
            Self::Latest => None,
            Self::At(at) => Some(at),
        }
    }

    fn render(self) -> String {
        match self {
            Self::Latest => LATEST.to_owned(),
            Self::At(at) => autumn_harvest::time::rfc3339(at),
        }
    }

    fn parse(text: &str) -> Option<Self> {
        if text == LATEST {
            return Some(Self::Latest);
        }
        autumn_harvest::time::parse::rfc3339(text)
            .ok()
            .map(Self::At)
    }
}

/// The entry of a restore target file. Each one names the database file
/// that it belongs to.
///
/// ```text
/// committed <of> <target>
/// pending <from> <target> <previous>
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
enum Entry {
    /// A finished restore that published the database file `of`.
    Committed { target: Target, of: String },
    /// A restore that started on the database file `from`. Its end did not
    /// run. `previous` is the target that applied to `from`.
    Pending {
        target: Target,
        from: String,
        previous: Option<Target>,
    },
}

impl Entry {
    const fn target(&self) -> Target {
        match self {
            Self::Committed { target, .. } | Self::Pending { target, .. } => *target,
        }
    }

    fn render(&self) -> String {
        match self {
            Self::Committed { target, of } => format!("committed {of} {}", target.render()),
            Self::Pending {
                target,
                from,
                previous,
            } => format!(
                "pending {from} {} {}",
                target.render(),
                previous.map_or_else(|| NONE.to_owned(), Target::render)
            ),
        }
    }

    fn parse(text: &str) -> Option<Self> {
        let words: Vec<&str> = text.split_whitespace().collect();
        match words.as_slice() {
            ["committed", of, target] => Some(Self::Committed {
                target: Target::parse(target)?,
                of: (*of).to_owned(),
            }),
            ["pending", from, target, previous] => Some(Self::Pending {
                target: Target::parse(target)?,
                from: (*from).to_owned(),
                previous: if *previous == NONE {
                    None
                } else {
                    Some(Target::parse(previous)?)
                },
            }),
            // An entry in the older format names no file. It applies at the
            // next open.
            [target] | ["committed", target] => Some(Self::Pending {
                target: Target::parse(target)?,
                from: NONE.to_owned(),
                previous: None,
            }),
            _ => None,
        }
    }
}

/// What a target file holds, seen from the current database file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Held<T> {
    /// No target.
    Nothing,
    /// A finished restore. `current` is true while its file is current.
    Committed { target: T, current: bool },
    /// A restore whose end did not run. `moved` is true when the database
    /// file changed since its release.
    Pending {
        target: T,
        moved: bool,
        previous: Option<T>,
    },
}

/// The target that applies to the current database file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Resolution<T> {
    /// No target applies.
    Nothing,
    /// The open restores the Harvest file to this target.
    Apply(T),
    /// A later restore replaced the database file of the target.
    Superseded,
}

/// Give the target that applies to the current database file.
///
/// A committed target applies only while its file is current. A pending
/// target applies once the file moved. Until then, the target that
/// applied before it still applies. `formal/verus/src/restore_target.rs`
/// proves the function for every input. It also proves that each open
/// applies the target of the last finished `HarvestFleet::restore`, and no
/// target after a successful direct restore.
fn resolve_target<T>(held: Held<T>) -> Resolution<T> {
    match held {
        Held::Nothing => Resolution::Nothing,
        Held::Committed { target, current } => {
            if current {
                Resolution::Apply(target)
            } else {
                Resolution::Superseded
            }
        }
        Held::Pending {
            target,
            moved,
            previous,
        } => match (moved, previous) {
            (true, _) => Resolution::Apply(target),
            (false, Some(previous)) => Resolution::Apply(previous),
            (false, None) => Resolution::Nothing,
        },
    }
}

/// Whether the open finds a new database file. A target that applies or
/// that a later restore superseded shows one. Otherwise only a moved
/// record shows one. A new file can reuse the identity of the recorded
/// file, so a superseded target counts even with an unmoved record (issue
/// #2721). `formal/verus/src/restore_target.rs` proves it.
const fn replaced<T>(resolution: &Resolution<T>, moved: bool) -> bool {
    match resolution {
        Resolution::Nothing => moved,
        _ => true,
    }
}

/// `entry`, seen from the database file `current`.
fn held(entry: Option<Entry>, current: &str) -> Held<Target> {
    match entry {
        None => Held::Nothing,
        Some(Entry::Committed { target, of }) => Held::Committed {
            target,
            current: same_file(&of, current),
        },
        Some(Entry::Pending {
            target,
            from,
            previous,
        }) => Held::Pending {
            target,
            moved: !same_file(&from, current),
            previous,
        },
    }
}

/// The target that applies to `current`, bound to `current`.
fn settle(entry: Option<Entry>, current: &str) -> Option<Entry> {
    match resolve_target(held(entry, current)) {
        Resolution::Apply(target) => Some(Entry::Committed {
            target,
            of: current.to_owned(),
        }),
        Resolution::Nothing | Resolution::Superseded => None,
    }
}

/// The restore target beside the Harvest file at `path`, if any.
fn read_entry(path: &Path) -> Result<Option<Entry>, String> {
    let file = suffixed(path, TARGET_SUFFIX);
    match std::fs::read_to_string(&file) {
        Ok(text) => Entry::parse(&text)
            .map(Some)
            .ok_or_else(|| format!("unreadable restore target in {}", file.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("cannot read {}: {error}", file.display())),
    }
}

/// Keep `entry` beside the Harvest file at `path`, or remove the target.
fn write_entry(path: &Path, entry: Option<&Entry>) -> Result<(), String> {
    let file = suffixed(path, TARGET_SUFFIX);
    let Some(entry) = entry else {
        return remove_if_present(&file);
    };
    write_atomic(&file, &entry.render())
}

/// Remove `file`. A missing file is not an error. Any other error is.
fn remove_if_present(file: &Path) -> Result<(), String> {
    match std::fs::remove_file(file) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("cannot remove {}: {error}", file.display())),
    }
}

/// The entry from before a request that wrote `entry`.
fn before_request(entry: &Entry) -> Option<Entry> {
    match entry {
        Entry::Pending { from, previous, .. } => previous.map(|previous| Entry::Committed {
            target: previous,
            of: from.clone(),
        }),
        Entry::Committed { .. } => Some(entry.clone()),
    }
}

/// Keep the target of a finished restore whose release wrote nothing.
fn commit_lost(path: &Path, database: &Path, target: Target) -> Result<(), String> {
    let _lock = SideLock::acquire(path, TARGET_LOCK_SUFFIX)?;
    if read_entry(path).ok().flatten().is_some() {
        return Ok(());
    }
    let committed = Entry::Committed {
        target,
        of: database_identity(database)?,
    };
    write_entry(path, Some(&committed))
}

/// Run `work`, which blocks, from any thread. On a worker thread of a
/// multi-thread runtime, the runtime moves its other tasks away first.
fn blocking<R>(work: impl FnOnce() -> R) -> R {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(work)
        }
        _ => work(),
    }
}

/// End the restore that wrote `written`, under the target lock. When an
/// open or another release took it, nothing changes.
fn finish(path: &Path, database: &Path, written: &Entry, restored: bool) -> Result<(), String> {
    let _lock = SideLock::acquire(path, TARGET_LOCK_SUFFIX)?;
    if read_entry(path)?.as_ref() != Some(written) {
        return Ok(());
    }
    let Entry::Pending {
        target,
        from,
        previous,
    } = written
    else {
        return Ok(());
    };
    let next = if restored {
        // An error leaves the pending entry. The open then compares `from`
        // with the database file.
        Some(Entry::Committed {
            target: *target,
            of: database_identity(database)?,
        })
    } else {
        previous.map(|previous| Entry::Committed {
            target: previous,
            of: from.clone(),
        })
    };
    write_entry(path, next.as_ref())
}

/// Write `text` to `file` through a private file and a rename. The data
/// reaches the disk before the rename.
fn write_atomic(file: &Path, text: &str) -> Result<(), String> {
    use std::io::Write as _;
    let staging = suffixed(file, &format!(".{}", unique()));
    File::create(&staging)
        .and_then(|mut created| {
            created.write_all(text.as_bytes())?;
            created.sync_all()
        })
        .and_then(|()| std::fs::rename(&staging, file))
        .map_err(|error| {
            remove_quietly(&staging);
            format!("cannot write {}: {error}", file.display())
        })
}

/// Move the Harvest file at `path` and its sidecars aside. The next open
/// then starts an empty file. An operator can still read the old one.
///
/// Sidecars with no main file go aside too, so no new file starts beside an
/// old WAL. A failed move refuses. The main file then stays at `path`. See
/// [`move_aside`].
fn set_aside(key: &FleetDbKey, path: &Path) -> Result<(), String> {
    if !path.exists() && !sidecars(path).any(|sidecar| sidecar.exists()) {
        return Ok(());
    }
    let _publish = SideLock::acquire(path, PUBLISH_LOCK_SUFFIX)?;
    // The writer lock needs the main file. With no main file, no runtime
    // has the file open.
    let has_main = path.exists();
    let _writer = if has_main {
        Some(
            autumn_harvest_sqlite::FileWriterLock::acquire(path).map_err(|error| {
                format!("cannot lock {} to set it aside: {error}", path.display())
            })?,
        )
    } else {
        None
    };
    let aside = free_aside(path, unique);
    move_aside(path, &aside, has_main, |from, to| std::fs::rename(from, to))
        .map_err(|error| format!("cannot set {} aside: {error}", path.display()))?;
    if has_main {
        tracing::warn!(tenant = %key, aside = %aside.display(), "the Harvest file does not belong to the tenant database: it is set aside");
    } else {
        tracing::warn!(tenant = %key, aside = %aside.display(), "the Harvest file is missing, but its sidecars stay: they are set aside");
    }
    Ok(())
}

/// The first aside path from `next` that no file of the set uses. A rename
/// replaces its target, and a name from [`unique`] repeats after a restart
/// that reuses the process id. Call it under the publish lock.
fn free_aside(path: &Path, mut next: impl FnMut() -> String) -> PathBuf {
    loop {
        let aside = suffixed(path, &format!(".aside-{}", next()));
        if !aside.exists() && !sidecars(&aside).any(|sidecar| sidecar.exists()) {
            return aside;
        }
    }
}

/// Move the file at `path` and its sidecars to `aside`, with `rename`.
///
/// Each sidecar moves first, and the main file last. So no sidecar stays at
/// `path` without its main file, and no open starts a new file beside an
/// old WAL. A failed move moves back each moved sidecar, last first, and
/// the move refuses. When each move back works, the main file keeps its
/// WAL (issue #2759). Without `has_main`, only the stray sidecars move.
fn move_aside(
    path: &Path,
    aside: &Path,
    has_main: bool,
    rename: impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> Result<(), String> {
    // The Verus model formal/verus/src/set_aside.rs proves this order.
    let mut moved = Vec::new();
    for suffix in SIDECARS {
        let (from, to) = (suffixed(path, suffix), suffixed(aside, suffix));
        match rename(&from, &to) {
            Ok(()) => moved.push((from, to)),
            // The sidecar is absent. A check before the rename could race.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(move_back(moved, &from, &to, &error, &rename)),
        }
    }
    if !has_main {
        return Ok(());
    }
    rename(path, aside).map_err(|error| move_back(moved, path, aside, &error, &rename))
}

/// Move back each sidecar in `moved`, last first, after the failed move of
/// `from` to `to`. A failed move back leaves its sidecar aside. The text
/// names each such sidecar. The next open sets the main file aside under a
/// new name, so the operator must move the sidecar back before it.
fn move_back(
    moved: Vec<(PathBuf, PathBuf)>,
    from: &Path,
    to: &Path,
    error: &std::io::Error,
    rename: impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> String {
    use std::fmt::Write as _;
    let mut text = format!(
        "cannot move {} to {}: {error}",
        from.display(),
        to.display()
    );
    for (home, aside) in moved.into_iter().rev() {
        if let Err(error) = rename(&aside, &home) {
            let _ = write!(
                text,
                ". {} stays aside: move it back to {} before the next open of the tenant: {error}",
                aside.display(),
                home.display()
            );
        }
    }
    text
}

/// Publish the restored file `staging` at `path`. See
/// [`Replicas::publish_plan`].
fn publish(staging: &Path, path: &Path, replace: bool) -> Result<(), String> {
    let _publish = SideLock::acquire(path, PUBLISH_LOCK_SUFFIX)?;
    let _writer = if path.exists() {
        if !replace {
            // Another opener published the file first. Open that file.
            return Ok(());
        }
        Some(
            autumn_harvest_sqlite::FileWriterLock::acquire(path).map_err(|error| {
                format!("cannot lock {} to replace it: {error}", path.display())
            })?,
        )
    } else {
        None
    };
    // The frames of the old file must not replay onto the restored one. So
    // its sidecars move aside first. A failure puts them back, and the old
    // file keeps its WAL.
    let moved = move_sidecars_aside(path)?;
    if let Err(error) = std::fs::rename(staging, path) {
        return Err(put_back(&moved, error.to_string()));
    }
    // A copy that stays has a private name, so no open reads it.
    for sidecar in &moved {
        remove_quietly(&aside_of(sidecar));
    }
    Ok(())
}

/// The private name of `sidecar` while a publish runs. The publish lock
/// makes it unique to that publish.
fn aside_of(sidecar: &Path) -> PathBuf {
    suffixed(sidecar, ".publishing")
}

/// Move each sidecar of `path` to its private name. When one cannot move,
/// put back the ones that moved, and refuse.
fn move_sidecars_aside(path: &Path) -> Result<Vec<PathBuf>, String> {
    let mut moved = Vec::new();
    for sidecar in sidecars(path) {
        match std::fs::rename(&sidecar, aside_of(&sidecar)) {
            Ok(()) => moved.push(sidecar),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                let why = format!("cannot move {} aside: {error}", sidecar.display());
                return Err(put_back(&moved, why));
            }
        }
    }
    Ok(moved)
}

/// Put back each sidecar in `moved`. Give `why`, and name each sidecar that
/// did not come back.
fn put_back(moved: &[PathBuf], why: String) -> String {
    use std::fmt::Write as _;
    let mut why = why;
    for sidecar in moved {
        if let Err(error) = std::fs::rename(aside_of(sidecar), sidecar) {
            let _ = write!(why, "; cannot put back {}: {error}", sidecar.display());
        }
    }
    why
}

/// An OS lock on `<file><suffix>`. It waits for another holder.
struct SideLock {
    _file: File,
}

impl SideLock {
    fn acquire(path: &Path, suffix: &str) -> Result<Self, String> {
        let name = suffixed(path, suffix);
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&name)
            .map_err(|error| format!("cannot open {}: {error}", name.display()))?;
        file.lock()
            .map_err(|error| format!("cannot lock {}: {error}", name.display()))?;
        Ok(Self { _file: file })
    }
}

/// A name part that no other staging file of this host has.
fn unique() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

/// The private path that a restore builds before it publishes.
fn staging_of(path: &Path) -> PathBuf {
    suffixed(path, &format!(".restoring-{}", unique()))
}

fn sidecars(path: &Path) -> impl Iterator<Item = PathBuf> + '_ {
    SIDECARS.iter().map(move |suffix| suffixed(path, suffix))
}

/// Remove a private file and its sidecars. A missing file is not an error.
fn discard(path: &Path) {
    remove_quietly(path);
    for sidecar in sidecars(path) {
        remove_quietly(&sidecar);
    }
}

/// Remove `file`. A missing file is not an error.
fn remove_quietly(file: &Path) {
    let _ = std::fs::remove_file(file);
}

#[cfg(test)]
mod tests {
    use super::*;
    use autumn_web::replication::FileDestination;

    fn fleet(root: &Path) -> DatabaseFleet {
        let config: autumn_web::config::DatabaseFleetConfig =
            serde_json::from_value(serde_json::json!({
                "mode": "tenant",
                "root": root.display().to_string(),
            }))
            .expect("fleet config");
        DatabaseFleet::builder(config).build().expect("fleet")
    }

    fn settings() -> ReplicationSettings {
        ReplicationSettings {
            database_path: PathBuf::new(),
            root: "app/test".to_owned(),
            sync_interval: Duration::from_secs(1),
            snapshot_interval: Duration::from_secs(3600),
            max_wal_bytes: 4 * 1024 * 1024,
            retention: Duration::from_secs(3600),
            verify_interval: None,
        }
    }

    fn replicas(dir: &Path) -> Replicas {
        let destination: Arc<dyn ReplicaDestination> =
            Arc::new(FileDestination::new(dir.join("replicas")).expect("destination"));
        Replicas::new(
            TenantReplica::new(destination, settings()),
            Arc::new(autumn_web::time::SystemClock),
            fleet(&dir.join("fleet")),
        )
    }

    /// A Harvest-like WAL file with one table `t`. Only the replicator
    /// checkpoints it.
    fn wal_file(path: &Path) -> rusqlite::Connection {
        let conn = rusqlite::Connection::open(path).expect("open");
        conn.busy_timeout(Duration::from_secs(10)).expect("timeout");
        conn.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE IF NOT EXISTS t (n INTEGER PRIMARY KEY);",
        )
        .expect("schema");
        conn
    }

    fn insert(conn: &rusqlite::Connection, n: i64) {
        conn.execute("INSERT INTO t (n) VALUES (?1)", [n])
            .expect("insert");
    }

    /// Whether a restore of the replica holds the row `n`.
    fn replica_holds(destination: &dyn ReplicaDestination, into: &Path, n: i64) -> bool {
        let plan = restore::plan(destination, "app/test", None).expect("plan");
        restore::apply(destination, &plan, into).expect("restore");
        let conn = rusqlite::Connection::open(into).expect("open the restored file");
        let held = conn
            .query_row("SELECT COUNT(*) FROM t WHERE n = ?1", [n], |row| {
                row.get::<_, i64>(0)
            })
            .expect("count");
        drop(conn);
        discard(into);
        held == 1
    }

    /// A clock that commits one row at each reading. A tick reads its clock
    /// after it scanned the WAL and before it measures what is pending.
    struct CommittingClock {
        conn: Mutex<rusqlite::Connection>,
        next: std::sync::atomic::AtomicI64,
        on: Arc<AtomicBool>,
    }

    impl ClockSource for CommittingClock {
        fn now(&self) -> Timestamp {
            if self.on.load(Ordering::Acquire) {
                let n = self.next.fetch_add(1, Ordering::AcqRel);
                insert(&self.conn.lock().unwrap(), n);
            }
            Timestamp::now()
        }
    }

    /// A write that waits for the replica must not fail because another
    /// write lands while it ships. Each tick here ends with a pending commit
    /// that is newer than the write.
    #[test]
    fn a_commit_during_the_ship_does_not_fail_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let conn = wal_file(&path);
        let destination: Arc<dyn ReplicaDestination> =
            Arc::new(FileDestination::new(dir.path().join("replicas")).expect("destination"));
        let on = Arc::new(AtomicBool::new(false));
        let clock = CommittingClock {
            conn: Mutex::new(wal_file(&path)),
            next: std::sync::atomic::AtomicI64::new(1000),
            on: Arc::clone(&on),
        };
        let mut replicator = Replicator::new(
            ReplicationSettings {
                database_path: path,
                ..settings()
            },
            Arc::clone(&destination),
            Arc::new(ReplicationStatus::new("test")),
        )
        .with_clock(Arc::new(clock));
        insert(&conn, 1);
        ship_committed(&mut replicator, &|| false).expect("the first ship");
        on.store(true, Ordering::Release);
        // Nothing new is committed, so the tick ships nothing and finds a
        // pending commit.
        ship_committed(&mut replicator, &|| false).expect("a ship with nothing to ship");
        insert(&conn, 2);
        ship_committed(&mut replicator, &|| false).expect("a ship beside another writer");
        assert!(replica_holds(&*destination, &dir.path().join("r.db"), 2));
    }

    /// The bytes of an open transaction are not owed to the replica. So they
    /// do not fail the ship of an earlier commit.
    #[test]
    fn an_open_transaction_does_not_fail_the_ship() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let conn = wal_file(&path);
        let destination: Arc<dyn ReplicaDestination> =
            Arc::new(FileDestination::new(dir.path().join("replicas")).expect("destination"));
        let mut replicator = Replicator::new(
            ReplicationSettings {
                database_path: path,
                ..settings()
            },
            Arc::clone(&destination),
            Arc::new(ReplicationStatus::new("test")),
        );
        ship_committed(&mut replicator, &|| false).expect("the first ship");
        insert(&conn, 1);
        // A small page cache spills the pages of an open transaction.
        conn.execute_batch(
            "PRAGMA cache_size = 1; BEGIN IMMEDIATE;
             WITH RECURSIVE s (n) AS (SELECT 100 UNION ALL SELECT n + 1 FROM s WHERE n < 20000)
             INSERT INTO t SELECT n FROM s;",
        )
        .expect("an open transaction");
        ship_committed(&mut replicator, &|| false).expect("the ship");
        let report = replicator.tick().expect("tick");
        assert!(report.pending_bytes > 0, "the transaction must spill");
        ship_committed(&mut replicator, &|| false).expect("a ship with nothing to ship");
        assert!(replica_holds(&*destination, &dir.path().join("r.db"), 1));
        assert!(!replica_holds(&*destination, &dir.path().join("r.db"), 100));
    }

    /// Each shipped write is in a restore that starts right after its ship,
    /// while another connection commits all the time.
    #[test]
    fn a_shipped_write_is_on_the_replica_beside_a_busy_writer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let conn = wal_file(&path);
        let destination: Arc<dyn ReplicaDestination> =
            Arc::new(FileDestination::new(dir.path().join("replicas")).expect("destination"));
        let mut replicator = Replicator::new(
            ReplicationSettings {
                database_path: path.clone(),
                // Each few writes start a new WAL index.
                max_wal_bytes: 64 * 1024,
                ..settings()
            },
            Arc::clone(&destination),
            Arc::new(ReplicationStatus::new("test")),
        );
        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let other = wal_file(&path);
                let mut n = 1_000_000;
                while !stop.load(Ordering::Acquire) {
                    insert(&other, n);
                    n += 1;
                    // SQLite gives no fair turns, so a writer with no pause
                    // can starve each other connection.
                    std::thread::sleep(Duration::from_millis(2));
                }
            });
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                for n in 0..12 {
                    insert(&conn, n);
                    // A writer can hold off the checkpoint of a snapshot.
                    // That is a refusal, and a retry is correct.
                    while let Err(error) = ship_committed(&mut replicator, &|| false) {
                        assert!(error.contains("checkpoint"), "{error}");
                    }
                    let restored = dir.path().join("r.db");
                    assert!(replica_holds(&*destination, &restored, n), "row {n}");
                }
            }));
            stop.store(true, Ordering::Release);
            if let Err(panic) = outcome {
                std::panic::resume_unwind(panic);
            }
        });
    }

    /// A tick that the segment limit cut can leave an older commit behind.
    /// Each other tick ships all that was committed before it.
    #[test]
    fn only_a_cut_tick_leaves_an_older_commit_behind() {
        let report = |bytes, pending_bytes| TickReport {
            bytes,
            pending_bytes,
            ..TickReport::default()
        };
        let most = segment::MAX_SEGMENT_BYTES;
        assert!(ships_all_before_it(&report(0, 0)));
        assert!(ships_all_before_it(&report(0, 4120)));
        assert!(ships_all_before_it(&report(4120, 4120)));
        assert!(ships_all_before_it(&report(most, 0)));
        assert!(!ships_all_before_it(&report(most, 1)));
        assert!(!ships_all_before_it(&report(0, most + 1)));
        assert!(!ships_all_before_it(&report(1, u64::MAX)));
    }

    #[test]
    fn the_harvest_replica_sits_under_the_tenant_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let fleet = fleet(dir.path());
        let key = fleet.key_for("acme").unwrap();
        let root = tenant_harvest_replica_root("app/test", &key);
        assert_eq!(root, format!("{}/harvest", replica_root("app/test", &key)));
        assert!(root.starts_with("app/test/fleet/tenant/"), "{root}");
    }

    /// A tenant database file that `prepare` can read.
    fn database(dir: &Path, name: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, b"tenant").unwrap();
        path
    }

    /// Replace the database file with a new one, as a restore does.
    fn replace_database(path: &Path) {
        let fresh = suffixed(path, ".fresh");
        std::fs::write(&fresh, b"restored").unwrap();
        std::fs::rename(&fresh, path).unwrap();
    }

    /// A restore through `HarvestFleet` keeps its target on disk at the
    /// release. The next open restores the shipped file to it.
    #[test]
    fn a_requested_restore_brings_the_shipped_file_back() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        let path = super::super::fleet::tenant_harvest_file(&replicas.fleet.path_of(&key));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let db = database(path.parent().unwrap(), "acme.db");
        ship_at(&replicas, &key, &path, 7);
        record_database(&path, &db).unwrap();
        assert!(replicas.open_map().is_empty());
        assert!(replicas.parked_map().is_empty(), "the close caught up");

        replicas.request_restore(&key, None);
        replicas.release(&key);
        replace_database(&db);
        replicas.restore_returned(&key);
        replicas.end_restore(&key, true);
        std::fs::remove_file(&path).unwrap();
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 7);
        assert!(
            !suffixed(&path, TARGET_SUFFIX).exists(),
            "the restore ran once"
        );
    }

    /// The target file beside the Harvest file at `path`.
    fn entry(path: &Path) -> Option<Entry> {
        read_entry(path).unwrap()
    }

    /// A target that no replica reaches. An open that applies it fails.
    const fn unreachable() -> Timestamp {
        Timestamp::UNIX_EPOCH
    }

    /// The key and the paths of the tenant `acme`. It writes a database
    /// file.
    fn acme(replicas: &Replicas) -> (FleetDbKey, PathBuf, PathBuf) {
        let key = replicas.fleet.key_for("acme").unwrap();
        let db = replicas.fleet.path_of(&key);
        let path = super::super::fleet::tenant_harvest_file(&db);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&db, b"tenant").unwrap();
        (key, path, db)
    }

    /// A Harvest file at epoch 1 beside its database, and a replica at
    /// epoch 6 that the open can restore.
    fn shipped_acme(dir: &Path, replicas: &Replicas) -> (FleetDbKey, PathBuf, PathBuf) {
        let (key, path, db) = acme(replicas);
        std::fs::create_dir_all(dir.join("b")).unwrap();
        ship_at(replicas, &key, &dir.join("b/acme.harvest.db"), 6);
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&path).unwrap();
        runtime.raise_fleet_epoch(1).unwrap();
        drop(runtime);
        record_database(&path, &db).unwrap();
        (key, path, db)
    }

    /// A `HarvestFleet::restore` of `key` to `target` that publishes a new
    /// database file.
    fn harvest_restore(
        replicas: &Replicas,
        key: &FleetDbKey,
        db: &Path,
        target: Option<Timestamp>,
    ) {
        replicas.request_restore(key, target);
        replicas.release(key);
        replace_database(db);
        replicas.restore_returned(key);
        replicas.end_restore(key, true);
    }

    /// A release with no `HarvestFleet::restore`, such as a delete, keeps no
    /// target. A failed restore drops its target.
    #[test]
    fn only_a_requested_restore_keeps_a_target() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = acme(&replicas);
        replicas.release(&key);
        assert_eq!(entry(&path), None, "a plain release");

        let at = Timestamp::now();
        replicas.request_restore(&key, Some(at));
        replicas.release(&key);
        assert_eq!(
            entry(&path),
            Some(Entry::Pending {
                target: Target::At(at),
                from: database_identity(&db).unwrap(),
                previous: None,
            })
        );
        replicas.end_restore(&key, false);
        assert_eq!(entry(&path), None, "a failed restore");
    }

    /// A failed restore puts back the target of an earlier one that waits
    /// for the next open.
    #[test]
    fn a_failed_restore_keeps_the_earlier_target() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = acme(&replicas);
        let first = Timestamp::now();
        harvest_restore(&replicas, &key, &db, Some(first));
        let committed = Some(Entry::Committed {
            target: Target::At(first),
            of: database_identity(&db).unwrap(),
        });
        assert_eq!(entry(&path), committed);

        replicas.request_restore(&key, None);
        replicas.release(&key);
        replicas.end_restore(&key, false);
        assert_eq!(entry(&path), committed);
    }

    /// A finished restore applies its target even when the database
    /// identity did not change, as a rename on Windows can keep it.
    #[test]
    fn a_committed_target_applies_with_an_unchanged_identity() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        replicas.request_restore(&key, None);
        replicas.release(&key);
        replicas.end_restore(&key, true);
        assert!(matches!(entry(&path), Some(Entry::Committed { .. })));
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 6);
    }

    /// A direct restore after a `HarvestFleet::restore` supersedes its
    /// target. The open follows the latest replica.
    #[test]
    fn a_direct_restore_supersedes_a_committed_target() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        harvest_restore(&replicas, &key, &db, Some(unreachable()));

        replicas.release(&key);
        replace_database(&db);
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 6);
        assert_eq!(entry(&path), None);
    }

    /// The direct restore can put the database on the inode of the recorded
    /// file. The superseded target still shows a new file, so the open
    /// follows the latest replica (issue #2721).
    #[test]
    fn a_superseded_target_follows_a_reused_identity() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        harvest_restore(&replicas, &key, &db, Some(unreachable()));

        replicas.release(&key);
        replace_database(&db);
        // The record now names the new file, as a reused identity does.
        record_database(&path, &db).unwrap();
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 6);
        assert_eq!(entry(&path), None);
    }

    /// A new file can reuse the inode of a removed file. Its birth time
    /// differs, so its identity differs too (issue #2721).
    #[cfg(unix)]
    #[test]
    fn a_new_file_on_a_reused_inode_has_a_new_identity() {
        use std::os::unix::fs::MetadataExt as _;
        let dir = tempfile::tempdir().unwrap();
        let db = database(dir.path(), "acme.db");
        // A file system with no birth time cannot tell the two files apart.
        if std::fs::metadata(&db).unwrap().created().is_err() {
            return;
        }
        let first = database_identity(&db).unwrap();
        assert_eq!(first.split(':').count(), 3, "{first}");
        let inode = std::fs::metadata(&db).unwrap().ino();
        // A parallel test can take the free inode. So try again until the
        // new file reuses it.
        for _ in 0..100 {
            std::fs::remove_file(&db).unwrap();
            // The birth time comes from a coarse clock. One tick is a few ms.
            std::thread::sleep(Duration::from_millis(20));
            database(dir.path(), "acme.db");
            if std::fs::metadata(&db).unwrap().ino() == inode {
                assert_ne!(first, database_identity(&db).unwrap());
                return;
            }
        }
        eprintln!("the file system reused no inode: only the format is checked");
    }

    /// The Unix identity holds the device, the inode and the birth time.
    /// Two files on one inode differ by their birth time (issue #2721).
    #[cfg(unix)]
    #[test]
    fn the_unix_identity_holds_the_birth_time() {
        assert_eq!(unix_identity(1, 2, Some(3)), "1:2:3");
        assert_eq!(unix_identity(1, 2, None), "1:2");
        assert!(!same_file(
            &unix_identity(1, 2, Some(3)),
            &unix_identity(1, 2, Some(4))
        ));
    }

    /// Two identities name one file when each field that both hold is
    /// equal. A record from before issue #2721 holds no birth time.
    #[test]
    fn same_file_compares_the_fields_that_both_hold() {
        assert!(same_file("1:2:3", "1:2:3"));
        assert!(!same_file("1:2:3", "1:2:4"), "a reused inode");
        assert!(!same_file("1:2:3", "1:5:3"), "another inode");
        assert!(same_file("1:2", "1:2:3"), "an older record");
        assert!(same_file("1:2:3", "1:2"), "an older record");
        assert!(!same_file("1:2", "1:5:3"));
        assert!(same_file(NONE, NONE));
        assert!(!same_file(NONE, "1:2:3"), "a missing file");
        assert!(same_file("123", "123"), "a creation time");
        assert!(!same_file("123", "124"), "a creation time");
    }

    /// The identity of `database` without its birth time, as a release
    /// before issue #2721 recorded it.
    #[cfg(unix)]
    fn older_identity(database: &Path) -> String {
        use std::os::unix::fs::MetadataExt as _;
        let meta = std::fs::metadata(database).unwrap();
        format!("{}:{}", meta.dev(), meta.ino())
    }

    /// An open after an upgrade reads a record with no birth time. The
    /// database file did not change, so the open keeps the Harvest file.
    #[cfg(unix)]
    #[test]
    fn an_older_record_keeps_its_harvest_file() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        write_atomic(&suffixed(&path, IDENTITY_SUFFIX), &older_identity(&db)).unwrap();
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 1);
    }

    /// A committed target from before an upgrade names its file with no
    /// birth time. It still applies while that file is current. A target
    /// that no replica reaches refuses the open. A superseded one would not.
    #[cfg(unix)]
    #[test]
    fn an_older_committed_target_still_applies() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        let committed = Entry::Committed {
            target: Target::of(Some(unreachable())),
            of: older_identity(&db),
        };
        write_entry(&path, Some(&committed)).unwrap();
        let refused = replicas.prepare(&key, &path, &db, None).unwrap_err();
        assert!(
            refused.contains("cannot reach the restore target"),
            "{refused}"
        );
        assert_eq!(entry(&path), Some(committed));
    }

    /// A pending target from before an upgrade names its file with no birth
    /// time. The file did not move, so the restore did not publish.
    #[cfg(unix)]
    #[test]
    fn an_older_pending_target_sees_an_unmoved_file() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        let pending = Entry::Pending {
            target: Target::of(Some(unreachable())),
            from: older_identity(&db),
            previous: None,
        };
        write_entry(&path, Some(&pending)).unwrap();
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 1);
        assert_eq!(entry(&path), None);
    }

    /// `replaced` sees a new database file when a target applies, when a
    /// later restore superseded the target, or when the record moved.
    #[test]
    fn replaced_sees_a_superseded_target() {
        assert!(replaced(&Resolution::Superseded::<Target>, false));
        assert!(replaced(&Resolution::Apply(Target::Latest), false));
        assert!(!replaced(&Resolution::Nothing::<Target>, false));
        assert!(replaced(&Resolution::Nothing::<Target>, true));
    }

    /// A direct restore that fails leaves the database. The target still
    /// applies, so this open refuses as the target asks.
    #[test]
    fn a_failed_direct_restore_keeps_the_committed_target() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        harvest_restore(&replicas, &key, &db, Some(unreachable()));

        replicas.release(&key);
        let refused = replicas.prepare(&key, &path, &db, None).unwrap_err();
        assert!(
            refused.contains("cannot reach the restore target"),
            "{refused}"
        );
        assert!(matches!(entry(&path), Some(Entry::Committed { .. })));
    }

    /// A restart after the release keeps the pending target. The open
    /// applies it once the database file changed, and drops it otherwise.
    #[test]
    fn a_restart_after_the_release_keeps_the_pending_target() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        replicas.request_restore(&key, Some(unreachable()));
        replicas.release(&key);
        let restarted = self::replicas(dir.path());
        restarted.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(entry(&path), None, "the restore failed before the restart");

        replicas.request_restore(&key, Some(unreachable()));
        replicas.release(&key);
        replace_database(&db);
        let restarted = self::replicas(dir.path());
        assert!(
            restarted.prepare(&key, &path, &db, None).is_err(),
            "the restore finished"
        );
    }

    /// A release after a restore returned and before its `end_restore` binds
    /// the pending target to the restored file. A later end changes nothing.
    #[test]
    fn a_later_release_binds_the_pending_target() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        replicas.request_restore(&key, Some(unreachable()));
        replicas.release(&key);
        replace_database(&db);
        replicas.restore_returned(&key);

        replicas.release(&key);
        let bound = Some(Entry::Committed {
            target: Target::of(Some(unreachable())),
            of: database_identity(&db).unwrap(),
        });
        assert_eq!(entry(&path), bound);
        replace_database(&db);
        replicas.end_restore(&key, true);
        assert_eq!(entry(&path), bound, "the end found another entry");
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 6);
    }

    /// An open holds the target lock. An end that waits on it never writes
    /// back a target that the open used.
    #[test]
    fn a_late_end_never_writes_back_a_used_target() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = acme(&replicas);
        replicas.request_restore(&key, None);
        replicas.release(&key);
        replace_database(&db);
        replicas.restore_returned(&key);

        let open = SideLock::acquire(&path, TARGET_LOCK_SUFFIX).unwrap();
        std::thread::scope(|scope| {
            let end = scope.spawn(|| replicas.end_restore(&key, true));
            std::thread::sleep(Duration::from_millis(100));
            assert!(
                matches!(entry(&path), Some(Entry::Pending { .. })),
                "the end waits"
            );
            remove_quietly(&suffixed(&path, TARGET_SUFFIX));
            drop(open);
            end.join().unwrap();
        });
        assert_eq!(entry(&path), None);
    }

    /// An open holds the target lock while it restores. A release or an end
    /// waits for it.
    #[test]
    fn an_open_holds_the_target_lock() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        replicas.request_restore(&key, None);
        replicas.release(&key);
        replace_database(&db);
        replicas.restore_returned(&key);

        let held = SideLock::acquire(&path, TARGET_LOCK_SUFFIX).unwrap();
        std::thread::scope(|scope| {
            let open = scope.spawn(|| replicas.prepare(&key, &path, &db, None));
            std::thread::sleep(Duration::from_millis(100));
            assert!(!open.is_finished(), "the open waits");
            assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 1);
            drop(held);
            open.join().unwrap().unwrap();
        });
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 6);
        assert_eq!(entry(&path), None);
    }

    /// A release of another operation can come between the request and the
    /// drain of a restore, as a stale-epoch open does. The last release
    /// rebuilds the entry, so the target follows the restore.
    #[test]
    fn the_last_release_before_the_return_writes_the_target() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        replicas.request_restore(&key, Some(unreachable()));
        // The stale-epoch open releases and replaces the database. Its
        // Harvest open then refuses, so the drain of the restore can start.
        replicas.release(&key);
        replace_database(&db);
        let refused = replicas.prepare(&key, &path, &db, None).unwrap_err();
        assert!(refused.contains("is ending"), "{refused}");
        assert!(matches!(entry(&path), Some(Entry::Pending { .. })), "kept");

        // The restore drains, releases and publishes.
        replicas.release(&key);
        let from = database_identity(&db).unwrap();
        replace_database(&db);
        replicas.restore_returned(&key);
        replicas.end_restore(&key, true);
        assert_eq!(
            entry(&path),
            Some(Entry::Committed {
                target: Target::of(Some(unreachable())),
                of: database_identity(&db).unwrap(),
            })
        );
        assert_ne!(from, database_identity(&db).unwrap());
        assert!(
            replicas.prepare(&key, &path, &db, None).is_err(),
            "the target applies"
        );
    }

    /// An open during the drain of a restore keeps the pending target. It
    /// uses the earlier target, so the pending entry drops that one.
    #[test]
    fn an_open_in_the_drain_keeps_the_pending_target() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        harvest_restore(&replicas, &key, &db, None);
        replicas.request_restore(&key, Some(unreachable()));
        replicas.release(&key);

        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 6);
        let kept = Some(Entry::Pending {
            target: Target::of(Some(unreachable())),
            from: database_identity(&db).unwrap(),
            previous: None,
        });
        assert_eq!(entry(&path), kept);

        replace_database(&db);
        replicas.restore_returned(&key);
        replicas.end_restore(&key, true);
        assert!(matches!(entry(&path), Some(Entry::Committed { .. })));
        assert!(
            replicas.prepare(&key, &path, &db, None).is_err(),
            "the target applies"
        );
    }

    /// An open after the publish of a restore and before its return
    /// refuses. It never serves the Harvest file of another point in time.
    #[test]
    fn an_open_before_the_return_waits_for_it() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        replicas.request_restore(&key, Some(unreachable()));
        replicas.release(&key);
        replace_database(&db);

        let refused = replicas.prepare(&key, &path, &db, None).unwrap_err();
        assert!(refused.contains("is ending"), "{refused}");
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 1);
        replicas.restore_returned(&key);
        assert!(
            replicas.prepare(&key, &path, &db, None).is_err(),
            "the target applies after the return"
        );
        assert!(matches!(entry(&path), Some(Entry::Pending { .. })));
        replicas.end_restore(&key, true);
        assert!(matches!(entry(&path), Some(Entry::Committed { .. })));
    }

    /// A release drops a target whose database file is gone. An inode number
    /// that comes back then never revives it.
    #[test]
    fn a_release_drops_a_superseded_target() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, _db) = acme(&replicas);
        let gone = Entry::Committed {
            target: Target::Latest,
            of: "1:1".to_owned(),
        };
        write_entry(&path, Some(&gone)).unwrap();
        replicas.release(&key);
        assert_eq!(entry(&path), None);
    }

    /// A superseded target shows a new database file. The open restores the
    /// Harvest file, with a database record or without one. The record can
    /// name a new file that reuses the recorded identity (issue #2721).
    #[test]
    fn a_superseded_target_restores_the_harvest_file() {
        for recorded in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let replicas = replicas(dir.path());
            let (key, path, db) = shipped_acme(dir.path(), &replicas);
            let gone = Entry::Committed {
                target: Target::Latest,
                of: "1:1".to_owned(),
            };
            write_entry(&path, Some(&gone)).unwrap();
            if !recorded {
                std::fs::remove_file(suffixed(&path, IDENTITY_SUFFIX)).unwrap();
            }
            replicas.prepare(&key, &path, &db, None).unwrap();
            assert_eq!(
                autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(),
                6,
                "recorded: {recorded}"
            );
            assert_eq!(entry(&path), None, "recorded: {recorded}");
        }
    }

    /// A restart after a failed restore keeps the earlier target that the
    /// pending entry holds.
    #[test]
    fn a_restart_keeps_the_earlier_target_of_a_failed_restore() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = shipped_acme(dir.path(), &replicas);
        let pending = Entry::Pending {
            target: Target::Latest,
            from: database_identity(&db).unwrap(),
            previous: Some(Target::of(Some(unreachable()))),
        };
        write_entry(&path, Some(&pending)).unwrap();
        let restarted = self::replicas(dir.path());
        assert!(
            restarted.prepare(&key, &path, &db, None).is_err(),
            "the earlier target applies"
        );
    }

    /// A restore of a deleted tenant has no database file at its release.
    /// The entry names no file, so it applies to the restored one.
    #[test]
    fn a_release_with_no_database_names_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = acme(&replicas);
        std::fs::remove_file(&db).unwrap();
        replicas.request_restore(&key, None);
        replicas.release(&key);
        assert_eq!(
            entry(&path),
            Some(Entry::Pending {
                target: Target::Latest,
                from: NONE.to_owned(),
                previous: None,
            })
        );
    }

    /// A release replaces an unreadable target, so no restore stays stuck
    /// on it.
    #[test]
    fn a_release_replaces_an_unreadable_target() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, _db) = acme(&replicas);
        std::fs::write(suffixed(&path, TARGET_SUFFIX), "garbage text").unwrap();
        replicas.release(&key);
        assert_eq!(entry(&path), None, "a plain release drops it");

        std::fs::write(suffixed(&path, TARGET_SUFFIX), "garbage text").unwrap();
        replicas.request_restore(&key, None);
        replicas.release(&key);
        assert!(matches!(entry(&path), Some(Entry::Pending { .. })));
    }

    /// A restore whose release could not write its target still keeps it
    /// at the end. A restore that the fleet refused before its drain keeps
    /// nothing.
    #[test]
    fn the_end_keeps_a_target_that_the_release_lost() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let (key, path, db) = acme(&replicas);
        replicas.request_restore(&key, None);
        replicas.end_restore(&key, false);
        assert_eq!(entry(&path), None, "refused before the drain");

        replicas.request_restore(&key, None);
        if let Some(requested) = replicas.requested_map().get_mut(&key) {
            requested.released = true;
        }
        replace_database(&db);
        replicas.restore_returned(&key);
        replicas.end_restore(&key, true);
        assert_eq!(
            entry(&path),
            Some(Entry::Committed {
                target: Target::Latest,
                of: database_identity(&db).unwrap(),
            })
        );
    }

    /// Each entry reads back unchanged. An entry in the older format names
    /// no file. The parser refuses other text.
    #[test]
    fn a_target_entry_reads_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("acme.harvest.db");
        let at = "2026-11-12T05:00:00.250Z".parse::<Timestamp>().unwrap();
        for written in [
            Entry::Committed {
                target: Target::At(at),
                of: "64768:42".to_owned(),
            },
            Entry::Pending {
                target: Target::Latest,
                from: NONE.to_owned(),
                previous: Some(Target::At(at)),
            },
            Entry::Pending {
                target: Target::At(at),
                from: "64768:42".to_owned(),
                previous: None,
            },
        ] {
            write_entry(&path, Some(&written)).unwrap();
            assert_eq!(entry(&path), Some(written));
        }
        for (text, target) in [
            ("latest", Target::Latest),
            ("committed 2026-11-12T05:00:00.250Z", Target::At(at)),
        ] {
            std::fs::write(suffixed(&path, TARGET_SUFFIX), text).unwrap();
            let older = Entry::Pending {
                target,
                from: NONE.to_owned(),
                previous: None,
            };
            assert_eq!(entry(&path), Some(older), "{text}");
        }
        for text in [
            "",
            "soon",
            "committed 1:2 soon",
            "pending 1:2 latest",
            "pending 1:2 soon -",
        ] {
            std::fs::write(suffixed(&path, TARGET_SUFFIX), text).unwrap();
            assert!(read_entry(&path).is_err(), "{text}");
        }
        write_entry(&path, None).unwrap();
        assert_eq!(entry(&path), None);
    }

    /// The kernel gives the result of each row of the rule.
    #[test]
    fn resolve_target_gives_the_target_of_each_entry() {
        use Held::{Committed, Nothing, Pending};
        assert_eq!(resolve_target::<u8>(Nothing), Resolution::Nothing);
        assert_eq!(
            resolve_target(Committed {
                target: 1,
                current: true
            }),
            Resolution::Apply(1)
        );
        assert_eq!(
            resolve_target(Committed {
                target: 1,
                current: false
            }),
            Resolution::Superseded
        );
        for previous in [None, Some(2)] {
            assert_eq!(
                resolve_target(Pending {
                    target: 1,
                    moved: true,
                    previous
                }),
                Resolution::Apply(1)
            );
        }
        assert_eq!(
            resolve_target(Pending {
                target: 1,
                moved: false,
                previous: Some(2)
            }),
            Resolution::Apply(2)
        );
        assert_eq!(
            resolve_target(Pending {
                target: 1_u8,
                moved: false,
                previous: None
            }),
            Resolution::Nothing
        );
    }

    /// A target beside an unchanged database is stale. The open drops it
    /// and keeps the file.
    #[test]
    fn a_target_beside_an_unchanged_database_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        let path = dir.path().join("acme.harvest.db");
        let db = database(dir.path(), "acme.db");
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&path).unwrap();
        runtime.raise_fleet_epoch(4).unwrap();
        drop(runtime);
        record_database(&path, &db).unwrap();
        let pending = Entry::Pending {
            target: Target::Latest,
            from: database_identity(&db).unwrap(),
            previous: None,
        };
        write_entry(&path, Some(&pending)).unwrap();
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 4);
        assert_eq!(entry(&path), None);
    }

    /// A file from before the database record still follows a requested
    /// restore.
    #[test]
    fn a_target_applies_to_a_file_with_no_record() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        std::fs::create_dir_all(dir.path().join("b")).unwrap();
        ship_at(&replicas, &key, &dir.path().join("b/acme.harvest.db"), 6);

        let path = dir.path().join("acme.harvest.db");
        let db = database(dir.path(), "acme.db");
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&path).unwrap();
        runtime.raise_fleet_epoch(1).unwrap();
        drop(runtime);
        let pending = Entry::Pending {
            target: Target::Latest,
            from: NONE.to_owned(),
            previous: None,
        };
        write_entry(&path, Some(&pending)).unwrap();
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 6);
    }

    /// A restore records the database before its target goes. An open that
    /// stops after `prepare` then keeps the restored file.
    #[test]
    fn a_restore_records_the_database_before_the_target_goes() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        std::fs::create_dir_all(dir.path().join("b")).unwrap();
        ship_at(&replicas, &key, &dir.path().join("b/acme.harvest.db"), 6);

        let path = dir.path().join("acme.harvest.db");
        let db = database(dir.path(), "acme.db");
        drop(autumn_harvest_sqlite::SqliteRuntime::open_replicated(&path).unwrap());
        record_database(&path, &db).unwrap();
        let pending = Entry::Pending {
            target: Target::Latest,
            from: database_identity(&db).unwrap(),
            previous: None,
        };
        replace_database(&db);
        write_entry(&path, Some(&pending)).unwrap();
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(
            std::fs::read_to_string(suffixed(&path, IDENTITY_SUFFIX)).unwrap(),
            database_identity(&db).unwrap()
        );
        assert_eq!(entry(&path), None);
    }

    /// A new tenant database with no Harvest replica sets the old Harvest
    /// file aside. A re-created tenant never reads the runs of the old one.
    #[test]
    fn a_new_database_with_no_replica_sets_the_old_file_aside() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        let path = dir.path().join("acme.harvest.db");
        let db = database(dir.path(), "acme.db");
        drop(autumn_harvest_sqlite::SqliteRuntime::open_replicated(&path).unwrap());
        record_database(&path, &db).unwrap();
        replace_database(&db);
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert!(!path.exists(), "the open starts an empty file");
        let aside = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .any(|entry| entry.file_name().to_string_lossy().contains(".aside-"));
        assert!(aside, "an operator can still read the old file");
    }

    /// Where a test file is.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum At {
        Path,
        Aside,
        Nowhere,
    }

    /// The text of the test file of `suffix`. The main file has no suffix.
    fn tag(suffix: &str) -> &[u8] {
        if suffix.is_empty() {
            b"main"
        } else {
            suffix.as_bytes()
        }
    }

    /// A Harvest file in `dir` with the sidecars of `suffixes`. Each file
    /// holds its tag.
    fn file_with(dir: &Path, suffixes: &[&str]) -> PathBuf {
        let path = dir.join("acme.harvest.db");
        for suffix in std::iter::once(&"").chain(suffixes) {
            std::fs::write(suffixed(&path, suffix), tag(suffix)).unwrap();
        }
        path
    }

    /// Where the file of `suffix` is. Its text must be whole, and it must
    /// not be in two places.
    fn at(path: &Path, aside: &Path, suffix: &str) -> At {
        let here = std::fs::read(suffixed(path, suffix)).ok();
        let there = std::fs::read(suffixed(aside, suffix)).ok();
        for found in [&here, &there].into_iter().flatten() {
            assert_eq!(found.as_slice(), tag(suffix), "the text of {suffix:?}");
        }
        match (here, there) {
            (Some(_), None) => At::Path,
            (None, Some(_)) => At::Aside,
            (None, None) => At::Nowhere,
            (Some(_), Some(_)) => panic!("{suffix:?} is in two places"),
        }
    }

    /// Assert that the main file and the sidecars of `suffixes` are at
    /// `want`, and that no other sidecar exists.
    fn assert_together(path: &Path, aside: &Path, suffixes: &[&str], want: At) {
        assert_eq!(at(path, aside, ""), want, "the main file");
        for suffix in SIDECARS {
            let expected = if suffixes.contains(&suffix) {
                want
            } else {
                At::Nowhere
            };
            assert_eq!(at(path, aside, suffix), expected, "{suffix}");
        }
    }

    /// Assert that no sidecar stays at `path` without its main file.
    fn assert_safe(path: &Path) {
        if !path.exists() {
            for sidecar in sidecars(path) {
                assert!(!sidecar.exists(), "{} has no main file", sidecar.display());
            }
        }
    }

    /// A rename that fails for each source in `refused`.
    fn refusing(refused: Vec<PathBuf>) -> impl Fn(&Path, &Path) -> std::io::Result<()> {
        move |from, to| {
            if refused.iter().any(|file| file == from) {
                return Err(std::io::Error::other("the file is in use"));
            }
            std::fs::rename(from, to)
        }
    }

    /// A set-aside moves the main file and each sidecar together.
    #[test]
    fn a_set_aside_moves_each_sidecar_with_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = file_with(dir.path(), &["-wal", "-journal"]);
        set_aside(&FleetDbKey::Slot(1), &path).unwrap();
        let mut aside: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|file| file.to_string_lossy().contains(".aside-"))
            .collect();
        aside.sort();
        assert_eq!(aside.len(), 3, "{aside:?}");
        assert_together(&path, &aside[0], &["-wal", "-journal"], At::Aside);
    }

    /// A set-aside never moves a file onto an earlier aside set. A process
    /// id can repeat after a restart, and so can a name from `unique`.
    #[test]
    fn an_aside_name_in_use_is_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("acme.harvest.db");
        std::fs::write(suffixed(&path, ".aside-a-wal"), b"old").unwrap();
        std::fs::write(suffixed(&path, ".aside-b"), b"old").unwrap();
        let mut names = ["a", "b", "c"].into_iter().map(str::to_owned);
        let aside = free_aside(&path, || names.next().unwrap());
        assert_eq!(aside, suffixed(&path, ".aside-c"));
    }

    /// Sidecars with no main file go aside. A new file never starts beside
    /// an old WAL.
    #[test]
    fn stray_sidecars_go_aside() {
        let dir = tempfile::tempdir().unwrap();
        let path = file_with(dir.path(), &["-wal", "-journal"]);
        std::fs::remove_file(&path).unwrap();
        set_aside(&FleetDbKey::Slot(1), &path).unwrap();
        assert_safe(&path);
        let aside = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().contains(".aside-"))
            .count();
        assert_eq!(aside, 2, "an operator can still read the sidecars");
    }

    /// An open of a missing Harvest file sets each stray sidecar aside
    /// first. With no replica, the open then starts an empty file.
    #[test]
    fn an_open_never_starts_a_file_beside_a_stray_wal() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        let path = file_with(dir.path(), &["-wal"]);
        std::fs::remove_file(&path).unwrap();
        let db = database(dir.path(), "acme.db");
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_safe(&path);
    }

    /// A sidecar that cannot move refuses the set-aside. The main file
    /// keeps its WAL, so no old frame replays onto a new file (issue #2759).
    #[test]
    fn a_sidecar_that_cannot_move_refuses_the_set_aside() {
        let dir = tempfile::tempdir().unwrap();
        let path = file_with(dir.path(), &["-wal", "-shm"]);
        let aside = suffixed(&path, ".aside-test");
        let shm = suffixed(&path, "-shm");
        let error = move_aside(&path, &aside, true, refusing(vec![shm.clone()]))
            .expect_err("the -shm cannot move");
        assert!(error.contains(&shm.display().to_string()), "{error}");
        assert!(error.contains("the file is in use"), "{error}");
        assert_together(&path, &aside, &["-wal", "-shm"], At::Path);
    }

    /// A main file that cannot move keeps its sidecars. They move back.
    #[test]
    fn a_main_file_that_cannot_move_keeps_its_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let path = file_with(dir.path(), &["-wal", "-journal"]);
        let aside = suffixed(&path, ".aside-test");
        let error = move_aside(&path, &aside, true, refusing(vec![path.clone()]))
            .expect_err("the main file cannot move");
        assert!(error.contains("the file is in use"), "{error}");
        assert_together(&path, &aside, &["-wal", "-journal"], At::Path);
    }

    /// A failed move back leaves a sidecar aside. The main file stays, so
    /// the set-aside stays safe. The error names the stranded sidecar.
    #[test]
    fn a_failed_undo_names_the_stranded_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let path = file_with(dir.path(), &["-wal", "-shm"]);
        let aside = suffixed(&path, ".aside-test");
        let stranded = suffixed(&aside, "-wal");
        let refused = vec![suffixed(&path, "-shm"), stranded.clone()];
        let error =
            move_aside(&path, &aside, true, refusing(refused)).expect_err("the -shm cannot move");
        assert!(error.contains(&stranded.display().to_string()), "{error}");
        assert_eq!(at(&path, &aside, ""), At::Path);
        assert_eq!(at(&path, &aside, "-shm"), At::Path);
        assert_eq!(at(&path, &aside, "-wal"), At::Aside);
        assert_safe(&path);
    }

    proptest::proptest! {
        // This test runs the real mover under each fault script. It checks
        // the outcome that the Verus model formal/verus/src/set_aside.rs
        // gives. `fails` holds the fault of each forward rename, in call
        // order. `back` tells which sidecar cannot move back.
        #[test]
        fn the_mover_keeps_the_files_together(
            has_main in proptest::bool::ANY,
            present in proptest::array::uniform3(proptest::bool::ANY),
            fails in proptest::array::uniform4(proptest::bool::ANY),
            back in proptest::array::uniform3(proptest::bool::ANY),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let suffixes: Vec<&str> = SIDECARS
                .iter()
                .zip(present)
                .filter_map(|(suffix, present)| present.then_some(*suffix))
                .collect();
            let path = file_with(dir.path(), &suffixes);
            if !has_main {
                std::fs::remove_file(&path).unwrap();
            }
            let aside = suffixed(&path, ".aside-test");
            let prefix = aside.to_string_lossy().into_owned();
            let calls = std::cell::Cell::new(0_usize);
            let moved = std::cell::RefCell::new(Vec::new());
            let undone = std::cell::RefCell::new(Vec::new());
            let rename = |from: &Path, to: &Path| {
                if has_main {
                    assert_safe(&path);
                }
                let backward = from.to_string_lossy().starts_with(&prefix);
                let named = if backward { from } else { to };
                let suffix = named.to_string_lossy()[prefix.len()..].to_owned();
                let index = SIDECARS.iter().position(|known| *known == suffix);
                if backward {
                    let index = index.expect("only a sidecar moves back");
                    undone.borrow_mut().push(index);
                    if back[index] {
                        return Err(std::io::Error::other("injected"));
                    }
                } else if fails[calls.replace(calls.get() + 1)] {
                    return Err(std::io::Error::other("injected"));
                }
                std::fs::rename(from, to)?;
                if let (false, Some(index)) = (backward, index) {
                    moved.borrow_mut().push(index);
                }
                Ok(())
            };
            let result = move_aside(&path, &aside, has_main, rename);
            if has_main {
                assert_safe(&path);
            }

            // The outcome of the model under the same scripts.
            let stop = fails[..SIDECARS.len()].iter().position(|fails| *fails);
            let ok = stop.is_none() && (!has_main || !fails[SIDECARS.len()]);
            let reached = stop.unwrap_or(SIDECARS.len());
            proptest::prop_assert_eq!(result.is_ok(), ok, "{:?}", result);
            let main = match (has_main, ok) {
                (false, _) => At::Nowhere,
                (true, true) => At::Aside,
                (true, false) => At::Path,
            };
            proptest::prop_assert_eq!(at(&path, &aside, ""), main);
            for (index, suffix) in SIDECARS.iter().enumerate() {
                let want = if !present[index] {
                    At::Nowhere
                } else if ok || (index < reached && back[index]) {
                    At::Aside
                } else {
                    At::Path
                };
                proptest::prop_assert_eq!(at(&path, &aside, suffix), want, "{}", suffix);
            }

            // A failure moves back each moved sidecar, last first.
            let mut moved = moved.into_inner();
            moved.reverse();
            let want = if ok { Vec::new() } else { moved };
            proptest::prop_assert_eq!(undone.into_inner(), want);
        }
    }

    /// Another process that holds a sidecar open blocks its move on
    /// Windows. The set-aside refuses, and the main file keeps its WAL.
    #[cfg(windows)]
    #[test]
    fn a_sidecar_held_open_refuses_the_set_aside() {
        use std::os::windows::fs::OpenOptionsExt as _;
        // The share mode of a reader that refuses a delete or a rename.
        const FILE_SHARE_READ: u32 = 0x1;
        let dir = tempfile::tempdir().unwrap();
        let path = file_with(dir.path(), &["-wal", "-shm"]);
        let shm = suffixed(&path, "-shm");
        let held = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ)
            .open(&shm)
            .unwrap();
        let error = set_aside(&FleetDbKey::Slot(1), &path).expect_err("the -shm is held open");
        assert!(error.contains(&shm.display().to_string()), "{error}");
        drop(held);
        let nowhere = dir.path().join("nowhere");
        assert_together(&path, &nowhere, &["-wal", "-shm"], At::Path);
        set_aside(&FleetDbKey::Slot(1), &path).unwrap();
        assert!(!path.exists(), "the retry sets the file aside");
        assert_safe(&path);
    }

    /// A new tenant database with a Harvest replica takes its latest file.
    #[test]
    fn a_new_database_takes_the_latest_harvest_replica() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        std::fs::create_dir_all(dir.path().join("b")).unwrap();
        ship_at(&replicas, &key, &dir.path().join("b/acme.harvest.db"), 5);

        let path = dir.path().join("acme.harvest.db");
        let db = database(dir.path(), "acme.db");
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&path).unwrap();
        runtime.raise_fleet_epoch(2).unwrap();
        drop(runtime);
        record_database(&path, &db).unwrap();
        replace_database(&db);
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 5);
    }

    /// A publish without replace keeps a file that another opener
    /// published. It never deletes a live file.
    #[test]
    fn a_publish_keeps_a_file_that_another_opener_published() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("acme.harvest.db");
        let theirs = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&path).unwrap();
        theirs.raise_fleet_epoch(9).unwrap();
        let staging = dir.path().join("staging.db");
        drop(autumn_harvest_sqlite::SqliteRuntime::open_replicated(&staging).unwrap());
        publish(&staging, &path, false).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 9);
        assert!(suffixed(&path, "-wal").exists(), "their WAL stays");
        drop(theirs);
    }

    /// An old Harvest file with a WAL and a shared-memory file, and a
    /// restored file to publish over it.
    fn old_file_and_staging(dir: &Path) -> (PathBuf, PathBuf) {
        let path = dir.join("acme.harvest.db");
        std::fs::write(&path, b"old").unwrap();
        std::fs::write(suffixed(&path, "-wal"), b"frames").unwrap();
        std::fs::write(suffixed(&path, "-shm"), b"index").unwrap();
        let staging = dir.join("staging.db");
        std::fs::write(&staging, b"restored").unwrap();
        (path, staging)
    }

    /// A sidecar that cannot move aside refuses the publish. The WAL moved
    /// first, and it comes back, so the old file keeps its frames.
    #[test]
    fn a_sidecar_that_cannot_move_refuses_the_publish() {
        let dir = tempfile::tempdir().unwrap();
        let (path, staging) = old_file_and_staging(dir.path());
        let shm = suffixed(&path, "-shm");
        // A directory at the private name stops the move of `-shm` only.
        std::fs::create_dir(aside_of(&shm)).unwrap();
        std::fs::write(aside_of(&shm).join("block"), b"").unwrap();

        let error = publish(&staging, &path, true).expect_err("the -shm cannot move");
        assert!(error.contains("cannot move"), "{error}");
        assert_eq!(std::fs::read(&path).unwrap(), b"old", "the old file stays");
        assert_eq!(
            std::fs::read(suffixed(&path, "-wal")).unwrap(),
            b"frames",
            "the WAL comes back"
        );
        assert_eq!(std::fs::read(&shm).unwrap(), b"index");
        assert!(staging.exists(), "the caller discards the staging file");
    }

    /// A publish removes the old sidecars and their private copies.
    #[test]
    fn a_publish_removes_the_old_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let (path, staging) = old_file_and_staging(dir.path());
        publish(&staging, &path, true).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"restored");
        for sidecar in sidecars(&path) {
            assert!(!sidecar.exists(), "{}", sidecar.display());
            assert!(!aside_of(&sidecar).exists(), "{}", sidecar.display());
        }
    }

    /// A slot database ships under its slot prefix.
    #[test]
    fn a_slot_replica_sits_under_the_slot_prefix() {
        let root = tenant_harvest_replica_root("app/test", &FleetDbKey::Slot(42));
        assert_eq!(root, "app/test/fleet/slot/00042/harvest");
    }

    /// A destination that refuses each upload while it is down. Its next
    /// read can also block a file, as [`block`] does.
    struct Flaky {
        inner: FileDestination,
        down: AtomicBool,
        blocked: Mutex<Option<PathBuf>>,
    }

    impl Flaky {
        fn new(dir: &Path, down: bool) -> Arc<Self> {
            Arc::new(Self {
                inner: FileDestination::new(dir.join("replicas")).unwrap(),
                down: AtomicBool::new(down),
                blocked: Mutex::new(None),
            })
        }

        /// The [`Replicas`] that ship to this destination.
        fn replicas(self: &Arc<Self>, dir: &Path) -> Replicas {
            Replicas::new(
                TenantReplica::new(Arc::clone(self) as Arc<dyn ReplicaDestination>, settings()),
                Arc::new(autumn_web::time::SystemClock),
                fleet(&dir.join("fleet")),
            )
        }

        /// Block `file` at the next read. An open reads the replica after
        /// it reads the target, and before it records the database.
        fn block_at_next_read(&self, file: PathBuf) {
            *self.blocked.lock().unwrap() = Some(file);
        }

        fn read(&self) {
            let blocked = self.blocked.lock().unwrap().take();
            if let Some(file) = blocked {
                block(&file);
            }
        }

        fn refused(&self) -> Result<(), autumn_web::replication::DestinationError> {
            if self.down.load(Ordering::SeqCst) {
                return Err(autumn_web::replication::DestinationError::Io {
                    op: "put",
                    detail: "the destination is down".to_owned(),
                });
            }
            Ok(())
        }
    }

    impl ReplicaDestination for Flaky {
        fn describe(&self) -> String {
            self.inner.describe()
        }
        fn put(
            &self,
            key: &str,
            body: &[u8],
        ) -> Result<(), autumn_web::replication::DestinationError> {
            self.refused()?;
            self.inner.put(key, body)
        }
        fn put_file(
            &self,
            key: &str,
            path: &Path,
        ) -> Result<(), autumn_web::replication::DestinationError> {
            self.refused()?;
            self.inner.put_file(key, path)
        }
        fn get(&self, key: &str) -> Result<Vec<u8>, autumn_web::replication::DestinationError> {
            self.read();
            self.inner.get(key)
        }
        fn get_to_file(
            &self,
            key: &str,
            path: &Path,
        ) -> Result<(), autumn_web::replication::DestinationError> {
            self.read();
            self.inner.get_to_file(key, path)
        }
        fn list(
            &self,
            prefix: &str,
        ) -> Result<Vec<String>, autumn_web::replication::DestinationError> {
            self.read();
            self.inner.list(prefix)
        }
        fn delete(&self, key: &str) -> Result<(), autumn_web::replication::DestinationError> {
            self.inner.delete(key)
        }
    }

    /// A close that cannot ship parks its shipper. The loop ships the
    /// backlog once the destination is back, then drops the shipper.
    #[test]
    fn a_failed_close_parks_the_shipper_until_the_backlog_ships() {
        let dir = tempfile::tempdir().unwrap();
        let flaky = Flaky::new(dir.path(), false);
        let replicas = flaky.replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        let path = super::super::fleet::tenant_harvest_file(&replicas.fleet.path_of(&key));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&path).unwrap();
        runtime.raise_fleet_epoch(1).unwrap();
        replicas.attach(&key, &path, None);
        replicas.tick_all();

        runtime.raise_fleet_epoch(2).unwrap();
        flaky.down.store(true, Ordering::SeqCst);
        drop(runtime);
        replicas.close(&key);
        assert!(replicas.parked_map().contains_key(&key), "the close parked");

        flaky.down.store(false, Ordering::SeqCst);
        replicas.tick_all();
        assert!(replicas.parked_map().is_empty(), "the backlog shipped");

        let restored = dir.path().join("restored.harvest.db");
        let Planned::Plan(plan) = replicas.plan(&key, None).unwrap() else {
            panic!("the replica has a file");
        };
        replicas
            .publish_plan(&key, &restored, &plan, false)
            .unwrap();
        assert_eq!(
            autumn_harvest_sqlite::fleet_epoch::read(&restored).unwrap(),
            2
        );
    }

    /// A release drops a parked shipper, so a delete never waits on it.
    #[test]
    fn a_release_drops_a_parked_shipper() {
        let dir = tempfile::tempdir().unwrap();
        let flaky = Flaky::new(dir.path(), true);
        let replicas = flaky.replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        let path = dir.path().join("acme.harvest.db");
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&path).unwrap();
        runtime.raise_fleet_epoch(1).unwrap();
        replicas.attach(&key, &path, None);
        drop(runtime);
        replicas.close(&key);
        assert!(replicas.parked_map().contains_key(&key));
        replicas.release(&key);
        assert!(replicas.parked_map().is_empty());
    }

    /// Put a non-empty directory at `file`. `remove_file` then fails on
    /// each OS. It keeps the text of `file` as `<file>.kept`.
    fn block(file: &Path) {
        std::fs::rename(file, suffixed(file, ".kept")).unwrap();
        std::fs::create_dir(file).unwrap();
        std::fs::write(file.join("block"), b"").unwrap();
    }

    /// Undo [`block`]. The target file is back as the failed removal left
    /// it.
    fn unblock(file: &Path) {
        std::fs::remove_dir_all(file).unwrap();
        std::fs::rename(suffixed(file, ".kept"), file).unwrap();
    }

    /// A `HarvestFleet::restore` of `acme` that waits for the next open. The
    /// open removes its target, and that removal fails.
    fn a_blocked_target(dir: &Path) -> (Replicas, FleetDbKey, PathBuf, PathBuf) {
        let flaky = Flaky::new(dir, false);
        let replicas = flaky.replicas(dir);
        let (key, path, db) = shipped_acme(dir, &replicas);
        harvest_restore(&replicas, &key, &db, None);
        assert!(matches!(entry(&path), Some(Entry::Committed { .. })));
        flaky.block_at_next_read(suffixed(&path, TARGET_SUFFIX));
        (replicas, key, path, db)
    }

    /// Open `key` while its target is blocked. The open must refuse at the
    /// removal of the target, after the restore.
    fn refuse_at_the_target(replicas: &Replicas, key: &FleetDbKey, path: &Path, db: &Path) {
        let refused = replicas.prepare(key, path, db, None);
        let error = refused.expect_err("the target stays, so the open refuses");
        assert!(error.contains("cannot remove"), "{error}");
    }

    /// A failed removal of the target refuses the open. No runtime then
    /// writes a run that the next open rolls back (issue #2753).
    #[test]
    fn a_failed_target_removal_refuses_the_open() {
        let dir = tempfile::tempdir().unwrap();
        let (replicas, key, path, db) = a_blocked_target(dir.path());
        refuse_at_the_target(&replicas, &key, &path, &db);
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 6);
        assert_eq!(
            std::fs::read_to_string(suffixed(&path, IDENTITY_SUFFIX)).unwrap(),
            database_identity(&db).unwrap(),
            "the record is written before the target goes"
        );
        let kept = std::fs::read_to_string(suffixed(&path, ".restore-target.kept")).unwrap();
        assert!(
            matches!(Entry::parse(&kept), Some(Entry::Committed { .. })),
            "the target stays for the next open"
        );
    }

    /// A retry after a failed removal applies the same target again. The
    /// Harvest file stays at the target, and the target goes.
    #[test]
    fn a_retry_after_a_failed_removal_keeps_the_harvest_file_at_the_target() {
        let dir = tempfile::tempdir().unwrap();
        let (replicas, key, path, db) = a_blocked_target(dir.path());
        refuse_at_the_target(&replicas, &key, &path, &db);
        unblock(&suffixed(&path, TARGET_SUFFIX));
        assert!(matches!(entry(&path), Some(Entry::Committed { .. })));

        // A mark on the file shows that the retry restores it again.
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&path).unwrap();
        runtime.raise_fleet_epoch(9).unwrap();
        drop(runtime);
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 6);
        assert_eq!(entry(&path), None, "the retry removes the target");

        // The runtime writes after the open. A later open keeps the write.
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&path).unwrap();
        runtime.raise_fleet_epoch(7).unwrap();
        drop(runtime);
        replicas.prepare(&key, &path, &db, None).unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 7);
    }

    /// Without a replica, a missing file stays missing.
    #[test]
    fn a_missing_file_with_no_replica_stays_missing() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        let path = dir.path().join("acme.harvest.db");
        let db = database(dir.path(), "acme.db");
        replicas.prepare(&key, &path, &db, Some(3)).unwrap();
        assert!(!path.exists());
    }

    /// Ship a Harvest file that opened under `epoch`.
    fn ship_at(replicas: &Replicas, key: &FleetDbKey, path: &Path, epoch: u64) {
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(path).unwrap();
        runtime.raise_fleet_epoch(epoch).unwrap();
        replicas.attach(key, path, Some(epoch));
        replicas.tick_all();
        drop(runtime);
        replicas.close(key);
    }

    /// A local file from epoch 1 never opens once another owner shipped
    /// epoch 2. The open under epoch 3 replaces it.
    #[test]
    fn a_file_older_than_the_replica_epoch_is_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        std::fs::create_dir_all(dir.path().join("b")).unwrap();
        ship_at(&replicas, &key, &dir.path().join("b/acme.harvest.db"), 2);

        let local = dir.path().join("acme.harvest.db");
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&local).unwrap();
        runtime.raise_fleet_epoch(1).unwrap();
        drop(runtime);
        replicas
            .prepare(&key, &local, &database(dir.path(), "acme.db"), Some(3))
            .unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&local).unwrap(), 2);
    }

    /// A replica at the epoch of this host is its own. The file stays.
    #[test]
    fn a_replica_of_the_own_epoch_does_not_replace_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        std::fs::create_dir_all(dir.path().join("b")).unwrap();
        ship_at(&replicas, &key, &dir.path().join("b/acme.harvest.db"), 3);

        let local = dir.path().join("acme.harvest.db");
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&local).unwrap();
        runtime.raise_fleet_epoch(1).unwrap();
        drop(runtime);
        replicas
            .prepare(&key, &local, &database(dir.path(), "acme.db"), Some(3))
            .unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&local).unwrap(), 1);
    }

    /// A runtime that holds the file blocks its replacement.
    #[test]
    fn a_live_runtime_blocks_the_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        std::fs::create_dir_all(dir.path().join("b")).unwrap();
        ship_at(&replicas, &key, &dir.path().join("b/acme.harvest.db"), 2);

        let local = dir.path().join("acme.harvest.db");
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&local).unwrap();
        runtime.raise_fleet_epoch(1).unwrap();
        let refused = replicas
            .prepare(&key, &local, &database(dir.path(), "acme.db"), Some(3))
            .unwrap_err();
        assert!(refused.contains("cannot lock"), "{refused}");
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&local).unwrap(), 1);
        drop(runtime);
    }

    /// A stale file with no newer epoch at the replica stays.
    #[test]
    fn a_file_with_no_newer_epoch_stays() {
        let dir = tempfile::tempdir().unwrap();
        let replicas = replicas(dir.path());
        let key = replicas.fleet.key_for("acme").unwrap();
        let path = dir.path().join("acme.harvest.db");
        let runtime = autumn_harvest_sqlite::SqliteRuntime::open_replicated(&path).unwrap();
        runtime.raise_fleet_epoch(1).unwrap();
        drop(runtime);
        replicas
            .prepare(&key, &path, &database(dir.path(), "acme.db"), Some(2))
            .unwrap();
        assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 1);
    }
}
