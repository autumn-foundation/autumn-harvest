//! Per-tenant Harvest in a SQLite fleet app (issue #2472).
//!
//! `HarvestPlugin::sqlite_per_tenant()` gives each open tenant database its
//! own Harvest file and its own driver. The control Harvest keeps running
//! beside them, for platform workflows.
//!
//! ```text
//! fleet open ──► on_open ──► open acme.harvest.db, start a driver,
//!                            register it as a worker of the database
//! fleet close ─► the fleet stops the worker ──► on_close drops the handle
//! fleet delete ► the fleet aborts the worker ─► on_delete removes the file
//! ```
//!
//! Two processes can share one fleet root on one volume (issue #2948). The
//! flock on `<file>.lock` elects the one process that drives each Harvest
//! file. A process that meets the lock of a sibling refuses the open, and
//! keeps that answer for one tick:
//!
//! ```text
//! open ──► a driver here? ──► serve it
//!      └─► the sibling mark of the last tick? ──► refuse (503)
//!      └─► probe <file>.lock, no wait ──► held by a sibling ──► mark, refuse
//!                                     └─► free ──► open and drive it here
//! ```
//!
//! The fleet decides when a tenant is open. A closed tenant runs nothing.
//! Each driver reports when its file next has due work, and a sweep opens the
//! tenant then. See [`super::wake`]. The registry copy of each handle holds no
//! lease, so the plugin never keeps a tenant open by itself. A handle given
//! to a caller holds one, so the tenant stays open while the caller works.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use autumn_harvest::shard::ShardRouter;
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::SqliteError;
use autumn_web::AppState;
use autumn_web::db::fleet::{DatabaseFleet, FleetDatabase, FleetError, FleetLifecycle};
use autumn_web::error::AutumnError;
use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::reexports::axum;
use tokio_util::sync::CancellationToken;

use super::driver::{Driver, Registry, Retention};
use super::fence::FleetWriteFence;
use super::handle::Catalog;
use super::handle::{HarvestSqlite, HarvestSqliteError};
use super::replica::{IDENTITY_SUFFIX, Replicas, TARGET_SUFFIX};
use super::wake::{WakeBook, WakeReport};

/// How long a caller waits for a tenant driver that another task starts.
const START_WAIT: Duration = Duration::from_secs(10);

/// How long a driver waits for another host to answer a read of the
/// default slot file. The wait blocks the driver thread.
const REMOTE_READ: Duration = Duration::from_secs(2);

mod bounded;

/// The files that a delete removes with a Harvest file: the SQLite
/// sidecars and the replica records.
///
/// The `.lock` files stay. The lock module forbids the delete of a lock
/// file while a holder can still have it.
const SIDECARS: [&str; 5] = ["-wal", "-shm", "-journal", IDENTITY_SUFFIX, TARGET_SUFFIX];

tokio::task_local! {
    /// The tenant whose driver runs the current task.
    static CURRENT: FleetDbKey;
}

/// The fleet database of the running activity.
///
/// A tenant driver runs each activity inline on its own task. That task
/// carries the database key. In a `slot` fleet the key is the slot, which
/// many tenants share. Code on the control driver, or on a task that an
/// activity spawns, sees `None`.
///
/// ```rust,ignore
/// #[activity]
/// async fn purge(ctx: &ActivityContext, _: ()) -> Result<(), String> {
///     let key = HarvestTenant::current().ok_or("not a tenant run")?;
///     let fleet = ctx.state::<AppState>().and_then(|s| s.shards()?.fleet().cloned());
///     // Open `key` on the fleet and work on that tenant only.
///     Ok(())
/// }
/// ```
#[derive(Debug, Clone, Copy)]
pub struct HarvestTenant;

impl HarvestTenant {
    /// The key of the tenant whose driver runs this task, or `None`.
    #[must_use]
    pub fn current() -> Option<FleetDbKey> {
        CURRENT.try_with(Clone::clone).ok()
    }
}

/// The agent store namespace of the calling run.
///
/// The agent keys its stores by agent id, with no tenant. Each tenant
/// driver shares the one harness. So a tenant run uses the name of its
/// fleet database as the namespace. A run on the control driver keeps each
/// key as it is. A call off every driver has no tenant, so it is refused.
#[derive(Debug)]
struct FleetStoreScope;

impl autumn_harvest_agent::StoreScope for FleetStoreScope {
    fn namespace(&self) -> Result<Option<String>, autumn_harvest_agent::AgentError> {
        if let Some(key) = HarvestTenant::current() {
            return Ok(Some(key.name()));
        }
        if super::driver::on_driver() {
            return Ok(None);
        }
        Err(autumn_harvest_agent::AgentError::new(
            autumn_harvest_agent::ErrorKind::Config,
            "an agent store call runs off every Harvest driver, so it has no tenant",
        ))
    }
}

/// `state` with the agent stores in the namespace of each tenant, when the
/// app runs a Harvest `per_tenant`.
///
/// A state with no agent harness does not change.
pub fn scope_agent_stores(
    mut state: autumn_harvest::context::SharedStateMap,
    per_tenant: bool,
) -> autumn_harvest::context::SharedStateMap {
    let id = std::any::TypeId::of::<autumn_harvest_agent::AgentHarness>();
    let Some(entry) = per_tenant.then(|| state.remove(&id)).flatten() else {
        return state;
    };
    let entry: Box<dyn std::any::Any + Send + Sync> =
        match entry.downcast::<autumn_harvest_agent::AgentHarness>() {
            Ok(harness) => Box::new(harness.scope_stores(Arc::new(FleetStoreScope))),
            Err(other) => other,
        };
    state.insert(id, entry);
    state
}

/// Where the Harvest file of a fleet database goes: `acme.db` gives
/// `acme.harvest.db`, in the same directory.
#[must_use]
pub fn tenant_harvest_file(database: &Path) -> PathBuf {
    super::sibling_harvest_file(database)
}

/// The boot warning of a fleet whose slots have owners while its Harvest
/// files have no replica. `slots` names the slot files of slot mode, else
/// the tenant files. `None` when the setup needs no warning. The boot
/// refuses nothing.
pub const fn ownership_warning(owned: bool, replicated: bool, slots: bool) -> Option<&'static str> {
    if !owned || replicated {
        return None;
    }
    if slots {
        return Some(
            "fleet ownership is on, but the slot Harvest files have no replica: a host that \
             takes over a slot range from another host starts from its own copy of each slot \
             file, or from none",
        );
    }
    Some(
        "fleet ownership is on, but the tenant Harvest files have no replica: a host that \
         takes over a slot from another host starts from its own copy of each file, or from \
         none",
    )
}

/// One tenant in the registry. The number is the start generation.
///
/// Each start takes a new generation. A start or a driver exit changes only
/// the slot of its own generation, so a late one never removes a newer
/// driver.
enum Slot {
    /// A task opens the file now. Another start returns at once.
    Starting(u64),
    /// The driver runs. This copy holds no lease.
    Running(u64, HarvestSqlite),
}

/// A tenant as [`HarvestFleet::open`] sees it.
enum TenantState {
    /// No driver and no start yet.
    Absent,
    /// Another task opens the file now.
    Starting,
    /// The driver runs.
    Running(HarvestSqlite),
}

/// How the files of a [`HarvestFleet`] split the runs.
#[derive(Debug, Clone)]
pub enum Placement {
    /// One file for each database of the app fleet. The tenant of a run
    /// picks its file.
    Tenant,
    /// One file for each slot of the named `harvest` fleet. The shard
    /// router picks the slot of a run, as on Postgres.
    Slot {
        /// The router over `slots`. Each slot is a writable shard.
        router: ShardRouter,
        /// The slot set, in ascending order.
        slots: Vec<ShardId>,
        /// The probe over the slot files and the control file. A
        /// cross-type continue-as-new asks it who holds the target key. Each
        /// runtime of the fleet and the control runtime share it.
        occupancy: Arc<autumn_harvest_sqlite::SlotFileOccupancy>,
        /// The code schedules that moved off the control file, as the
        /// control file keeps them. Each target slot takes the state of one
        /// once, when it opens.
        carried: Arc<super::slot_schedules::CarriedSchedules>,
    },
}

/// What every tenant driver shares.
struct Shared {
    fleet: DatabaseFleet,
    /// How the files split the runs.
    placement: Placement,
    /// `None` once [`HarvestFleet::release`] ran. The registry holds a clone
    /// of `AppState`, which holds this fleet, so the release breaks a cycle.
    registry: Mutex<Option<Arc<Registry>>>,
    /// The definitions that a tenant handle reads (issue #2468).
    catalog: Arc<Catalog>,
    tick: Duration,
    tenants: Mutex<HashMap<FleetDbKey, Slot>>,
    /// The last start generation.
    generation: AtomicU64,
    /// The shippers of the tenant Harvest files. `None` when the fleet does
    /// not replicate.
    replicas: Option<Arc<Replicas>>,
    /// One [`HarvestFleet::restore`] at a time. Two restores of one tenant
    /// would otherwise swap their targets.
    restore_turn: tokio::sync::Mutex<()>,
    /// The wake times of the tenants. `None` when the app has no control
    /// database: a closed tenant then waits for its next open.
    wakes: Option<Arc<WakeBook>>,
    /// The files that a sibling process drives, each until the end of the
    /// tick of its probe. A refusal in that tick sends no probe.
    siblings: Mutex<HashMap<FleetDbKey, Instant>>,
    /// The inbox of the control database in slot mode. Each open of a file
    /// drains the rows of that file.
    inbox: std::sync::OnceLock<Arc<super::inbox::Inbox>>,
    /// Whether this process is a front: `harvest.worker_enabled = false`.
    /// A front drives no file, so it serves each one through the inbox.
    front: std::sync::atomic::AtomicBool,
    /// The control Harvest file. Each file that this fleet opens copies the
    /// route completion triggers of that file at its open.
    control_file: std::sync::OnceLock<PathBuf>,
    /// Whether an operator drains this process. A drained process opens
    /// no new file. It serves each file that it does not drive through the
    /// inbox, as a front does. See [`super::workers`].
    draining: std::sync::atomic::AtomicBool,
    /// The change streams of this process. Each file that a driver opens
    /// joins each of them.
    change_feeds: super::change_feed::FleetFeeds,
}

/// The per-tenant Harvests of a fleet app.
///
/// The plugin installs one at startup when `HarvestPlugin::sqlite_per_tenant`
/// is on. Get it as an extractor, or with `state.extension::<HarvestFleet>()`.
///
/// ```rust,ignore
/// #[post("/{tenant}/orders")]
/// async fn create(fleet: HarvestFleet, Path(tenant): Path<String>) -> AutumnResult<String> {
///     let harvest = fleet.open_for(&tenant).await.map_err(to_http)?;
///     let run = harvest.start("process_order", json!({}), StartOptions::new()).await.map_err(to_http)?;
///     Ok(run.exec_id.to_string())
/// }
/// ```
#[derive(Clone)]
pub struct HarvestFleet {
    shared: Arc<Shared>,
}

impl std::fmt::Debug for HarvestFleet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HarvestFleet")
            .field("open_tenants", &self.open_tenants())
            .finish_non_exhaustive()
    }
}

impl HarvestFleet {
    pub(crate) fn new(
        fleet: DatabaseFleet,
        registry: Arc<Registry>,
        tick: Duration,
        replicas: Option<Arc<Replicas>>,
        wakes: Option<Arc<WakeBook>>,
        placement: Placement,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                fleet,
                placement,
                catalog: Arc::new(Catalog::of(&registry)),
                registry: Mutex::new(Some(registry)),
                tick,
                tenants: Mutex::new(HashMap::new()),
                generation: AtomicU64::new(0),
                replicas,
                restore_turn: tokio::sync::Mutex::new(()),
                wakes,
                siblings: Mutex::new(HashMap::new()),
                inbox: std::sync::OnceLock::new(),
                front: std::sync::atomic::AtomicBool::new(false),
                control_file: std::sync::OnceLock::new(),
                draining: std::sync::atomic::AtomicBool::new(false),
                change_feeds: super::change_feed::FleetFeeds::default(),
            }),
        }
    }

    /// Give the fleet the control Harvest file. Each later open of a file
    /// copies the route completion triggers of the control file. The boot
    /// sets it before the first open.
    pub(crate) fn set_control_file(&self, control: PathBuf) {
        let _ = self.shared.control_file.set(control);
    }

    /// The control Harvest file, once the boot set it.
    pub(crate) fn control_file(&self) -> Option<&Path> {
        self.shared.control_file.get().map(PathBuf::as_path)
    }

    /// Join `files` to each file that a driver of this process opens. Each
    /// file that runs now joins at once. Returns the id of the join.
    pub(crate) fn join_changes(&self, files: &Arc<super::change_feed::FeedFiles>) -> u64 {
        let id = self.shared.change_feeds.register(files);
        files.reconcile(&self.running_files());
        id
    }

    /// End the join `id` of [`join_changes`](Self::join_changes).
    pub(crate) fn leave_changes(&self, id: u64) {
        self.shared.change_feeds.forget(id);
    }

    /// Each file whose driver runs or starts in this process now, with the
    /// start generation of that driver. One lock covers the whole read.
    pub(crate) fn running_files(&self) -> super::change_feed::LiveFiles {
        let tenants = self.shared.lock();
        let mut running = Vec::new();
        let mut starting = Vec::new();
        for (key, slot) in tenants.iter() {
            match slot {
                Slot::Running(generation, handle) => {
                    running.push((key.clone(), *generation, handle.clone()));
                }
                Slot::Starting(generation) => starting.push((key.clone(), *generation)),
            }
        }
        // A start takes its generation under this lock.
        let newest = self.shared.generation.load(Ordering::Relaxed);
        drop(tenants);
        super::change_feed::LiveFiles {
            running,
            starting,
            newest,
        }
    }

    /// The Harvest file of each database that the change stream watches:
    /// each slot of the set, or each tenant database on this volume. A
    /// file can be missing.
    pub(crate) async fn change_watch_files(&self) -> Vec<(FleetDbKey, PathBuf)> {
        let keys = match &self.shared.placement {
            Placement::Slot { slots, .. } => slots
                .iter()
                .filter_map(|slot| super::slots::key_of(slots, *slot))
                .collect(),
            Placement::Tenant => self.shared.fleet.list().await.unwrap_or_default(),
        };
        keys.into_iter()
            .map(|key| {
                let path = tenant_harvest_file(&self.shared.fleet.path_of(&key));
                (key, path)
            })
            .collect()
    }

    /// Give the fleet the inbox of the control database. Each later open
    /// of a file drains the rows of that file.
    pub(crate) fn set_inbox(&self, inbox: Arc<super::inbox::Inbox>) {
        let _ = self.shared.inbox.set(inbox);
    }

    /// The inbox of the control database, or `None` before the boot gives
    /// it.
    pub(crate) fn inbox(&self) -> Option<&Arc<super::inbox::Inbox>> {
        self.shared.inbox.get()
    }

    /// Make this fleet a front: it drives no file, and it serves each file
    /// through a front handle.
    pub(crate) fn set_front(&self) {
        self.shared
            .front
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether this fleet is a front.
    pub(crate) fn is_front(&self) -> bool {
        self.shared.front.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Drain this fleet: it opens no new file from now on. Each file that
    /// it drives keeps its driver until the heartbeat closes it at the
    /// drain deadline.
    pub(crate) fn set_draining(&self) {
        self.shared
            .draining
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether an operator drains this fleet.
    pub(crate) fn is_draining(&self) -> bool {
        self.shared.draining()
    }

    /// A front handle of the file `key`, which another process drives.
    ///
    /// With `existing`, a missing file is `NotFound`. A start does not
    /// check: the driver creates the file. Without an inbox, the answer is
    /// [`HarvestSqliteError::DrivenElsewhere`] as before.
    fn front_of(
        &self,
        key: &FleetDbKey,
        existing: bool,
    ) -> Result<HarvestSqlite, HarvestSqliteError> {
        let Some(inbox) = self.shared.inbox.get() else {
            return Err(driven_elsewhere(key));
        };
        let path = tenant_harvest_file(&self.shared.fleet.path_of(key));
        if existing && !path.exists() {
            return Err(HarvestSqliteError::Fleet(FleetError::NotFound {
                name: key.name(),
            }));
        }
        let registry = self
            .shared
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| {
                HarvestSqliteError::Tenant(format!(
                    "the per-tenant Harvest has stopped, so {key} gets no front"
                ))
            })?;
        let codecs = registry.codecs.clone();
        let offloader = registry.payload_offloader.clone();
        // The retention of a front runs no pass. It keeps the archiver of
        // the app, so the archived-history read of a front reads the same
        // archive.
        let retention = Retention::for_tenant(&registry.retention)
            .with_archiver(&registry)
            .in_tenant_file(key.tenant().map(ToString::to_string));
        drop(registry);
        let front =
            super::front::Front::new(Arc::clone(inbox), key.name(), i64::from(key.routing_slot()));
        Ok(HarvestSqlite::front(
            path,
            Arc::clone(&self.shared.catalog),
            codecs,
            offloader,
            Arc::new(retention),
            front,
        )
        .with_schedule_slot(self.schedule_slot_of(key))
        .for_tenant(key.clone()))
    }

    /// The slot that the schedule ids of the slot file `key` name, as the
    /// driver of that file names them. The default slot, a tenant file and
    /// a tenant placement name none. So a front answers the schedule id of
    /// the driver.
    fn schedule_slot_of(&self, key: &FleetDbKey) -> Option<ShardId> {
        let (Placement::Slot { router, .. }, FleetDbKey::Slot(slot)) =
            (&self.shared.placement, key)
        else {
            return None;
        };
        let slot = ShardId::new(i32::from(*slot));
        (slot != router.default_shard()).then_some(slot)
    }

    /// The handle of the control file that the relay of this process uses.
    /// It is the driver of this process, or a front handle while a sibling
    /// process drives the control file. `None` before the boot fills either,
    /// and after the release.
    pub(crate) fn relay_control(&self) -> Option<HarvestSqlite> {
        let relay = self
            .shared
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()?
            .relay
            .clone()?;
        relay.control_handle()
    }

    /// A front handle of the slot file that another host owns, for a start
    /// surface.
    ///
    /// An HTTP start, a broker connector, a webhook or an MCP tool start
    /// goes through the inbox, and the owner of the slot applies it. The
    /// owner restores the file before it applies the op.
    ///
    /// # Errors
    ///
    /// Returns `refusal` for any refusal other than `NotOwner`, and the
    /// refusal of [`Self::front_of`] otherwise.
    pub(crate) fn forward_to_owner(
        &self,
        refusal: HarvestSqliteError,
    ) -> Result<HarvestSqlite, HarvestSqliteError> {
        let HarvestSqliteError::Fleet(FleetError::NotOwner { slot, .. }) = &refusal else {
            return Err(refusal);
        };
        let Ok(key) = FleetDbKey::slot(*slot) else {
            return Err(refusal);
        };
        self.front_of(&key, false)
            .map(HarvestSqlite::of_another_host)
    }

    /// A front handle of the slot `slot` of another host, for a liveness
    /// ping of its owner. A missing file there still answers.
    ///
    /// # Errors
    ///
    /// Returns the refusal of a fleet with no inbox or no registry.
    pub(crate) fn front_of_slot(&self, slot: u16) -> Result<HarvestSqlite, HarvestSqliteError> {
        let key = FleetDbKey::slot(slot)
            .map_err(|error| HarvestSqliteError::Tenant(error.to_string()))?;
        self.front_of(&key, false)
            .map(HarvestSqlite::of_another_host)
    }

    /// Whether this host holds the lease of the routing slot `slot`.
    pub(crate) fn holds_slot(&self, slot: u16) -> bool {
        self.database_fleet()
            .ownership()
            .is_some_and(|ownership| ownership.epoch_for(slot).is_some())
    }

    /// Let the slot probe read the schedule queue of the default slot when
    /// another host owns that slot.
    ///
    /// A completion trigger with no queue takes the queue of the schedule of
    /// its target. Slot mode keeps that schedule in the default slot file,
    /// as Postgres keeps it on the default shard. The probe reads a file of
    /// this host directly. For a slot of another host, it sends a read
    /// through the inbox, and the owner answers it from a reader of the file.
    /// A fleet of tenant files has no default slot, so this does nothing.
    pub(crate) fn reach_default_slot_schedules(&self) {
        let Placement::Slot {
            router, occupancy, ..
        } = &self.shared.placement
        else {
            return;
        };
        let Some(key) = u16::try_from(router.default_shard().as_i32())
            .ok()
            .and_then(|slot| FleetDbKey::slot(slot).ok())
        else {
            return;
        };
        // A weak link: the probe lives inside the fleet that it reads.
        let shared = Arc::downgrade(&self.shared);
        occupancy.set_remote_schedule_queue(Box::new(move |workflow_name| {
            let shared = shared
                .upgrade()
                .ok_or_else(|| "the slot fleet has stopped".to_owned())?;
            Self { shared }.remote_schedule_queue(&key, workflow_name)
        }));
    }

    /// The schedule queue of `workflow_name` in the file `key` of another
    /// host, through the inbox.
    ///
    /// The probe runs on the driver thread inside a terminal transaction, so
    /// the read blocks that thread. [`REMOTE_READ`] bounds it. The owner
    /// answers from a reader of the file, never from its driver. So two
    /// hosts that read each other do not wait on each other.
    ///
    /// A worker thread of a multi-thread runtime runs the read itself. On a
    /// current-thread runtime, the driver holds the only thread of the app.
    /// So the read runs on a thread of its own, with a runtime of its own.
    /// Each runtime flavor then reads the same schedule.
    ///
    /// # Errors
    ///
    /// Returns a message when the owner does not answer in time.
    fn remote_schedule_queue(
        &self,
        key: &FleetDbKey,
        workflow_name: &str,
    ) -> Result<Option<String>, String> {
        let file = self
            .front_of(key, false)
            .map_err(|error| error.to_string())?;
        let read = super::forwarded::ScheduleQueue {
            workflow_name: workflow_name.to_owned(),
        };
        bounded::wait_at_most(REMOTE_READ, async move { file.forward(read).await })
            .map_err(|error| format!("the read of the owner of {key} failed: {error}"))?
            .ok_or_else(|| format!("the owner of {key} did not answer in time"))?
            .map_err(|error| error.to_string())
    }

    /// `opened`, or a front handle when another process drives the file.
    fn or_front(
        &self,
        key: &FleetDbKey,
        opened: Result<HarvestSqlite, HarvestSqliteError>,
        existing: bool,
    ) -> Result<HarvestSqlite, HarvestSqliteError> {
        match opened {
            Err(HarvestSqliteError::DrivenElsewhere { .. }) => self.front_of(key, existing),
            other => other,
        }
    }

    /// Install the lifecycle on the fleet, then start a driver for each
    /// tenant that is open already. The fleet calls no `on_open` for those.
    pub(crate) async fn install(&self) {
        self.shared
            .fleet
            .add_lifecycle(Arc::new(TenantLifecycle(Arc::downgrade(&self.shared))));
        let fleet = &self.shared.fleet;
        for key in fleet.open_keys() {
            // A tenant in the middle of its open may have read the hooks
            // before the install. A background open waits for that open.
            let (db, opened) = match fleet.get_open(&key) {
                Some(db) => (db, false),
                None => match fleet.open_background(&key).await {
                    Ok(Some(background)) => (background.db, background.opened),
                    Ok(None) | Err(_) => continue,
                },
            };
            if let Err(error) = self.start_blocking(db).await {
                tracing::warn!(tenant = %key, %error, "cannot start the tenant Harvest");
            }
            if opened {
                // The scan opened a closed tenant. Leave it closed again.
                let _ = fleet.close_if_unused(&key);
            }
        }
    }

    /// Open each slot file that a code schedule targets, so its driver
    /// registers and fires the schedule. Each open records the next wake of
    /// the slot, so a closed slot wakes for its next fire.
    ///
    /// A slot that another host owns is left to its owner. Tenant mode
    /// opens none: the control file holds its code schedules.
    ///
    /// # Errors
    ///
    /// Returns the error of an open, such as a schedule that the slot file
    /// refuses.
    pub(crate) async fn open_schedule_slots(&self) -> Result<(), HarvestSqliteError> {
        let Placement::Slot { router, slots, .. } = &self.shared.placement else {
            return Ok(());
        };
        let Some(registry) = self
            .shared
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        else {
            return Ok(());
        };
        if !registry.scheduler_enabled {
            return Ok(());
        }
        let targeted: Vec<FleetDbKey> = slots
            .iter()
            .filter(|slot| {
                registry
                    .schedules
                    .iter()
                    .any(|schedule| super::slot_schedules::targets_slot(schedule, router, **slot))
            })
            .filter_map(|slot| super::slots::key_of(slots, *slot))
            .filter(|key| self.shared.fleet.owns(key))
            .collect();
        drop(registry);
        for key in targeted {
            match self.open(&key).await {
                Ok(_) => {}
                // The sibling that drives the file fires its schedules.
                Err(HarvestSqliteError::DrivenElsewhere { .. }) => {
                    tracing::info!(slot = %key, "a sibling process drives the slot file");
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// The Harvest of the tenant that `routing_key` routes to. It opens the
    /// tenant database when it is closed.
    ///
    /// # Errors
    ///
    /// [`HarvestSqliteError::Fleet`] when the fleet refuses the key or the
    /// open. [`HarvestSqliteError::Tenant`] when the driver cannot start.
    pub async fn open_for(&self, routing_key: &str) -> Result<HarvestSqlite, HarvestSqliteError> {
        let key = self.shared.fleet.key_for(routing_key)?;
        self.open(&key).await
    }

    /// As [`open_for`](Self::open_for), but only for a database that exists.
    ///
    /// The management API uses it, so a request never creates a tenant,
    /// whatever the fleet's `create_on_demand`.
    ///
    /// It uses a background open. That open never creates a database, so a
    /// delete that races the request cannot bring the tenant back. It never
    /// goes past `max_open`, and it does not count as a use. So a management
    /// read never evicts a tenant that the app uses.
    pub(crate) async fn open_existing_for(
        &self,
        routing_key: &str,
    ) -> Result<HarvestSqlite, HarvestSqliteError> {
        let key = self.shared.fleet.key_for(routing_key)?;
        if self.sibling_driven(&key) {
            return self.front_of(&key, true);
        }
        let Some(background) = self.shared.fleet.open_background(&key).await? else {
            return Err(HarvestSqliteError::Tenant(format!(
                "the fleet has no room to open {key} now (max_open)"
            )));
        };
        self.handle_for(background.db).await
    }

    /// The Harvest of the tenant database `key`. It opens the database when
    /// it is closed.
    ///
    /// The handle holds a lease on the database. The fleet keeps the
    /// database open while any clone of the handle lives.
    ///
    /// # Errors
    ///
    /// As [`open_for`](Self::open_for).
    ///
    /// A file that another process drives gets a front handle. Its writes
    /// go through the inbox to that process.
    pub async fn open(&self, key: &FleetDbKey) -> Result<HarvestSqlite, HarvestSqliteError> {
        let opened = self.open_driven(key).await;
        self.or_front(key, opened, false)
    }

    /// As [`open`](Self::open), but a file that another process drives is
    /// [`HarvestSqliteError::DrivenElsewhere`]. The inbox drain uses it, so
    /// a drain never posts its row to the inbox again.
    pub(crate) async fn open_driven(
        &self,
        key: &FleetDbKey,
    ) -> Result<HarvestSqlite, HarvestSqliteError> {
        self.refuse_sibling(key)?;
        let db = self
            .shared
            .fleet
            .open(key)
            .await
            .map_err(|error| self.shared.typed(key, error))?;
        self.handle_for(db).await
    }

    /// Whether a sibling process on this volume drives the Harvest file of
    /// `key` now. A file with a driver here is never a sibling's.
    ///
    /// A probe that finds the sibling marks the key until the end of the
    /// tick, so the next refusals send no probe. The probe never waits.
    pub(crate) fn sibling_driven(&self, key: &FleetDbKey) -> bool {
        self.is_front()
            || (!self.has_driver(key) && (self.is_draining() || self.shared.sibling_driven(key)))
    }

    /// Whether some process drives the Harvest file of `key` now. It is this
    /// process when its driver runs or starts. It is a sibling when that
    /// sibling holds the lock of the file. A front drives no file, so only
    /// the lock counts there.
    pub(crate) fn driven_anywhere(&self, key: &FleetDbKey) -> bool {
        self.has_driver(key) || self.shared.sibling_driven(key)
    }

    /// Refuse an open of `key` that a sibling process drives.
    fn refuse_sibling(&self, key: &FleetDbKey) -> Result<(), HarvestSqliteError> {
        if self.sibling_driven(key) {
            return Err(driven_elsewhere(key));
        }
        Ok(())
    }

    /// Release the shared registry at shutdown. Later starts refuse.
    ///
    /// The registry holds a clone of `AppState`, and `AppState` holds this
    /// fleet. Without the release, an app that stops never frees its state.
    /// A running tenant driver keeps its own copy until the fleet closes it.
    /// The release also stops the replication loop. A later close still
    /// ships its tenant Harvest file.
    pub fn release(&self) {
        *self
            .shared
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        if let Some(replicas) = &self.shared.replicas {
            replicas.stop();
        }
    }

    /// Whether the tenant Harvest files ship with their tenant databases.
    #[must_use]
    pub fn replicates(&self) -> bool {
        self.shared.replicas.is_some()
    }

    /// Ship each open tenant Harvest file once, and retry each backlog of a
    /// closed one. It blocks, so call it on a blocking thread. The loop does
    /// the same work on its interval. Tests call it to step the replication
    /// without a sleep. Without replication, it does nothing.
    pub fn tick_replicas(&self) {
        if let Some(replicas) = &self.shared.replicas {
            replicas.tick_all();
        }
    }

    /// Restore the tenant database `key` and its Harvest file, as of
    /// `target`, or at their latest state for `None`.
    ///
    /// The fleet restores the database at once. The target stays on disk
    /// beside the Harvest file. The next open of the tenant restores the
    /// Harvest file to it, before the driver starts. When the Harvest
    /// replica cannot reach the target, each open refuses until a new
    /// restore. One restore runs at a time, so two restores never swap
    /// their targets.
    ///
    /// The target names the database file that the restore published. A
    /// later direct `DatabaseFleet::restore` replaces that file, so it
    /// supersedes the target. The Harvest file then goes to its latest
    /// state. A direct restore that fails keeps the target.
    ///
    /// Each release before the fleet restore returns counts as its own. The
    /// last one comes from its drain. A direct restore that ends after that
    /// drain and before the return can take the target. Do not run a direct
    /// restore of the tenant while this one runs.
    ///
    /// # Errors
    ///
    /// [`HarvestSqliteError::Fleet`] when the fleet refuses the restore.
    pub async fn restore(
        &self,
        key: &FleetDbKey,
        target: Option<jiff::Timestamp>,
    ) -> Result<autumn_web::replication::RestoreOutcome, HarvestSqliteError> {
        let Some(replicas) = &self.shared.replicas else {
            let restored = self.shared.fleet.restore(key, target).await?;
            self.shared.wake_now(key);
            return Ok(restored);
        };
        // The steps run in an owned task. A dropped caller then never stops
        // a restore between its request and its end.
        let (shared, replicas, owned) =
            (Arc::clone(&self.shared), Arc::clone(replicas), key.clone());
        let task = tokio::spawn(async move {
            let _turn = shared.restore_turn.lock().await;
            replicas.request_restore(&owned, target);
            let restored = shared.fleet.restore(&owned, target).await;
            replicas.restore_returned(&owned);
            // The end waits for an open that holds the target lock.
            let (ended, ok) = (owned.clone(), restored.is_ok());
            if let Err(error) =
                tokio::task::spawn_blocking(move || replicas.end_restore(&ended, ok)).await
            {
                tracing::error!(tenant = %owned, %error, "the end of the Harvest restore did not run");
            }
            if ok {
                // The restored file can have an earlier deadline. The next
                // sweep opens the tenant, and the open restores the file.
                shared.wake_now(&owned);
            }
            restored
        });
        let restored = task.await.map_err(|error| FleetError::Restore {
            name: key.name(),
            detail: error.to_string(),
        })?;
        Ok(restored?)
    }

    /// How long the shutdown flush ships the backlog of closed tenant
    /// Harvest files: the final flush of the fleet replication.
    pub(crate) fn flush_window(&self) -> Duration {
        self.shared
            .fleet
            .replication()
            .map_or(Duration::from_secs(5), |replication| {
                replication.final_flush()
            })
    }

    /// Ship the backlog of closed tenant Harvest files within `within`. It
    /// blocks, so call it on a blocking thread. The shutdown hook calls it
    /// before [`release`](Self::release).
    pub(crate) fn flush_replicas(&self, within: Duration) {
        if let Some(replicas) = &self.shared.replicas {
            replicas.close_control();
            replicas.flush_parked(within);
        }
    }

    /// The fleet key of the control slot: the default slot of the slot set.
    /// `None` outside slot mode.
    pub(crate) fn control_slot(&self) -> Option<FleetDbKey> {
        match &self.shared.placement {
            Placement::Slot { slots, .. } => slots
                .first()
                .and_then(|first| super::slots::key_of(slots, *first)),
            Placement::Tenant => None,
        }
    }

    /// Make the shared control file at `path` current, when this host holds
    /// the control slot. It returns the fence to open the file under, or
    /// `None` while another host holds the slot. It blocks the thread.
    ///
    /// # Errors
    ///
    /// Returns a message when the fleet has no ownership or no replica, or
    /// when the restore from the replica fails.
    pub(crate) fn take_control(&self, path: &Path) -> Result<Option<Arc<FleetWriteFence>>, String> {
        let slot = self
            .control_slot()
            .ok_or("harvest.sqlite.shared_control needs slot mode")?;
        let ownership = self
            .shared
            .fleet
            .ownership()
            .cloned()
            .ok_or("harvest.sqlite.shared_control needs [database.fleet.ownership]")?;
        let replicas = self
            .shared
            .replicas
            .as_ref()
            .ok_or("harvest.sqlite.shared_control needs a replica of the slot files")?;
        let Some(epoch) = ownership.epoch_for(slot.routing_slot()) else {
            return Ok(None);
        };
        replicas.prepare_control(&slot, path, epoch.get())?;
        Ok(Some(Arc::new(FleetWriteFence::of_slot(
            ownership,
            slot.routing_slot(),
            epoch,
        ))))
    }

    /// Refresh the follower copy of the shared control file at `follower`.
    /// Returns `true` when the copy changed. It blocks the thread.
    ///
    /// # Errors
    ///
    /// Returns a message when the fleet has no replica, or when the
    /// refresh fails.
    pub(crate) fn refresh_control_follower(&self, follower: &Path) -> Result<bool, String> {
        self.shared
            .replicas
            .as_ref()
            .ok_or_else(|| {
                "harvest.sqlite.shared_control needs a replica of the slot files".to_owned()
            })?
            .refresh_control_follower(follower)
    }

    /// Stop the ship of the shared control file, when this host lost the
    /// control slot.
    pub(crate) fn drop_control(&self) {
        if let Some(replicas) = &self.shared.replicas {
            replicas.drop_control();
        }
    }

    /// The ship that a write to the shared control file waits for, when the
    /// replica ships before the answer. A weak link: the handle lives
    /// inside the fleet that owns the shipper.
    pub(crate) fn control_durability(
        &self,
    ) -> Option<Arc<dyn Fn() -> Result<(), String> + Send + Sync>> {
        let replicas = self
            .shared
            .replicas
            .as_ref()
            .filter(|replicas| replicas.ships_before_ack())?;
        let replicas = Arc::downgrade(replicas);
        Some(Arc::new(move || {
            replicas
                .upgrade()
                .ok_or_else(|| "the Harvest replica has stopped".to_owned())?
                .ship_control_now()
        }))
    }

    /// Ship the shared control file at `path`, which this host opened
    /// under `epoch`.
    pub(crate) fn attach_control(&self, path: &Path, epoch: u64) {
        if let (Some(replicas), Some(slot)) = (&self.shared.replicas, self.control_slot()) {
            replicas.attach_control(slot, path, epoch);
        }
    }

    /// The fleet of the tenant databases, or of the slots in slot mode.
    #[must_use]
    pub fn database_fleet(&self) -> &DatabaseFleet {
        &self.shared.fleet
    }

    /// Give the decider of the task market the settings that each slot
    /// driver gets, so a remote cycle reads the same router and occupancy.
    pub(crate) fn place_decider(&self, runtime: &mut autumn_harvest_sqlite::SqliteRuntime) {
        self.shared.place_decisions(runtime);
    }

    /// The router and the slot set in slot mode, else `None`.
    pub(crate) fn slot_placement(&self) -> Option<(&ShardRouter, &[ShardId])> {
        match &self.shared.placement {
            Placement::Slot { router, slots, .. } => Some((router, slots)),
            Placement::Tenant => None,
        }
    }

    /// Whether the definitions hold the workflow `name`.
    pub(crate) fn has_workflow(&self, name: &str) -> bool {
        self.shared
            .catalog
            .workflows
            .iter()
            .any(|workflow| workflow.name == name)
    }

    /// The definition of the workflow `name`, when the definitions hold it.
    pub(crate) fn workflow_info(&self, name: &str) -> Option<&autumn_harvest::info::WorkflowInfo> {
        self.shared
            .catalog
            .workflows
            .iter()
            .find(|workflow| workflow.name == name)
    }

    /// Whether the definitions hold the DAG `name`.
    pub(crate) fn has_dag(&self, name: &str) -> bool {
        self.shared.catalog.dags.iter().any(|dag| dag.name == name)
    }

    /// The Harvest of the database `key`, only when it exists. It uses a
    /// background open, as [`open_existing_for`](Self::open_existing_for)
    /// does.
    ///
    /// # Errors
    ///
    /// [`HarvestSqliteError::Fleet`] when the fleet refuses the open, such
    /// as `NotFound` for a missing file or `NotOwner` for a slot of another
    /// host. [`HarvestSqliteError::Tenant`] with no room or no driver.
    ///
    /// A file that another process drives gets a front handle, as in
    /// [`open`](Self::open).
    pub(crate) async fn open_existing(
        &self,
        key: &FleetDbKey,
    ) -> Result<HarvestSqlite, HarvestSqliteError> {
        let opened = self
            .open_existing_tracked(key)
            .await
            .and_then(|opened| opened.map(|(handle, _)| handle).ok_or_else(|| no_room(key)));
        self.or_front(key, opened, true)
    }

    /// As [`open_existing_tracked`](Self::open_existing_tracked), but a file
    /// that another process drives gets a front handle. A request uses it.
    pub(crate) async fn open_existing_served(
        &self,
        key: &FleetDbKey,
    ) -> Result<Option<(HarvestSqlite, bool)>, HarvestSqliteError> {
        match self.open_existing_tracked(key).await {
            Err(HarvestSqliteError::DrivenElsewhere { .. }) => {
                self.front_of(key, true).map(|handle| Some((handle, false)))
            }
            other => other,
        }
    }

    /// As [`open_existing`](Self::open_existing), and whether this call
    /// opened the database. `None` is no room under `max_open`.
    ///
    /// A fan-out keeps the keys that it opened. It closes one of them with
    /// [`close_background`](Self::close_background) only when a later open
    /// has no room. A failed start closes a database that this call opened.
    ///
    /// # Errors
    ///
    /// As [`open_existing`](Self::open_existing), but no room is `None`.
    pub(crate) async fn open_existing_tracked(
        &self,
        key: &FleetDbKey,
    ) -> Result<Option<(HarvestSqlite, bool)>, HarvestSqliteError> {
        self.refuse_sibling(key)?;
        let background = self
            .shared
            .fleet
            .open_background(key)
            .await
            .map_err(|error| self.shared.typed(key, error))?;
        let Some(background) = background else {
            return Ok(None);
        };
        let opened = background.opened;
        let handle = self.handle_for(background.db).await;
        if opened && handle.is_err() {
            let _ = self.shared.fleet.close_if_unused(key);
        }
        handle.map(|handle| Some((handle, opened)))
    }

    /// Close the database `key` that a background open of this process
    /// opened, when no lease holds it now. Use or a lease keeps it open.
    /// Returns whether the close began.
    ///
    /// The close waits for the drain. A closing database counts against a
    /// hard `max_open`, so the next background open then has room.
    pub(crate) async fn close_background(&self, key: &FleetDbKey) -> bool {
        let begun = self.shared.fleet.close_if_unused(key);
        if begun {
            // The drain began above. This close waits for its end.
            self.shared.fleet.close(key).await;
        }
        begun
    }

    /// Close one open database that only background opens used and that
    /// nothing holds now, and wait for the close. Returns whether a close
    /// began. A file that a request used stays open.
    pub(crate) async fn close_any_background(&self) -> bool {
        for key in self.shared.fleet.open_keys() {
            if self.close_background(&key).await {
                return true;
            }
        }
        false
    }

    /// Whether `key` has a driver that runs or starts now.
    pub(crate) fn has_driver(&self, key: &FleetDbKey) -> bool {
        self.shared.lock().contains_key(key)
    }

    /// The leased handle of the open database `db`. It starts the driver
    /// when the database has none.
    ///
    /// # Errors
    ///
    /// [`HarvestSqliteError::Tenant`] when the driver cannot start.
    pub(crate) async fn handle_of(
        &self,
        db: FleetDatabase,
    ) -> Result<HarvestSqlite, HarvestSqliteError> {
        self.handle_for(db).await
    }

    /// The leased handle of the open database `db`.
    async fn handle_for(&self, db: FleetDatabase) -> Result<HarvestSqlite, HarvestSqliteError> {
        let key = db.key().clone();
        let lease = db.lease();
        let deadline = Instant::now() + START_WAIT;
        loop {
            match self.state(&key) {
                TenantState::Running(handle) => return Ok(handle.with_lease(lease)),
                // The fleet opened it before the lifecycle saw it. A stale
                // open of a lost slot gets no driver: the fleet closes it.
                TenantState::Absent if !FleetWriteFence::of(&self.shared.fleet, &db).holds() => {
                    return Err(super::fence::fenced(format!(
                        "this host no longer holds the slot of {key} at the epoch of its open"
                    )));
                }
                TenantState::Absent => self.start_blocking(db.clone()).await?,
                TenantState::Starting if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                TenantState::Starting => {
                    return Err(HarvestSqliteError::Tenant(format!(
                        "the Harvest of {key} did not start in {START_WAIT:?}"
                    )));
                }
            }
        }
    }

    /// The tenant databases that run a Harvest driver now, sorted.
    #[must_use]
    pub fn open_tenants(&self) -> Vec<FleetDbKey> {
        let tenants = self.shared.lock();
        let mut keys: Vec<FleetDbKey> = tenants
            .iter()
            .filter(|(_, slot)| matches!(slot, Slot::Running(..)))
            .map(|(key, _)| key.clone())
            .collect();
        drop(tenants);
        keys.sort();
        keys
    }

    fn state(&self, key: &FleetDbKey) -> TenantState {
        match self.shared.lock().get(key) {
            None => TenantState::Absent,
            Some(Slot::Starting(_)) => TenantState::Starting,
            Some(Slot::Running(_, handle)) => TenantState::Running(handle.clone()),
        }
    }

    async fn start_blocking(&self, db: FleetDatabase) -> Result<(), HarvestSqliteError> {
        let shared = Arc::clone(&self.shared);
        tokio::task::spawn_blocking(move || shared.start(&db))
            .await
            .map_err(|error| HarvestSqliteError::Tenant(error.to_string()))?
    }
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<FleetDbKey, Slot>> {
        self.tenants.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether an operator drains this process.
    fn draining(&self) -> bool {
        self.draining.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn lock_siblings(&self) -> std::sync::MutexGuard<'_, HashMap<FleetDbKey, Instant>> {
        self.siblings.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the mark of this tick, or else a probe of the lock file,
    /// names a sibling process as the driver of `key`. A failed probe
    /// names none, so the open reports its own error.
    fn sibling_driven(&self, key: &FleetDbKey) -> bool {
        let now = Instant::now();
        {
            let mut siblings = self.lock_siblings();
            match siblings.get(key) {
                Some(until) if *until > now => return true,
                Some(_) => {
                    siblings.remove(key);
                }
                None => {}
            }
        }
        let path = tenant_harvest_file(&self.fleet.path_of(key));
        let held = autumn_harvest_sqlite::held_by_another_process(&path).unwrap_or(false);
        if held {
            self.mark_sibling(key);
        }
        held
    }

    /// Mark `key` as driven by a sibling until the end of this tick.
    fn mark_sibling(&self, key: &FleetDbKey) {
        self.lock_siblings()
            .insert(key.clone(), Instant::now() + self.tick);
    }

    /// The error of a fleet open of `key`. A refusal of the open hook for
    /// a sibling or for a drain keeps its type.
    fn typed(&self, key: &FleetDbKey, error: FleetError) -> HarvestSqliteError {
        let marked = self.draining()
            || self
                .lock_siblings()
                .get(key)
                .is_some_and(|until| *until > Instant::now());
        if marked && matches!(error, FleetError::Unavailable { .. }) {
            return driven_elsewhere(key);
        }
        HarvestSqliteError::Fleet(error)
    }

    /// Ask the next sweep to open `key`.
    fn wake_now(&self, key: &FleetDbKey) {
        if let Some(wakes) = &self.wakes {
            wakes.record(key, Some(jiff::Timestamp::now().as_millisecond()));
        }
    }

    /// Open the tenant's Harvest file and start its driver.
    ///
    /// It blocks on file IO. A second call for a tenant that runs or starts
    /// returns at once, so one file never gets two runtimes.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestSqliteError::Tenant`] when the file cannot open, or
    /// when the fleet closed the tenant while its Harvest started. A closed
    /// write fence gives [`SqliteError::Fenced`].
    fn start(self: &Arc<Self>, db: &FleetDatabase) -> Result<(), HarvestSqliteError> {
        let key = db.key().clone();
        let generation = {
            let mut tenants = self.lock();
            if tenants.contains_key(&key) {
                return Ok(());
            }
            let generation = self.generation.fetch_add(1, Ordering::Relaxed) + 1;
            tenants.insert(key.clone(), Slot::Starting(generation));
            generation
        };
        // A failed or a panicked start clears its `Starting` slot.
        let mut guard = StartGuard {
            shared: self,
            key: &key,
            generation,
            armed: true,
        };
        // A sibling process that drives the file keeps it. The probe goes
        // before the replica step, which could replace the file. A drained
        // process starts no new driver.
        if self.draining() || self.sibling_driven(&key) {
            return Err(driven_elsewhere(&key));
        }
        let handle = match self.open_driver(db, generation) {
            Err(HarvestSqliteError::Sqlite(SqliteError::DatabaseLocked { .. }))
                if self.sibling_driven(&key) =>
            {
                return Err(driven_elsewhere(&key));
            }
            opened => opened?,
        };
        guard.armed = false;
        let mut tenants = self.lock();
        if !matches!(tenants.get(&key), Some(Slot::Starting(slot)) if *slot == generation) {
            // A close removed the slot. The fleet has stopped the driver.
            return Err(HarvestSqliteError::Tenant(format!(
                "{key} closed while its Harvest started"
            )));
        }
        tenants.insert(key.clone(), Slot::Running(generation, handle));
        drop(tenants);
        tracing::info!(tenant = %key, "tenant Harvest is running");
        Ok(())
    }

    /// Give the runtime of a slot file its router, the occupancy probe and
    /// its code schedules, before its driver runs. Returns the slot that the
    /// schedule ids of the file name. A tenant file gets only the canary
    /// probes, which it runs while it is open.
    fn place_on_slot(
        &self,
        runtime: &mut autumn_harvest_sqlite::SqliteRuntime,
        registry: &Registry,
        slot: ShardId,
    ) -> Result<Option<ShardId>, HarvestSqliteError> {
        if matches!(self.placement, Placement::Tenant) {
            super::canary::sync_tenant_probes(runtime, registry)
                .map_err(HarvestSqliteError::Tenant)?;
            return Ok(None);
        }
        if !self.place_decisions(runtime) {
            return Ok(None);
        }
        let Placement::Slot {
            router, carried, ..
        } = &self.placement
        else {
            return Ok(None);
        };
        super::slot_schedules::sync_slot_schedules(runtime, registry, router, slot, carried)
            .map_err(HarvestSqliteError::Tenant)?;
        Ok((slot != router.default_shard()).then_some(slot))
    }

    /// Give `runtime` each setting of the slot placement that a decision
    /// cycle reads: the router and the occupancy probe. Returns `false` for
    /// a tenant placement, which has none.
    ///
    /// The driver of each slot file and the decider of the task market both
    /// call it. So a remote cycle places a child as the driver would.
    fn place_decisions(&self, runtime: &mut autumn_harvest_sqlite::SqliteRuntime) -> bool {
        let Placement::Slot {
            router, occupancy, ..
        } = &self.placement
        else {
            return false;
        };
        runtime.set_shard_router(Some(router.clone()));
        runtime.set_fleet_occupancy(Some(Arc::clone(occupancy) as _));
        true
    }

    fn open_driver(
        self: &Arc<Self>,
        db: &FleetDatabase,
        generation: u64,
    ) -> Result<HarvestSqlite, HarvestSqliteError> {
        let key = db.key().clone();
        let path = tenant_harvest_file(db.path());
        let tokio = tokio::runtime::Handle::try_current().map_err(|error| {
            HarvestSqliteError::Tenant(format!(
                "no Tokio runtime to run the Harvest of {key}: {error}"
            ))
        })?;
        let registry = self
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| {
                HarvestSqliteError::Tenant(format!(
                    "the per-tenant Harvest has stopped, so {key} gets no driver"
                ))
            })?;
        let epoch = db.epoch().map(autumn_web::lock::FencingToken::get);
        if let Some(replicas) = &self.replicas {
            replicas
                .prepare(&key, &path, db.path(), epoch)
                .map_err(HarvestSqliteError::Tenant)?;
        }
        // The fenced open records the epoch, with or without a replica.
        let fence = Arc::new(FleetWriteFence::of(&self.fleet, db));
        let mut runtime = Driver::open_fenced(
            &path,
            &registry,
            self.replicas.is_some(),
            Arc::clone(&fence) as Arc<dyn autumn_harvest_sqlite::fence::WriteFence>,
        )?;
        // Each id that the file mints encodes its slot. A tenant file claims
        // the routing slot of its tenant, which many tenants share. So the
        // claim names the key too.
        let slot = ShardId::new(i32::from(key.routing_slot()));
        runtime.claim_shard(slot, &key.name())?;
        // Postgres keeps the gates in one store, so each file reads the one
        // gate store of the fleet. With a control database file, that store
        // is the control database, which every host shares. Else it is the
        // control file of this host.
        runtime.set_gate_store(registry.gate_store.clone());
        // A Postgres shard holds each route trigger. A file that a create
        // did not reach copies them from the control file before its driver
        // runs.
        let control = self.control_file.get().map(PathBuf::as_path);
        super::completion_triggers::seed_from_control(&mut runtime, control)
            .map_err(HarvestSqliteError::Tenant)?;
        let schedule_slot = self.place_on_slot(&mut runtime, &registry, slot)?;
        let export = tenant_export(&mut runtime, &registry, &key);
        // Each tenant file has its own retention status (issue #2471). The
        // control file sweeps the shared payload store for each tenant.
        let retention = Arc::new(
            Retention::for_tenant(&registry.retention)
                .with_archiver(&registry)
                .in_tenant_file(key.tenant().map(ToString::to_string)),
        );
        let reader = super::open_reader(&path, &registry);
        let callbacks = registry.completion_callbacks.is_some();
        let relay = registry.relay.clone();
        drop(registry);
        let reader = reader.map_err(HarvestSqliteError::Tenant)?;
        if let Some(replicas) = &self.replicas {
            super::replica::record_database(&path, db.path())
                .map_err(HarvestSqliteError::Tenant)?;
            replicas.attach(&key, &path, epoch);
        }
        let stop = CancellationToken::new();
        let weak = Arc::downgrade(self);
        let exit_key = key.clone();
        let exit_fence = Arc::clone(&fence);
        // The driver clears its own slot when it ends, so a dead driver
        // never stays in the registry. A fenced driver also closes its
        // tenant, so the next open runs under a held epoch.
        let on_exit = Box::new(move || {
            if let Some(shared) = weak.upgrade() {
                shared.remove_generation(&exit_key, generation);
                if exit_fence.tripped() {
                    shared.close_fenced(exit_key);
                }
            }
        });
        let _entered = tokio.enter();
        let wake = self
            .wakes
            .as_ref()
            .map(|wakes| WakeReport::new(Arc::clone(wakes), key.clone()));
        let (sender, task, hub) = Driver::spawn_tenant(
            runtime,
            self.tick,
            Arc::clone(&retention),
            key.clone(),
            stop.clone(),
            on_exit,
            wake,
            relay,
        );
        // The fleet stops the driver before it closes the database.
        db.register_worker(stop.clone(), task);
        if stop.is_cancelled() {
            // The fleet had begun to close the tenant, so it stopped the
            // driver at once. The fleet calls no `on_close` for a refused
            // open, so ship the file here.
            if let Some(replicas) = &self.replicas {
                replicas.close(&key);
            }
            return Err(HarvestSqliteError::Tenant(format!(
                "{key} closed while its Harvest started"
            )));
        }
        let catalog = Arc::clone(&self.catalog);
        let handle = HarvestSqlite::new(sender, reader, path, catalog, retention, hub)
            .with_schedule_slot(schedule_slot)
            .fenced_by(fence);
        let handle = self.tenant_handle(&key, handle);
        // Each change stream follows the file before any command reaches
        // it, and before the inbox drain below writes to it.
        self.change_feeds.opened(&key, generation, &handle);
        self.spawn_pumps(db, &handle, &stop, export, callbacks);
        self.drain_inbox(&key, &handle);
        Ok(handle)
    }

    /// `handle` as the handle of the file of `key`, held to the replica when
    /// it ships before the answer.
    ///
    /// Such a replica holds the answer of each driver call until the replica
    /// holds its frames. A weak link: the handle lives inside the fleet that
    /// owns the shippers.
    fn tenant_handle(&self, key: &FleetDbKey, handle: HarvestSqlite) -> HarvestSqlite {
        let handle = handle.for_tenant(key.clone());
        let Some(replicas) = self.replicas.as_ref().filter(|r| r.ships_before_ack()) else {
            return handle;
        };
        let replicas = Arc::downgrade(replicas);
        let ship_key = key.clone();
        handle.durable_by(Arc::new(move || {
            replicas
                .upgrade()
                .ok_or_else(|| "the Harvest replica has stopped".to_owned())?
                .ship_now(&ship_key)
        }))
    }

    /// Spawn the pumps of a tenant file: the write ledger pump with an
    /// export, and the completion-callback pump with a config.
    ///
    /// A pump claims and applies through the driver. Its own token lets
    /// the fleet stop it before the database closes (issue #3074).
    fn spawn_pumps(
        &self,
        db: &FleetDatabase,
        handle: &HarvestSqlite,
        stop: &CancellationToken,
        export: Option<autumn_harvest::write_ledger::WriteLedgerExport>,
        callbacks: bool,
    ) {
        if let Some(export) = export {
            let pump_stop = stop.child_token();
            let pump = super::ledger::spawn(handle.clone(), export, self.tick, pump_stop.clone());
            db.register_worker(pump_stop, pump);
        }
        if callbacks {
            let pump_stop = stop.child_token();
            let pump =
                super::completion_callbacks::spawn(handle.clone(), self.tick, pump_stop.clone());
            db.register_worker(pump_stop, pump);
        }
    }

    /// Drain the inbox rows of the file `key` once its driver runs.
    ///
    /// The first open under a new epoch re-applies each DONE row that the
    /// file lacks, so it runs at each open. The sweep drains the rows that
    /// come later.
    fn drain_inbox(&self, key: &FleetDbKey, handle: &HarvestSqlite) {
        let Some(inbox) = self.inbox.get() else {
            return;
        };
        let (inbox, handle, key) = (Arc::clone(inbox), handle.clone(), key.clone());
        tokio::spawn(async move {
            if let Err(error) = inbox.drain(&handle, &key).await {
                tracing::warn!(slot = %key, %error, "cannot apply the inbox at the open");
            }
        });
    }

    /// Close the tenant `key` of a fenced driver.
    ///
    /// The close runs on its own task. The fleet waits for the driver task
    /// before it closes, and this runs as that task ends. A stale database
    /// then never serves a new driver.
    fn close_fenced(&self, key: FleetDbKey) {
        let Ok(tokio) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let fleet = self.fleet.clone();
        tokio.spawn(async move {
            tracing::warn!(tenant = %key, "the write fence tripped: the tenant closes");
            fleet.close(&key).await;
        });
    }

    /// Remove the slot of `key` when it still has `generation`.
    fn remove_generation(&self, key: &FleetDbKey, generation: u64) {
        let mut tenants = self.lock();
        let ours = match tenants.get(key) {
            Some(Slot::Starting(slot) | Slot::Running(slot, _)) => *slot == generation,
            None => false,
        };
        if ours {
            tenants.remove(key);
        }
    }

    fn released(&self) -> bool {
        self.registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_none()
    }

    fn forget(&self, key: &FleetDbKey) {
        self.lock().remove(key);
    }

    /// Remove the tenant's Harvest file and its sidecars.
    fn erase(&self, key: &FleetDbKey) {
        let path = tenant_harvest_file(&self.fleet.path_of(key));
        let mut files = vec![path.clone()];
        files.extend(SIDECARS.iter().map(|suffix| {
            let mut name = path.clone().into_os_string();
            name.push(suffix);
            PathBuf::from(name)
        }));
        for file in files {
            match std::fs::remove_file(&file) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => tracing::warn!(
                    tenant = %key,
                    file = %file.display(),
                    %error,
                    "cannot remove the tenant Harvest file"
                ),
            }
        }
    }
}

/// The export of a tenant file, after its runtime gets its own stream id
/// (issue #3074).
///
/// Returns `None` with no export. It also returns `None` when the key name
/// does not fit a stream id. That file then records its ledger, but no
/// pump streams it.
fn tenant_export(
    runtime: &mut autumn_harvest_sqlite::SqliteRuntime,
    registry: &Registry,
    key: &FleetDbKey,
) -> Option<autumn_harvest::write_ledger::WriteLedgerExport> {
    let export = registry.write_ledger.as_deref()?.export()?.clone();
    let name = key.name();
    let Some(stream) = super::ledger::tenant_stream(&name) else {
        tracing::error!(
            tenant = %key,
            "the tenant id is too long for a write ledger stream id; this file is not exported"
        );
        return None;
    };
    runtime.set_write_ledger_stream(stream);
    Some(export)
}

/// Clears a `Starting` slot when its start does not finish.
struct StartGuard<'a> {
    shared: &'a Shared,
    key: &'a FleetDbKey,
    generation: u64,
    armed: bool,
}

impl Drop for StartGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.shared.remove_generation(self.key, self.generation);
        }
    }
}

/// The fleet hooks. A weak link: the fleet holds the hooks, and the shared
/// state holds the fleet.
struct TenantLifecycle(Weak<Shared>);

impl FleetLifecycle for TenantLifecycle {
    fn on_open(&self, db: &FleetDatabase) -> Result<(), String> {
        match self.0.upgrade() {
            // After the release, the app still opens its tenants. They only
            // get no Harvest driver.
            Some(shared) if shared.released() => Ok(()),
            Some(shared) => shared.start(db).map_err(|error| error.to_string()),
            None => Ok(()),
        }
    }

    fn on_close(&self, db: &FleetDatabase) {
        if let Some(shared) = self.0.upgrade() {
            shared.forget(db.key());
            // The driver has stopped, so the last frames ship now.
            if let Some(replicas) = &shared.replicas {
                replicas.close(db.key());
            }
        }
    }

    fn release(&self, key: &FleetDbKey) {
        if let Some(replicas) = self.0.upgrade().and_then(|shared| shared.replicas.clone()) {
            replicas.release(key);
        }
    }

    fn on_delete(&self, key: &FleetDbKey) {
        if let Some(shared) = self.0.upgrade() {
            shared.forget(key);
            shared.erase(key);
            if let Some(wakes) = &shared.wakes {
                wakes.forget(key);
            }
            if let Some(replicas) = &shared.replicas {
                replicas.forget(key);
            }
        }
    }
}

impl axum::extract::FromRequestParts<AppState> for HarvestFleet {
    type Rejection = AutumnError;

    fn from_request_parts(
        _parts: &mut axum::http::request::Parts,
        state: &AppState,
    ) -> impl std::future::Future<Output = Result<Self, Self::Rejection>> + Send {
        std::future::ready(
            state
                .extension::<Self>()
                .map(|fleet| (*fleet).clone())
                .ok_or_else(|| {
                    AutumnError::service_unavailable_msg(
                        "per-tenant Harvest is not running: call HarvestPlugin::sqlite_per_tenant",
                    )
                }),
        )
    }
}

/// Run `future` with `key` as the current tenant.
pub fn scoped<F: std::future::Future>(
    key: FleetDbKey,
    future: F,
) -> impl std::future::Future<Output = F::Output> {
    CURRENT.scope(key, future)
}

/// The refusal of an open of `key` whose Harvest file a sibling process
/// drives. The sibling serves it. Retry after a tick, or on the sibling.
pub fn driven_elsewhere(key: &FleetDbKey) -> HarvestSqliteError {
    HarvestSqliteError::DrivenElsewhere {
        key: key.name(),
        retry: true,
    }
}

/// The error of a background open of `key` with no room under `max_open`.
pub fn no_room(key: &FleetDbKey) -> HarvestSqliteError {
    HarvestSqliteError::Tenant(format!(
        "the fleet has no room to open {key} now (max_open)"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shared(root: &Path) -> Arc<Shared> {
        let config: autumn_web::config::DatabaseFleetConfig =
            serde_json::from_value(serde_json::json!({
                "mode": "tenant",
                "root": root.display().to_string(),
            }))
            .expect("fleet config");
        let fleet = DatabaseFleet::builder(config).build().expect("fleet");
        let registry = Arc::new(Registry::empty());
        HarvestFleet::new(
            fleet,
            registry,
            Duration::from_millis(250),
            None,
            None,
            Placement::Tenant,
        )
        .shared
    }

    fn acme(shared: &Shared) -> FleetDbKey {
        shared.fleet.key_for("acme").expect("key")
    }

    /// A late exit of an old driver never removes the slot of a newer one.
    #[test]
    fn only_the_own_generation_leaves_the_registry() {
        let dir = tempfile::tempdir().unwrap();
        let shared = shared(dir.path());
        let key = acme(&shared);
        shared.lock().insert(key.clone(), Slot::Starting(2));
        shared.remove_generation(&key, 1);
        assert!(shared.lock().contains_key(&key), "an old generation");
        shared.remove_generation(&key, 2);
        assert!(!shared.lock().contains_key(&key), "its own generation");
    }

    /// A start that fails or panics never leaves its tenant `Starting`.
    #[test]
    fn an_unfinished_start_clears_its_slot() {
        let dir = tempfile::tempdir().unwrap();
        let shared = shared(dir.path());
        let key = acme(&shared);
        shared.lock().insert(key.clone(), Slot::Starting(7));
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = StartGuard {
                shared: &shared,
                key: &key,
                generation: 7,
                armed: true,
            };
            panic!("the open panicked");
        }));
        assert!(panicked.is_err());
        assert!(!shared.lock().contains_key(&key));

        shared.lock().insert(key.clone(), Slot::Starting(8));
        drop(StartGuard {
            shared: &shared,
            key: &key,
            generation: 8,
            armed: false,
        });
        assert!(shared.lock().contains_key(&key), "a finished start stays");
    }

    /// The registry holds a clone of `AppState`, and `AppState` holds the
    /// fleet handle. A release breaks that cycle at shutdown, and a later
    /// start refuses.
    #[tokio::test]
    async fn a_release_drops_the_registry() {
        let dir = tempfile::tempdir().unwrap();
        let config: autumn_web::config::DatabaseFleetConfig =
            serde_json::from_value(serde_json::json!({
                "mode": "tenant",
                "root": dir.path().display().to_string(),
                "create_on_demand": true,
            }))
            .expect("fleet config");
        let fleet = DatabaseFleet::builder(config).build().expect("fleet");
        let registry = Arc::new(Registry::empty());
        let harvest = HarvestFleet::new(
            fleet.clone(),
            Arc::clone(&registry),
            Duration::from_millis(250),
            None,
            None,
            Placement::Tenant,
        );
        harvest.install().await;
        assert_eq!(Arc::strong_count(&registry), 2);
        harvest.release();
        assert_eq!(Arc::strong_count(&registry), 1, "the fleet let go");
        let error = harvest.open_for("acme").await.unwrap_err();
        assert!(error.to_string().contains("stopped"), "{error}");
        fleet.close_all().await;
    }

    /// Ownership with no replica warns, and changes nothing else.
    #[test]
    fn ownership_without_replicas_warns_at_boot() {
        for slots in [false, true] {
            let warning = ownership_warning(true, false, slots).expect("a warning");
            assert!(
                warning.contains("Harvest files have no replica"),
                "{warning}"
            );
            assert_eq!(warning.contains("slot Harvest files"), slots, "{warning}");
            assert_eq!(ownership_warning(true, true, slots), None);
            assert_eq!(ownership_warning(false, false, slots), None);
            assert_eq!(ownership_warning(false, true, slots), None);
        }
    }

    #[test]
    fn the_harvest_file_sits_next_to_the_tenant_file() {
        assert_eq!(
            tenant_harvest_file(Path::new("/f/00a/acme.db")),
            PathBuf::from("/f/00a/acme.harvest.db")
        );
    }
}
