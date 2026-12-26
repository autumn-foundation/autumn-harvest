//! Who holds a key in the other files of a slot fleet.
//!
//! Slot mode spreads the runs of one app over many Harvest files. Rendezvous
//! routing hashes the pair `(workflow_name, workflow_id)`. So a run that
//! continues as another type can route to another file than its own. The
//! successor lands in the file of the predecessor all the same. The seal and
//! the insert are one transaction, and no transaction spans two files.
//!
//! The runtime checks the key of the target type in its own file. A run of
//! that key in another file would then share the key. So a cross-type
//! continuation asks a [`FleetOccupancy`] about the other files, as a
//! Postgres worker fans out over the other shards. The answer is a
//! [`CrossShardOccupancy`]. An unread file makes the answer indeterminate,
//! and the runtime then fails closed.
//!
//! The control file of a slot fleet is one more file of the fleet. It has the
//! shard [`ShardId::UNENCODED`]. It holds the runs from before slot mode, the
//! schedule fires and the starts of app code. The router never picks it, so
//! a slot file reads it even for a key that routes to the own slot. A run in
//! the control file asks the probe about every slot file.
//!
//! The probe runs on the driver thread of the runtime, inside a decision.
//! So it must be synchronous. It must not wait on an async handle of the
//! app, because that handle can wait on this driver.
//!
//! Slot mode keeps each workflow schedule in the file of the default slot.
//! So the probe also reads the schedule queue of a completion trigger
//! target in that file. A Postgres trigger reads it on the default shard.
//! With `[database.fleet.ownership]`, another host can own the default
//! slot. The probe then asks that host through a [`RemoteScheduleQueue`].
//! That read blocks the driver inside its terminal transaction. So after a
//! read that gets no answer, the probe asks no other host for
//! [`REMOTE_BACKOFF`]. Each trigger in that window takes `default` at once,
//! the answer of the failed read. A dead owner then costs one bounded wait
//! for each window, not one wait for each trigger.
//!
//! The check is a read, not a lock, as on Postgres. A run that starts in
//! another file between the read and the commit is not seen.
//!
//! [`SlotFileOccupancy`] opens each file read only. A read only open of a
//! WAL file with no open writer creates the `-wal` and `-shm` files of the
//! database. A read only connection cannot checkpoint, so its close leaves
//! them in place, empty. The next writer of the file uses them, and its
//! clean close removes them.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use autumn_harvest::shard::ShardRouter;
use autumn_harvest::shard_rules::{CrossShardOccupancy, UninspectedReasonKind, UninspectedShard};
use autumn_harvest::types::ShardId;

/// The files that one question to a [`FleetOccupancy`] reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeScope {
    /// Every file of the fleet except the file of this shard.
    AllBut(ShardId),
    /// The file of [`ShardId::UNENCODED`] only: the control file.
    ///
    /// A slot file asks this when the target key routes to its own slot. Its
    /// own file check covers the slot, but not the control file.
    ControlOnly,
}

/// Reads which other file of a fleet holds a key.
///
/// ```rust,ignore
/// struct NobodyElse(ShardRouter);
///
/// impl FleetOccupancy for NobodyElse {
///     fn router(&self) -> &ShardRouter {
///         &self.0
///     }
///
///     fn occupancy(&self, _scope: ProbeScope, _name: &str, _id: &str) -> CrossShardOccupancy {
///         CrossShardOccupancy::Free
///     }
/// }
///
/// rt.set_fleet_occupancy(Some(Arc::new(NobodyElse(router))));
/// ```
pub trait FleetOccupancy: Send + Sync {
    /// The router of the fleet. It names the slot of a target key.
    ///
    /// The runtime reads it for this check only. So a control file can have
    /// a probe and still mint its own ids, as a file with no router does.
    fn router(&self) -> &ShardRouter;

    /// Who holds `(workflow_name, workflow_id)` in the files of `scope`.
    ///
    /// A run in any state except `CONTINUED_AS_NEW` or `TERMINATED` holds
    /// the key. A file that cannot be read gives
    /// [`CrossShardOccupancy::Indeterminate`].
    fn occupancy(
        &self,
        scope: ProbeScope,
        workflow_name: &str,
        workflow_id: &str,
    ) -> CrossShardOccupancy;

    /// The task queue of the schedule of `workflow_name` in the file of the
    /// default slot.
    ///
    /// Slot mode keeps each workflow schedule in that file only. A Postgres
    /// completion trigger reads the schedule queue of its target on the
    /// default shard. So a trigger of another file reads it here.
    ///
    /// `None` means no such row, or a file that cannot be read. The trigger
    /// then takes `default`, as the Postgres lookup does on an error. The
    /// default implementation reads no file.
    fn default_slot_schedule_queue(&self, _workflow_name: &str) -> Option<String> {
        None
    }
}

/// Whether this host may read the file of a shard now.
type Readable = Box<dyn Fn(ShardId) -> bool + Send + Sync>;

/// Reads the schedule queue of a workflow type in the file of the default
/// slot, on the host that owns that slot.
///
/// `Ok(None)` means no schedule row. `Err` means no answer, such as an owner
/// that does not answer in time. The trigger then takes `default`, as the
/// Postgres lookup does on an error. The read runs on the driver thread, so
/// it must end within a bounded time.
pub type RemoteScheduleQueue = Box<dyn Fn(&str) -> Result<Option<String>, String> + Send + Sync>;

/// How long a probe asks no other host after a [`RemoteScheduleQueue`]
/// read that got no answer.
///
/// An owner that does not answer is down or cut off until its lease lapses
/// and another host takes the slot. Each read in that time waits its full
/// bound on the driver thread. The window keeps one wait for each window.
/// A recovered owner answers again after the window.
pub const REMOTE_BACKOFF: Duration = Duration::from_secs(10);

/// A [`FleetOccupancy`] that opens each other file read only.
///
/// Each file is a `(shard, path)` pair. A missing file holds no run. A
/// shard that `readable` refuses, such as a slot of another host, is not
/// read, so the answer is indeterminate. A file that fails to open or to
/// answer is indeterminate too. A fleet builds one probe and gives the same
/// probe to each of its runtimes.
pub struct SlotFileOccupancy {
    router: ShardRouter,
    files: Vec<(ShardId, PathBuf)>,
    readable: Readable,
    remote: std::sync::OnceLock<RemoteScheduleQueue>,
    /// How long the probe asks no other host after a failed read.
    backoff: Duration,
    /// When the last remote read got no answer.
    failed_at: Mutex<Option<Instant>>,
}

impl std::fmt::Debug for SlotFileOccupancy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlotFileOccupancy")
            .field("files", &self.files.len())
            .finish_non_exhaustive()
    }
}

impl SlotFileOccupancy {
    /// A probe over `files`, with the router of the fleet. `readable` says
    /// whether this host may read the file of a shard at the time of the
    /// probe.
    pub fn new(
        router: ShardRouter,
        files: Vec<(ShardId, PathBuf)>,
        readable: impl Fn(ShardId) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            router,
            files,
            readable: Box::new(readable),
            remote: std::sync::OnceLock::new(),
            backoff: REMOTE_BACKOFF,
            failed_at: Mutex::new(None),
        }
    }

    /// Set how long the probe asks no other host after a remote read that
    /// got no answer. The default is [`REMOTE_BACKOFF`].
    #[must_use]
    pub const fn with_remote_backoff(mut self, backoff: Duration) -> Self {
        self.backoff = backoff;
        self
    }

    /// Set how this probe reads the schedule queue of the default slot
    /// when another host owns it. A second call changes nothing.
    pub fn set_remote_schedule_queue(&self, read: RemoteScheduleQueue) {
        let _ = self.remote.set(read);
    }
}

impl FleetOccupancy for SlotFileOccupancy {
    fn router(&self) -> &ShardRouter {
        &self.router
    }

    fn occupancy(
        &self,
        scope: ProbeScope,
        workflow_name: &str,
        workflow_id: &str,
    ) -> CrossShardOccupancy {
        let mut uninspected = Vec::new();
        for (shard, path) in &self.files {
            let read = match scope {
                ProbeScope::AllBut(own) => *shard != own,
                ProbeScope::ControlOnly => shard.is_unencoded(),
            };
            if !read {
                continue;
            }
            if !(self.readable)(*shard) {
                // The shared failure text advises a retry. A retry on this
                // host meets the same refusal, so the reason says so.
                uninspected.push(UninspectedShard::new(
                    *shard,
                    "this host does not own the slot, so a retry on this host fails too",
                    UninspectedReasonKind::NoPool,
                ));
                continue;
            }
            if !path.exists() {
                continue;
            }
            match file_holder(path, workflow_name, workflow_id) {
                Ok(true) => return CrossShardOccupancy::Occupied { shard: *shard },
                Ok(false) => {}
                Err(error) => uninspected.push(UninspectedShard::new(
                    *shard,
                    error.to_string(),
                    UninspectedReasonKind::QueryError,
                )),
            }
        }
        if uninspected.is_empty() {
            CrossShardOccupancy::Free
        } else {
            CrossShardOccupancy::Indeterminate { uninspected }
        }
    }

    fn default_slot_schedule_queue(&self, workflow_name: &str) -> Option<String> {
        let default = self.router.default_shard();
        let (shard, path) = self.files.iter().find(|(shard, _)| *shard == default)?;
        let read = if (self.readable)(*shard) {
            if !path.exists() {
                return None;
            }
            file_schedule_queue(path, workflow_name).map_err(|error| error.to_string())
        } else {
            // Another host owns the default slot. Ask it, else the read
            // has no answer.
            let remote = self.remote.get()?;
            self.ask_remote(remote, workflow_name)
        };
        read.unwrap_or_else(|error| {
            tracing::warn!(
                %error,
                workflow_name,
                "harvest: could not read the schedule queue of the default slot; the trigger takes default"
            );
            None
        })
    }
}

impl SlotFileOccupancy {
    /// The answer of `remote` for `workflow_name`, or an error at once in
    /// the backoff window of a failed read.
    ///
    /// The probe keeps no answer. So each trigger reads the schedule as it
    /// is now, as a Postgres trigger reads the default shard.
    fn ask_remote(
        &self,
        remote: &RemoteScheduleQueue,
        workflow_name: &str,
    ) -> Result<Option<String>, String> {
        let failed_at = *self
            .failed_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(at) = failed_at
            && at.elapsed() < self.backoff
        {
            return Err("the owner of the default slot did not answer a recent read".to_owned());
        }
        let answer = remote(workflow_name);
        let mut failed_at = self
            .failed_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *failed_at = answer.is_err().then(Instant::now);
        drop(failed_at);
        answer
    }
}

/// The task queue of the schedule `workflow_name` in the file at `path`.
fn file_schedule_queue(
    path: &Path,
    workflow_name: &str,
) -> crate::error::SqliteResult<Option<String>> {
    crate::visibility::SqliteReader::open(path)?.schedule_queue(workflow_name)
}

impl crate::visibility::SqliteReader {
    /// The task queue of the schedule of `workflow_name`, or `None` with no
    /// schedule row. The read touches no payload column.
    ///
    /// # Errors
    ///
    /// Returns a persistence error when the file cannot be read.
    pub fn schedule_queue(
        &self,
        workflow_name: &str,
    ) -> crate::error::SqliteResult<Option<String>> {
        crate::schedule::stored_queue(&self.conn, workflow_name)
    }
}

/// Whether the file at `path` holds a run of the key.
fn file_holder(
    path: &Path,
    workflow_name: &str,
    workflow_id: &str,
) -> crate::error::SqliteResult<bool> {
    let reader = crate::visibility::SqliteReader::open(path)?;
    Ok(reader.key_holder(workflow_name, workflow_id)?.is_some())
}
