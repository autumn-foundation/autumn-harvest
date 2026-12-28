//! The worker registry and the `/workers` routes on SQLite.
//!
//! Each process that drives files writes one row of the registry on the
//! control database. See [`super::registry`]. A heartbeat task refreshes
//! the row at `WorkerConfig::worker_heartbeat_interval`:
//!
//! ```text
//! heartbeat ──► the files that this process drives now
//!           ──► upsert: shard_assignments, in_flight_count, beat + 1
//!           ──► read back: status and drain deadline of an operator
//! Draining  ──► the fleet opens no new file, the market claims no row
//! deadline  ──► give back each market claim in flight
//!           ──► close each driven slot file ──► write Stopped, end
//! ```
//!
//! - `in_flight_count` counts the `RUNNING` tasks of the driven files and
//!   the market claims of the process.
//! - The market claims give back before the row goes `Stopped`. A sweep
//!   reads a `Stopped` claimant as dead, so it never returns a claim whose
//!   body still runs.
//!
//! - `shard_assignments` holds the slots that the process drives now. The
//!   control file is shard `65535` in slot mode, and shard `0` otherwise.
//! - `driven_files` names each file that the process drives now: the
//!   control file, each slot file and each tenant file. A tenant file has
//!   no shard, so only this column names it. A file under a slot owner also
//!   keeps the ownership epoch of its slot.
//! - A slot file that a drain closes has no driver. A sibling process then
//!   opens it on its next request or wake, as after any close.
//! - The control file keeps its driver through a drain. A standby takes it
//!   over only when its driver stops.
//!
//! The routes answer with the Postgres wire types. One table holds each
//! row, so a read needs no dedup. A row with an empty `shard_assignments`
//! covers the control shard, as a Postgres row covers its source shard.
//!
//! The detail and the pinned list read the files of a row that the worker
//! still drives. A crashed process keeps its last row, and a sibling can
//! drive its files before the row goes stale. So a read keeps a file of
//! the row only on each of these signs:
//!
//! - The row is not `Stopped`, and it is not stale.
//! - Under a slot owner, the ownership row of the slot names the owner of
//!   the worker, the epoch of the file and a live lease.
//! - The process of the read does not drive the file, unless it is the
//!   worker. The worker itself reads the files that it drives now.
//! - No other row names the file with a newer epoch, or with a newer
//!   heartbeat when an epoch is missing.
//!
//! A row is stale only on two signs. Its heartbeat is older than the stale
//! window. Its `beat` stayed the same for one stale window on the clock of
//! the reader. A wall clock step then never flags a live worker. The first
//! read of a row starts its window. So a new process shows a dead worker as
//! stale one window after its first read.
//!
//! A first read never flags a row on its heartbeat alone. The heartbeat time
//! comes from the clock of the worker host, and the task market reads the
//! same witness. So a new process that read a slow host clock as a lapse
//! would return the claims of a live worker. The detail, the pinned list and
//! the market use this one rule, so they agree on each row.
//!
//! In slot mode with slot owners, a slot range of another owner whose lease
//! lapsed has no live worker. The reads then answer `partial` and name each
//! slot of that range, as a Postgres read names a down shard.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use autumn_harvest::audit::{OP_WORKER_DRAIN, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_WORKER};
use autumn_harvest::models::HarvestWorker;
use autumn_harvest::payload_codec::{advertise_codec_capability, string_valued_labels};
use autumn_harvest::types::ShardId;
use autumn_harvest::worker_outlier::CohortEpoch;
use autumn_harvest::workers::{
    DrainOutcome, DrainPreviewItem, DrainResponse, PinnedExecutionRow, WorkerFilters, WorkerHealth,
    WorkerRow, WorkerStatus, apply_worker_filters, drain_outcome_for, preview_item_from_row,
    shard_assignments_cover_from_source,
};
use autumn_harvest_sqlite::{ExecutionFilter, SqliteReader};
use autumn_web::db::RuntimeConnection;
use autumn_web::db::fleet_ownership::{OwnershipRow, SlotOwnershipStore};
use autumn_web::error::AutumnError;
use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::reexports::axum;
use axum::extract::{Path as UrlPath, RawQuery, State};
use axum::http::HeaderMap;
use axum::routing::{get, post};
use axum::{Json, Router};
use diesel_async::pooled_connection::deadpool::Pool;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::api::ApiState;
use super::fanout::{CONTROL_SHARD, FILE_SHARD};
use super::registry::{Beat, PublishedStats, Stored, WorkerRegistry};
use super::tenant_harvest_file;
use crate::api::workers::{
    Capability, DrainWorkerRequest, capable_of, drain_deadline, fleet_health_json,
    parse_worker_filters_api, retain_capable_of, retain_snapshot_filters, sort_and_limit,
};
use crate::shard_fanout::{FanoutRows, ShardObservation, collect_fanout_rows};

/// The route of the drain, as its audit rows name it.
const DRAIN_ROUTE: &str = "POST /workers/{worker_id}/drain";

/// The most runs that one pinned list reads from one file.
const PINNED_PAGES: usize = 20;

/// The rows of one page of a pinned read.
const PINNED_PAGE: u32 = 500;

/// The most task ids that a worker detail names per file.
const ACTIVE_TASK_LIMIT: u32 = 1000;

/// The name of the control file in `driven_files`.
const CONTROL_FILE: &str = "control";

/// One file that a process drives, as `driven_files` stores it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct DrivenFile {
    /// [`CONTROL_FILE`], or the fleet key name of a slot or tenant file.
    file: String,
    /// The ownership epoch of the slot of the file. A process with no slot
    /// owner, and the control file, have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    epoch: Option<u64>,
}

/// One file that this process drives now.
struct Driven {
    /// The shard of the file. A tenant file has none.
    shard: Option<i32>,
    /// The name of the file in `driven_files`.
    file: DrivenFile,
    /// The Harvest file.
    path: PathBuf,
}

/// The registry, the beat witness and what the routes read.
pub struct Workers {
    registry: WorkerRegistry,
    witness: Witness,
    /// The control Harvest file.
    control_path: PathBuf,
    /// The default queue and the `requires` of each activity, for
    /// `capable_of`.
    activities: HashMap<String, (Option<&'static str>, Option<&'static str>)>,
    /// The slot owner store of a fleet app.
    owners: Option<Arc<dyn SlotOwnershipStore>>,
    /// The worker id of this process.
    self_id: String,
    /// The queues that the code declares. The queue coverage report names
    /// each one that no live worker polls.
    declared: Vec<String>,
    /// The queues that this process serves when it drives a file. Its own
    /// row names them only after its first heartbeat. `None` serves each
    /// queue, as a driver with no task market and no queue list does.
    own: Option<Vec<String>>,
}

impl Workers {
    /// The registry on `pool`, or on a private memory database when the app
    /// has no control database.
    ///
    /// # Errors
    ///
    /// A message when the table cannot be made.
    pub async fn open(
        pool: Option<Pool<RuntimeConnection>>,
        control_path: PathBuf,
        activities: &[autumn_harvest::info::ActivityInfo],
        owners: Option<Arc<dyn SlotOwnershipStore>>,
        self_id: String,
    ) -> Result<Self, String> {
        let pool = match pool {
            Some(pool) => pool,
            None => autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
                url: Some("sqlite::memory:".to_owned()),
                ..autumn_web::config::DatabaseConfig::default()
            })
            .map_err(|error| format!("worker registry: {error}"))?
            .ok_or_else(|| "worker registry: no memory database".to_owned())?,
        };
        Ok(Self {
            registry: WorkerRegistry::open(pool).await?,
            witness: Witness::default(),
            control_path,
            activities: activities
                .iter()
                .map(|info| (info.name.to_owned(), (info.default_queue, info.requires)))
                .collect(),
            owners,
            self_id,
            declared: Vec::new(),
            own: Some(Vec::new()),
        })
    }

    /// The registry table on the control database.
    pub(super) const fn registry(&self) -> &WorkerRegistry {
        &self.registry
    }

    /// The registry with the queues that the code declares.
    #[must_use]
    pub(super) fn with_declared(mut self, declared: Vec<String>) -> Self {
        self.declared = declared;
        self
    }

    /// The queues that the code declares.
    pub(super) fn declared(&self) -> &[String] {
        &self.declared
    }

    /// The registry with the queues that this process serves when it drives
    /// a file. `None` serves each queue.
    #[must_use]
    pub(super) fn with_own(mut self, own: Option<Vec<String>>) -> Self {
        self.own = own;
        self
    }

    /// The queues that this process serves when it drives a file. `None`
    /// serves each queue.
    pub(super) fn own(&self) -> Option<&[String]> {
        self.own.as_deref()
    }

    /// The health of `row` on the clock of this process.
    fn health(&self, row: &Stored, threshold: Duration) -> WorkerHealth {
        self.witness.health(row, threshold, Instant::now())
    }

    /// How each worker of `ids` looks to the task market of this process.
    ///
    /// A `Stopped` row is dead at once. An `Active` or `Draining` row is
    /// dead when the witness reads it stale.
    ///
    /// # Errors
    ///
    /// A message when the registry read fails.
    pub(super) async fn sightings(
        &self,
        ids: &std::collections::HashSet<String>,
        threshold: Duration,
    ) -> Result<HashMap<String, Sighting>, String> {
        let rows = self.registry.rows().await?;
        Ok(rows
            .iter()
            .filter(|row| ids.contains(&row.worker_id))
            .map(|row| {
                let dead = row.status == WorkerStatus::Stopped.as_str()
                    || self.health(row, threshold) == WorkerHealth::Stale;
                let sighting = if dead { Sighting::Dead } else { Sighting::Live };
                (row.worker_id.clone(), sighting)
            })
            .collect())
    }

    /// The declared queues that no live worker row serves, with `own` as
    /// the queues that this process serves.
    ///
    /// A decision or a task of such a queue waits until a process that
    /// serves it starts.
    ///
    /// # Errors
    ///
    /// A message when the registry read fails.
    pub(super) async fn unserved_queues(
        &self,
        declared: &[String],
        own: &[String],
        threshold: Duration,
    ) -> Result<Vec<String>, String> {
        let rows = self.registry.rows().await?;
        let mut served: std::collections::HashSet<String> = own.iter().cloned().collect();
        for row in rows.iter().filter(|row| {
            row.status != WorkerStatus::Stopped.as_str()
                && self.health(row, threshold) == WorkerHealth::Healthy
        }) {
            if row.serves_every_queue() {
                return Ok(Vec::new());
            }
            served.extend(serde_json::from_str::<Vec<String>>(&row.queues).unwrap_or_default());
        }
        Ok(declared
            .iter()
            .filter(|queue| !served.contains(*queue))
            .cloned()
            .collect())
    }

    /// The time when `row` goes stale, on the clocks of this process.
    fn live_until(&self, row: &Stored, threshold: Duration) -> jiff::Timestamp {
        self.witness
            .live_until(row, threshold, Instant::now(), jiff::Timestamp::now())
    }

    /// The Postgres row of `stored`.
    fn row_of(&self, stored: &Stored, threshold: Duration) -> WorkerRow {
        WorkerRow {
            worker: worker_of(stored),
            health: self.health(stored, threshold),
            active_task_ids: Vec::new(),
        }
    }

    /// Each row with the shard that it covers when its assignment is
    /// empty, and the completeness of the read.
    async fn view(&self, state: &ApiState) -> FanoutRows<(i32, WorkerRow)> {
        collect_fanout_rows(self.observations(state).await)
    }

    /// The rows of the registry under the control shard, and one failed
    /// observation for each slot of a lapsed slot owner.
    pub(super) async fn observations(
        &self,
        state: &ApiState,
    ) -> Vec<ShardObservation<(i32, WorkerRow)>> {
        let source = control_shard(state);
        let observation = match self.health_rows(state).await {
            Ok(rows) => ShardObservation {
                shard_id: source,
                rows: rows.into_iter().map(|row| (source, row.row)).collect(),
                error: None,
            },
            Err(error) => ShardObservation {
                shard_id: source,
                rows: Vec::new(),
                error: Some(error),
            },
        };
        let mut observations = vec![observation];
        observations.extend(self.lapsed_slots(state).await);
        observations
    }

    /// Each row of the registry with its slot owner, on the clock of this
    /// process.
    ///
    /// # Errors
    ///
    /// Returns the text of a failed read of the registry.
    pub(super) async fn health_rows(&self, state: &ApiState) -> Result<Vec<OwnedRow>, String> {
        let threshold = state.flags.worker_stale_threshold();
        let stored = self.registry.rows().await?;
        self.witness.keep(&stored);
        Ok(stored
            .iter()
            .map(|row| OwnedRow {
                row: self.row_of(row, threshold),
                owner: row.owner.clone(),
                scheduler: row.fires_schedules(),
                handlers: super::market::claim_state::Handlers::of_stored(row.handlers.as_deref()),
                every_queue: row.serves_every_queue(),
                stats: row.published_stats().map(|stats| (stats, row.beat)),
            })
            .collect())
    }

    /// One failed observation for each slot of a remote owner whose lease
    /// lapsed. An owner store that fails to read names none.
    async fn lapsed_slots(&self, state: &ApiState) -> Vec<ShardObservation<(i32, WorkerRow)>> {
        let Some(store) = &self.owners else {
            return Vec::new();
        };
        let Some(fleet) = state.fleet.get() else {
            return Vec::new();
        };
        let Some((_, slots)) = fleet.slot_placement() else {
            return Vec::new();
        };
        let own = fleet
            .database_fleet()
            .ownership()
            .map(|ownership| ownership.owner().as_str().to_owned());
        let Ok(rows) = store.rows().await else {
            return Vec::new();
        };
        let now = jiff::Timestamp::now().as_millisecond();
        let mut lapsed = Vec::new();
        for row in rows {
            if Some(row.owner.as_str()) == own.as_deref() || row.lease_expires_ms > now {
                continue;
            }
            for slot in slots {
                let Ok(raw) = u16::try_from(slot.as_i32()) else {
                    continue;
                };
                if row.range.contains(raw) {
                    lapsed.push(ShardObservation {
                        shard_id: slot.as_i32(),
                        rows: Vec::new(),
                        error: Some(format!(
                            "the lease of slot owner {} on slots {} lapsed",
                            row.owner, row.range
                        )),
                    });
                }
            }
        }
        lapsed
    }

    /// The Harvest file of a stored file name, if it exists.
    fn path_of(&self, state: &ApiState, file: &DrivenFile) -> Option<PathBuf> {
        let path = if file.file == CONTROL_FILE {
            self.control_path.clone()
        } else {
            let fleet = state.fleet.get()?.database_fleet();
            let key = fleet.key_for_name(&file.file).ok()?;
            tenant_harvest_file(&fleet.path_of(&key))
        };
        path.exists().then_some(path)
    }

    /// The rows of the slot owner store, or `None` when the app has no
    /// store or the read fails.
    pub(super) async fn leases(&self) -> Option<Vec<OwnershipRow>> {
        self.owners.as_ref()?.rows().await.ok()
    }

    /// The Harvest files of `stored` that its worker still drives. The
    /// module docs list the signs that the read checks.
    async fn current_files(&self, state: &ApiState, stored: &Stored) -> Vec<PathBuf> {
        let threshold = state.flags.worker_stale_threshold();
        if stored.status == WorkerStatus::Stopped.as_str()
            || self.health(stored, threshold) == WorkerHealth::Stale
        {
            return Vec::new();
        }
        let worker = claim_of(state, stored);
        let leases = if worker.files.iter().any(|file| file.epoch.is_some()) {
            self.leases().await
        } else {
            None
        };
        // A failed read of the other rows names no other driver.
        let others: Vec<Claim> = self
            .registry
            .rows()
            .await
            .unwrap_or_default()
            .iter()
            .filter(|row| {
                row.worker_id != stored.worker_id && row.status != WorkerStatus::Stopped.as_str()
            })
            .map(|row| claim_of(state, row))
            .collect();
        let own: Vec<String> = driven(state)
            .into_iter()
            .map(|file| file.file.file)
            .collect();
        let drivers = Drivers {
            own_id: &self.self_id,
            own: &own,
            others: &others,
            leases: leases.as_deref(),
            now: jiff::Timestamp::now().as_millisecond(),
        };
        let fleet = state.fleet.get().map(super::HarvestFleet::database_fleet);
        let slot_of = |name: &str| {
            fleet
                .and_then(|fleet| fleet.key_for_name(name).ok())
                .map(|key| key.routing_slot())
        };
        still_driven(&worker, &drivers, slot_of)
            .iter()
            .filter_map(|file| self.path_of(state, file))
            .collect()
    }
}

/// The worker that drives one Harvest file now, as the registry shows it.
#[derive(Debug, Clone)]
pub(super) struct FileDriver {
    /// The worker id of the driving process.
    pub(super) worker_id: String,
    /// The labels of the worker.
    pub(super) labels: HashMap<String, String>,
}

impl Workers {
    /// The worker that drives the Harvest file at `path` now, or `None`.
    ///
    /// A row names the file only on the signs that the module docs list.
    /// So a stale row, a `Stopped` row and a row whose slot lease lapsed name
    /// no driver. A failed read of the registry names none.
    pub(super) async fn driver_of(&self, state: &ApiState, path: &Path) -> Option<FileDriver> {
        let rows = self.registry.rows().await.ok()?;
        for row in &rows {
            if self
                .current_files(state, row)
                .await
                .iter()
                .any(|file| file == path)
            {
                return Some(FileDriver {
                    worker_id: row.worker_id.clone(),
                    labels: string_valued_labels(
                        &serde_json::from_str(&row.labels).unwrap_or_else(|_| json!({})),
                    ),
                });
            }
        }
        None
    }
}

/// The worker that drives the Harvest file at `path` now, as the registry
/// of `state` shows it. `None` before the registry opens.
pub(super) async fn driver_of(state: &ApiState, path: &Path) -> Option<FileDriver> {
    state.workers.get()?.driver_of(state, path).await
}

/// The files that one row names, with its worker and its heartbeat.
struct Claim {
    worker_id: String,
    /// The slot owner of the process of the row.
    owner: String,
    /// The heartbeat time in epoch milliseconds.
    last_heartbeat_at: i64,
    files: Vec<DrivenFile>,
}

/// The claim of `stored`. A row of an older build names no file, so its
/// shards name them, with no epoch.
fn claim_of(state: &ApiState, stored: &Stored) -> Claim {
    let mut files = driven_files_of(&stored.driven_files);
    if files.is_empty() {
        let control = control_shard(state);
        files = shards_of(&stored.shard_assignments)
            .into_iter()
            .filter_map(|shard| {
                if shard == control {
                    return Some(CONTROL_FILE.to_owned());
                }
                let (_, slots) = state.fleet.get()?.slot_placement()?;
                super::slots::key_of(slots, ShardId::new(shard)).map(|key| key.name())
            })
            .map(|file| DrivenFile { file, epoch: None })
            .collect();
    }
    Claim {
        worker_id: stored.worker_id.clone(),
        owner: stored.owner.clone(),
        last_heartbeat_at: stored.last_heartbeat_at,
        files,
    }
}

/// What a read knows of the drivers of the files now.
struct Drivers<'a> {
    /// The worker id of the process of the read.
    own_id: &'a str,
    /// The files that the process of the read drives now.
    own: &'a [String],
    /// The claim of each other row that is not `Stopped`.
    others: &'a [Claim],
    /// The rows of the slot owner store. `None` when the read has none.
    leases: Option<&'a [OwnershipRow]>,
    /// The time of the read, in epoch milliseconds.
    now: i64,
}

/// The files of `worker` that it still drives. `slot_of` gives the
/// routing slot of a file name.
fn still_driven(
    worker: &Claim,
    drivers: &Drivers<'_>,
    slot_of: impl Fn(&str) -> Option<u16>,
) -> Vec<DrivenFile> {
    worker
        .files
        .iter()
        .filter(|file| {
            // The process of the read knows its own files. One file has one
            // driver, so a file of the read is no file of another worker.
            let own = drivers.own.contains(&file.file);
            let is_self = worker.worker_id == drivers.own_id;
            if own != is_self {
                return false;
            }
            if let Some(epoch) = file.epoch {
                // A file under a slot owner needs a live lease of the owner
                // of the worker, at the epoch of the file.
                let held = drivers
                    .leases
                    .zip(slot_of(&file.file))
                    .is_some_and(|(leases, slot)| {
                        leases.iter().any(|row| {
                            row.range.contains(slot)
                                && row.owner.as_str() == worker.owner
                                && row.epoch.get() == epoch
                                && row.lease_expires_ms > drivers.now
                        })
                    });
                if !held {
                    return false;
                }
            }
            !drivers.others.iter().any(|other| {
                other.worker_id != worker.worker_id
                    && other.files.iter().any(|theirs| {
                        theirs.file == file.file
                            && match (theirs.epoch, file.epoch) {
                                (Some(theirs), Some(ours)) if theirs != ours => theirs > ours,
                                _ => other.last_heartbeat_at > worker.last_heartbeat_at,
                            }
                    })
            })
        })
        .cloned()
        .collect()
}

/// One row of the registry, with the slot owner of its process.
pub(super) struct OwnedRow {
    /// The Postgres row.
    pub(super) row: WorkerRow,
    /// The slot owner of the host, or the host name.
    pub(super) owner: String,
    /// Whether the process fires schedules.
    pub(super) scheduler: bool,
    /// The handler types of the process. `None` counts for each type.
    pub(super) handlers: Option<super::market::claim_state::Handlers>,
    /// Whether the process claims each queue of the files that it drives.
    pub(super) every_queue: bool,
    /// The published task statistics of the process, with the beat that
    /// wrote them. A row of an older build has none.
    pub(super) stats: Option<(PublishedStats, i64)>,
}

/// How a claimant of the task market looks to this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Sighting {
    /// The row is fresh, or its beat moves.
    Live,
    /// The row is `Stopped`, or stale on both signs.
    Dead,
    /// The registry has no row of the worker.
    Absent,
}

/// The beat of each row as this process last saw it change.
#[derive(Default)]
struct Witness {
    seen: Mutex<HashMap<String, (i64, Instant)>>,
}

impl Witness {
    /// The time on the clock of this process when the beat of `row` last
    /// changed. The first read of a row starts it at `now`.
    fn since(&self, row: &Stored, now: Instant) -> Instant {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        match seen.get(&row.worker_id) {
            Some((beat, at)) if *beat == row.beat => *at,
            _ => {
                seen.insert(row.worker_id.clone(), (row.beat, now));
                now
            }
        }
    }

    /// `Stale` when the heartbeat time is stale and the beat stayed the
    /// same for `threshold` on the clock of this process.
    fn health(&self, row: &Stored, threshold: Duration, now: Instant) -> WorkerHealth {
        let since = self.since(row, now);
        let wall = WorkerHealth::classify(timestamp(row.last_heartbeat_at), threshold);
        if wall == WorkerHealth::Stale && now.saturating_duration_since(since) > threshold {
            WorkerHealth::Stale
        } else {
            WorkerHealth::Healthy
        }
    }

    /// The wall time when `row` goes stale, as [`health`](Self::health)
    /// decides it. `now` and `wall` are the same moment on the two clocks
    /// of this process.
    ///
    /// The row goes stale only when both signs hold. So the later of two
    /// ends counts: the heartbeat time plus `threshold`, and the last change
    /// of the beat plus `threshold`. The second end reads only the clocks of
    /// this process, so a host clock that runs behind moves no live worker
    /// into the past.
    fn live_until(
        &self,
        row: &Stored,
        threshold: Duration,
        now: Instant,
        wall: jiff::Timestamp,
    ) -> jiff::Timestamp {
        let span =
            |duration: Duration| jiff::SignedDuration::try_from(duration).unwrap_or_default();
        let window = span(threshold);
        let by_heartbeat = timestamp(row.last_heartbeat_at)
            .checked_add(window)
            .unwrap_or(jiff::Timestamp::MAX);
        let still = span(now.saturating_duration_since(self.since(row, now)));
        let by_beat = wall
            .checked_sub(still)
            .and_then(|at| at.checked_add(window))
            .unwrap_or(jiff::Timestamp::MAX);
        by_heartbeat.max(by_beat)
    }

    /// Forget each worker that `rows` does not name.
    fn keep(&self, rows: &[Stored]) {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        seen.retain(|id, _| rows.iter().any(|row| &row.worker_id == id));
    }
}

/// The time of an epoch millisecond.
fn timestamp(ms: i64) -> jiff::Timestamp {
    jiff::Timestamp::from_millisecond(ms).unwrap_or(jiff::Timestamp::UNIX_EPOCH)
}

/// The JSON of a stored text column, or `fallback` when it does not parse.
fn json_of(text: &str, fallback: Value) -> Value {
    serde_json::from_str(text).unwrap_or(fallback)
}

/// The files of a stored `driven_files` text. A text that does not parse
/// names none.
fn driven_files_of(text: &str) -> Vec<DrivenFile> {
    serde_json::from_str(text).unwrap_or_default()
}

/// The shard ids of a stored `shard_assignments` text.
fn shards_of(text: &str) -> Vec<i32> {
    json_of(text, json!([]))
        .as_array()
        .map(|ids| {
            ids.iter()
                .filter_map(|id| id.as_i64().and_then(|id| i32::try_from(id).ok()))
                .collect()
        })
        .unwrap_or_default()
}

/// The Postgres worker of `stored`.
fn worker_of(stored: &Stored) -> HarvestWorker {
    HarvestWorker {
        worker_id: stored.worker_id.clone(),
        started_at: timestamp(stored.started_at),
        last_heartbeat_at: timestamp(stored.last_heartbeat_at),
        queues: json_of(&stored.queues, json!([])),
        shard_assignments: json_of(&stored.shard_assignments, json!([])),
        max_concurrency: stored.max_concurrency,
        in_flight_count: stored.in_flight_count,
        host: stored.host.clone(),
        version: stored.version.clone(),
        status: stored.status.clone(),
        drain_deadline_at: stored.drain_deadline_at.map(timestamp),
        build_id: stored.build_id.clone(),
        deployment_name: stored.deployment_name.clone(),
        labels: json_of(&stored.labels, json!({})),
        max_concurrent_sessions: stored.max_concurrent_sessions,
        in_use_sessions: stored.in_use_sessions,
    }
}

/// The shard of the control file: `65535` in slot mode, else `0`.
pub(super) fn control_shard(state: &ApiState) -> i32 {
    if state
        .fleet
        .get()
        .is_some_and(|fleet| fleet.slot_placement().is_some())
    {
        CONTROL_SHARD
    } else {
        FILE_SHARD
    }
}

// ── The heartbeat ────────────────────────────────────────────────────────────

/// Snapshot `window` in the cohort that `cohort_key` reads, and read the
/// key again after the snapshot.
///
/// The snapshot counts only when the second read gives the same key and
/// epoch. Otherwise it can hold a task of a newer cohort. Returns `None`
/// when the key changes after each snapshot.
fn capture_stats(
    window: &autumn_harvest::worker_outlier::TaskOutcomeWindow,
    cohort_key: impl Fn() -> (String, CohortEpoch),
) -> Option<(String, autumn_harvest::worker_outlier::WorkerTaskStats)> {
    // Codec changes are operator actions, so a few reads settle.
    const MAX_CAPTURES: usize = 5;
    let (mut cohort, mut epoch) = cohort_key();
    for _ in 0..MAX_CAPTURES {
        let stats = window.snapshot_in_cohort_at(&cohort, epoch);
        let (now, now_epoch) = cohort_key();
        if now == cohort && now_epoch == epoch {
            return Some((cohort, stats));
        }
        (cohort, epoch) = (now, now_epoch);
    }
    None
}

/// The heartbeat task of one process.
pub struct Heartbeat {
    pub workers: Arc<Workers>,
    pub state: ApiState,
    /// The fields that stay the same at each beat.
    pub template: Beat,
    pub interval: Duration,
    /// The drain window when an operator sets no deadline.
    pub shutdown_timeout: Duration,
    /// The task market of the process, if the fleet has one. A drain stops
    /// its claims.
    pub market: Option<Arc<super::market::Market>>,
    /// The outlier window of the process. Each beat publishes a snapshot of
    /// it with the cohort key of the process.
    pub task_outcomes: Arc<autumn_harvest::worker_outlier::TaskOutcomeWindow>,
    /// The engine metrics recorder. Each beat sets the
    /// `harvest_worker_outlier` gauge of the process in it.
    pub metrics: Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
}

/// The task id of a held market row, as `GET /workers/{id}` lists it.
///
/// An activity row has a UUID id. The id of a decision row ends with the
/// UUID of its publish, after its run and its tail. That UUID names the
/// decision, as a Postgres workflow task row has its own UUID.
fn claim_uuid(id: &str) -> Option<uuid::Uuid> {
    id.parse()
        .ok()
        .or_else(|| id.rsplit(':').next().and_then(|tail| tail.parse().ok()))
}

/// The dimensions on which `worker_id` is an outlier against the live rows
/// of its own cohort. A process with no live row is no outlier.
pub(super) fn outlier_verdict(
    worker_id: &str,
    live: &[autumn_harvest::workers::LiveWorkerTaskStats],
) -> Vec<autumn_harvest::worker_outlier::OutlierDimension> {
    live.iter()
        .find(|row| row.worker_id == worker_id)
        .map(|me| {
            let peers: Vec<autumn_harvest::worker_outlier::WorkerTaskStats> = live
                .iter()
                .filter(|row| row.worker_id != worker_id && row.cohort == me.cohort)
                .map(|row| row.stats)
                .collect();
            autumn_harvest::worker_outlier::outlier_dimensions(
                &me.stats,
                &peers,
                &autumn_harvest::worker_outlier::OutlierConfig::default(),
            )
        })
        .unwrap_or_default()
}

/// Write one value of the outlier gauge for each dimension: `1` when
/// `flagged` names it, else `0`.
fn emit_outliers(
    metrics: &dyn autumn_harvest::telemetry::MetricsRecorder,
    flagged: &[autumn_harvest::worker_outlier::OutlierDimension],
) {
    for dimension in autumn_harvest::worker_outlier::OutlierDimension::ALL {
        metrics.record_worker_outlier(dimension, flagged.contains(&dimension));
    }
}

/// What the loop does after one beat.
enum Flow {
    Beating,
    Stopped,
}

impl Heartbeat {
    /// Run the beats until `stop`, then mark the row `Stopped`.
    pub async fn run(self, stop: CancellationToken) {
        let mut drain_seen: Option<i64> = None;
        loop {
            match self.tick(&mut drain_seen).await {
                Ok(Flow::Stopped) => return,
                Ok(Flow::Beating) => {}
                Err(error) => tracing::warn!(%error, "worker heartbeat failed"),
            }
            tokio::select! {
                () = stop.cancelled() => break,
                () = tokio::time::sleep(self.interval) => {}
            }
        }
        let now = jiff::Timestamp::now().as_millisecond();
        if let Err(error) = self
            .workers
            .registry
            .stop(&self.template.worker_id, now)
            .await
        {
            tracing::warn!(%error, "worker row not marked stopped");
        }
        // A stopped process is no outlier. The gauge must not keep a 1.
        emit_outliers(self.metrics.as_ref(), &[]);
    }

    /// The labels of the beat: the operator labels, with the codec
    /// capability of this process, as the Postgres heartbeat writes them.
    ///
    /// Each beat reads the codecs again, so a key that the process registers
    /// later reaches the row. An activation reads the row to check that each
    /// live worker can read the key.
    fn labels(&self) -> String {
        let operator: Value =
            serde_json::from_str(&self.template.labels).unwrap_or_else(|_| json!({}));
        let codecs = self.state.flags.payload_codecs();
        advertise_codec_capability(&operator, &codecs.registered_key_ids()).to_string()
    }

    /// The cohort key of the process: what decides which activity attempts
    /// it runs, and in which mix.
    ///
    /// It holds the served queues, the queue rule, the build and the
    /// operator labels. It also holds the handler types, the slots, the
    /// window length and the codec keys. The Postgres key holds more of the claim policy. This
    /// backend has no fairness key, no weights and no dispatch channel, so
    /// those parts do not apply. Each beat reads the codec keys again, so a
    /// key change starts a new cohort, as on Postgres.
    ///
    /// The key and the epoch of the last codec change come from one read of
    /// the codec registry. The window then keeps a task dispatched after the
    /// change, also when the beat sees the change later.
    fn cohort_and_epoch(&self) -> (String, CohortEpoch) {
        let mut queues: Vec<String> =
            serde_json::from_str(&self.template.queues).unwrap_or_default();
        queues.sort_unstable();
        queues.dedup();
        let labels: std::collections::BTreeMap<String, Value> =
            serde_json::from_str(&self.template.labels).unwrap_or_default();
        let handlers: Value = self
            .template
            .handlers
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or(Value::Null);
        let state = self.state.flags.payload_codecs().key_state();
        let mut codecs = state.registered;
        codecs.sort_unstable();
        let epoch = CohortEpoch {
            generation: state.epoch.generation,
            changed_at: state.epoch.changed_at,
        };
        let window = autumn_harvest::worker_outlier::window_max_age(self.interval);
        let key = json!({
            "queues": queues,
            "every_queue": self.template.every_queue,
            "build_id": self.template.build_id,
            "labels": labels,
            "handlers": handlers,
            "slots": self.template.max_concurrency,
            "sessions": self.template.max_concurrent_sessions,
            "outcome_window_ms": u64::try_from(window.as_millis()).unwrap_or(u64::MAX),
            "codecs": codecs,
            "active_codec": state.active,
        })
        .to_string();
        (key, epoch)
    }

    /// Enter the window into the cohort of the process, before any task
    /// runs. A codec change before the first beat then drops the samples
    /// of the old policy.
    pub fn seed_cohort(&self) {
        let (cohort, epoch) = self.cohort_and_epoch();
        self.task_outcomes.enter_cohort_at(&cohort, epoch);
    }

    /// The `task_stats` value of the next beat: the cohort key and a
    /// snapshot of the window in that cohort.
    ///
    /// A codec change can land between the key read and the snapshot. A
    /// task of the new policy would then go out under the old key. So the
    /// beat reads the key again after each snapshot, as the Postgres
    /// capture does. It publishes nothing when the key does not hold.
    fn task_stats(&self) -> Option<String> {
        let (cohort, stats) = capture_stats(&self.task_outcomes, || self.cohort_and_epoch())?;
        serde_json::to_string(&PublishedStats { cohort, stats }).ok()
    }

    /// Write one beat, and act on a drain of an operator.
    /// Set the `harvest_worker_outlier` gauge of the process from the rows
    /// that the beat reads, as the Postgres heartbeat does.
    ///
    /// Only an `Active` process is compared. A failed read clears the
    /// gauge, so a stale verdict does not stay. With metrics off, the beat
    /// reads nothing.
    async fn publish_outliers(&self, active: bool) {
        if !self.metrics.is_enabled() {
            return;
        }
        let flagged = if active {
            match self.workers.health_rows(&self.state).await {
                Ok(rows) => outlier_verdict(
                    &self.template.worker_id,
                    &super::status::live_task_stats(&rows),
                ),
                Err(error) => {
                    tracing::debug!(%error, "the outlier read of the registry failed");
                    Vec::new()
                }
            }
        } else {
            Vec::new()
        };
        emit_outliers(self.metrics.as_ref(), &flagged);
    }

    async fn tick(&self, drain_seen: &mut Option<i64>) -> Result<Flow, String> {
        let driven = driven(&self.state);
        let claims = self.market.as_ref().map_or(0, |market| {
            i32::try_from(market.in_flight()).unwrap_or(i32::MAX)
        });
        let in_flight = in_flight(driven.iter().map(|file| file.path.clone()).collect())
            .await
            .saturating_add(claims);
        let now = jiff::Timestamp::now().as_millisecond();
        let mut shards: Vec<i32> = driven.iter().filter_map(|file| file.shard).collect();
        shards.sort_unstable();
        shards.dedup();
        let files: Vec<&DrivenFile> = driven.iter().map(|file| &file.file).collect();
        let beat = Beat {
            now,
            shard_assignments: json!(shards).to_string(),
            driven_files: json!(files).to_string(),
            in_flight_count: in_flight,
            labels: self.labels(),
            task_stats: self.task_stats(),
            ..self.template.clone()
        };
        let row = self.workers.registry.beat(&beat).await?;
        let active = row
            .as_ref()
            .is_some_and(|row| row.status == WorkerStatus::Active.as_str());
        self.publish_outliers(active).await;
        let Some(row) = row else {
            return Ok(Flow::Beating);
        };
        if row.status != WorkerStatus::Draining.as_str() {
            return Ok(Flow::Beating);
        }
        let fleet = self.state.fleet.get();
        if let Some(fleet) = fleet {
            fleet.set_draining();
        }
        if let Some(market) = &self.market {
            market.drain();
        }
        let seen = *drain_seen.get_or_insert(now);
        let window = i64::try_from(self.shutdown_timeout.as_millis()).unwrap_or(i64::MAX);
        let deadline = row
            .drain_deadline_at
            .unwrap_or_else(|| seen.saturating_add(window));
        if now < deadline {
            return Ok(Flow::Beating);
        }
        // The deadline passed. Each market claim in flight goes back first,
        // so no sweep returns a claim whose body still runs. Each driven
        // slot file then closes, so a sibling drives it from its next open.
        if let Some(market) = &self.market {
            market.release_in_flight().await;
        }
        if let Some(fleet) = fleet {
            let files = fleet.database_fleet();
            for key in files.open_keys() {
                files.close(&key).await;
            }
        }
        self.workers.registry.stop(&row.worker_id, now).await?;
        tracing::info!(worker_id = %row.worker_id, "the drained worker released its files");
        Ok(Flow::Stopped)
    }
}

/// The files that the process of `state` drives now. A tenant file has no
/// shard. A front handle drives no file.
///
/// Under a slot owner each file keeps the epoch of its slot. A file of a
/// slot that this host no longer holds is left out. Its fence refuses each
/// commit, and the fleet closes it.
fn driven(state: &ApiState) -> Vec<Driven> {
    let mut driven = Vec::new();
    if let Some(handle) = state.handle.get().filter(|handle| !handle.is_front()) {
        driven.push(Driven {
            shard: Some(control_shard(state)),
            file: DrivenFile {
                file: CONTROL_FILE.to_owned(),
                epoch: None,
            },
            path: handle.path().to_owned(),
        });
    }
    if let Some(fleet) = state.fleet.get().filter(|fleet| !fleet.is_front()) {
        let files = fleet.database_fleet();
        let ownership = files.ownership();
        for key in fleet.open_tenants() {
            let epoch = match ownership {
                Some(ownership) => match ownership.epoch_for(key.routing_slot()) {
                    Some(epoch) => Some(epoch.get()),
                    None => continue,
                },
                None => None,
            };
            let path = tenant_harvest_file(&files.path_of(&key));
            let shard = match key {
                FleetDbKey::Slot(slot) => Some(i32::from(slot)),
                FleetDbKey::Tenant { .. } => None,
            };
            driven.push(Driven {
                shard,
                file: DrivenFile {
                    file: key.name(),
                    epoch,
                },
                path,
            });
        }
    }
    driven
}

/// The `RUNNING` tasks of the files at `paths`.
async fn in_flight(paths: Vec<PathBuf>) -> i32 {
    let counted = tokio::task::spawn_blocking(move || {
        let now = jiff::Timestamp::now();
        paths
            .iter()
            .filter_map(|path| SqliteReader::open(path).ok())
            .filter_map(|reader| reader.queue_task_counts(now).ok())
            .flatten()
            .map(|counts| counts.in_flight)
            .sum::<i64>()
    })
    .await
    .unwrap_or(0);
    i32::try_from(counted).unwrap_or(i32::MAX)
}

// ── The routes ───────────────────────────────────────────────────────────────

/// The `/workers` routes.
pub(super) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/workers", get(list))
        .route("/workers/health", get(health))
        .route("/workers/drain-preview", get(drain_preview))
        .route("/workers/{worker_id}", get(detail))
        .route("/workers/{worker_id}/pinned", get(pinned))
        .route("/workers/{worker_id}/drain", post(drain))
}

/// The registry of the app, or `503` before the boot.
pub(super) fn workers_of(state: &ApiState) -> Result<Arc<Workers>, AutumnError> {
    state.workers.get().cloned().ok_or_else(|| {
        AutumnError::service_unavailable_msg(
            "the Harvest SQLite worker registry is not running yet",
        )
    })
}

/// The rows that the list filters keep, before the snapshot filters.
///
/// The queue filter reads the advertised JSON. The shard filter covers the
/// source shard for an empty assignment, as on Postgres.
fn filtered(rows: Vec<(i32, WorkerRow)>, filters: &WorkerFilters) -> Vec<WorkerRow> {
    let queue_only = WorkerFilters {
        queue: filters.queue.clone(),
        limit: i64::MAX,
        ..WorkerFilters::default()
    };
    let rows: Vec<WorkerRow> = rows
        .into_iter()
        .filter(|(source, row)| {
            filters.shard_id.is_none_or(|requested| {
                shard_assignments_cover_from_source(
                    &row.worker.shard_assignments,
                    *source,
                    requested,
                )
            })
        })
        .map(|(_, row)| row)
        .collect();
    apply_worker_filters(rows, &queue_only)
}

/// `GET /workers`. A complete read is a bare array. A read with a lapsed
/// slot owner is the `partial` envelope.
async fn list(
    State(state): State<ApiState>,
    RawQuery(raw_query): RawQuery,
) -> Result<Json<Value>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let filters = parse_worker_filters_api(&pairs)?;
    let workers = workers_of(&state)?;
    let FanoutRows {
        rows,
        status,
        unavailable_shards,
    } = workers.view(&state).await;
    let mut rows = filtered(rows, &filters);
    retain_snapshot_filters(&mut rows, &filters, filters.status.as_deref());
    if let Some(name) = capable_of(&pairs) {
        let activity = workers
            .activities
            .get(name)
            .map(|(default_queue, requires)| Capability {
                default_queue: *default_queue,
                requires: *requires,
            });
        retain_capable_of(&mut rows, filters.queue.as_deref(), activity);
    }
    sort_and_limit(&mut rows, filters.limit);
    crate::api::fanout_list_json("workers", rows, status, &unavailable_shards)
}

/// `GET /workers/health`.
async fn health(State(state): State<ApiState>) -> Result<Json<Value>, AutumnError> {
    let workers = workers_of(&state)?;
    let FanoutRows {
        rows,
        status,
        unavailable_shards,
    } = workers.view(&state).await;
    fleet_health_json(&rows, status, &unavailable_shards)
}

/// `GET /workers/drain-preview`. With no status filter it keeps the
/// `Active` workers, which a drain would change.
async fn drain_preview(
    State(state): State<ApiState>,
    RawQuery(raw_query): RawQuery,
) -> Result<Json<Vec<DrainPreviewItem>>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let filters = parse_worker_filters_api(&pairs)?;
    let workers = workers_of(&state)?;
    let mut rows = filtered(workers.view(&state).await.rows, &filters);
    let status = filters
        .status
        .clone()
        .unwrap_or_else(|| WorkerStatus::Active.as_str().to_owned());
    retain_snapshot_filters(&mut rows, &filters, Some(&status));
    sort_and_limit(&mut rows, filters.limit);
    Ok(Json(rows.iter().map(preview_item_from_row).collect()))
}

/// The stored row of `worker_id`.
async fn stored_row(workers: &Workers, worker_id: &str) -> Result<Option<Stored>, AutumnError> {
    workers
        .registry
        .row(worker_id)
        .await
        .map_err(AutumnError::internal_server_error_msg)
}

/// `GET /workers/{worker_id}`. The row names the `RUNNING` tasks of each
/// file that the worker still drives. A stale or stopped worker names none
/// of them. The row also names each market row that the worker holds, as a
/// Postgres worker names each row that it claimed. The sweep returns the
/// claims of a dead worker, so a stale worker names them only until then.
async fn detail(
    State(state): State<ApiState>,
    UrlPath(worker_id): UrlPath<String>,
) -> Result<Json<WorkerRow>, AutumnError> {
    let workers = workers_of(&state)?;
    let Some(stored) = stored_row(&workers, &worker_id).await? else {
        return Err(AutumnError::not_found_msg(format!("worker '{worker_id}'")));
    };
    let mut row = workers.row_of(&stored, state.flags.worker_stale_threshold());
    let files = workers.current_files(&state, &stored).await;
    let mut ids = tokio::task::spawn_blocking(move || {
        files
            .iter()
            .filter_map(|path| SqliteReader::open(path).ok())
            .filter_map(|reader| reader.running_task_ids(ACTIVE_TASK_LIMIT).ok())
            .flatten()
            .filter_map(|id| id.parse::<uuid::Uuid>().ok())
            .collect::<Vec<_>>()
    })
    .await
    .unwrap_or_default();
    let held = super::market::claim_state::held_by(&workers, &worker_id, ACTIVE_TASK_LIMIT)
        .await
        .map_err(AutumnError::internal_server_error_msg)?;
    ids.extend(held.iter().filter_map(|id| claim_uuid(id)));
    ids.sort_unstable();
    ids.dedup();
    row.active_task_ids = ids;
    Ok(Json(row))
}

/// `GET /workers/{worker_id}/pinned`. The driver of a file holds each live
/// run of it. So the list names the `RUNNING` runs of each file that the
/// worker still drives. An unknown worker has an empty list, as on Postgres.
///
/// A run stays with the driver until the driver goes stale, or until the
/// drain deadline. `sticky_until` is the earlier one. The stale time
/// follows the test of the detail, on the clocks of this process. So the
/// list of a dead worker empties one stale window after the first read of
/// its row, when its detail reads it stale.
async fn pinned(
    State(state): State<ApiState>,
    UrlPath(worker_id): UrlPath<String>,
) -> Result<Json<Vec<PinnedExecutionRow>>, AutumnError> {
    let workers = workers_of(&state)?;
    let Some(stored) = stored_row(&workers, &worker_id).await? else {
        return Ok(Json(Vec::new()));
    };
    let lease_end = workers.live_until(&stored, state.flags.worker_stale_threshold());
    let sticky_until = stored
        .drain_deadline_at
        .map_or(lease_end, |deadline| lease_end.min(timestamp(deadline)));
    // A run past its sticky time is pinned no more, as on Postgres.
    if sticky_until <= jiff::Timestamp::now() {
        return Ok(Json(Vec::new()));
    }
    let files = workers.current_files(&state, &stored).await;
    let mut rows = tokio::task::spawn_blocking(move || {
        files
            .iter()
            .flat_map(|path| running_runs(path, sticky_until))
            .collect::<Vec<_>>()
    })
    .await
    .unwrap_or_default();
    rows.sort_by_key(|row| row.started_at);
    Ok(Json(rows))
}

/// The `RUNNING` runs of the file at `path`, each pinned until
/// `sticky_until`. Each row reads its state and its queue from the run, as
/// the Postgres list does. A file that cannot be read gives none.
fn running_runs(path: &Path, sticky_until: jiff::Timestamp) -> Vec<PinnedExecutionRow> {
    let Ok(reader) = SqliteReader::open(path) else {
        return Vec::new();
    };
    let mut runs = Vec::new();
    let mut filter = ExecutionFilter::new()
        .state("RUNNING")
        .exclude_canaries()
        .limit(PINNED_PAGE);
    for _ in 0..PINNED_PAGES {
        let Ok(page) = reader.list_executions(&filter) else {
            break;
        };
        for run in &page.executions {
            let Some(exec) = run.execution_id() else {
                continue;
            };
            runs.push(PinnedExecutionRow {
                execution_id: exec.as_uuid(),
                workflow_name: run.workflow_name.value().cloned().unwrap_or_default(),
                workflow_id: run.workflow_id.value().cloned().unwrap_or_default(),
                state: run
                    .state
                    .value()
                    .cloned()
                    .unwrap_or_else(|| "RUNNING".to_owned()),
                // A file from before the column has one queue only.
                queue_name: run
                    .queue_name
                    .value()
                    .cloned()
                    .unwrap_or_else(|| "default".to_owned()),
                started_at: run
                    .started_at
                    .value()
                    .copied()
                    .unwrap_or(jiff::Timestamp::UNIX_EPOCH),
                sticky_until,
            });
        }
        let Some(next) = page.next else {
            break;
        };
        filter = filter.before(next);
    }
    runs
}

/// Write one drain audit row, best effort.
async fn audit_drain(
    state: &ApiState,
    headers: &HeaderMap,
    worker_id: &str,
    status: &str,
    summary: Option<&str>,
    shard_id: Option<i32>,
) {
    let row = super::ops::Audit {
        operation: OP_WORKER_DRAIN,
        target_type: TARGET_WORKER,
        target_id: Some(worker_id),
        route: DRAIN_ROUTE,
    };
    super::ops::audit_row(state, headers, &row, status, summary, shard_id).await;
}

/// `POST /workers/{worker_id}/drain`, with the Postgres outcomes.
///
/// A drain with no `deadline_at` of a worker that drains already keeps the
/// stored deadline. A new default would push the drain window out.
async fn drain(
    State(state): State<ApiState>,
    headers: HeaderMap,
    UrlPath(worker_id): UrlPath<String>,
    Json(request): Json<DrainWorkerRequest>,
) -> Result<Json<DrainResponse>, AutumnError> {
    let (deadline_at, explicit) = drain_deadline(&request, &state.flags)?;
    // The row keeps milliseconds. The answer echoes the stored deadline,
    // so a later drain echoes the same time.
    let deadline_at = deadline_at.map(|at| timestamp(at.as_millisecond()));
    let workers = workers_of(&state)?;
    let Some(stored) = stored_row(&workers, &worker_id).await? else {
        audit_drain(
            &state,
            &headers,
            &worker_id,
            STATUS_FAILED,
            Some("worker not found"),
            None,
        )
        .await;
        return Err(AutumnError::not_found_msg(format!("worker '{worker_id}'")));
    };
    let stored_deadline = stored.drain_deadline_at.map(timestamp);
    let draining = stored.status == WorkerStatus::Draining.as_str();
    let deadline_at = if explicit || !draining {
        deadline_at
    } else {
        stored_deadline.or(deadline_at)
    };
    let health = workers.health(&stored, state.flags.worker_stale_threshold());
    let mut outcome = drain_outcome_for(WorkerStatus::from_str(&stored.status), health);
    let deadline_ms = deadline_at.map(jiff::Timestamp::as_millisecond);
    let mut effective = deadline_at;
    if outcome.is_accepted() {
        let changed = workers
            .registry
            .drain(&worker_id, deadline_ms)
            .await
            .map_err(AutumnError::internal_server_error_msg)?;
        if !changed {
            // The worker stopped between the read and the write.
            outcome = DrainOutcome::AlreadyStopped;
            effective = None;
        }
    } else if outcome == DrainOutcome::AlreadyDraining && explicit {
        workers
            .registry
            .set_deadline(&worker_id, deadline_ms)
            .await
            .map_err(AutumnError::internal_server_error_msg)?;
    } else if outcome == DrainOutcome::AlreadyDraining {
        effective = stored_deadline;
    }
    audit_drain(
        &state,
        &headers,
        &worker_id,
        STATUS_SUCCEEDED,
        None,
        Some(control_shard(&state)),
    )
    .await;
    let mut shard_ids = shards_of(&stored.shard_assignments);
    shard_ids.sort_unstable();
    shard_ids.dedup();
    Ok(Json(DrainResponse {
        worker_id,
        outcome,
        in_flight_count: stored.in_flight_count,
        drain_deadline_at: effective,
        shard_ids,
        unavailable_shards: Vec::new(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(beat: i64, age: Duration) -> Stored {
        let now = jiff::Timestamp::now().as_millisecond();
        Stored {
            worker_id: "w".to_owned(),
            started_at: now,
            last_heartbeat_at: now - i64::try_from(age.as_millis()).unwrap(),
            queues: "[]".to_owned(),
            shard_assignments: "[]".to_owned(),
            max_concurrency: 0,
            in_flight_count: 0,
            host: "h".to_owned(),
            version: None,
            status: "Active".to_owned(),
            drain_deadline_at: None,
            build_id: String::new(),
            deployment_name: None,
            labels: "{}".to_owned(),
            max_concurrent_sessions: 0,
            in_use_sessions: 0,
            owner: "h".to_owned(),
            beat,
            driven_files: "[]".to_owned(),
            scheduler: 1,
            handlers: None,
            every_queue: 0,
            task_stats: None,
        }
    }

    #[test]
    fn a_moving_beat_keeps_an_old_heartbeat_healthy() {
        let witness = Witness::default();
        let window = Duration::from_secs(1);
        let start = Instant::now();
        let old = Duration::from_secs(3600);
        assert_eq!(
            witness.health(&stored(1, old), window, start),
            WorkerHealth::Healthy
        );
        let later = start + Duration::from_secs(2);
        assert_eq!(
            witness.health(&stored(2, old), window, later),
            WorkerHealth::Healthy,
            "a new beat starts a new window"
        );
        let much_later = later + Duration::from_secs(2);
        assert_eq!(
            witness.health(&stored(2, old), window, much_later),
            WorkerHealth::Stale,
            "a beat that stays one window is stale"
        );
    }

    #[test]
    fn a_fresh_heartbeat_is_healthy_with_a_still_beat() {
        let witness = Witness::default();
        let window = Duration::from_secs(1);
        let start = Instant::now();
        let row = stored(1, Duration::ZERO);
        witness.health(&row, window, start);
        assert_eq!(
            witness.health(&row, window, start + Duration::from_secs(5)),
            WorkerHealth::Healthy
        );
    }

    /// A row goes stale at the later of two ends: its heartbeat time, or the
    /// last change of its beat, each plus the window.
    #[test]
    fn a_moving_beat_keeps_the_live_end_ahead() {
        let witness = Witness::default();
        let window = Duration::from_secs(1);
        let second = jiff::SignedDuration::from_secs(1);
        let start = Instant::now();
        let wall = jiff::Timestamp::now();
        let old = Duration::from_secs(3600);
        assert_eq!(
            witness.live_until(&stored(1, old), window, start, wall),
            wall + second
        );
        let later = start + Duration::from_secs(2);
        let wall_later = wall + jiff::SignedDuration::from_secs(2);
        assert_eq!(
            witness.live_until(&stored(1, old), window, later, wall_later),
            wall + second,
            "a still beat keeps its end"
        );
        assert_eq!(
            witness.live_until(&stored(2, old), window, later, wall_later),
            wall_later + second,
            "a new beat moves the end"
        );
    }

    #[test]
    fn a_bad_shard_column_names_no_shard() {
        assert_eq!(shards_of("[0, 65535]"), vec![0, 65535]);
        assert_eq!(shards_of("nope"), [] as [i32; 0]);
    }

    /// A file of a slot, under `epoch` when the process has a slot owner.
    fn file(name: &str, epoch: Option<u64>) -> DrivenFile {
        DrivenFile {
            file: name.to_owned(),
            epoch,
        }
    }

    /// The claim of the worker `id` of the owner `owner`.
    fn claim(id: &str, owner: &str, heartbeat: i64, files: Vec<DrivenFile>) -> Claim {
        Claim {
            worker_id: id.to_owned(),
            owner: owner.to_owned(),
            last_heartbeat_at: heartbeat,
            files,
        }
    }

    /// One row of the slot owner store over every slot.
    fn lease(owner: &str, epoch: i64, expires: i64) -> OwnershipRow {
        OwnershipRow {
            range: autumn_web::db::fleet_ownership::SlotRange::new(0, 16383).unwrap(),
            owner: autumn_web::db::fleet_ownership::OwnerId::new(owner).unwrap(),
            epoch: autumn_web::lock::FencingToken::try_from(epoch).unwrap(),
            lease_expires_ms: expires,
        }
    }

    /// The names of the files of `worker` that it still drives.
    fn kept(worker: &Claim, drivers: &Drivers<'_>) -> Vec<String> {
        still_driven(worker, drivers, |_| Some(7))
            .into_iter()
            .map(|file| file.file)
            .collect()
    }

    /// Each file that no sign refutes stays with the worker.
    #[test]
    fn a_file_with_no_other_driver_stays_with_its_worker() {
        let worker = claim(
            "a",
            "h",
            10,
            vec![file("control", None), file("tenant:acme", None)],
        );
        let drivers = Drivers {
            own_id: "reader",
            own: &[],
            others: &[],
            leases: None,
            now: 20,
        };
        assert_eq!(kept(&worker, &drivers), vec!["control", "tenant:acme"]);
    }

    /// The process of the read drives the file, so another worker that
    /// names it lost it. The worker of the read keeps only the files that
    /// it drives now.
    #[test]
    fn the_reader_knows_its_own_files() {
        let own = ["slot:04096".to_owned()];
        let drivers = Drivers {
            own_id: "reader",
            own: &own,
            others: &[],
            leases: None,
            now: 20,
        };
        let crashed = claim("crashed", "h", 30, vec![file("slot:04096", None)]);
        assert_eq!(kept(&crashed, &drivers), [] as [String; 0]);
        let reader = claim(
            "reader",
            "h",
            10,
            vec![file("slot:04096", None), file("slot:08192", None)],
        );
        assert_eq!(kept(&reader, &drivers), vec!["slot:04096"]);
    }

    /// Another row names the file with a newer heartbeat, so it took the
    /// file after the last beat of the worker. An older row loses nothing.
    #[test]
    fn a_newer_claim_takes_the_file() {
        let others = [
            claim("newer", "h", 30, vec![file("slot:04096", None)]),
            claim("older", "h", 5, vec![file("slot:08192", None)]),
        ];
        let drivers = Drivers {
            own_id: "reader",
            own: &[],
            others: &others,
            leases: None,
            now: 40,
        };
        let worker = claim(
            "a",
            "h",
            10,
            vec![file("slot:04096", None), file("slot:08192", None)],
        );
        assert_eq!(kept(&worker, &drivers), vec!["slot:08192"]);
    }

    /// Under a slot owner the epoch decides, not the heartbeat. A newer
    /// epoch of another row takes the file, even with an older heartbeat.
    #[test]
    fn a_newer_epoch_takes_the_file() {
        let others = [claim("b", "host-b", 5, vec![file("slot:04096", Some(9))])];
        let leases = [lease("host-a", 3, 100)];
        let drivers = Drivers {
            own_id: "reader",
            own: &[],
            others: &others,
            leases: Some(&leases),
            now: 40,
        };
        let worker = claim("a", "host-a", 30, vec![file("slot:04096", Some(3))]);
        assert_eq!(kept(&worker, &drivers), [] as [String; 0]);
    }

    /// A file under a slot owner stays only on a live lease in the store.
    /// The lease names the owner of the worker and the epoch of the file.
    #[test]
    fn a_file_under_a_slot_owner_needs_its_live_lease() {
        let worker = claim("a", "host-a", 10, vec![file("slot:04096", Some(3))]);
        let check = |leases: Option<&[OwnershipRow]>| {
            let drivers = Drivers {
                own_id: "reader",
                own: &[],
                others: &[],
                leases,
                now: 40,
            };
            kept(&worker, &drivers)
        };
        assert_eq!(check(Some(&[lease("host-a", 3, 100)])), vec!["slot:04096"]);
        // Another owner claimed the slot.
        assert_eq!(check(Some(&[lease("host-b", 4, 100)])), [] as [String; 0]);
        // The same owner claimed it again under a new epoch.
        assert_eq!(check(Some(&[lease("host-a", 4, 100)])), [] as [String; 0]);
        // The lease lapsed.
        assert_eq!(check(Some(&[lease("host-a", 3, 40)])), [] as [String; 0]);
        // The store cannot be read.
        assert_eq!(check(None), [] as [String; 0]);
    }

    /// `driven_files` keeps the epoch only when the file has one, and a row
    /// with no epoch parses.
    #[test]
    fn a_driven_file_round_trips_its_epoch() {
        let files = vec![file("control", None), file("slot:04096", Some(3))];
        let text = json!(files).to_string();
        assert_eq!(
            serde_json::from_str::<Value>(&text).unwrap(),
            json!([{ "file": "control" }, { "file": "slot:04096", "epoch": 3 }])
        );
        assert_eq!(driven_files_of(&text), files);
        assert_eq!(driven_files_of("nope"), [] as [DrivenFile; 0]);
    }

    fn live(
        worker_id: &str,
        cohort: &str,
        failures: u32,
    ) -> autumn_harvest::workers::LiveWorkerTaskStats {
        autumn_harvest::workers::LiveWorkerTaskStats {
            worker_id: worker_id.to_owned(),
            cohort: cohort.to_owned(),
            stats: autumn_harvest::worker_outlier::WorkerTaskStats {
                tasks: 40,
                failures,
                p99_latency_ms: Some(20),
            },
            snapshot_seq: 1,
        }
    }

    /// A process that fails far more often than its peers of one cohort is
    /// an outlier on the failure ratio. A row of another cohort is no peer,
    /// and a process with no live row is no outlier.
    #[test]
    fn the_outlier_verdict_compares_the_peers_of_one_cohort() {
        use autumn_harvest::worker_outlier::OutlierDimension;
        let rows = [
            live("me", "c1", 30),
            live("a", "c1", 0),
            live("b", "c1", 0),
            live("far", "c2", 40),
        ];
        assert_eq!(
            outlier_verdict("me", &rows),
            vec![OutlierDimension::FailureRatio]
        );
        assert_eq!(outlier_verdict("a", &rows), Vec::new());
        assert_eq!(outlier_verdict("far", &rows), Vec::new());
        assert_eq!(outlier_verdict("gone", &rows), Vec::new());
    }

    /// The capture takes the epoch of a codec change from the key read. A
    /// task dispatched after the change and before the beat stays. A task
    /// of the old policy goes. A change back to the same key still counts.
    #[test]
    fn the_capture_keeps_a_task_dispatched_after_a_codec_change() {
        use autumn_harvest::worker_outlier::TaskOutcomeWindow;
        let window = TaskOutcomeWindow::default();
        let first = CohortEpoch::default();
        assert!(capture_stats(&window, || ("k".to_owned(), first)).is_some());
        let base = Instant::now();
        window.record_at(base, true, Duration::from_millis(5));
        window.record_at(
            base + Duration::from_millis(200),
            true,
            Duration::from_millis(5),
        );
        let back = CohortEpoch {
            generation: 2,
            changed_at: Some(base + Duration::from_millis(100)),
        };
        let (cohort, stats) =
            capture_stats(&window, || ("k".to_owned(), back)).expect("a settled key");
        assert_eq!(cohort, "k");
        assert_eq!((stats.tasks, stats.failures), (1, 1));
    }

    /// A key that changes after the snapshot sends the capture round again.
    /// A key that never holds publishes nothing.
    #[test]
    fn the_capture_publishes_only_a_key_that_holds() {
        use autumn_harvest::worker_outlier::TaskOutcomeWindow;
        use std::sync::atomic::{AtomicU64, Ordering};
        let window = TaskOutcomeWindow::default();
        let reads = AtomicU64::new(0);
        let settles = || {
            let n = reads.fetch_add(1, Ordering::SeqCst).min(2);
            (format!("k{n}"), CohortEpoch::default())
        };
        let (cohort, _) = capture_stats(&window, settles).expect("a settled key");
        assert_eq!(cohort, "k2");
        let moving = AtomicU64::new(0);
        let never = || {
            let n = moving.fetch_add(1, Ordering::SeqCst);
            (format!("m{n}"), CohortEpoch::default())
        };
        assert!(capture_stats(&window, never).is_none());
    }

    /// An activity claim lists its own id. A decision claim lists the UUID
    /// of its publish. Any other id lists nothing.
    #[test]
    fn a_held_claim_lists_its_uuid() {
        let id = uuid::Uuid::new_v4();
        assert_eq!(claim_uuid(&id.to_string()), Some(id));
        let exec = uuid::Uuid::new_v4();
        assert_eq!(claim_uuid(&format!("decision:{exec}:7:{id}")), Some(id));
        assert_eq!(claim_uuid("decision:broken"), None);
    }
}
