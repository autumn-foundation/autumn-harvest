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
//! Draining  ──► the fleet opens no new file
//! deadline  ──► close each driven slot file ──► write Stopped, end
//! ```
//!
//! - `shard_assignments` holds the slots that the process drives now. The
//!   control file is shard `65535` in slot mode, and shard `0` otherwise.
//! - `driven_files` names each file that the process drives now: the
//!   control file, each slot file and each tenant file. A tenant file has
//!   no shard, so only this column names it. The detail and the pinned list
//!   read the files that it names.
//! - A slot file that a drain closes has no driver. A sibling process then
//!   opens it on its next request or wake, as after any close.
//! - The control file keeps its driver through a drain. A standby takes it
//!   over only when its driver stops.
//!
//! The routes answer with the Postgres wire types. One table holds each
//! row, so a read needs no dedup. A row with an empty `shard_assignments`
//! covers the control shard, as a Postgres row covers its source shard.
//!
//! A row is stale only on two signs. Its heartbeat is older than the stale
//! window. Its `beat` stayed the same for one stale window on the clock of
//! the reader. A wall clock step then never flags a live worker. The first
//! read of a row starts its window. So a new process shows a dead worker as
//! stale one window after its first read.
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
use autumn_harvest::types::ShardId;
use autumn_harvest::workers::{
    DrainOutcome, DrainPreviewItem, DrainResponse, PinnedExecutionRow, WorkerFilters, WorkerHealth,
    WorkerRow, WorkerStatus, apply_worker_filters, drain_outcome_for, preview_item_from_row,
    shard_assignments_cover_from_source,
};
use autumn_harvest_sqlite::{ExecutionFilter, SqliteReader};
use autumn_web::db::RuntimeConnection;
use autumn_web::db::fleet_ownership::SlotOwnershipStore;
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
use super::registry::{Beat, Stored, WorkerRegistry};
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
    /// The slot owner store, in slot mode with slot owners.
    owners: Option<Arc<dyn SlotOwnershipStore>>,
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
        })
    }

    /// The health of `row` on the clock of this process.
    fn health(&self, row: &Stored, threshold: Duration) -> WorkerHealth {
        self.witness.health(row, threshold, Instant::now())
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
        collect_fanout_rows(observations)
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

    /// The Harvest file of `shard`, if it exists.
    fn file_of(&self, state: &ApiState, shard: i32) -> Option<PathBuf> {
        let path = if shard == control_shard(state) {
            self.control_path.clone()
        } else {
            let fleet = state.fleet.get()?;
            let (_, slots) = fleet.slot_placement()?;
            let key = super::slots::key_of(slots, ShardId::new(shard))?;
            tenant_harvest_file(&fleet.database_fleet().path_of(&key))
        };
        path.exists().then_some(path)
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

    /// The files that `stored` drives. A row of an older build names no
    /// file, so its shards name them.
    fn files_of(&self, state: &ApiState, stored: &Stored) -> Vec<PathBuf> {
        let files = driven_files_of(&stored.driven_files);
        if files.is_empty() {
            return shards_of(&stored.shard_assignments)
                .into_iter()
                .filter_map(|shard| self.file_of(state, shard))
                .collect();
        }
        files
            .iter()
            .filter_map(|file| self.path_of(state, file))
            .collect()
    }
}

/// One row of the registry, with the slot owner of its process.
pub(super) struct OwnedRow {
    /// The Postgres row.
    pub(super) row: WorkerRow,
    /// The slot owner of the host, or the host name.
    pub(super) owner: String,
}

/// The beat of each row as this process last saw it change.
#[derive(Default)]
struct Witness {
    seen: Mutex<HashMap<String, (i64, Instant)>>,
}

impl Witness {
    /// `Stale` when the heartbeat time is stale and the beat stayed the
    /// same for `threshold` on the clock of this process.
    fn health(&self, row: &Stored, threshold: Duration, now: Instant) -> WorkerHealth {
        let since = {
            let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
            match seen.get(&row.worker_id) {
                Some((beat, at)) if *beat == row.beat => *at,
                _ => {
                    seen.insert(row.worker_id.clone(), (row.beat, now));
                    now
                }
            }
        };
        let wall = WorkerHealth::classify(timestamp(row.last_heartbeat_at), threshold);
        if wall == WorkerHealth::Stale && now.saturating_duration_since(since) > threshold {
            WorkerHealth::Stale
        } else {
            WorkerHealth::Healthy
        }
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

/// The heartbeat task of one process.
pub struct Heartbeat {
    pub workers: Arc<Workers>,
    pub state: ApiState,
    /// The fields that stay the same at each beat.
    pub template: Beat,
    pub interval: Duration,
    /// The drain window when an operator sets no deadline.
    pub shutdown_timeout: Duration,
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
    }

    /// Write one beat, and act on a drain of an operator.
    async fn tick(&self, drain_seen: &mut Option<i64>) -> Result<Flow, String> {
        let driven = driven(&self.state);
        let in_flight = in_flight(driven.iter().map(|file| file.path.clone()).collect()).await;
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
            ..self.template.clone()
        };
        let Some(row) = self.workers.registry.beat(&beat).await? else {
            return Ok(Flow::Beating);
        };
        if row.status != WorkerStatus::Draining.as_str() {
            return Ok(Flow::Beating);
        }
        let fleet = self.state.fleet.get();
        if let Some(fleet) = fleet {
            fleet.set_draining();
        }
        let seen = *drain_seen.get_or_insert(now);
        let window = i64::try_from(self.shutdown_timeout.as_millis()).unwrap_or(i64::MAX);
        let deadline = row
            .drain_deadline_at
            .unwrap_or_else(|| seen.saturating_add(window));
        if now < deadline {
            return Ok(Flow::Beating);
        }
        // The deadline passed. Each driven slot file closes, so a sibling
        // drives it from its next open.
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
/// shard.
fn driven(state: &ApiState) -> Vec<Driven> {
    let mut driven = Vec::new();
    // A front process runs no heartbeat, so the control handle here
    // is a driver.
    if let Some(handle) = state.handle.get() {
        driven.push(Driven {
            shard: Some(control_shard(state)),
            file: DrivenFile {
                file: CONTROL_FILE.to_owned(),
            },
            path: handle.path().to_owned(),
        });
    }
    if let Some(fleet) = state.fleet.get() {
        for key in fleet.open_tenants() {
            let path = tenant_harvest_file(&fleet.database_fleet().path_of(&key));
            let shard = match key {
                FleetDbKey::Slot(slot) => Some(i32::from(slot)),
                FleetDbKey::Tenant { .. } => None,
            };
            driven.push(Driven {
                shard,
                file: DrivenFile { file: key.name() },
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
fn workers_of(state: &ApiState) -> Result<Arc<Workers>, AutumnError> {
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
/// file that the worker drives.
async fn detail(
    State(state): State<ApiState>,
    UrlPath(worker_id): UrlPath<String>,
) -> Result<Json<WorkerRow>, AutumnError> {
    let workers = workers_of(&state)?;
    let Some(stored) = stored_row(&workers, &worker_id).await? else {
        return Err(AutumnError::not_found_msg(format!("worker '{worker_id}'")));
    };
    let mut row = workers.row_of(&stored, state.flags.worker_stale_threshold());
    let files = workers.files_of(&state, &stored);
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
    ids.sort_unstable();
    ids.dedup();
    row.active_task_ids = ids;
    Ok(Json(row))
}

/// `GET /workers/{worker_id}/pinned`. The driver of a file holds each live
/// run of it, so the list names the `RUNNING` runs of each file that the
/// worker drives. An unknown worker has an empty list, as on Postgres.
///
/// A run stays with the driver until the heartbeat of the driver goes
/// stale, or until the drain deadline. `sticky_until` is the earlier one.
async fn pinned(
    State(state): State<ApiState>,
    UrlPath(worker_id): UrlPath<String>,
) -> Result<Json<Vec<PinnedExecutionRow>>, AutumnError> {
    let workers = workers_of(&state)?;
    let Some(stored) = stored_row(&workers, &worker_id).await? else {
        return Ok(Json(Vec::new()));
    };
    let threshold = state.flags.worker_stale_threshold();
    let lease_end = timestamp(stored.last_heartbeat_at)
        .checked_add(jiff::SignedDuration::try_from(threshold).unwrap_or_default())
        .unwrap_or(jiff::Timestamp::MAX);
    let sticky_until = stored
        .drain_deadline_at
        .map_or(lease_end, |deadline| lease_end.min(timestamp(deadline)));
    let files = workers.files_of(&state, &stored);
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

    #[test]
    fn a_bad_shard_column_names_no_shard() {
        assert_eq!(shards_of("[0, 65535]"), vec![0, 65535]);
        assert_eq!(shards_of("nope"), [] as [i32; 0]);
    }
}
