//! `GET /admin/shards/health` on SQLite.
//!
//! Each Harvest file is a shard, as [`super::fanout`] names it. The report
//! reads each file into one observation. The Postgres classifiers of
//! [`crate::shard_health`] then turn it into a row, so both backends report
//! one shape:
//!
//! ```text
//! one Harvest file ─────────► shard 0: readable, writable, default
//! slot mode: each slot file ► its slot: the roles of the shard router
//!            the control file ► 0xFFFF: readable, writable
//! ```
//!
//! The control file holds the runs with an `UNENCODED` id and the platform
//! runs, so it is readable and writable. It is not in the router.
//!
//! Each file gives its schema, its claimable tasks, its schedules and its
//! dead letters. A slot with no file holds no row, so it reads as empty. A
//! slot that this process cannot open, such as a slot of another host, is
//! an unavailable row, as an unreachable Postgres shard is.
//!
//! The worker coverage reads the registry on the control database. A row
//! covers a shard in two cases:
//!
//! - Its `shard_assignments` name the shard. Its process drives the file now.
//! - Its process may drive the file. Without slot owners, each process may
//!   drive each file. With slot owners, a process may drive each slot of
//!   its owner. Only those slots are readable here.
//!
//! A row that covers a shard counts as a cover of each required queue of
//! it. That holds for a driver with no queue list, which claims the tasks
//! of each queue of its files. With `[harvest.worker] queues`, the task
//! market hands a queue to a process that serves it. This view can then
//! overstate the cover of a narrowed row.
//!
//! The driver of a file also fires its schedules, unless its process runs
//! with `harvest.scheduler_enabled = false`. The registry row records that
//! switch. So the scheduler of a shard runs while a live row with the
//! scheduler on covers it. Its last tick is the latest heartbeat of those
//! rows. On Postgres, the report reads the scheduler of its own process,
//! which is offline with the switch off. So both backends then report
//! `scheduler_not_running`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use autumn_harvest::scheduler::SchedulerSnapshot;
use autumn_harvest::workers::{WorkerHealth, WorkerRow, WorkerStatus};
use autumn_harvest_sqlite::ScheduleSummary;
use autumn_web::reexports::axum;
use axum::extract::{Query, State};
use axum::middleware;
use axum::routing::get;
use axum::{Json, Router};
use jiff::Timestamp;
use serde::Deserialize;

use super::HarvestSqlite;
use super::api::ApiState;
use super::fanout::{CONTROL_SHARD, FILE_SHARD, ShardFile};
use super::handle::Catalog;
use super::workers::OwnedRow;
use crate::api::HarvestApiState;
use crate::shard_health::{
    DlqSummary, QueueDepthSummary, REASON_CANDIDATE_SHARD_MISSING, REASON_SHARD_UNREACHABLE,
    ScheduleProbe, ShardHealthReport, ShardHealthRow, ShardObserved, ShardRole, ShardSchemaHealth,
    observed_row, persisted_schedule_count, report_of, required_queue_set, router_roles,
    scheduler_coverage_of, unavailable_row,
};

/// The route of the report. It needs harvest admin, as on Postgres.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new().route(
        "/admin/shards/health",
        get(shards_health).route_layer(admin),
    )
}

/// The query of `GET /admin/shards/health`, as on Postgres.
#[derive(Debug, Deserialize)]
struct SqliteShardHealthQuery {
    candidate_shard: Option<i32>,
}

/// `GET /admin/shards/health`. A file that fails to read is a row, so the
/// route always answers `200`.
async fn shards_health(
    State(state): State<ApiState>,
    Query(query): Query<SqliteShardHealthQuery>,
) -> Json<ShardHealthReport> {
    Json(report(&state, query.candidate_shard).await)
}

/// The health report of each file of the request.
pub(super) async fn report(state: &ApiState, candidate_shard: Option<i32>) -> ShardHealthReport {
    let observed_at = Timestamp::now();
    let freshness_window = state.flags.worker_stale_threshold();
    let workers = match state.workers.get() {
        Some(workers) => workers.health_rows(state).await,
        None => Err("the Harvest SQLite worker registry is not running yet".to_owned()),
    };
    let fleet = Fleet::of(state);
    let fallback = super::api::request_file().or_else(|| state.handle.get().cloned());
    let expected = super::fanout::expected(state);
    let mut rows = Vec::new();
    let mut files = super::fanout::files(state, false);
    while let Some(ShardFile { shard_id, file }) = files.next().await {
        let roles = fleet.roles(shard_id);
        let candidate = candidate_shard == Some(shard_id);
        let row = match file {
            Err(error) => unavailable_row(
                shard_id,
                roles,
                candidate,
                freshness_window,
                REASON_SHARD_UNREACHABLE,
                error.to_string(),
            ),
            Ok(handle) => {
                let read = Read {
                    state,
                    shard_id,
                    roles,
                    candidate,
                    workers: &workers,
                    fleet: &fleet,
                    freshness_window,
                    observed_at,
                };
                read.row(handle, fallback.as_ref()).await
            }
        };
        rows.push(row);
    }
    if let Some(candidate) = candidate_shard
        && !expected.contains(&candidate)
    {
        rows.push(unavailable_row(
            candidate,
            fleet.roles(candidate),
            true,
            freshness_window,
            REASON_CANDIDATE_SHARD_MISSING,
            format!("candidate shard {candidate} is not configured"),
        ));
    }
    report_of(rows, candidate_shard, freshness_window, observed_at)
}

/// The placement facts that each row of the report reads. The queue
/// coverage report of [`super::queues`] reads them too.
pub(super) struct Fleet {
    /// The shard router of slot mode. `None` for one file or tenant files.
    router: Option<autumn_harvest::shard::ShardRouter>,
    /// The slot owner of this process, when the deployment has slot owners.
    owner: Option<String>,
    /// The shard of the control file.
    control: i32,
}

impl Fleet {
    pub(super) fn of(state: &ApiState) -> Self {
        let fleet = state.fleet.get();
        Self {
            router: fleet
                .and_then(super::HarvestFleet::slot_placement)
                .map(|(router, _)| router.clone()),
            owner: fleet
                .and_then(|fleet| fleet.database_fleet().ownership())
                .map(|ownership| ownership.owner().to_string()),
            control: super::workers::control_shard(state),
        }
    }

    /// The roles of `shard_id`. Without slot mode, the one file is the
    /// single Postgres shard. The control file of slot mode takes reads and
    /// platform starts, but it is not in the router.
    fn roles(&self, shard_id: i32) -> Vec<ShardRole> {
        match &self.router {
            None if shard_id == FILE_SHARD => {
                vec![ShardRole::Readable, ShardRole::Writable, ShardRole::Default]
            }
            None => Vec::new(),
            Some(_) if shard_id == CONTROL_SHARD => vec![ShardRole::Readable, ShardRole::Writable],
            Some(router) => router_roles(router, shard_id),
        }
    }

    /// Whether the registry row `row` covers `shard_id`. See the module docs.
    pub(super) fn covers(&self, row: &OwnedRow, shard_id: i32) -> bool {
        autumn_harvest::workers::shard_assignments_cover_from_source(
            &row.row.worker.shard_assignments,
            self.control,
            shard_id,
        ) || self.owner.as_deref().is_none_or(|owner| row.owner == owner)
    }
}

/// What the read of one file gives.
struct FileRead {
    missing_tables: Result<Vec<String>, String>,
    claimable: Result<Vec<(String, i64)>, String>,
    schedules: Result<Vec<ScheduleSummary>, String>,
    dead_letters: Result<i64, String>,
}

impl FileRead {
    /// The read of a slot with no file. It holds no row.
    const fn empty() -> Self {
        Self {
            missing_tables: Ok(Vec::new()),
            claimable: Ok(Vec::new()),
            schedules: Ok(Vec::new()),
            dead_letters: Ok(0),
        }
    }
}

/// The read of one shard of the report.
struct Read<'a> {
    state: &'a ApiState,
    shard_id: i32,
    roles: Vec<ShardRole>,
    candidate: bool,
    workers: &'a Result<Vec<OwnedRow>, String>,
    fleet: &'a Fleet,
    freshness_window: Duration,
    observed_at: Timestamp,
}

impl Read<'_> {
    /// The row of the file `handle`, or of a slot with no file. The catalog
    /// of `fallback` names the required queues of a slot with no file.
    async fn row(
        self,
        handle: Option<HarvestSqlite>,
        fallback: Option<&HarvestSqlite>,
    ) -> ShardHealthRow {
        let now = self.observed_at;
        let Some(handle) = handle else {
            return self.observed(FileRead::empty(), fallback.map(HarvestSqlite::catalog));
        };
        let read = handle
            .read(move |reader| {
                let remote = reader.remote_tasks(now).map_err(text);
                Ok((
                    FileRead {
                        missing_tables: reader.missing_schema_tables().map_err(text),
                        claimable: reader.claimable_pending_by_queue(now).map_err(text),
                        schedules: reader.list_schedules().map_err(text),
                        dead_letters: reader.dead_letter_count().map_err(text),
                    },
                    remote,
                ))
            })
            .await;
        match read {
            Ok((mut read, remote)) => {
                // A remote task that waits in the task market is queue
                // depth, as its Postgres row is.
                let key = super::market::claim_state::key_of(&handle);
                read.claimable = match (read.claimable, remote) {
                    (Ok(claimable), Ok(remote)) => {
                        super::market::claim_state::claimable_with_remote(
                            self.state, &key, claimable, remote,
                        )
                        .await
                    }
                    (Err(error), _) | (_, Err(error)) => Err(error),
                };
                self.observed(read, Some(handle.catalog()))
            }
            Err(error) => unavailable_row(
                self.shard_id,
                self.roles,
                self.candidate,
                self.freshness_window,
                REASON_SHARD_UNREACHABLE,
                error.to_string(),
            ),
        }
    }

    /// Apply the Postgres classifiers to `read`.
    fn observed(self, read: FileRead, catalog: Option<&Catalog>) -> ShardHealthRow {
        let probes = read.schedules.as_deref().ok().map(probes);
        let required_queues = required_queues(catalog, probes.as_deref());
        let workers = self.covering(&required_queues);
        let schedule_count = probes.as_deref().map_or(0, persisted_schedule_count);
        let snapshot = self.scheduler();
        let scheduler = scheduler_coverage_of(
            &snapshot,
            schedule_count,
            self.freshness_window,
            self.observed_at,
        );
        observed_row(
            ShardObserved {
                shard_id: self.shard_id,
                roles: self.roles,
                candidate: self.candidate,
                schema: schema(read.missing_tables),
                required_queues,
                workers,
                queue_depth: queue_depth(read.claimable),
                compat: autumn_harvest::build_routing::BuildCompatibilitySet::default(),
                scheduler,
                dlq: read.dead_letters.map_or_else(
                    |error| DlqSummary {
                        count: None,
                        error: Some(error),
                    },
                    |count| DlqSummary {
                        count: Some(count),
                        error: None,
                    },
                ),
            },
            self.freshness_window,
            self.observed_at,
        )
    }

    /// The registry rows that cover this shard, each assigned to it alone
    /// and polling each required queue. See the module docs.
    fn covering(&self, required: &BTreeSet<String>) -> Result<Vec<WorkerRow>, String> {
        let rows = self.workers.as_ref().map_err(Clone::clone)?;
        Ok(rows
            .iter()
            .filter(|row| self.fleet.covers(row, self.shard_id))
            .map(|row| {
                let mut row = row.row.clone();
                let mut queues: BTreeSet<String> = row
                    .worker
                    .queues
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|queue| queue.as_str().map(ToOwned::to_owned))
                    .collect();
                queues.extend(required.iter().cloned());
                row.worker.queues = serde_json::json!(queues);
                row.worker.shard_assignments = serde_json::json!([self.shard_id]);
                row
            })
            .collect())
    }

    /// The scheduler of this shard: the live rows that cover it and fire
    /// schedules. A row beats each half stale window, so that is the tick
    /// interval.
    fn scheduler(&self) -> SchedulerSnapshot {
        let rows = self.workers.as_deref().unwrap_or_default();
        let live: Vec<&WorkerRow> = rows
            .iter()
            .filter(|row| row.scheduler && self.fleet.covers(row, self.shard_id))
            .map(|row| &row.row)
            .filter(|row| {
                row.health == WorkerHealth::Healthy
                    && row.worker.status == WorkerStatus::Active.as_str()
            })
            .collect();
        SchedulerSnapshot {
            running: !live.is_empty(),
            dag_count: 0,
            tick_interval_ms: u64::try_from((self.freshness_window / 2).as_millis())
                .unwrap_or(u64::MAX),
            last_tick_at: live.iter().map(|row| row.worker.last_heartbeat_at).max(),
        }
    }
}

/// The text of an error.
fn text(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// The coverage probe of each stored schedule. A DAG schedule names no
/// workflow, as its Postgres row does.
fn probes(schedules: &[ScheduleSummary]) -> Vec<ScheduleProbe> {
    schedules
        .iter()
        .map(|schedule| {
            let dag = schedule.dag_name.is_some();
            ScheduleProbe {
                schedule_expr: Some(autumn_harvest::schedule_override::schedule_to_storage(
                    &schedule.schedule,
                )),
                is_paused: schedule.paused,
                workflow_name: (!dag).then(|| schedule.workflow_name.clone()),
                queue_name: (!dag).then(|| schedule.config.queue_name.clone()),
            }
        })
        .collect()
}

/// The queues that the shard needs a worker for: `default` for the
/// workflows, the queue of each activity, and the queue of each schedule.
fn required_queues(
    catalog: Option<&Catalog>,
    probes: Option<&[ScheduleProbe]>,
) -> BTreeSet<String> {
    let activities = catalog
        .map(|catalog| {
            catalog
                .activities
                .iter()
                .map(|(name, entry)| (name.as_str(), entry.queue_name, entry.is_local))
                .collect()
        })
        .unwrap_or_default();
    let has_workflows = catalog.is_some_and(|catalog| !catalog.workflows.is_empty());
    required_queue_set(&[], has_workflows, activities, Vec::new(), probes)
}

/// The schema health of a file that lacks `missing` tables.
fn schema(missing: Result<Vec<String>, String>) -> ShardSchemaHealth {
    let tables = autumn_harvest_sqlite::schema_tables();
    match missing {
        Ok(missing) => ShardSchemaHealth {
            ready: missing.is_empty(),
            applied_count: Some(tables.len().saturating_sub(missing.len())),
            missing_migrations: missing,
            error: None,
        },
        Err(_) => ShardSchemaHealth {
            ready: false,
            applied_count: None,
            missing_migrations: tables.into_iter().map(ToOwned::to_owned).collect(),
            error: Some("the schema of the Harvest file is not readable".to_owned()),
        },
    }
}

/// The claimable task counts of a file, by queue.
fn queue_depth(claimable: Result<Vec<(String, i64)>, String>) -> QueueDepthSummary {
    match claimable {
        Ok(rows) => {
            let by_queue: BTreeMap<String, i64> = rows.into_iter().collect();
            QueueDepthSummary {
                total_pending: by_queue.values().sum(),
                by_queue,
                constraint_demands: Vec::new(),
                error: None,
            }
        }
        Err(error) => QueueDepthSummary {
            total_pending: 0,
            by_queue: BTreeMap::new(),
            constraint_demands: Vec::new(),
            error: Some(error),
        },
    }
}
