//! The queue admin routes on SQLite: coverage, scaling and fairness weights.
//!
//! Each route keeps its Postgres path, status codes, body and audit row:
//!
//! - `GET /admin/queue-coverage` needs harvest admin.
//! - `GET /admin/queues/scaling` needs no admin, as on Postgres.
//! - `GET /admin/queues/{queue_name}/fairness` and the two weight writes
//!   need harvest admin.
//!
//! Each Harvest file is one shard, as [`super::fanout`] names it. The
//! Postgres read models build each answer, so the two backends cannot
//! drift on a field that an operator reads.
//!
//! The coverage and the scaling signal read the worker registry on the
//! control database. A registry row polls a queue when its `queues` list
//! names it, as a Postgres worker row does. The row covers a shard when its
//! process drives the file, or may drive it. See [`super::shards`]. In a
//! slot fleet, each live row covers each slot. Its process claims a task
//! of a queue that it serves from the task market of each slot.
//!
//! A task that a driver hands to the task market stays `RUNNING` in its
//! file. Its market row says whether a process holds it. So both reads
//! count each remote task by that row. A task that waits is backlog and
//! pending demand. A task that a process holds is in flight. See
//! [`super::market::claim_state`].
//!
//! A driver with no task market whose queue list comes from the code serves
//! each queue of its files. Its row names only the known queues, and its
//! `every_queue` flag records the rule. So the coverage report counts that
//! row as a cover of each queue of its files. The scaling signal counts it
//! for each queue with tasks.
//!
//! Each file keeps its own fairness weights, as each Postgres shard does. A
//! weight write reaches each file, and a write that misses a file is a
//! `207`. A file resolves the weight of a key when it publishes a task to
//! the task market. The fair claim state lives in the market, so `state`
//! reads it there.

// An audit route label such as `POST /admin/queues/{queue_name}/fairness`
// names an axum path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use std::collections::{BTreeMap, BTreeSet, HashMap};

use autumn_harvest::audit::{
    OP_FAIRNESS_WEIGHT_CLEAR, OP_FAIRNESS_WEIGHT_SET, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_QUEUE,
};
use autumn_harvest::queue::{PendingQueueDemand, QueueScalingSignal};
use autumn_harvest::queue_fairness::FairnessWeight;
use autumn_harvest::workers::{WorkerHealth, WorkerStatus};
use autumn_harvest_sqlite::{QueueDemand, SqliteError};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use jiff::Timestamp;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::HarvestSqliteError;
use super::api::ApiState;
use super::fanout::{ShardFile, write_every_file};
use super::market::claim_state::{self, ClaimStates, FileCounts};
use super::ops::{Audit, audit_row};
use super::shards::Fleet;
use super::workers::OwnedRow;
use crate::api::{HarvestApiState, SetFairnessWeightRequest, fairness_weight_audit_context};
use crate::queue_coverage::{
    QueueCoverageQuery, QueueCoverageReport, ShardCoverage, UncoveredQueueDemand, declared_queues,
    partition_by_cover, placement_shards, report_of_shards, unpolled_by_cover, worker_is_live,
    worker_lists_queue,
};
use crate::shard_fanout::ShardObservation;

const SET_ROUTE: &str = "POST /admin/queues/{queue_name}/fairness/{fairness_key}";
const CLEAR_ROUTE: &str = "DELETE /admin/queues/{queue_name}/fairness/{fairness_key}";

/// The queue admin routes. See the module docs for the admin gate.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/admin/queue-coverage",
            get(queue_coverage).route_layer(admin.clone()),
        )
        .route("/admin/queues/scaling", get(queues_scaling))
        .route(
            "/admin/queues/{queue_name}/fairness",
            get(queue_fairness).route_layer(admin.clone()),
        )
        .route(
            "/admin/queues/{queue_name}/fairness/{fairness_key}",
            post(set_fairness_weight)
                .delete(clear_fairness_weight)
                .route_layer(admin),
        )
}

// ── Queue coverage ───────────────────────────────────────────────────────────

/// `GET /admin/queue-coverage`. A bad percent escape is the Postgres `400`.
/// A file that fails to read is a row, so the report itself is a `200`.
async fn queue_coverage(State(state): State<ApiState>, RawQuery(raw): RawQuery) -> Response {
    let pairs = match crate::strict_query::decode_or_queue_coverage_bad_request(raw.as_deref()) {
        Ok(pairs) => pairs,
        Err(response) => return response,
    };
    let query = QueueCoverageQuery::from_query_pairs(&pairs);
    Json(coverage_report(&state, query).await).into_response()
}

/// The coverage report of each file of the request.
async fn coverage_report(state: &ApiState, query: QueueCoverageQuery) -> QueueCoverageReport {
    let observed_at = Timestamp::now();
    let filter = query.queue_name;
    let workers = state.workers.get();
    let rows = match workers {
        Some(workers) => workers.health_rows(state).await,
        None => Err("the Harvest SQLite worker registry is not running yet".to_owned()),
    };
    let declared = workers.map(|workers| declared_queues(workers.declared(), filter.as_deref()));
    let fleet = Fleet::of(state);
    let writable = writable_shards(state);
    let slot_fleet = super::fanout::slot_mode(state);
    let threshold = state.flags.worker_stale_threshold();
    let mut shards = Vec::new();
    let mut files = super::fanout::owner_files(state);
    while let Some(ShardFile { shard_id, file }) = files.next().await {
        let checked = match &declared {
            Some(declared) if writable.contains(&shard_id) => declared.as_slice(),
            _ => &[],
        };
        let read = CoverageRead {
            shard_id,
            rows: &rows,
            fleet: &fleet,
            slot_fleet,
            declared: checked,
            market: workers.map(|workers| (workers.as_ref(), threshold)),
        };
        shards.push(read.observe(file, filter.clone()).await);
    }
    report_of_shards(observed_at, filter, shards, &writable, declared.is_some())
}

/// The shards that take new runs. In slot mode these are the placement
/// slots of the router. Otherwise the one file of the request takes them.
fn writable_shards(state: &ApiState) -> BTreeSet<i32> {
    let router = state
        .fleet
        .get()
        .and_then(super::HarvestFleet::slot_placement)
        .map(|(router, _)| router);
    router.map_or_else(
        || super::fanout::expected(state).into_iter().collect(),
        placement_shards,
    )
}

/// The coverage read of one file.
struct CoverageRead<'a> {
    shard_id: i32,
    rows: &'a Result<Vec<OwnedRow>, String>,
    fleet: &'a Fleet,
    /// Whether the files are the slots of a slot fleet. Each live row then
    /// covers each slot.
    slot_fleet: bool,
    /// The declared queues that this shard must poll.
    declared: &'a [String],
    /// The registry and the stale window that read the market rows of the
    /// remote tasks. `None` before the registry opens.
    market: Option<(&'a super::workers::Workers, std::time::Duration)>,
}

impl CoverageRead<'_> {
    /// Whether a live registry row that covers this shard polls `queue`.
    ///
    /// A row that claims each queue covers each queue of the files of its
    /// process. Those are the files that it drives or may drive. The rule
    /// also covers a queue that the row does not list.
    fn covers(&self, rows: &[OwnedRow], queue: &str) -> bool {
        let every = rows.iter().any(|row| {
            row.every_queue && worker_is_live(&row.row) && self.fleet.covers(row, self.shard_id)
        });
        if every {
            return true;
        }
        if self.slot_fleet {
            return claim_state::polled(rows, queue);
        }
        rows.iter().any(|row| {
            worker_is_live(&row.row)
                && self.fleet.covers(row, self.shard_id)
                && worker_lists_queue(&row.row, queue)
        })
    }

    /// `demand` with each remote task of the file that waits in the task
    /// market. Postgres counts such a task `PENDING`. Its samples follow the
    /// samples of the file, in publish order, up to the sample cap.
    async fn with_remote(
        &self,
        key: String,
        mut demand: Vec<QueueDemand>,
        remote: Vec<autumn_harvest_sqlite::RemoteTaskRow>,
        filter: Option<&str>,
    ) -> Result<Vec<QueueDemand>, String> {
        let remote: Vec<_> = remote
            .into_iter()
            .filter(|task| filter.is_none_or(|queue| task.queue == queue))
            .collect();
        if remote.is_empty() {
            return Ok(demand);
        }
        let states = match self.market {
            Some((workers, threshold)) => {
                ClaimStates::of_files(workers, &BTreeSet::from([key.clone()]), threshold).await?
            }
            None => ClaimStates::default(),
        };
        for task in remote {
            if !states.of_task(&key, &task.key).waits() {
                continue;
            }
            let index = demand
                .iter()
                .position(|row| row.queue == task.queue)
                .unwrap_or_else(|| {
                    demand.push(QueueDemand {
                        queue: task.queue.clone(),
                        pending_count: 0,
                        sample_task_ids: Vec::new(),
                        sample_exec_ids: Vec::new(),
                    });
                    demand.len() - 1
                });
            let row = &mut demand[index];
            row.pending_count += 1;
            let cap = usize::try_from(autumn_harvest_sqlite::QUEUE_DEMAND_SAMPLE_CAP)
                .unwrap_or(usize::MAX);
            if row.sample_task_ids.len() < cap {
                row.sample_task_ids.push(task.key.task_id);
                row.sample_exec_ids.push(task.exec_id);
            }
        }
        demand.sort_by(|left, right| left.queue.cmp(&right.queue));
        Ok(demand)
    }

    /// The coverage of the file, as the Postgres shard read gives it.
    ///
    /// A slot with no file holds no task, so its demand is empty.
    async fn observe(
        self,
        file: Result<Option<super::HarvestSqlite>, HarvestSqliteError>,
        filter: Option<String>,
    ) -> ShardCoverage {
        let shard_id = self.shard_id;
        let read = match file {
            Err(error) => return ShardCoverage::failed(shard_id, error.to_string()),
            Ok(None) => Ok((String::new(), Vec::new(), Vec::new(), BTreeSet::new())),
            // The owner of the slot reads it, so a slot of another host has
            // a row too. A slot with no file there answers no row.
            Ok(Some(handle)) => {
                let read = super::owned_reads::FileRead::QueueCoverage {
                    now: Timestamp::now(),
                    filter: filter.clone(),
                };
                super::owned_reads::read_maybe::<super::owned_reads::QueueCoverageRead>(
                    &handle, read,
                )
                .await
                .map(|read| {
                    read.map_or_else(
                        || (String::new(), Vec::new(), Vec::new(), BTreeSet::new()),
                        |read| (read.key, read.demand, read.remote, read.paused),
                    )
                })
            }
        };
        let (key, demand, remote, paused) = match read {
            Ok(read) => read,
            Err(error) => return ShardCoverage::failed(shard_id, error.to_string()),
        };
        let demand = match self
            .with_remote(key, demand, remote, filter.as_deref())
            .await
        {
            Ok(demand) => demand,
            Err(error) => return ShardCoverage::failed(shard_id, error),
        };
        if demand.is_empty() && self.declared.is_empty() {
            return ShardCoverage::idle(shard_id, Some(BTreeSet::new()));
        }
        let rows = match self.rows {
            Ok(rows) => rows,
            // With nothing pending, the read only served the unpolled
            // check. The shard stays inspected, as on Postgres.
            Err(_) if demand.is_empty() => return ShardCoverage::idle(shard_id, None),
            Err(error) => return ShardCoverage::failed(shard_id, error.clone()),
        };
        let unpolled = Some(unpolled_by_cover(self.declared, |queue| {
            self.covers(rows, queue)
        }));
        if demand.is_empty() {
            return ShardCoverage::idle(shard_id, unpolled);
        }
        let pending = demand.into_iter().map(pending_of).collect();
        let (uncovered, paused_uncovered) =
            partition_by_cover(pending, &paused, |queue| self.covers(rows, queue));
        ShardCoverage {
            observation: ShardObservation::<UncoveredQueueDemand> {
                shard_id,
                rows: uncovered,
                error: None,
            },
            paused_uncovered,
            unpolled_declared: unpolled,
        }
    }
}

/// The demand of one queue as the Postgres type. Each id of the file is a
/// UUID. A sample id that does not parse is left out.
fn pending_of(demand: QueueDemand) -> PendingQueueDemand {
    let ids = |ids: Vec<String>| -> Vec<Uuid> {
        ids.iter()
            .filter_map(|id| Uuid::parse_str(id).ok())
            .collect()
    };
    PendingQueueDemand {
        queue_name: demand.queue,
        pending_count: demand.pending_count,
        sample_task_ids: ids(demand.sample_task_ids),
        sample_execution_ids: ids(demand.sample_exec_ids),
    }
}

// ── Scaling signals ──────────────────────────────────────────────────────────

/// The query of `GET /admin/queues/scaling`, as on Postgres.
#[derive(Debug, Deserialize)]
struct SqliteScalingQuery {
    format: Option<String>,
}

/// `GET /admin/queues/scaling`: the task counts of each queue and its
/// live workers, in JSON or in the Prometheus text form.
async fn queues_scaling(
    State(state): State<ApiState>,
    Query(query): Query<SqliteScalingQuery>,
) -> Result<Response, AutumnError> {
    let signals = scaling_signals(&state).await?;
    if query.format.as_deref() == Some("prometheus") {
        return Ok((
            StatusCode::OK,
            [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
            crate::api::format_prometheus_metrics(&signals),
        )
            .into_response());
    }
    Ok(Json(signals).into_response())
}

/// The task counts of one file, as a read-only front op. The owner of a
/// slot of another host answers it through the inbox.
#[derive(Debug, Clone, serde::Serialize, Deserialize)]
pub struct ReadQueueCounts {
    /// The instant that splits backlog from scheduled tasks.
    now: Timestamp,
}

impl super::front::Forward for ReadQueueCounts {
    type Output = Vec<FileCounts>;
    const READ: bool = true;

    /// A missing slot file holds no task.
    fn absent(&self) -> Result<Self::Output, super::HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(
        self,
        file: &super::HarvestSqlite,
    ) -> Result<Self::Output, super::HarvestSqliteError> {
        let key = claim_state::key_of(file);
        let now = self.now;
        file.read(move |reader| {
            Ok(vec![FileCounts {
                key,
                counts: reader.queue_task_counts(now)?,
                remote: reader.remote_tasks(now)?,
            }])
        })
        .await
    }
}

/// The scaling signal of each queue, as the Postgres aggregate gives it.
/// `GET /admin/metrics` renders the same signals.
///
/// The task counts add up over each file. A file that fails to read fails
/// the whole read, as a Postgres shard does. Each remote task counts once,
/// by its market row. `active_workers` counts each healthy `Active`
/// registry row that names the queue. A row that claims each queue counts
/// for each queue with tasks too.
pub(super) async fn scaling_signals(
    state: &ApiState,
) -> Result<Vec<QueueScalingSignal>, AutumnError> {
    let now = Timestamp::now();
    // A slot of another host answers through its owner, which names the
    // market key of its file.
    let files = super::fanout::gather_owned(state, |_| ReadQueueCounts { now }).await?;
    let counts = claim_state::settle_counts(
        state.workers.get().map(std::sync::Arc::as_ref),
        state.flags.worker_stale_threshold(),
        files,
    )
    .await
    .map_err(AutumnError::internal_server_error_msg)?;
    let mut signals: BTreeMap<String, QueueScalingSignal> = BTreeMap::new();
    for count in counts {
        let signal = signals
            .entry(count.queue.clone())
            .or_insert_with(|| empty_signal(&count.queue));
        signal.backlog += count.backlog;
        signal.in_flight += count.in_flight;
        signal.scheduled += count.scheduled;
    }
    let rows = match state.workers.get() {
        Some(workers) => workers
            .health_rows(state)
            .await
            .map_err(AutumnError::internal_server_error_msg)?,
        None => Vec::new(),
    };
    let mut workers: HashMap<String, i64> = HashMap::new();
    // The listed queues of each active row that claims each queue.
    let mut every: Vec<BTreeSet<&str>> = Vec::new();
    for owned in &rows {
        let row = &owned.row;
        let active = row.health == WorkerHealth::Healthy
            && row.worker.status == WorkerStatus::Active.as_str();
        let queues = if active {
            row.worker.queues.as_array()
        } else {
            None
        };
        let listed: BTreeSet<&str> = queues
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        for queue in &listed {
            *workers.entry((*queue).to_owned()).or_default() += 1;
        }
        if active && owned.every_queue {
            every.push(listed);
        }
    }
    for (queue, active_workers) in workers {
        signals
            .entry(queue.clone())
            .or_insert_with(|| empty_signal(&queue))
            .active_workers = active_workers;
    }
    // A driver that claims each queue serves each queue with tasks, also a
    // queue that its row does not list.
    for signal in signals.values_mut() {
        let unlisted = every
            .iter()
            .filter(|listed| !listed.contains(signal.queue.as_str()))
            .count();
        signal.active_workers += i64::try_from(unlisted).unwrap_or(i64::MAX);
    }
    Ok(signals.into_values().collect())
}

/// The signal of a queue with no task and no worker.
fn empty_signal(queue: &str) -> QueueScalingSignal {
    QueueScalingSignal {
        queue: queue.to_owned(),
        backlog: 0,
        in_flight: 0,
        scheduled: 0,
        active_workers: 0,
    }
}

// ── Fairness weights ─────────────────────────────────────────────────────────

/// The path of a weight write.
#[derive(Debug, Deserialize)]
struct SqliteFairnessKeyParams {
    queue_name: String,
    fairness_key: String,
}

/// `GET /admin/queues/{queue_name}/fairness`: the weights of each file.
///
/// `weights` holds one entry per key, from the lowest shard that has it.
/// `weights_uniform` is false when the files disagree, as on Postgres.
async fn queue_fairness(
    State(state): State<ApiState>,
    Path(queue_name): Path<String>,
) -> Result<Json<Value>, AutumnError> {
    let queue = autumn_harvest::queue_pause::validate_queue_name(&queue_name)
        .map_err(crate::api::map_error)?;
    let read = queue.clone();
    // A slot of another host answers through its owner.
    let weights = super::fanout::observe_read(&state, move |_| {
        super::owned_reads::FileRead::FairnessWeights {
            queue_name: read.clone(),
        }
    })
    .await;
    let observations = super::fanout::map_rows(weights, |shard, weights: Vec<FairnessWeight>| {
        (shard, weights)
    });
    let collected = crate::shard_fanout::collect_fanout_rows(observations);
    let mut weights: BTreeMap<String, FairnessWeight> = BTreeMap::new();
    let mut views: Vec<Vec<(String, u64)>> = Vec::new();
    for (_, shard_weights) in collected.rows {
        views.push(
            shard_weights
                .iter()
                .map(|weight| (weight.fairness_key.clone(), weight.weight.to_bits()))
                .collect(),
        );
        for weight in shard_weights {
            weights.entry(weight.fairness_key.clone()).or_insert(weight);
        }
    }
    let weights_uniform = views.windows(2).all(|pair| pair[0] == pair[1]);
    // The fair state lives in the task market, which the claims of every
    // process share. Its rows name the control shard. A failed read shows
    // no state, as a Postgres shard that fails shows none.
    let fair_state = match state.workers.get() {
        Some(workers) => claim_state::fairness_state(workers, &queue)
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(%error, "the fair claim state did not read");
                Vec::new()
            }),
        None => Vec::new(),
    };
    let control = super::workers::control_shard(&state);
    let fair_state: Vec<Value> = fair_state
        .into_iter()
        .filter_map(|row| {
            let mut value = serde_json::to_value(row).ok()?;
            value
                .as_object_mut()?
                .insert("shard_id".to_owned(), json!(control));
            Some(value)
        })
        .collect();
    Ok(Json(json!({
        "queue_name": queue,
        "weights": weights.into_values().collect::<Vec<_>>(),
        "weights_uniform": weights_uniform,
        "state": fair_state,
        "status": collected.status,
        "unavailable_shards": collected.unavailable_shards,
    })))
}

/// One weight write route: its operation and its route label.
struct WeightRoute {
    operation: &'static str,
    route: &'static str,
}

impl WeightRoute {
    /// Write one audit row on the queue `queue`.
    async fn audit(
        &self,
        state: &ApiState,
        headers: &HeaderMap,
        queue: &str,
        status: &str,
        summary: Option<&str>,
    ) {
        let row = Audit {
            operation: self.operation,
            target_type: TARGET_QUEUE,
            target_id: Some(queue),
            route: self.route,
        };
        audit_row(state, headers, &row, status, summary, None).await;
    }

    /// Audit a refused call on the raw `queue`, and answer `error`.
    async fn reject(
        &self,
        state: &ApiState,
        headers: &HeaderMap,
        queue: &str,
        error: AutumnError,
        summary: &str,
    ) -> Response {
        self.audit(state, headers, queue, STATUS_FAILED, Some(summary))
            .await;
        error.into_response()
    }

    /// The canonical queue name of the path, after the Postgres checks of
    /// the queue and the key. A refusal is audited.
    // The refusal is a full response, as in the Postgres sibling helpers.
    #[allow(clippy::result_large_err)]
    async fn checked(
        &self,
        state: &ApiState,
        headers: &HeaderMap,
        params: &SqliteFairnessKeyParams,
    ) -> Result<String, Response> {
        let queue = &params.queue_name;
        let canonical = match autumn_harvest::queue_pause::validate_queue_name(queue) {
            Ok(canonical) => canonical,
            Err(error) => {
                let summary = error.to_string();
                let refusal = crate::api::map_error(error);
                return Err(self.reject(state, headers, queue, refusal, &summary).await);
            }
        };
        let key = &params.fairness_key;
        if let Err(error) = autumn_harvest::queue_fairness::validate_fairness_key(key) {
            let summary = format!("fairness key {key:?}: {error}");
            let refusal = crate::api::map_error(error);
            return Err(self.reject(state, headers, queue, refusal, &summary).await);
        }
        Ok(canonical)
    }
}

const SET_WEIGHT: WeightRoute = WeightRoute {
    operation: OP_FAIRNESS_WEIGHT_SET,
    route: SET_ROUTE,
};
const CLEAR_WEIGHT: WeightRoute = WeightRoute {
    operation: OP_FAIRNESS_WEIGHT_CLEAR,
    route: CLEAR_ROUTE,
};

/// The status, `ok` and `status` of a weight write, as on Postgres. A
/// write that missed a file is a `207`.
const fn write_status(partial: Option<&str>) -> (StatusCode, bool, &'static str) {
    if partial.is_some() {
        (StatusCode::MULTI_STATUS, false, "partial")
    } else {
        (StatusCode::OK, true, "complete")
    }
}

/// Add `ok`, `status` and the failures of a partial write to `body`.
fn with_status(mut body: Value, partial: Option<String>) -> (StatusCode, Value) {
    let (status_code, ok, status) = write_status(partial.as_deref());
    if let Some(map) = body.as_object_mut() {
        map.insert("ok".to_owned(), json!(ok));
        map.insert("status".to_owned(), json!(status));
        if let Some(partial) = partial {
            map.insert("partial_failures".to_owned(), Value::String(partial));
        }
    }
    (status_code, body)
}

/// What a weight write on each file gave.
struct Written<T> {
    /// The answer of each file that took the write.
    applied: Vec<T>,
    /// One line for each file that failed.
    failures: Vec<String>,
    /// The message of the first cap refusal.
    cap: Option<String>,
    /// Whether a file failed for another reason than the cap.
    outage: bool,
}

/// Run `write` on each file of the request through the shared fan-out. A
/// failed file does not stop the others, as a failed Postgres shard does
/// not. A cap refusal and an outage stay apart, so the caller can tell a
/// `409` from a `500`.
async fn write_each<T, F, Fut>(state: &ApiState, mut write: F) -> Written<T>
where
    F: FnMut(super::HarvestSqlite) -> Fut,
    Fut: std::future::Future<Output = Result<T, HarvestSqliteError>>,
{
    let applied = write_every_file(state, false, |_, handle| write(handle)).await;
    let mut written = Written {
        applied: applied.per_shard.into_iter().map(|(_, row)| row).collect(),
        failures: Vec::new(),
        cap: None,
        outage: false,
    };
    for (shard_id, error) in applied.failed {
        match error {
            HarvestSqliteError::Sqlite(SqliteError::FairnessCapReached(message)) => {
                written
                    .failures
                    .push(format!("shard {shard_id}: {message}"));
                written.cap.get_or_insert(message);
            }
            error => {
                written.failures.push(format!("shard {shard_id}: {error}"));
                written.outage = true;
            }
        }
    }
    written
}

/// `POST /admin/queues/{queue_name}/fairness/{fairness_key}`: set a weight
/// on each file. A cap refusal is a `409`. Each call writes one audit row.
async fn set_fairness_weight(
    State(state): State<ApiState>,
    Path(params): Path<SqliteFairnessKeyParams>,
    headers: HeaderMap,
    body: Result<Json<SetFairnessWeightRequest>, JsonRejection>,
) -> Response {
    let route = &SET_WEIGHT;
    let raw_queue = &params.queue_name;
    let key = &params.fairness_key;
    let weight = match body {
        Ok(Json(request)) => request.weight,
        Err(rejection) => {
            let summary = format!("invalid request body: {}", rejection.body_text());
            let refusal = AutumnError::bad_request_msg(summary.clone());
            return route
                .reject(&state, &headers, raw_queue, refusal, &summary)
                .await;
        }
    };
    if let Err(error) = autumn_harvest::queue_fairness::validate_fairness_weight(weight) {
        let summary = format!("fairness key {key:?}: {error}");
        let refusal = crate::api::map_error(error);
        return route
            .reject(&state, &headers, raw_queue, refusal, &summary)
            .await;
    }
    let queue = match route.checked(&state, &headers, &params).await {
        Ok(queue) => queue,
        Err(response) => return response,
    };
    let (actor, _, _) = crate::api::audit_context(&headers, &state.flags);
    let (name, who) = (&queue, &actor);
    let written = write_each(&state, |handle| async move {
        handle.set_fairness_weight(name, key, weight, who).await
    })
    .await;
    let mut applied = written.applied.into_iter();
    let row = applied.next();
    let status = if row.is_some() && written.failures.is_empty() {
        STATUS_SUCCEEDED
    } else {
        STATUS_FAILED
    };
    let context = fairness_weight_audit_context(key, Some(weight), &written.failures);
    route
        .audit(&state, &headers, &queue, status, Some(&context))
        .await;
    let Some(row) = row else {
        if let Some(message) = written.cap.filter(|_| !written.outage) {
            return AutumnError::bad_request_msg(message)
                .with_status(StatusCode::CONFLICT)
                .into_response();
        }
        return AutumnError::internal_server_error_msg(format!(
            "fairness weight set failed: {}",
            written.failures.join("; ")
        ))
        .into_response();
    };
    let partial = (!written.failures.is_empty()).then(|| written.failures.join("; "));
    let (mut status_code, body) =
        with_status(serde_json::to_value(&row).unwrap_or(Value::Null), partial);
    // A file at the override cap refuses the key on every retry. A 207
    // says "send again", so a cap miss is a 409, as on Postgres.
    if written.cap.is_some() {
        status_code = StatusCode::CONFLICT;
    }
    (status_code, Json(body)).into_response()
}

/// `DELETE /admin/queues/{queue_name}/fairness/{fairness_key}`: clear a
/// weight on each file. A key with no override is a `200` with `cleared`
/// set to `false`. Each call writes one audit row.
async fn clear_fairness_weight(
    State(state): State<ApiState>,
    Path(params): Path<SqliteFairnessKeyParams>,
    headers: HeaderMap,
) -> Response {
    let route = &CLEAR_WEIGHT;
    let queue = match route.checked(&state, &headers, &params).await {
        Ok(queue) => queue,
        Err(response) => return response,
    };
    let key = &params.fairness_key;
    let name = &queue;
    let written = write_each(&state, |handle| async move {
        handle.clear_fairness_weight(name, key).await
    })
    .await;
    let any_ok = !written.applied.is_empty();
    let cleared = written.applied.iter().any(|removed| *removed);
    let status = if any_ok && written.failures.is_empty() {
        STATUS_SUCCEEDED
    } else {
        STATUS_FAILED
    };
    let context = fairness_weight_audit_context(key, None, &written.failures);
    route
        .audit(&state, &headers, &queue, status, Some(&context))
        .await;
    if !any_ok {
        return AutumnError::internal_server_error_msg(format!(
            "fairness weight clear failed: {}",
            written.failures.join("; ")
        ))
        .into_response();
    }
    let partial = (!written.failures.is_empty()).then(|| written.failures.join("; "));
    let (status_code, body) = with_status(
        json!({
            "queue_name": queue,
            "fairness_key": key,
            "cleared": cleared,
        }),
        partial,
    );
    (status_code, Json(body)).into_response()
}
