//! Fleet queries: list, get, fleet health and live workers on a queue.

use super::filters::{WorkerFilters, apply_worker_filters};
use super::status::{WorkerHealth, WorkerStatus};
use crate::error::HarvestResult;
use crate::models::HarvestWorker;
use crate::schema::{harvest_task_queue, harvest_workers};
use diesel::prelude::*;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use std::time::Duration;
use uuid::Uuid;

/// Query the fleet table with optional filters.
///
/// The SQL query applies only the `status` filter (an indexed column). Queue,
/// shard, health, and limit filters are applied in-process after loading so
/// that the limit is never evaluated before the JSONB/derived-field filters.
///
/// # Errors
///
/// Returns [`HarvestError`](crate::error::HarvestError) on database failure.
pub async fn list_workers(
    conn: &mut AsyncPgConnection,
    filters: &WorkerFilters,
    stale_threshold: Duration,
) -> HarvestResult<Vec<WorkerRow>> {
    let mut query = harvest_workers::table
        .select(HarvestWorker::as_select())
        .into_boxed();

    if let Some(ref status) = filters.status {
        query = query.filter(harvest_workers::status.eq(status));
    }

    let rows: Vec<HarvestWorker> = query
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    let results: Vec<WorkerRow> = rows
        .into_iter()
        .map(|w| {
            let health = WorkerHealth::classify(w.last_heartbeat_at, stale_threshold);
            WorkerRow {
                worker: w,
                health,
                active_task_ids: vec![],
            }
        })
        .collect();

    Ok(apply_worker_filters(results, filters))
}

/// Get a single worker detail row.
///
/// # Errors
///
/// Returns [`HarvestError`](crate::error::HarvestError) on database failure.
pub async fn get_worker(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    stale_threshold: Duration,
) -> HarvestResult<Option<WorkerRow>> {
    let row = harvest_workers::table
        .find(worker_id)
        .select(HarvestWorker::as_select())
        .first::<HarvestWorker>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    let Some(w) = row else {
        return Ok(None);
    };

    let active_task_ids = harvest_task_queue::table
        .filter(harvest_task_queue::worker_id.eq(Some(worker_id)))
        .filter(harvest_task_queue::state.eq("RUNNING"))
        .select(harvest_task_queue::id)
        .load::<Uuid>(conn)
        .await
        .map_err(crate::error::database_error)?;

    let health = WorkerHealth::classify(w.last_heartbeat_at, stale_threshold);
    Ok(Some(WorkerRow {
        worker: w,
        health,
        active_task_ids,
    }))
}

/// Aggregate fleet health statistics across workers visible to this connection.
///
/// # Errors
///
/// Returns [`HarvestError`](crate::error::HarvestError) on database failure.
pub async fn fleet_health(
    conn: &mut AsyncPgConnection,
    stale_threshold: Duration,
) -> HarvestResult<FleetHealth> {
    let all_workers = harvest_workers::table
        .select(HarvestWorker::as_select())
        .load::<HarvestWorker>(conn)
        .await
        .map_err(crate::error::database_error)?;

    let mut healthy: usize = 0;
    let mut stale: usize = 0;
    let mut draining: usize = 0;
    let mut by_queue: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    let mut by_shard: std::collections::HashMap<i32, usize> = std::collections::HashMap::new();

    for w in &all_workers {
        let health = WorkerHealth::classify(w.last_heartbeat_at, stale_threshold);
        match health {
            WorkerHealth::Healthy => healthy += 1,
            WorkerHealth::Stale => stale += 1,
        }
        if w.status == WorkerStatus::Draining.as_str() {
            draining += 1;
        }
        if let Some(queues) = w.queues.as_array() {
            for q in queues {
                if let Some(name) = q.as_str() {
                    *by_queue.entry(name.to_string()).or_default() += 1;
                }
            }
        }
        if let Some(shards) = w.shard_assignments.as_array() {
            for s in shards {
                if let Some(id) = s.as_i64().and_then(|v| i32::try_from(v).ok()) {
                    *by_shard.entry(id).or_default() += 1;
                }
            }
        }
    }

    Ok(FleetHealth {
        healthy,
        stale,
        draining,
        by_queue,
        by_shard,
    })
}

/// SQL for [`live_workers_on_queue`], exposed for no-DB shape tests (issue #804).
///
/// `$1` = the staleness window in seconds, `$2` = the queue name.
///
/// The predicate is a fresh `last_heartbeat_at` inside a caller-supplied
/// window. It is the same *shape* the poison-pill orphan reclaimer uses
/// ([`crate::poison_pill::orphaned_running_tasks_query`]). But the **window is
/// not the same value**, and that divergence is deliberate.
///
/// The reclaimer judges a row it is entitled to judge, with a window derived
/// from its own configured cadence. This query judges *peers*, whose cadence the
/// caller does not know and cannot read. Nothing in `harvest_workers` records
/// it. Say the caller applies its own `2 × worker_heartbeat_interval` here and
/// heartbeats every second. It would then declare a live peer on the
/// **default** five-second cadence dead. The capability-miss path reads that as
/// "no capable worker is live" and turns it into a terminal failure. So callers
/// pass [`crate::worker::capability_miss_fleet_stale_secs`]. It floors the
/// window at a fleet-wide bound that covers any peer at the supported cadence.
///
/// The error directions make one window unsafe for both. Too *narrow* here
/// fabricates an escalation. Too *wide* only delays one, because the
/// distinct-worker bound and the absolute ceiling still fire.
///
/// `status` is deliberately **not** filtered. A `Draining` worker still
/// belongs in the live set, because the fleet may still be told to keep it.
/// Excluding it would let a capability-miss escalation conclude "no capable
/// worker" while a capable drainer is a rollback away. A gone worker stops
/// heartbeating and ages out of this query on its own. The freshness window
/// already provides that self-healing.
/// `build_id` and `labels` come back too, because advertising the queue is
/// only the *first* of `claim_task`'s gates.
/// [`crate::worker::claim_eligible_workers`] checks them against the task's own
/// `required_build_id` (#171) and `required_capabilities` (#522). A worker that
/// fails them can never claim. Counting it as a possible capable peer would
/// withhold the redelivery budget forever. Those gates are **not** applied
/// here, because they depend on the task, not the queue. This query answers
/// "who is live on this queue". The caller narrows it to "who could claim
/// *this task*".
#[must_use]
pub const fn live_workers_on_queue_query() -> &'static str {
    "SELECT worker_id, build_id, labels FROM harvest_workers \
     WHERE last_heartbeat_at > NOW() - ($1::bigint * INTERVAL '1 second') \
       AND queues @> to_jsonb($2::text)"
}

/// A live worker's inputs to `claim_task`'s per-task eligibility gates
/// (issue #804).
///
/// It holds just the three columns those gates read, not a whole
/// [`HarvestWorker`]. The capability-miss path runs on every miss, and the
/// fleet read is pure overhead on the way to a decision.
#[derive(Debug, Clone, diesel::QueryableByName)]
pub struct LiveWorker {
    /// The worker's registered id — the value that lands in a task's
    /// `capability_miss_workers` set when it misses.
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub worker_id: String,
    /// The worker's build id (#171). An empty id claims no pinned task (#1805).
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub build_id: String,
    /// The worker's labels, matched against a task's `required_capabilities`
    /// (#522).
    #[diesel(sql_type = diesel::sql_types::Jsonb)]
    pub labels: serde_json::Value,
}

impl LiveWorker {
    /// Construct a row without a database, for pure eligibility tests.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn for_test(worker_id: &str, build_id: &str, labels: serde_json::Value) -> Self {
        Self {
            worker_id: worker_id.to_owned(),
            build_id: build_id.to_owned(),
            labels,
        }
    }
}

/// Worker ids with a fresh heartbeat that advertise `queue_name` (issue #804).
///
/// This is the *fleet* half of the capability-miss decision. The task's
/// `capability_miss_workers` array says which workers have no handler for it.
/// This says which workers could claim it at all. Only when the first covers
/// the second is "no capable worker is live" a conclusion. Otherwise it is an
/// assumption drawn from a fixed redelivery budget.
///
/// Pass [`crate::worker::capability_miss_fleet_stale_secs`] for
/// `worker_stale_secs`, never the bare [`crate::worker::worker_stale_secs`].
/// [`live_workers_on_queue_query`] explains why. Judging peers by the caller's
/// own cadence turns a healthy fleet into a terminal failure.
///
/// # Errors
///
/// Returns [`HarvestError::Database`](crate::error::HarvestError::Database) if the query fails.
pub async fn live_workers_on_queue(
    conn: &mut AsyncPgConnection,
    queue_name: &str,
    worker_stale_secs: i64,
) -> HarvestResult<Vec<LiveWorker>> {
    let stale = worker_stale_secs.clamp(0, crate::poison_pill::MAX_WORKER_STALE_SECS);
    diesel::sql_query(live_workers_on_queue_query())
        .bind::<diesel::sql_types::BigInt, _>(stale)
        .bind::<diesel::sql_types::Text, _>(queue_name)
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

// ---------------------------------------------------------------------------
// Response types
// ---------------------------------------------------------------------------

/// A worker row enriched with the derived health classification.
///
/// **Why does this exist?**
/// Provides a unified API response model that combines the raw database row (`HarvestWorker`)
/// with the dynamically computed `WorkerHealth` status and currently active task IDs.
#[derive(Debug, Clone, serde::Serialize)]
pub struct WorkerRow {
    /// The raw worker record from the database.
    #[serde(flatten)]
    pub worker: HarvestWorker,
    /// The computed health status of the worker based on its last heartbeat.
    pub health: WorkerHealth,
    /// IDs of task-queue items currently claimed by this worker (`state = RUNNING`).
    /// Populated only by `get_worker`; the list endpoint returns an empty vec.
    pub active_task_ids: Vec<Uuid>,
}

/// Aggregated fleet health roll-up.
///
/// **Why does this exist?**
/// Summarizes the current state of the entire worker fleet, providing a high-level
/// dashboard view of cluster capacity and potential issues (like too many stale workers).
#[derive(Debug, serde::Serialize)]
pub struct FleetHealth {
    /// Total count of workers considered healthy.
    pub healthy: usize,
    /// Total count of workers considered stale (missing heartbeats).
    pub stale: usize,
    /// Total count of workers currently in the draining state.
    pub draining: usize,
    /// A breakdown of total active worker counts per task queue.
    pub by_queue: std::collections::HashMap<String, usize>,
    /// A breakdown of total active worker counts per assigned shard.
    pub by_shard: std::collections::HashMap<i32, usize>,
}
