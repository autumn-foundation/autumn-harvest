//! Drain requests, the drain preview and pinned executions.

use super::filters::WorkerFilters;
use super::fleet::{WorkerRow, list_workers};
use super::status::{WorkerHealth, WorkerStatus};
use crate::error::{HarvestError, HarvestResult};
use crate::models::HarvestWorker;
use crate::schema::{harvest_workers, harvest_workflow_executions};
use diesel::prelude::*;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use std::time::Duration;
use uuid::Uuid;

/// Machine-readable outcome of a remote worker drain request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrainOutcome {
    /// Drain accepted; the worker status has been set to `Draining`.
    Accepted,
    /// The worker was already in the `Draining` state.
    AlreadyDraining,
    /// The worker is already in the `Stopped` state and will not accept new work.
    AlreadyStopped,
    /// The worker's last heartbeat is older than the stale threshold; the drain
    /// was accepted but the worker may already be dead.
    StaleWorker,
    /// No worker with that ID exists in the fleet table.
    NotFound,
}

impl DrainOutcome {
    /// Returns `true` when the drain was recorded (accepted or stale-but-drained).
    #[must_use]
    pub const fn is_accepted(self) -> bool {
        matches!(self, Self::Accepted | Self::StaleWorker)
    }
}

/// The outcome of a drain of a stored worker row.
///
/// Both backends call it, so a drain answers the same on each. A row of an
/// unknown status drains like an `Active` row.
#[must_use]
pub fn drain_outcome_for(status: Option<WorkerStatus>, health: WorkerHealth) -> DrainOutcome {
    match status {
        Some(WorkerStatus::Draining) => DrainOutcome::AlreadyDraining,
        Some(WorkerStatus::Stopped) => DrainOutcome::AlreadyStopped,
        _ if health == WorkerHealth::Stale => DrainOutcome::StaleWorker,
        _ => DrainOutcome::Accepted,
    }
}

/// Response returned by `POST /workers/{worker_id}/drain`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DrainResponse {
    /// The worker that was targeted by the drain request.
    pub worker_id: String,
    /// Machine-readable outcome.
    pub outcome: DrainOutcome,
    /// Tasks in flight at the moment the drain was requested.
    pub in_flight_count: i32,
    /// When this worker must have finished draining (echoed from the request or
    /// derived from the configured shutdown timeout).
    pub drain_deadline_at: Option<Timestamp>,
    /// Shard IDs this worker was serving at drain time.
    pub shard_ids: Vec<i32>,
    /// Shards that could not be contacted during this request.
    /// When non-empty the result is **degraded**: the worker may exist on an
    /// unavailable shard and operators should verify before re-routing traffic.
    pub unavailable_shards: Vec<i32>,
}

/// One entry in a dry-run drain preview — what *would* be drained.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DrainPreviewItem {
    /// Worker ID.
    pub worker_id: String,
    /// Current lifecycle status.
    pub status: String,
    /// Current health classification.
    pub health: WorkerHealth,
    /// Tasks currently in flight.
    pub in_flight_count: i32,
    /// Task queues this worker is polling.
    pub queues: Vec<String>,
    /// Shard IDs this worker serves.
    pub shard_ids: Vec<i32>,
}

/// Convert a `WorkerRow` into a `DrainPreviewItem`.
///
/// Pure function — no DB access; used by both the API handler and unit tests.
#[must_use]
pub fn preview_item_from_row(row: &WorkerRow) -> DrainPreviewItem {
    let queues = row
        .worker
        .queues
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();

    let shard_ids = row
        .worker
        .shard_assignments
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_i64().and_then(|n| i32::try_from(n).ok()))
                .collect()
        })
        .unwrap_or_default();

    DrainPreviewItem {
        worker_id: row.worker.worker_id.clone(),
        status: row.worker.status.clone(),
        health: row.health,
        in_flight_count: row.worker.in_flight_count,
        queues,
        shard_ids,
    }
}

// ---------------------------------------------------------------------------
// PinnedExecutionRow + list_pinned_executions (issue #235)
// ---------------------------------------------------------------------------

/// Summary of one workflow execution currently sticky-pinned to a worker.
///
/// An execution is "live-pinned" when it has a parked task in
/// `harvest_task_queue` with `sticky_worker_id = <this worker>` and a
/// non-expired `sticky_until`. That is the authoritative liveness signal:
/// `harvest_workflow_executions.sticky_worker_id` is only written on terminal
/// transitions (completed / failed / continued-as-new) and therefore does NOT
/// reflect currently-suspended executions.
#[derive(Debug, Clone, serde::Serialize)]
pub struct PinnedExecutionRow {
    /// Unique execution UUID.
    pub execution_id: Uuid,
    /// Registered workflow function name.
    pub workflow_name: String,
    /// Business-key workflow ID supplied by the caller.
    pub workflow_id: String,
    /// Lifecycle state of the execution (e.g. `"Running"`, `"Suspended"`).
    pub state: String,
    /// Task queue the parked task is waiting on.
    pub queue_name: String,
    /// Wall-clock start time of this execution.
    pub started_at: Timestamp,
    /// When the affinity lease expires (UTC). After this the task becomes
    /// claimable by any eligible worker.
    pub sticky_until: Timestamp,
}

/// List workflow executions currently soft-pinned to `worker_id` via the
/// task-queue affinity mechanism (issue #235).
///
/// Queries `harvest_task_queue` for parked tasks whose `sticky_worker_id`
/// matches `worker_id` and whose lease (`sticky_until`) has not yet expired,
/// then joins to `harvest_workflow_executions` for metadata.
///
/// The returned set shrinks as leases expire or executions complete, and grows
/// as follow-up tasks park back to this worker.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the Postgres query fails.
pub async fn list_pinned_executions(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
) -> HarvestResult<Vec<PinnedExecutionRow>> {
    use crate::schema::harvest_task_queue;
    use diesel::dsl::sql;
    use diesel::sql_types::Nullable;
    use diesel::sql_types::Timestamptz;

    type Row = (
        Uuid,                                   // harvest_task_queue.workflow_exec_id
        Option<crate::time::sql::SqlTimestamp>, // harvest_task_queue.sticky_until
        Uuid,                                   // harvest_workflow_executions.id
        String,                                 // workflow_name
        String,                                 // workflow_id
        String,                                 // state
        String,                                 // queue_name (from execution)
        crate::time::sql::SqlTimestamp,         // started_at
    );

    let rows: Vec<Row> = harvest_task_queue::table
        .inner_join(harvest_workflow_executions::table)
        .filter(harvest_task_queue::sticky_worker_id.eq(worker_id))
        .filter(harvest_task_queue::sticky_until.gt(sql::<Nullable<Timestamptz>>("NOW()")))
        .filter(harvest_task_queue::state.eq_any(["PENDING", "RUNNING"]))
        .select((
            harvest_task_queue::workflow_exec_id.assume_not_null(),
            harvest_task_queue::sticky_until,
            harvest_workflow_executions::id,
            harvest_workflow_executions::workflow_name,
            harvest_workflow_executions::workflow_id,
            harvest_workflow_executions::state,
            harvest_workflow_executions::queue_name,
            harvest_workflow_executions::started_at,
        ))
        .order(harvest_workflow_executions::started_at.asc())
        .load(conn)
        .await
        .map_err(|e| HarvestError::Database(e.to_string()))?;

    Ok(rows
        .into_iter()
        .filter_map(
            |(
                _,
                sticky_until,
                exec_id,
                workflow_name,
                workflow_id,
                state,
                queue_name,
                started_at,
            )| {
                sticky_until.map(|su| PinnedExecutionRow {
                    execution_id: exec_id,
                    workflow_name,
                    workflow_id,
                    state,
                    queue_name,
                    started_at: started_at.to_jiff(),
                    sticky_until: su.to_jiff(),
                })
            },
        )
        .collect())
}

/// Read the current lifecycle status of a worker without modifying it.
///
/// Returns `None` when the worker row does not exist.
///
/// # Errors
///
/// Returns [`HarvestError`] on database failure.
pub async fn read_worker_status(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
) -> HarvestResult<Option<String>> {
    let status = harvest_workers::table
        .find(worker_id)
        .select(harvest_workers::status)
        .first::<String>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(status)
}

/// Read the `drain_deadline_at` timestamp for a worker, if it exists.
///
/// # Errors
///
/// Returns [`HarvestError`] on database failure.
pub async fn read_worker_drain_deadline(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
) -> HarvestResult<Option<Timestamp>> {
    let row: Option<Option<crate::time::sql::SqlTimestamp>> = harvest_workers::table
        .find(worker_id)
        .select(harvest_workers::drain_deadline_at)
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(row.flatten().map(crate::time::sql::SqlTimestamp::to_jiff))
}

/// Read the `drain_deadline_at` for a worker that is currently `Draining`.
///
/// Returns `None` when the worker row does not exist, has no deadline set, or
/// is in any other state. An example is `Active` with a stale deadline from an
/// interrupted drain cycle that `register_worker` has not yet cleared.
///
/// # Errors
///
/// Returns [`HarvestError`] on database failure.
pub async fn read_draining_worker_deadline(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
) -> HarvestResult<Option<Timestamp>> {
    let row: Option<Option<crate::time::sql::SqlTimestamp>> = harvest_workers::table
        .find(worker_id)
        .filter(harvest_workers::status.eq(WorkerStatus::Draining.as_str()))
        .select(harvest_workers::drain_deadline_at)
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(row.flatten().map(crate::time::sql::SqlTimestamp::to_jiff))
}

/// Request a graceful drain for the worker identified by `worker_id`.
///
/// The function classifies the current worker state and, if appropriate,
/// transitions it to `Draining` and records `drain_deadline_at`.
/// It never touches workflow-event history.
///
/// | Outcome          | Condition                                            |
/// |------------------|------------------------------------------------------|
/// | `accepted`       | Worker is `Active` and healthy                       |
/// | `stale_worker`   | Worker is `Active` but past the stale threshold      |
/// | `already_draining` | Worker is already `Draining`                       |
/// | `already_stopped`  | Worker is already `Stopped`                        |
/// | `not_found`        | No row with that `worker_id`                       |
///
/// # Errors
///
/// Returns [`HarvestError`] on database failure.
pub async fn request_drain(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    deadline_at: Option<Timestamp>,
    // true = operator supplied an explicit value; false = computed default.
    // AlreadyDraining only refreshes the stored deadline for explicit values.
    deadline_is_explicit: bool,
    stale_threshold: Duration,
) -> HarvestResult<DrainResponse> {
    let row = harvest_workers::table
        .find(worker_id)
        .select(HarvestWorker::as_select())
        .first::<HarvestWorker>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    let Some(worker) = row else {
        return Ok(DrainResponse {
            worker_id: worker_id.to_string(),
            outcome: DrainOutcome::NotFound,
            in_flight_count: 0,
            drain_deadline_at: None,
            shard_ids: vec![],
            unavailable_shards: vec![],
        });
    };

    let health = WorkerHealth::classify(worker.last_heartbeat_at, stale_threshold);
    let outcome = drain_outcome_for(WorkerStatus::from_str(&worker.status), health);

    let shard_ids: Vec<i32> = worker
        .shard_assignments
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_i64().and_then(|n| i32::try_from(n).ok()))
                .collect()
        })
        .unwrap_or_default();

    // Persist the status transition and deadline for new drains (Accepted / StaleWorker).
    // The UPDATE is guarded by `status != 'Stopped'` so a concurrent self-shutdown
    // that already wrote Stopped is not overwritten.
    if outcome.is_accepted() {
        let rows = diesel::update(
            harvest_workers::table
                .find(worker_id)
                .filter(harvest_workers::status.ne(WorkerStatus::Stopped.as_str())),
        )
        .set((
            harvest_workers::status.eq(WorkerStatus::Draining.as_str()),
            harvest_workers::drain_deadline_at.eq(deadline_at.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

        if rows == 0 {
            // Worker self-stopped between our read and this update; report as stopped.
            return Ok(DrainResponse {
                worker_id: worker_id.to_string(),
                outcome: DrainOutcome::AlreadyStopped,
                in_flight_count: worker.in_flight_count,
                drain_deadline_at: None,
                shard_ids,
                unavailable_shards: vec![],
            });
        }
    } else if outcome == DrainOutcome::AlreadyDraining && deadline_is_explicit {
        // Refresh an explicit deadline on a Draining worker. Operators can then
        // extend or correct the window without a new status transition.
        diesel::update(harvest_workers::table.find(worker_id))
            .set(harvest_workers::drain_deadline_at.eq(deadline_at.to_diesel()))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
    }
    // AlreadyDraining + !deadline_is_explicit: preserve the stored deadline.

    // Echo whichever deadline is now in effect: the parameter for new drains
    // or explicit refreshes; the pre-existing row value when preserving.
    let effective_deadline = if outcome == DrainOutcome::AlreadyDraining && !deadline_is_explicit {
        worker.drain_deadline_at
    } else {
        deadline_at
    };

    Ok(DrainResponse {
        worker_id: worker_id.to_string(),
        outcome,
        in_flight_count: worker.in_flight_count,
        drain_deadline_at: effective_deadline,
        shard_ids,
        unavailable_shards: vec![],
    })
}

/// Return a preview of which workers would be drained for the given filters.
///
/// This is the dry-run surface: it never mutates any row.
///
/// # Errors
///
/// Returns [`HarvestError`] on database failure.
pub async fn drain_preview(
    conn: &mut AsyncPgConnection,
    filters: &WorkerFilters,
    stale_threshold: Duration,
) -> HarvestResult<Vec<DrainPreviewItem>> {
    // Default to Active-only so the preview shows workers that *would* be newly
    // drained. Callers that want Draining or Stopped workers must pass an explicit
    // status filter.
    let active_filters;
    let effective = if filters.status.is_none() {
        active_filters = WorkerFilters {
            status: Some(WorkerStatus::Active.as_str().to_string()),
            ..filters.clone()
        };
        &active_filters
    } else {
        filters
    };
    let rows = list_workers(conn, effective, stale_threshold).await?;
    Ok(rows.iter().map(preview_item_from_row).collect())
}
