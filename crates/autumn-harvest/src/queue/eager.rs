//! The statements of an eager activity start.
//!
//! `docs/design/DESIGN-eager-activity-start.md` holds the argument.

use super::claim_lock::TaskClaim;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use crate::models::{NewTaskQueueItem, TaskQueueItem};
use crate::schema::{harvest_task_queue, harvest_task_queue_ext};
use crate::table_split::Ext;
use crate::types::ExecutionId;
use diesel::{ExpressionMethods as _, SelectableHelper as _};
use diesel_async::{AsyncPgConnection, RunQueryDsl as _};

/// What the claim gates of a queue say to a decision that wants to start its
/// own activities.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueGate {
    /// The queue that the gate covers.
    pub queue: String,
    open: bool,
    paused: Vec<String>,
}

impl QueueGate {
    /// The gate of `queue`. `paused` names the activity types on hold.
    pub(crate) const fn new(queue: String, open: bool, paused: Vec<String>) -> Self {
        Self {
            queue,
            open,
            paused,
        }
    }

    /// Whether an activity of this type can start on the queue.
    #[must_use]
    pub fn admits(&self, activity: &str) -> bool {
        self.open && !self.paused.iter().any(|name| name == activity)
    }
}

/// The reply of [`read_queue_gate`].
#[derive(Debug, diesel::QueryableByName)]
pub(crate) struct QueueGateRow {
    /// The queue has no pause, and the run is `RUNNING` with no passed
    /// deadline.
    #[diesel(sql_type = diesel::sql_types::Bool)]
    pub(crate) open: bool,
    /// The paused activity types.
    #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Text>)]
    pub(crate) paused: Vec<String>,
}

/// SQL for [`read_queue_gate`].
///
/// It applies the gates of a claim that read other tables: the queue pause,
/// the activity pause and the deadlines of the run.
const QUEUE_GATE_SQL: &str = "SELECT \
     NOT EXISTS (SELECT 1 FROM harvest_queue_pauses WHERE queue_name = $1) \
     AND EXISTS ( \
         SELECT 1 FROM harvest_workflow_executions e \
         WHERE e.id = $2 AND e.state = 'RUNNING' \
           AND (e.deadline_at IS NULL OR e.deadline_at >= clock_timestamp()) \
           AND (e.chain_deadline_at IS NULL OR e.chain_deadline_at >= clock_timestamp()) \
     ) AS open, \
     COALESCE((SELECT array_agg(activity_name) FROM harvest_activity_pauses), \
              ARRAY[]::text[]) AS paused";

/// Read the claim gates of `queue` for the run `exec_id`.
///
/// Send it after the try-lock of the queue, as its own statement. It then
/// sees each pause that committed before the lock.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub(crate) async fn read_queue_gate(
    shared: &AsyncPgConnection,
    queue: &str,
    exec_id: ExecutionId,
) -> HarvestResult<QueueGateRow> {
    let mut shared = shared;
    diesel::sql_query(QUEUE_GATE_SQL)
        .bind::<diesel::sql_types::Text, _>(queue)
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .cache_prepared()
        .get_result(&mut shared)
        .await
        .map_err(crate::error::database_error)
}

/// Insert `row` as claimed and started by `worker_id`, and return it as a
/// claim returns it.
///
/// `started_at` comes from `clock_timestamp()`. So it is the time of the
/// write, and it is not the start of the decision transaction.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on insert failure.
pub(super) async fn send_started_row(
    shared: &AsyncPgConnection,
    row: &NewTaskQueueItem<'_>,
    worker_id: &str,
) -> HarvestResult<TaskQueueItem> {
    use diesel::dsl::sql;
    use diesel::sql_types::{Nullable, Timestamptz};
    let mut shared = shared;

    let _phase = crate::worker::PersistPhaseTimer::start(crate::telemetry::PersistPhase::Tasks);
    diesel::insert_into(harvest_task_queue::table)
        .values((
            row,
            harvest_task_queue::state.eq("RUNNING"),
            harvest_task_queue::worker_id.eq(worker_id),
            harvest_task_queue::attempt.eq(FIRST_ATTEMPT),
            harvest_task_queue::started_at.eq(sql::<Nullable<Timestamptz>>("clock_timestamp()")),
            harvest_task_queue::handler_started_attempt.eq(FIRST_ATTEMPT),
            Ext((harvest_task_queue_ext::handler_started_at
                .eq(sql::<Nullable<Timestamptz>>("clock_timestamp()")),)),
        ))
        .returning(TaskQueueItem::as_returning())
        .cache_prepared()
        .get_result(&mut shared)
        .await
        .map_err(crate::error::database_error)
}

/// The `attempt` that the first claim of a row writes.
const FIRST_ATTEMPT: i32 = 1;

/// The claim that the park of an eager decision must still hold.
///
/// A plain park matches the row by id. Then a worker that lost its claim
/// could still commit. Its queued rows were safe, because a live peer took
/// them. Its started rows would belong to a worker that lost the run.
#[derive(Debug, Clone, Copy)]
pub struct ParkFence<'a> {
    pub(super) claim: &'a TaskClaim,
    pub(super) crash_strikes: i32,
}

impl<'a> ParkFence<'a> {
    /// The fence of the workflow task `claim`, taken at `crash_strikes`.
    #[must_use]
    pub const fn new(claim: &'a TaskClaim, crash_strikes: i32) -> Self {
        Self {
            claim,
            crash_strikes,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::QueueGate;

    #[test]
    fn a_gate_admits_only_an_open_queue_and_a_running_type() {
        let gate = |open, paused: &[&str]| {
            let paused = paused.iter().map(|name| (*name).to_owned()).collect();
            QueueGate::new("q".to_owned(), open, paused)
        };
        assert!(gate(true, &[]).admits("send"));
        assert!(gate(true, &["other"]).admits("send"));
        assert!(!gate(true, &["other", "send"]).admits("send"));
        assert!(!gate(false, &[]).admits("send"));
    }
}
