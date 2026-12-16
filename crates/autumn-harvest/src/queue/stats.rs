//! Queue scaling signals, task counts and concurrency statistics.

use crate::error::HarvestResult;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

// ---------------------------------------------------------------------------
// Worker-pool scaling signals
// ---------------------------------------------------------------------------

/// Live scaling signals for a task queue.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct QueueScalingSignal {
    /// The task queue name.
    pub queue: String,
    /// Number of tasks in `PENDING` state with `scheduled_at <= NOW()`.
    pub backlog: i64,
    /// Number of tasks in `RUNNING` state.
    pub in_flight: i64,
    /// Number of tasks in `PENDING` state with `scheduled_at > NOW()`.
    pub scheduled: i64,
    /// Number of active (healthy, non-draining) workers currently polling this queue.
    pub active_workers: i64,
}

/// Helper struct for queue task counts.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct QueueTaskCounts {
    /// The task queue name.
    pub queue: String,
    /// Number of tasks in `PENDING` state with `scheduled_at <= NOW()`.
    pub backlog: i64,
    /// Number of tasks in `RUNNING` state.
    pub in_flight: i64,
    /// Number of tasks in `PENDING` state with `scheduled_at > NOW()`.
    pub scheduled: i64,
}

/// The statement that [`queue_task_counts`] runs. `$1` is the current time.
///
/// Each count needs a `PENDING` or `RUNNING` row. So the `WHERE` clause
/// changes no count. It lets `idx_harvest_tq_live_created` serve the
/// statement. Without it, each poll reads every finished task (issue #2424).
pub const QUEUE_TASK_COUNTS_SQL: &str = "SELECT \
         queue_name AS queue, \
         COUNT(*) FILTER (WHERE state = 'PENDING' AND scheduled_at <= $1) AS backlog, \
         COUNT(*) FILTER (WHERE state = 'RUNNING') AS in_flight, \
         COUNT(*) FILTER (WHERE state = 'PENDING' AND scheduled_at > $1) AS scheduled \
     FROM harvest_task_queue \
     WHERE state IN ('PENDING', 'RUNNING') \
     GROUP BY queue_name";

/// Return backlog, in-flight, and scheduled task counts per queue on this shard.
///
/// A queue with no `PENDING` or `RUNNING` task has no row.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn queue_task_counts(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<Vec<QueueTaskCounts>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        queue: String,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        backlog: i64,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        in_flight: i64,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        scheduled: i64,
    }

    let rows: Vec<Row> = diesel::sql_query(QUEUE_TASK_COUNTS_SQL)
        .bind::<diesel::sql_types::Timestamptz, _>(Timestamp::now().to_diesel())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(rows
        .into_iter()
        .map(|r| QueueTaskCounts {
            queue: r.queue,
            backlog: r.backlog,
            in_flight: r.in_flight,
            scheduled: r.scheduled,
        })
        .collect())
}

// Concurrency-key stats
// ---------------------------------------------------------------------------

/// Live stats for a single `(concurrency_key, task_type)` pair.
///
/// The claim query enforces concurrency caps independently per key+type,
/// so stats are also reported at that granularity.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ConcurrencyKeyStats {
    /// The concurrency group key.
    pub key: String,
    /// Task type this row covers (`"workflow"` or `"activity"`).
    pub task_type: String,
    /// Declared maximum concurrent tasks for this key+type.
    pub max_concurrent: i32,
    /// Number of tasks currently in `RUNNING` state for this key+type.
    pub in_flight: i64,
    /// Number of tasks in `PENDING` state for this key+type (may be deferred
    /// by the cap if `in_flight >= max_concurrent`).
    pub pending: i64,
    /// Workflow types observed on this key, each with the overflow strategy
    /// their registered [`crate::concurrency::ConcurrencyPolicy`] declares
    /// (issue #811).
    ///
    /// **Populated only by the management API** (`GET /admin/concurrency`),
    /// which has the handler registry needed to resolve a declared strategy.
    /// The worker's in-process concurrency sampler leaves this empty — it reads
    /// only the counters above, so the extra join is never on its hot path.
    /// `skip_serializing_if` keeps the sampler-shaped value byte-identical to
    /// the pre-#811 wire form.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workflows: Vec<ConcurrencyWorkflowStrategy>,
}

/// A workflow type observed on a concurrency key, with the overflow strategy
/// its registered policy declares (issue #811).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ConcurrencyWorkflowStrategy {
    /// The workflow type name.
    pub workflow_name: String,
    /// Effective `on_conflict` strategy for new starts of this workflow type.
    ///
    /// `"defer"` waits for a slot. `"cancel_running"` is latest-wins: it
    /// cancels the oldest running run(s) and admits the newcomer.
    ///
    /// A workflow whose registered `WorkflowInfo` declares no concurrency
    /// policy reports `defer`, matching what the start path resolves.
    pub on_conflict: crate::concurrency::ConcurrencyOnConflict,
    /// The code limit, the operator override and the effective limit of the
    /// type (issue #2407). Present on a `workflow` group of a type with a
    /// policy. Serde flattens these fields into this object.
    #[serde(flatten, default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<ConcurrencyLimitView>,
}

/// The concurrency limit of one workflow type (issue #2407).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ConcurrencyLimitView {
    /// The limit declared in code.
    pub code_limit: u32,
    /// The operator override, or `null` when there is none.
    pub override_limit: Option<u32>,
    /// The limit that a new start takes.
    pub effective_limit: u32,
}

/// A `(concurrency_key, task_type)` group and one workflow type observed on it.
///
/// Returned by [`concurrency_key_workflows`]; the management API joins these
/// against the handler registry to resolve each workflow's declared
/// `on_conflict` strategy (issue #811).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConcurrencyKeyWorkflow {
    /// The concurrency group key.
    pub key: String,
    /// Task type this row covers (`"workflow"` or `"activity"`).
    pub task_type: String,
    /// Workflow type owning the task(s) in this group.
    pub workflow_name: String,
}

/// SQL for [`concurrency_key_stats`].
///
/// Named, not inlined, so the drift guard can read BOTH this and
/// [`CONCURRENCY_ATTRIBUTION_SQL`]. It asserts they share the same row filter.
/// A check of one side alone cannot detect drift in the other.
///
/// The filter implies the predicate of `idx_harvest_tq_concurrency_live`. So
/// the statement reads the live keyed rows only, not the whole queue. A plan
/// gate in `concurrency_live_index_tests` reads this text.
pub const CONCURRENCY_STATS_SQL: &str = "SELECT \
             concurrency_key AS key, \
             task_type, \
             MAX(concurrency_cap)::INT4 AS max_concurrent, \
             COUNT(*) FILTER (WHERE state = 'RUNNING' AND worker_id IS NOT NULL) AS in_flight, \
             COUNT(*) FILTER (WHERE state = 'PENDING') AS pending \
         FROM harvest_task_queue \
         WHERE concurrency_key IS NOT NULL \
           AND concurrency_cap IS NOT NULL \
           AND queue_name = ANY($1) \
           AND (state = 'PENDING' OR (state = 'RUNNING' AND worker_id IS NOT NULL)) \
         GROUP BY concurrency_key, task_type";

/// Return live concurrency stats for all keys visible in the given queues.
///
/// Only rows where `concurrency_key IS NOT NULL` contribute. Results are
/// aggregated per key across all matching queues on this shard.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn concurrency_key_stats(
    conn: &mut AsyncPgConnection,
    queues: &[String],
) -> HarvestResult<Vec<ConcurrencyKeyStats>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        key: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        task_type: String,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        max_concurrent: i32,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        in_flight: i64,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        pending: i64,
    }

    let rows: Vec<Row> = diesel::sql_query(CONCURRENCY_STATS_SQL)
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(queues)
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(rows
        .into_iter()
        .map(|r| ConcurrencyKeyStats {
            key: r.key,
            task_type: r.task_type,
            max_concurrent: r.max_concurrent,
            in_flight: r.in_flight,
            pending: r.pending,
            workflows: Vec::new(),
        })
        .collect())
}

/// Return the workflow types observed on each live `(concurrency_key,
/// task_type)` group in the given queues (issue #811).
///
/// Mirrors [`concurrency_key_stats`]'s row filter exactly, joined to
/// `harvest_workflow_executions` so each group can be attributed to the
/// workflow type(s) that produced it. The management API joins the result
/// against the handler registry to report each workflow's declared
/// `on_conflict` strategy; the worker's sampler never calls this.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn concurrency_key_workflows(
    conn: &mut AsyncPgConnection,
    queues: &[String],
) -> HarvestResult<Vec<ConcurrencyKeyWorkflow>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        key: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        task_type: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        workflow_name: String,
    }

    let rows: Vec<Row> = diesel::sql_query(CONCURRENCY_ATTRIBUTION_SQL)
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(queues)
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(rows
        .into_iter()
        .map(|r| ConcurrencyKeyWorkflow {
            key: r.key,
            task_type: r.task_type,
            workflow_name: r.workflow_name,
        })
        .collect())
}

/// SQL for [`concurrency_key_workflows`].
///
/// Named, not inlined, so a unit test can assert it shares the row filter of
/// [`concurrency_key_stats`]. The two are separate statements and could
/// otherwise drift. The shared filter also lets it use
/// `idx_harvest_tq_concurrency_live`.
pub const CONCURRENCY_ATTRIBUTION_SQL: &str = "SELECT \
             t.concurrency_key AS key, \
             t.task_type, \
             e.workflow_name \
         FROM harvest_task_queue t \
         JOIN harvest_workflow_executions e ON e.id = t.workflow_exec_id \
         WHERE t.concurrency_key IS NOT NULL \
           AND t.concurrency_cap IS NOT NULL \
           AND t.queue_name = ANY($1) \
           AND (t.state = 'PENDING' OR (t.state = 'RUNNING' AND t.worker_id IS NOT NULL)) \
         GROUP BY t.concurrency_key, t.task_type, e.workflow_name";
