//! Enqueue parameters and the single-task enqueue.

use super::dispatch_hints::record_pending_hint;
use super::task_type::IMMEDIATE_SCHEDULE_SKEW_ALLOWANCE;
use super::task_type::TaskType;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use crate::models::NewTaskQueueItem;
use crate::shared_json::SharedJson;
use crate::telemetry::TraceContextCarrier;
use crate::time::sql::ToPgInterval;
use crate::types::Priority;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::SignedDuration;
use jiff::Timestamp;
use std::time::Duration as StdDuration;
use uuid::Uuid;

/// Parameters for enqueuing a new task onto the work queue.
#[derive(Debug, Clone)]
pub struct EnqueueParams {
    pub queue_name: String,
    pub task_type: TaskType,
    pub workflow_exec_id: Option<Uuid>,
    pub activity_name: Option<String>,
    pub activity_id: Option<Uuid>,
    /// The caller and this struct share one allocation of the payload
    /// (issue #1733).
    pub input: SharedJson,
    pub priority: i32,
    pub max_attempts: i32,
    pub scheduled_at: jiff::Timestamp,
    pub heartbeat_timeout: Option<SignedDuration>,
    pub start_to_close: Option<SignedDuration>,
    pub schedule_to_start: Option<SignedDuration>,
    pub retry_policy: Option<serde_json::Value>,
    /// Pin this task to a specific worker for best-effort cache locality.
    ///
    /// When set together with [`Self::sticky_timeout`], the task is offered to
    /// this worker preferentially for `sticky_timeout` after it becomes
    /// claimable. Once the window expires, any worker may claim it.
    pub sticky_worker_id: Option<String>,
    /// The sticky preference window. Stored on the row so that
    /// [`wake_workflow_task()`] can refresh `sticky_until` to the same value
    /// on each transition back to PENDING without needing external config.
    pub sticky_timeout: Option<StdDuration>,
    /// W3C tracecontext carrier propagated across the queue boundary so the
    /// worker can resume the enqueuing process's trace.
    pub trace_context: Option<TraceContextCarrier>,
    /// Cluster-wide concurrency group key. When set together with
    /// [`Self::max_concurrent`], the claim query enforces that at most
    /// `max_concurrent` tasks with this key are `RUNNING` at any instant.
    /// `None` = no per-key cap; only the worker-level semaphore applies.
    pub concurrency_key: Option<String>,
    /// Maximum number of concurrent RUNNING tasks for the `concurrency_key`.
    /// Stored on each row so the claim query can enforce the cap without
    /// application-layer input per poll.
    pub max_concurrent: Option<u32>,
    /// Build ID required to claim this task (issue #171).
    ///
    /// Workers whose `build_id` does not match (or is not declared compatible)
    /// will skip this task. `None` = any worker may claim (pre-policy / legacy
    /// executions).
    pub required_build_id: Option<String>,
    /// Optional rate limit key to throttle execution throughput.
    pub rate_limit_key: Option<String>,
    /// Absolute UTC deadline for the entire activity lifetime across all retry
    /// attempts (issue #378). Computed once at initial enqueue as
    /// `NOW() + schedule_to_close`. NULL = no total deadline.
    pub schedule_to_close_at: Option<jiff::Timestamp>,
    /// Structured capability requirements JSONB payload (issue #382).
    pub required_capabilities: Option<serde_json::Value>,
    /// Ambient context headers propagated from the parent workflow (issue #481).
    pub context_headers: Option<serde_json::Value>,
    /// Worker session this activity belongs to (issue #606).
    ///
    /// When `Some`, the claim query **hard-pins** this row to
    /// [`Self::sticky_worker_id`]. Unlike ordinary sticky routing, it never
    /// fails over to another worker, even after the sticky lease expires. The
    /// session's local state exists only on that one worker. `None` for an
    /// ordinary (non-session) activity.
    pub session_id: Option<Uuid>,
    /// `true` only for the first workflow task of a freshly admitted run
    /// (issue #1824). The workflow start path sets it. Every other path
    /// keeps `false`, so its row is a continuation in the claim order.
    pub new_start: bool,
    /// The fairness key of the task (issue #1976). `None` is the default
    /// key. A worker with fairness keys on rotates claims across keys.
    pub fairness_key: Option<String>,
    /// The decision partition of a workflow task (issue #2252). An owned
    /// claim reads it. Set it with [`Self::with_decision_partition`].
    pub decision_partition: Option<crate::decision_owner::DecisionPartition>,
}

impl EnqueueParams {
    /// Create minimal enqueue params with sensible defaults.
    #[must_use]
    pub fn new(
        queue_name: impl Into<String>,
        task_type: TaskType,
        input: impl Into<SharedJson>,
    ) -> Self {
        Self {
            queue_name: queue_name.into(),
            task_type,
            workflow_exec_id: None,
            activity_name: None,
            activity_id: None,
            input: input.into(),
            priority: 0,
            max_attempts: 3,
            // Default immediate tasks slightly into the past to tolerate small
            // host/Postgres clock skew when workers claim with `scheduled_at <= NOW()`.
            // host-clock-ok: the caller builds this value before any connection exists.
            scheduled_at: Timestamp::now() - IMMEDIATE_SCHEDULE_SKEW_ALLOWANCE,
            heartbeat_timeout: None,
            start_to_close: None,
            schedule_to_start: None,
            retry_policy: None,
            sticky_worker_id: None,
            sticky_timeout: None,
            trace_context: None,
            concurrency_key: None,
            max_concurrent: None,
            required_build_id: None,
            rate_limit_key: None,
            schedule_to_close_at: None,
            required_capabilities: None,
            context_headers: None,
            session_id: None,
            new_start: false,
            fairness_key: None,
            decision_partition: None,
        }
    }

    /// Stamp the decision partition of `workflow_id` (issue #2252).
    ///
    /// Each writer of a workflow-task row calls this. An unstamped row still
    /// runs: an owner claims it, stamps it and re-pends it to its owner.
    #[must_use]
    pub fn with_decision_partition(mut self, workflow_id: &str) -> Self {
        self.decision_partition = Some(crate::decision_owner::DecisionPartition::for_workflow_id(
            workflow_id,
        ));
        self
    }

    /// Set the task priority, overriding the `Normal` default.
    ///
    /// The claim query orders candidates by `priority DESC`, then by the
    /// claim-order due time ([`CLAIM_ORDER_DUE_SQL`]). So a task with higher
    /// priority is claimed before a lower-priority task that arrived earlier on
    /// the same queue.
    #[must_use]
    pub const fn with_priority(mut self, priority: Priority) -> Self {
        self.priority = priority.as_i32();
        self
    }

    /// Pin this task to the given worker for the duration of `timeout`.
    ///
    /// Both fields are required together -- passing either alone is a no-op.
    #[must_use]
    pub fn with_sticky(mut self, worker_id: impl Into<String>, timeout: StdDuration) -> Self {
        self.sticky_worker_id = Some(worker_id.into());
        self.sticky_timeout = Some(timeout);
        self
    }

    /// Mark this task as belonging to worker session `session_id` (issue
    /// #606). Combine with [`Self::with_sticky`] to hard-pin the row to the
    /// session's host worker -- `claim_task`'s session gate ignores
    /// `sticky_until` entirely for a session-tagged row.
    #[must_use]
    pub const fn with_session_id(mut self, session_id: Uuid) -> Self {
        self.session_id = Some(session_id);
        self
    }

    /// Attach a trace context carrier so the worker can resume the trace
    /// started by whoever enqueued this task.
    #[must_use]
    pub fn with_trace_context(mut self, carrier: TraceContextCarrier) -> Self {
        self.trace_context = Some(carrier);
        self
    }
}

// ---------------------------------------------------------------------------
// Queue operations
// ---------------------------------------------------------------------------

/// Check the fairness key of an enqueue (issue #1976).
///
/// The claim charges the key into the primary key of
/// `harvest_fairness_state`. A key that the weight API rejects would make
/// that charge fail, so enqueue rejects it first.
pub(super) fn check_enqueue_fairness_key(params: &EnqueueParams) -> HarvestResult<()> {
    params
        .fairness_key
        .as_deref()
        .map_or(Ok(()), crate::queue_fairness::validate_fairness_key)
}

/// Insert `rows` into `harvest_task_queue`. Stages no NOTIFY.
///
/// Returns the stamp of the insert when [`crate::notify::stamp_wanted`]
/// holds. The stage of its note then sends no probe (issue #2125).
pub(super) async fn insert_task_rows(
    conn: &mut AsyncPgConnection,
    rows: &[NewTaskQueueItem<'_>],
) -> HarvestResult<Option<crate::notify::Stamp>> {
    let stamped = crate::notify::stamp_wanted(conn);
    send_task_rows(conn, rows, stamped).await
}

/// The statement of [`insert_task_rows`].
///
/// With `stamped`, it returns the stamp of its transaction. A shared
/// reference lets a caller send it in a pipeline.
pub(super) async fn send_task_rows(
    shared: &AsyncPgConnection,
    rows: &[NewTaskQueueItem<'_>],
    stamped: bool,
) -> HarvestResult<Option<crate::notify::Stamp>> {
    use crate::schema::harvest_task_queue;
    let mut shared = shared;

    let _phase = crate::worker::PersistPhaseTimer::start(crate::telemetry::PersistPhase::Tasks);
    // Each `None` of a row renders `DEFAULT`, so the text of the insert
    // follows the option set of the row. One row has a bounded set of
    // texts. The activities that the deployment declares give the option
    // sets. Four request options multiply them: build id, fairness key,
    // context headers and trace context. The stamp doubles them. A
    // deployment has tens of texts, at about 50 KB each for a connection.
    // A batch multiplies that set by its row count, so only a single row
    // is cached (issue #2651).
    let cache = rows.len() == 1;
    let insert = diesel::insert_into(harvest_task_queue::table).values(rows);
    if !stamped {
        insert
            .cache_prepared_if(cache)
            .execute(&mut shared)
            .await
            .map_err(crate::error::database_error)?;
        return Ok(None);
    }
    let stamps = insert
        .returning(crate::notify::stamp_returning())
        .cache_prepared_if(cache)
        .get_results::<crate::notify::Stamp>(&mut shared)
        .await
        .map_err(crate::error::database_error)?;
    Ok(stamps.into_iter().next())
}

/// Stage the wake of one new task row.
///
/// A workflow task of a run also wakes the owner of the run's partition
/// (issue #2253). An activity task wakes its queue only, because activities
/// stay on the shared claim.
pub(super) async fn notify_enqueued(
    conn: &mut AsyncPgConnection,
    stamp: Option<crate::notify::Stamp>,
    params: &EnqueueParams,
    task_id: Uuid,
) -> HarvestResult<()> {
    let owner_exec = match params.task_type {
        TaskType::Workflow => params.workflow_exec_id,
        TaskType::Activity => None,
    };
    crate::notify::notify_task_enqueued_for(conn, stamp, &params.queue_name, task_id, owner_exec)
        .await
}

/// Insert a new task into the work queue and return its ID.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Config`] for an invalid
/// [`EnqueueParams::fairness_key`], and
/// [`crate::error::HarvestError::Database`] on insert failure.
pub async fn enqueue(conn: &mut AsyncPgConnection, params: &EnqueueParams) -> HarvestResult<Uuid> {
    check_enqueue_fairness_key(params)?;
    let task_id = Uuid::new_v4();

    // Sticky pin: only valid when both worker_id and timeout are present so the
    // check constraint `sticky_worker_id IS NULL <=> sticky_until IS NULL` holds.
    // sticky_until is computed below via DB NOW() in a follow-up UPDATE so it
    // agrees with the clock used by `claim_task` and `wake_workflow_task`.
    let sticky = match (params.sticky_worker_id.as_deref(), params.sticky_timeout) {
        (Some(worker), Some(timeout)) => {
            let chrono_timeout = jiff::SignedDuration::try_from(timeout).map_err(|_| {
                crate::error::HarvestError::Config(
                    "sticky_timeout exceeds the duration range".to_string(),
                )
            })?;
            Some((worker, chrono_timeout))
        }
        _ => None,
    };

    let concurrency_cap = params
        .max_concurrent
        .map(|n| i32::try_from(n).unwrap_or(i32::MAX));

    let row = NewTaskQueueItem {
        id: task_id,
        queue_name: &params.queue_name,
        task_type: params.task_type.as_str(),
        workflow_exec_id: params.workflow_exec_id,
        activity_name: params.activity_name.as_deref(),
        activity_id: params.activity_id,
        input: params.input.clone(),
        priority: params.priority,
        max_attempts: params.max_attempts,
        scheduled_at: params.scheduled_at,
        heartbeat_timeout: params.heartbeat_timeout,
        start_to_close: params.start_to_close,
        schedule_to_start: params.schedule_to_start,
        retry_policy: params.retry_policy.clone(),
        heartbeat_details: None,
        sticky_worker_id: None,
        sticky_until: None,
        sticky_timeout: None,
        trace_context: params
            .trace_context
            .as_ref()
            .and_then(TraceContextCarrier::to_json),
        concurrency_key: params.concurrency_key.as_deref(),
        concurrency_cap,
        required_build_id: params.required_build_id.as_deref(),
        rate_limit_key: params.rate_limit_key.as_deref(),
        schedule_to_close_at: params.schedule_to_close_at,
        required_capabilities: params.required_capabilities.clone(),
        context_headers: params.context_headers.clone(),
        session_id: params.session_id,
        new_start: params.new_start,
        fairness_key: params.fairness_key.as_deref(),
        decision_partition: params
            .decision_partition
            .map(crate::decision_owner::DecisionPartition::as_i16),
    };

    let stamp = insert_task_rows(conn, std::slice::from_ref(&row)).await?;

    if let Some((worker_id, timeout)) = sticky {
        diesel::sql_query(
            "UPDATE harvest_task_queue \
             SET sticky_worker_id = $2, \
                 sticky_until = NOW() + $3, \
                 sticky_timeout = $3 \
             WHERE id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .bind::<diesel::sql_types::Text, _>(worker_id)
        .bind::<diesel::sql_types::Interval, _>(timeout.to_pg_interval())
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    }

    notify_enqueued(conn, stamp, params, task_id).await?;

    // Dispatch hint (issue #1312). The row is `PENDING`, so the channel gets a
    // reference to it. A row scheduled in the future is still recorded; the
    // channel parks the reference until the due time.
    record_pending_hint(
        task_id,
        &params.queue_name,
        params.scheduled_at,
        params.priority,
        crate::dispatch::DispatchKind::from(params.task_type.as_str()),
    );

    Ok(task_id)
}
