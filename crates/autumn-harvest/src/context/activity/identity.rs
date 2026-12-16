//! The identity and execution metadata of an activity attempt.

use crate::types::{ActivityExecId, ExecutionId};

// ---------------------------------------------------------------------------
// ActivityContext
// ---------------------------------------------------------------------------

/// The subset of an activity attempt's metadata that is **stable across every
/// retry attempt** of the same logical invocation (issue #783).
///
/// Returned by [`ActivityExecutionInfo::identity`]. Two attempts of the same
/// logical activity compare equal here; only the attempt counter and the
/// deadline advance between them. A stability test asserts on this value, not
/// on a hand-written list of fields. So a new identity field automatically
/// joins every existing comparison.
///
/// `is_local`, `attempt`, `max_attempts`, `queue_name`, and `task_id` are
/// deliberately **not** here. `is_local` is a property of the dispatch path,
/// not of the activity's identity. The rest are per-attempt or per-dispatch.
///
/// `Hash` is derived here, unlike on [`ActivityExecutionInfo`], because this
/// is the retry-stable subset. It is the right `HashMap` key for
/// de-duplicating work per logical invocation.
///
/// Because the struct is `#[non_exhaustive]`, downstream code cannot build one
/// with a struct literal (nor with functional-update syntax). Use
/// [`new`](Self::new) — or, in a test, [`for_test`](Self::for_test) — instead.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct ActivityIdentity {
    /// The owning workflow run's execution id.
    pub execution_id: ExecutionId,
    /// The owning run's business-level workflow identifier.
    pub workflow_id: String,
    /// The owning run's logical workflow type.
    pub workflow_type: String,
    /// This activity's registered name.
    pub activity_type: String,
    /// This logical invocation's activity execution id.
    pub activity_id: ActivityExecId,
}

impl ActivityIdentity {
    /// Assemble an identity from the values the worker resolves at dispatch.
    #[must_use]
    pub fn new(
        execution_id: ExecutionId,
        workflow_id: impl Into<String>,
        workflow_type: impl Into<String>,
        activity_type: impl Into<String>,
        activity_id: ActivityExecId,
    ) -> Self {
        Self {
            execution_id,
            workflow_id: workflow_id.into(),
            workflow_type: workflow_type.into(),
            activity_type: activity_type.into(),
            activity_id,
        }
    }

    /// A synthetic, self-consistent identity for tests and for contexts that
    /// were not built by the worker (issue #783).
    ///
    /// Every field holds a plausible value, never an empty string or a nil
    /// UUID. So a test context reports a usable [`info`] out of the box. An
    /// accidentally-unwired production path is then visibly wrong, not
    /// plausibly blank.
    ///
    /// Gated behind the `testing` feature, matching its only public consumer
    /// [`ActivityContext::new_test_with_identity`]. The worker builds real
    /// identities with [`new`](Self::new), so a default build never needs
    /// this. The gate keeps the synthetic `"test_workflow"` /
    /// `"test-workflow-id"` values out of reach of production code.
    ///
    /// [`info`]: ActivityContext::info
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn for_test() -> Self {
        Self {
            execution_id: ExecutionId::new(),
            workflow_id: "test-workflow-id".to_string(),
            workflow_type: "test_workflow".to_string(),
            activity_type: "test_activity".to_string(),
            activity_id: ActivityExecId::new(),
        }
    }
}

/// A read-only snapshot of the currently-executing activity attempt's
/// owning-run and dispatch metadata (issue #783).
///
/// Returned by [`ActivityContext::info`]. Every field is a plain in-memory read
/// — obtaining it performs **no** I/O, issues **no** query, and sends **no**
/// heartbeat.
///
/// This is the activity-side counterpart of [`WorkflowExecutionInfo`]. The
/// [`execution_id`](Self::execution_id) here is the exact key of the
/// management-API path (`/api/harvest/workflows/{execution_id}/...`). The
/// dead-letter queue, reset/pause/cancel and the ADR-0001 `execution.id` span
/// attribute use the same key. So an activity log line with it opens the
/// owning run with zero directory lookups.
///
/// Unlike the workflow side, there is **no replay-determinism contract**.
/// Replay never re-runs an activity handler. It uses the recorded terminal
/// event's value instead. So code may branch on these fields freely.
///
/// The attempt's wall-clock deadline is deliberately **not** a field. It is
/// time-varying. Keeping it out makes this a pure snapshot. Its [`PartialEq`]
/// is then a meaningful identity comparison, and the value cannot go
/// stale while held across an `.await`. Read it live via
/// [`ActivityContext::deadline`] / [`ActivityContext::time_remaining`].
///
/// ```rust,ignore
/// // `heartbeat_timeout` above `start_to_close` on purpose: the heartbeat
/// // clock is NOT folded into `ActivityContext::deadline`, so keeping it the
/// // looser of the two means the reported deadline is the binding one.
/// #[activity(start_to_close = "5m", heartbeat_timeout = "10m")]
/// async fn import_rows(ctx: &ActivityContext, job: Job) -> Result<Done, String> {
///     let info = ctx.info();
///     tracing::info!(
///         execution_id = %info.execution_id,   // pasteable into the management API
///         workflow_type = %info.workflow_type,
///         activity = %info.activity_type,
///         attempt = info.attempt,
///         "starting import"
///     );
///     // ...
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ActivityExecutionInfo {
    /// The owning workflow run's system-generated execution id — the exact
    /// `{exec_id}` segment of the management-API path. Render it with
    /// `Display` (`%info.execution_id`), never `Debug`, or the logged string
    /// is not pasteable.
    pub execution_id: ExecutionId,
    /// The owning run's business-level workflow identifier (e.g.
    /// `"subscription-123"`).
    pub workflow_id: String,
    /// The owning run's logical workflow type — the `#[workflow]` function
    /// name.
    pub workflow_type: String,
    /// This activity's registered name — the `#[activity]` function name.
    pub activity_type: String,
    /// This logical invocation's activity execution id.
    ///
    /// The `ActivityScheduled` / `LocalActivityScheduled` event records it.
    /// It is stable across every retry attempt and backs
    /// [`ActivityContext::idempotency_key`].
    ///
    /// This is **not** the id the operator `retry-now` (issue #516) and
    /// `fail-now` (issue #765) routes take — those address the task-queue row,
    /// which is [`task_id`](Self::task_id).
    pub activity_id: ActivityExecId,
    /// 1-based attempt number for this logical invocation.
    pub attempt: u32,
    /// Configured maximum attempts (the retry policy's `max_attempts`, or `1`
    /// when no policy is set).
    pub max_attempts: u32,
    /// `true` when this activity is running **inline** on the workflow worker
    /// (an `#[activity(local = true)]` dispatch), `false` for a task-queue
    /// dispatch.
    pub is_local: bool,
    /// The task queue this activity was dispatched on. For a local activity
    /// this is the *owning workflow task's* queue, since a local activity has
    /// no queue of its own. Empty for a bare [`ActivityContext::new_test`]
    /// context that never went through the worker.
    pub queue_name: String,
    /// The `harvest_task_queue` row id.
    ///
    /// `None` for a local activity, which has no task-queue row. Also `None`
    /// for a bare [`ActivityContext::new_test`] context that never went
    /// through the worker. So `None` does **not** imply local. Use
    /// [`is_local`](Self::is_local) to distinguish the dispatch path.
    ///
    /// The operator routes
    /// `POST /workflows/{id}/activities/{activity_exec_id}/retry-now` (issue
    /// #516) and `.../fail-now` (issue #765) address this id. Despite their
    /// path segment's name, they look the row up by primary key. Log this
    /// with [`activity_id`](Self::activity_id) so an operator can act on the
    /// activity, not merely find it.
    ///
    /// A raw [`uuid::Uuid`], deliberately unlike the newtyped
    /// [`execution_id`](Self::execution_id) / [`activity_id`](Self::activity_id).
    /// The task-queue row PK is a bare `Uuid` throughout the storage layer,
    /// and no `TaskId` newtype exists. The `uuid` crate is
    /// re-exported as `autumn_harvest::uuid`, so downstream code can always
    /// name the exact type.
    pub task_id: Option<uuid::Uuid>,
}

impl ActivityExecutionInfo {
    /// The subset of these fields guaranteed stable across every retry attempt
    /// (issue #783).
    #[must_use]
    pub fn identity(&self) -> ActivityIdentity {
        ActivityIdentity {
            execution_id: self.execution_id,
            workflow_id: self.workflow_id.clone(),
            workflow_type: self.workflow_type.clone(),
            activity_type: self.activity_type.clone(),
            activity_id: self.activity_id,
        }
    }
}
