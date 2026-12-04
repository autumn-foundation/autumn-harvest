//! Workflow execution persistence helpers.
//!
//! The public start helper in this module gives callers idempotent workflow
//! start semantics scoped to `(workflow_name, workflow_id)`.

use crate::cached_stmt::CachePreparedDsl as _;
use crate::schema::harvest_workflow_executions_ext;
use crate::table_split::SetExt;
use diesel::ExpressionMethods;
use diesel::NullableExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::{SignedDuration, Timestamp};
use jiff_diesel::ToDiesel;
use uuid::Uuid;

use crate::build_routing;
use crate::completion_trigger::DeferredTriggerStart;
use crate::concurrency::ConcurrencyOnConflict;
use crate::error::{HarvestError, HarvestResult, database_error};
use crate::event::WorkflowEvent;
use crate::info::WorkflowInfo;
use crate::models::{NewHarvestSignal, NewWorkflowExecution, WorkflowExecution};
use crate::queue::{self, EnqueueParams, TaskType};
use crate::schema::{harvest_execution_summaries, harvest_signals, harvest_workflow_executions};
use crate::shard::ShardedDbPool;
use crate::shared_json::SharedJson;
use crate::store;
use crate::telemetry::TraceContextCarrier;
use crate::types::{
    ExecutionId, ParentClosePolicy, Priority, ShardId, StartSource, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy,
};

/// Parameters for starting a workflow execution.
///
/// `exec_id` is the workflow's routing key: its UUID carries the target
/// [`crate::types::ShardId`] in its first two bytes (see
/// [`ExecutionId::new_for_shard`]). In multi-shard deployments the caller
/// picks the shard via [`crate::ShardRouter`] and mints the id with
/// [`ExecutionId::new_for_shard`] before calling this helper. Single-shard
/// deployments can pass `ExecutionId::new_for_shard(ShardId::new(0))` or, for
/// tests and non-production code, the sentinel-producing `ExecutionId::new()`.
#[derive(Debug, Clone)]
pub struct StartWorkflowParams<'a> {
    pub workflow_name: &'a str,
    pub workflow_id: &'a str,
    pub exec_id: ExecutionId,
    /// The start path shares this payload with each owner. It makes no deep
    /// copy (issue #1733).
    pub input: SharedJson,
    pub parent_id: Option<Uuid>,
    pub queue_name: &'a str,
    pub execution_timeout: Option<jiff::SignedDuration>,
    pub memo: Option<serde_json::Value>,
    pub search_attrs: Option<serde_json::Value>,
    /// How to handle a duplicate `(workflow_name, workflow_id)` collision.
    /// Defaults to [`WorkflowIdReusePolicy::AllowDuplicate`].
    pub reuse_policy: WorkflowIdReusePolicy,
    /// How to handle a collision with a currently-active (RUNNING/PAUSED) prior
    /// (issue #685). Orthogonal to [`Self::reuse_policy`]. Default
    /// [`WorkflowIdConflictPolicy::Unspecified`] preserves the reuse policy's
    /// native active behavior.
    pub conflict_policy: WorkflowIdConflictPolicy,
    /// W3C trace context captured at the call site, e.g. the HTTP handler's
    /// `harvest.workflow.schedule` span. The task row stores it, so the worker
    /// can stitch the trace across the queue boundary (ADR-0001 §3).
    pub trace_context: Option<TraceContextCarrier>,
    /// Server-side ceiling applied to `execution_timeout` (issue #243).
    ///
    /// When `Some`, the effective timeout is `execution_timeout.min(ceiling)`.
    /// `None` means no ceiling is enforced.  Typically populated from
    /// `BuiltHarvest::max_workflow_execution_timeout` by the plugin layer.
    pub max_execution_timeout_ceiling: Option<jiff::SignedDuration>,
    /// Chain-scoped lifetime cap DURATION for a fresh chain-origin start (issue
    /// #617). Distinct from the per-run [`Self::execution_timeout`]: the chain cap
    /// is anchored at the first run's start and carried verbatim across every
    /// continue-as-new. `None` = the caller specified no chain cap for this start
    /// (a fleet-wide ceiling may still apply — see [`Self::max_workflow_chain_timeout_ceiling`]).
    pub chain_execution_timeout: Option<jiff::SignedDuration>,
    /// Server-side ceiling on the chain cap (issue #617).
    /// [`Self::max_execution_timeout_ceiling`] only caps a *specified* per-run
    /// timeout. This ceiling ALSO acts as a fleet-wide default: a workflow that
    /// specifies no chain cap still inherits the ceiling as its chain deadline.
    /// Typically populated from `BuiltHarvest::max_workflow_chain_timeout` by
    /// the plugin layer.
    pub max_workflow_chain_timeout_ceiling: Option<jiff::SignedDuration>,
    /// Inherited absolute chain deadline for a continuation of the same logical
    /// run (issue #617). When `Some`, it is used VERBATIM as `chain_deadline_at`.
    /// Workflow-level retry (#523) carries the origin's chain deadline forward,
    /// since a retry continues the same logical run. When `None`, the chain
    /// deadline is computed fresh as `target_start_time + effective_chain_timeout`.
    /// Continue-as-new does not use this field: it carries the chain columns
    /// directly on the successor insert in the worker.
    pub inherited_chain_deadline_at: Option<jiff::Timestamp>,
    /// Pre-resolved concurrency group key for this workflow run (issue #247).
    ///
    /// Callers resolve the key expression from `WorkflowInfo.concurrency.key_expr`
    /// against the input payload via [`crate::concurrency::resolve_concurrency_key`]
    /// before constructing `StartWorkflowParams`. When `None`, no per-key cap is
    /// applied and only the worker-level semaphore limits concurrency.
    pub concurrency_key: Option<String>,
    /// Maximum number of RUNNING workflow tasks allowed for [`Self::concurrency_key`].
    /// Required whenever `concurrency_key` is `Some`; ignored when it is `None`.
    pub concurrency_limit: Option<u32>,
    /// What to do when admitting this run would exceed [`Self::concurrency_limit`]
    /// (issue #811).
    ///
    /// Defaults to [`ConcurrencyOnConflict::Defer`] — today's behaviour, where the
    /// task row is enqueued and simply waits for a slot at claim time. Setting
    /// [`ConcurrencyOnConflict::CancelRunning`] makes the start *latest-wins*: the
    /// admitted run supersedes the oldest in-flight run(s) for the same
    /// `(workflow_name, concurrency_key)` pair via the ordinary cooperative
    /// cancellation path.
    ///
    /// Ignored when [`Self::concurrency_key`] is `None`.
    pub concurrency_on_conflict: ConcurrencyOnConflict,
    /// Within-queue claim priority for this workflow execution (issue #249).
    ///
    /// Stored on the task queue row; does not affect the event history or
    /// replay determinism. Defaults to [`Priority::Normal`] so pre-upgrade
    /// callers that do not set this field are unaffected.
    pub priority: Priority,
    /// The fairness key of the run (issue #1976).
    ///
    /// Stored on the run's task rows. A worker with fairness keys on rotates
    /// its claims across the keys of a queue. `None` takes the run's quota
    /// key, if any. The key does not change the event history or replay.
    pub fairness_key: Option<String>,
    /// Maximum allowed byte size for the workflow input payload (issue #252).
    ///
    /// Enforced only on the fresh-insert path: duplicate collisions resolve
    /// against the existing execution without touching the input. Zero means
    /// uncapped (the default for callers that do not configure a cap).
    pub max_workflow_input_bytes: u64,
    /// Optional timestamp to start the workflow at (issue #322).
    pub start_at: Option<jiff::Timestamp>,
    /// Optional duration delay before starting the workflow (issue #322).
    pub delay: Option<jiff::SignedDuration>,
    /// Server-side ceiling on start delay (issue #322).
    pub max_workflow_start_delay: Option<jiff::SignedDuration>,
    pub owner: Option<&'a str>,
    pub runbook_url: Option<&'a str>,
    pub severity: Option<&'a str>,
    /// Ambient string key-value context propagated to all activities and child
    /// workflows without threading through function signatures (issue #481).
    pub context_headers: Option<std::collections::HashMap<String, String>>,
    /// Soft SLA budget for this workflow run (issue #487).
    ///
    /// When set, `sla_deadline_at = started_at + sla` is persisted.  A scanner
    /// detects breach (`now > sla_deadline_at` while RUNNING/SUSPENDED) and
    /// emits `harvest.workflow.sla_breached` exactly once — without altering the
    /// run's lifecycle.
    ///
    /// If `sla > effective_timeout` (the hard deadline), `sla` is clamped down
    /// to `effective_timeout` at start time.  `None` = no SLA enforced.
    pub sla: Option<jiff::SignedDuration>,
    /// The `harvest_schedules.id` that triggered this execution (issue #488).
    /// `None` for manually-started (non-scheduled) workflows. When `Some`, the
    /// start path resolves the prior COMPLETED output and most-recent terminal
    /// error for this schedule and freezes them into the `WorkflowStarted` event.
    pub schedule_id: Option<uuid::Uuid>,
    /// The logical schedule slot this run fires for (issue #488). Carryover selects the
    /// previous fire by this slot (not completion time), so out-of-order completions
    /// (overlap / catch-up / backfill) cannot roll an incremental cursor backward.
    /// `None` for manual starts and any non-scheduled call site.
    pub scheduled_for: Option<jiff::Timestamp>,
    /// Attempt number for this execution in the retry chain (issue #523). 1 = first attempt.
    /// [`Self::new`] sets `1`. The retry hook passes `workflow_attempt + 1`.
    pub workflow_attempt: u32,
    /// Effective retry policy frozen at start time (issue #523).
    ///
    /// Precedence: per-start override > schedule-default > workflow-type default, then clamped
    /// by `max_workflow_attempts_ceiling`. `None` = no auto-retry for this execution.
    pub workflow_retry_policy: Option<crate::policy::RetryPolicy>,
    /// Who chose [`Self::workflow_retry_policy`] (issue #2409).
    ///
    /// A schedule path sets `Schedule` when the schedule declares its own
    /// policy. A retry successor copies the source of its run. An operator
    /// override applies only to a `Type` policy.
    pub workflow_retry_source: crate::workflow_retry::RetryPolicySource,
    /// ID of the prior failed execution this run retries (issue #523). `None` for first attempt.
    pub retry_of_exec_id: Option<uuid::Uuid>,
    /// Server-side ceiling on `retry_policy.max_attempts` (issue #523).
    ///
    /// When `Some(n)`, the effective max attempts = `min(policy.max_attempts, n)`.
    /// Typically sourced from `BuiltHarvest::max_workflow_attempts`.
    pub max_workflow_attempts_ceiling: Option<u32>,
    /// Dispatch origin of this execution (issue #534).
    ///
    /// One of [`ORIGIN_SCHEDULED`], [`ORIGIN_BACKFILL`], or [`ORIGIN_MANUAL_TRIGGER`]
    /// for schedule-attributed runs (set alongside `schedule_id`); `None` for every
    /// non-scheduled call site. It is metadata only and never affects replay,
    /// carryover, or shard routing. Only the per-schedule run-history endpoint
    /// surfaces it, to tell normal cadence from backfill/manual fires.
    pub origin: Option<&'a str>,
    /// Per-execution completion-callback targets (issue #605): a JSON array
    /// of `{url, filter}` objects (see
    /// [`crate::completion_callback::CallbackTarget`]). `None` = no
    /// per-execution targets; the effective target set at the terminal
    /// transition is still the union with any builder-wide defaults.
    pub completion_callbacks: Option<serde_json::Value>,
    /// Workflow-start provenance classifier (issue #740): how this execution
    /// was started (API call, schedule tick, child spawn, ...). Persisted as
    /// metadata only — never read on replay. Distinct from `origin` (#534).
    pub start_source: StartSource,
    /// Optional correlation reference for the start source (issue #740), e.g.
    /// the triggering execution id or schedule id. `None` when absent.
    pub start_source_ref: Option<&'a str>,
    /// Optional human/operator attribution for the start (issue #740). `None`
    /// when absent.
    pub started_by: Option<&'a str>,
    /// Verified tenant of the new run (issue #1977). `None` means no tenant.
    ///
    /// Set it only from a verified source: a tenant-bound credential, or
    /// trusted in-process code. Never set it from caller input. The retention
    /// janitor and the management API tenant check trust this value.
    /// [`crate::tenant::validate_tenant`] must accept it, or the start fails.
    pub tenant: Option<&'a str>,
}

/// Refuse a tenant-bound start whose prior run has another tenant (issue
/// #1977).
///
/// A start with no tenant is trusted code, so it passes. A prior run with no
/// tenant counts as another tenant.
fn refuse_other_tenant(
    request: &StartWorkflowParams<'_>,
    existing: &WorkflowExecution,
) -> HarvestResult<()> {
    match request.tenant {
        Some(tenant) if existing.tenant.as_deref() != Some(tenant) => {
            Err(HarvestError::TenantConflict {
                workflow_name: request.workflow_name.to_string(),
                workflow_id: request.workflow_id.to_string(),
            })
        }
        _ => Ok(()),
    }
}

/// Refuse a tenant-bound start whose idempotency claim names a run of another
/// tenant (issue #1977).
///
/// Idempotency keys are shared across tenants. A duplicate must not hand one
/// tenant the run of another.
pub(crate) async fn refuse_other_tenant_claim(
    conn: &mut AsyncPgConnection,
    request: &StartWorkflowParams<'_>,
    claimed: ExecutionId,
) -> HarvestResult<()> {
    if request.tenant.is_none() {
        return Ok(());
    }
    let existing = load_execution(conn, claimed).await?;
    refuse_other_tenant(request, &existing)
}

/// Origin marker for a normal scheduler-tick fire (issue #534).
pub const ORIGIN_SCHEDULED: &str = "scheduled";
/// Origin marker for a run created by a schedule backfill (issue #534).
pub const ORIGIN_BACKFILL: &str = "backfill";
/// Origin marker for an ad-hoc operator `trigger-now` fire of a schedule (issue #534).
pub const ORIGIN_MANUAL_TRIGGER: &str = "manual_trigger";

/// Bounded retry cap for the active-conflict seal-race load (issue #685).
///
/// Each retry's `FOR UPDATE` blocks on the contender that holds the row lock.
/// So this caps the number of distinct serialized winners that one loser waits
/// behind before it falls back to the pre-existing `NotFound`.
///
/// N concurrent replace-type starts (e.g. `terminate_existing`) against one key
/// serialize. Each seals the current survivor before it inserts its own. So the
/// LAST loser can wait behind up to N-1 winners and needs up to N-1 retries to
/// see the final survivor. Convergence is therefore guaranteed once the cap
/// exceeds the concurrent-burst size. There are only N fixed contenders, so
/// after at most N seals the last survivor is never sealed again and stays
/// RUNNING.
///
/// The cap sits well above realistic concurrent-delivery bursts. A retry BLOCKS
/// on a real lock holder (forward progress, not a busy-loop), so a high cap
/// costs nothing in the common case. It only bounds the truly stuck case: a
/// burst larger than the cap, or a prior sealed WITHOUT a replacement (e.g. a
/// concurrent reset). That case falls back to the pre-existing terminal
/// `NotFound`.
const SEAL_RACE_MAX_LOAD_RETRIES: u32 = 64;

/// Small fixed backoff (milliseconds) between seal-race load retries.
///
/// In the contended case the re-issued `FOR UPDATE` already blocks on the
/// current lock holder, so the winner is committed and this sleep is
/// negligible. The backoff only prevents a tight busy-loop in the "sealed
/// without a replacement" case. There the re-issued load returns `None` at
/// once, with no lock holder to block on.
const SEAL_RACE_LOAD_BACKOFF_MS: u64 = 1;

impl<'a> StartWorkflowParams<'a> {
    /// Build params from the five required fields. Every other field gets a
    /// neutral default (issue #1448).
    ///
    /// Use struct-update syntax to override only the fields a call site
    /// varies: `StartWorkflowParams { owner, ..StartWorkflowParams::new(..) }`.
    /// A field added later needs no edit at call sites that accept its default.
    ///
    /// `workflow_attempt` is `1`, the first attempt. Zero would grant one
    /// extra retry beyond `max_attempts`.
    #[must_use]
    pub fn new(
        workflow_name: &'a str,
        workflow_id: &'a str,
        exec_id: ExecutionId,
        input: impl Into<SharedJson>,
        queue_name: &'a str,
    ) -> Self {
        Self {
            workflow_name,
            workflow_id,
            exec_id,
            input: input.into(),
            parent_id: None,
            queue_name,
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: WorkflowIdReusePolicy::default(),
            conflict_policy: WorkflowIdConflictPolicy::default(),
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: ConcurrencyOnConflict::default(),
            priority: Priority::default(),
            fairness_key: None,
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,
            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,
            sla: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            workflow_retry_source: crate::workflow_retry::RetryPolicySource::Type,
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: None,
            origin: None,
            completion_callbacks: None,
            start_source: StartSource::default(),
            start_source_ref: None,
            started_by: None,
            tenant: None,
        }
    }

    /// Shard derived from the encoded `exec_id`, used to populate the row's
    /// `shard_id` column. Returns `0` when the caller passed an unencoded id
    /// (tests / legacy call sites), matching the pre-sharding default.
    #[must_use]
    pub fn shard_id(&self) -> i32 {
        let shard = self.exec_id.shard();
        if shard.is_unencoded() {
            0
        } else {
            shard.as_i32()
        }
    }
}

/// A run cancelled as a side effect of a workflow start, returned so the caller
/// can emit its metrics AFTER the outer transaction commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartCancelledRun {
    /// Workflow type name of the cancelled run.
    pub workflow_name: String,
    /// Task queue the cancelled run was on.
    pub queue_name: String,
    /// `true` when the cancellation was a latest-wins supersede (issue #811). A
    /// newer admission for the same `(workflow_name, concurrency_key)` shed this
    /// run to respect the per-key limit. Drives
    /// [`crate::telemetry::METRIC_CONCURRENCY_SUPERSEDED`] in addition to the
    /// ordinary cancelled-terminal counter.
    pub superseded: bool,
}

impl StartCancelledRun {
    /// A cancellation that is NOT a latest-wins supersede (e.g. the
    /// `TerminateIfRunning` / `terminate_existing` replace paths).
    #[must_use]
    pub const fn terminated(workflow_name: String, queue_name: String) -> Self {
        Self {
            workflow_name,
            queue_name,
            superseded: false,
        }
    }
}

/// Emit every metric owed for runs a start cancelled as a side effect.
///
/// The ONE place that turns a start's cancelled-run list into samples. So a new
/// caller of [`start_or_load_workflow_execution_collect`] cannot emit the
/// terminal counter and silently drop
/// [`crate::telemetry::METRIC_CONCURRENCY_SUPERSEDED`].
///
/// MUST be called only **after** the caller's outer transaction commits — a
/// rollback would otherwise leave phantom counts for cancellations that never
/// became durable.
pub fn emit_start_cancel_metrics<M: crate::telemetry::MetricsRecorder + ?Sized>(
    metrics: &M,
    cancelled: &[StartCancelledRun],
) {
    for run in cancelled {
        crate::telemetry::emit_workflow_terminal(
            metrics,
            &run.workflow_name,
            &run.queue_name,
            crate::telemetry::WorkflowStatus::Cancelled,
        );
        if run.superseded {
            crate::telemetry::emit_concurrency_superseded(
                metrics,
                std::slice::from_ref(&run.workflow_name),
            );
        }
    }
}

/// Result of an idempotent workflow start attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartedWorkflowExecution {
    pub exec_id: ExecutionId,
    pub workflow_name: String,
    pub workflow_id: String,
    pub state: String,
    pub created: bool,
}

impl StartedWorkflowExecution {
    fn from_row(execution: WorkflowExecution, created: bool) -> Self {
        Self {
            exec_id: ExecutionId::from_uuid(execution.id),
            workflow_name: execution.workflow_name,
            workflow_id: execution.workflow_id,
            state: execution.state,
            created,
        }
    }
}

/// Result of a workflow cancellation request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelledWorkflowExecution {
    /// Cancelled workflow execution ID.
    pub exec_id: ExecutionId,
    /// Final execution state, or the live state when `deferred` is `true`.
    pub state: String,
    /// Stored cancellation reason. When `deferred` is `true`, the reason
    /// that the deferred cancel will apply.
    pub reason: String,
    /// `true` when this request performed the terminal transition.
    pub newly_cancelled: bool,
    /// Number of pending/running task rows failed by this request.
    pub failed_task_count: usize,
    /// Workflow type name — used by callers that want to emit per-workflow
    /// metrics without re-querying the execution row.
    pub workflow_name: String,
    /// Task queue the execution was dispatched on.
    pub queue_name: String,
    /// The state the execution was in before this transition.
    pub prior_state: String,
    /// `true` when an open non-cancellable block deferred the cancel
    /// (issue #1984). The run keeps running and `state` is its live state.
    /// The engine cancels the run when the last open block closes.
    pub deferred: bool,
}

impl CancelledWorkflowExecution {
    /// Idempotent no-op result for cancel and terminate alike, shared by
    /// both call sites (issue #1456).
    ///
    /// `execution.error` wins when present. Otherwise the reason names the
    /// row's own state, not a fixed cancel-specific string. A terminate
    /// against a COMPLETED run does not claim a cancellation that never
    /// happened. Cancel only reaches this on a CANCELLED row, so its derived
    /// reason is unchanged: "workflow already cancelled".
    fn idempotent(exec_id: ExecutionId, execution: WorkflowExecution) -> Self {
        let reason = match execution.error {
            Some(error) => error,
            None => Self::default_idempotent_reason(&execution.state),
        };
        Self {
            exec_id,
            state: execution.state.clone(),
            reason,
            newly_cancelled: false,
            failed_task_count: 0,
            workflow_name: execution.workflow_name,
            queue_name: execution.queue_name,
            prior_state: execution.state,
            deferred: false,
        }
    }

    /// Result for a cancel that an open non-cancellable block deferred
    /// (issue #1984).
    fn deferred(exec_id: ExecutionId, execution: WorkflowExecution, reason: String) -> Self {
        Self {
            exec_id,
            state: execution.state.clone(),
            reason,
            newly_cancelled: false,
            failed_task_count: 0,
            workflow_name: execution.workflow_name,
            queue_name: execution.queue_name,
            prior_state: execution.state,
            deferred: true,
        }
    }

    /// Default reason for a terminal row with no stored `error`.
    ///
    /// Named after the row's actual state per [`crate::erase::TERMINAL_STATES`],
    /// not a single fixed phrase. An unrecognised state still names itself.
    ///
    /// MIGRATED deliberately gets no specific phrase here. It is terminal
    /// only in the narrow sense that nothing more happens on THIS shard
    /// (issue #964). The run stays alive on another shard, not done.
    /// Cancel and signal both refuse to call it plainly terminal, for the
    /// same reason (`execution.rs`'s own cancel arm, `signal.rs`). The
    /// generic fallback below states only what is true here: this row is
    /// sealed. It does not imply the run itself has ended.
    #[must_use]
    pub fn default_idempotent_reason(state: &str) -> String {
        let phrase = match state {
            "COMPLETED" => "completed",
            "FAILED" => "failed",
            "CANCELLED" => "cancelled",
            "TIMED_OUT" => "timed out",
            "CONTINUED_AS_NEW" => "continued as new",
            "TERMINATED" => "terminated",
            other => {
                return format!(
                    "workflow already in terminal state {}",
                    other.to_lowercase()
                );
            }
        };
        format!("workflow already {phrase}")
    }

    fn newly_cancelled(
        exec_id: ExecutionId,
        final_state: &str,
        reason: String,
        failed_task_count: usize,
        workflow_name: String,
        queue_name: String,
        prior_state: String,
    ) -> Self {
        Self {
            exec_id,
            state: final_state.to_string(),
            reason,
            newly_cancelled: true,
            failed_task_count,
            workflow_name,
            queue_name,
            prior_state,
            deferred: false,
        }
    }
}

/// The deferred-cancel state of one history (issue #1984).
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct DeferredCancelState {
    /// Non-cancellable blocks that opened and did not close.
    pub(crate) open_blocks: usize,
    /// The reason of the first `WorkflowCancelRequested`, if any.
    pub(crate) requested: Option<String>,
}

impl DeferredCancelState {
    pub(crate) fn of(events: &[WorkflowEvent]) -> Self {
        let mut requested = None;
        for event in events {
            match event {
                WorkflowEvent::WorkflowCancelRequested { reason } if requested.is_none() => {
                    requested = Some(reason.clone());
                }
                // A reset or a fork copies the source history. A request from
                // the source run does not apply to the new run.
                WorkflowEvent::WorkflowResetFork { .. } | WorkflowEvent::WorkflowForked { .. } => {
                    requested = None;
                }
                _ => {}
            }
        }
        Self {
            open_blocks: crate::cancellation_scope::open_non_cancellable_blocks(events),
            requested,
        }
    }
}

#[cfg(test)]
mod deferred_cancel_state_tests {
    use super::DeferredCancelState;
    use crate::event::WorkflowEvent;

    fn marker(name: &str) -> WorkflowEvent {
        WorkflowEvent::MarkerRecorded {
            name: name.into(),
            details: serde_json::Value::Null,
        }
    }

    #[test]
    fn counts_blocks_that_opened_and_did_not_close() {
        let events = [
            marker("non_cancellable_open:1"),
            marker("non_cancellable_close:1"),
            marker("non_cancellable_open:2"),
            WorkflowEvent::WorkflowCancelRequested {
                reason: "first".into(),
            },
            WorkflowEvent::WorkflowCancelRequested {
                reason: "second".into(),
            },
            marker("race:1"),
        ];

        let state = DeferredCancelState::of(&events);

        assert_eq!(state.open_blocks, 1);
        assert_eq!(state.requested.as_deref(), Some("first"));
    }

    #[test]
    fn a_reset_fork_drops_a_request_from_the_source_run() {
        let events = [
            marker("non_cancellable_open:1"),
            WorkflowEvent::WorkflowCancelRequested {
                reason: "source".into(),
            },
            WorkflowEvent::WorkflowResetFork {
                reset_from_exec_id: crate::types::ExecutionId::new(),
                reset_to_event_id: 1,
                reason: "replay".into(),
                operator_id: "ops".into(),
            },
        ];

        let state = DeferredCancelState::of(&events);

        assert_eq!(state.open_blocks, 1);
        assert_eq!(state.requested, None);
    }

    #[test]
    fn a_fork_drops_a_request_from_the_source_run() {
        let events = [
            marker("non_cancellable_open:1"),
            WorkflowEvent::WorkflowCancelRequested {
                reason: "source".into(),
            },
            WorkflowEvent::WorkflowForked {
                forked_from_exec_id: crate::types::ExecutionId::new(),
                fork_event_id: 2,
                effects: crate::event::ForkEffects::Recorded,
                reason: "debug".into(),
                operator_id: "ops".into(),
            },
        ];

        let state = DeferredCancelState::of(&events);

        assert_eq!(state.open_blocks, 1);
        assert_eq!(state.requested, None);
    }

    #[test]
    fn a_request_after_the_fork_marker_applies_to_the_fork() {
        let events = [
            WorkflowEvent::WorkflowForked {
                forked_from_exec_id: crate::types::ExecutionId::new(),
                fork_event_id: 1,
                effects: crate::event::ForkEffects::Recorded,
                reason: "debug".into(),
                operator_id: "ops".into(),
            },
            marker("non_cancellable_open:1"),
            WorkflowEvent::WorkflowCancelRequested {
                reason: "fork".into(),
            },
        ];

        let state = DeferredCancelState::of(&events);

        assert_eq!(state.requested.as_deref(), Some("fork"));
    }

    #[test]
    fn no_block_and_no_request_is_the_default() {
        assert_eq!(
            DeferredCancelState::of(&[marker("race:1")]),
            DeferredCancelState::default()
        );
    }
}

#[cfg(test)]
mod start_params_new_tests {
    use super::StartWorkflowParams;
    use crate::concurrency::ConcurrencyOnConflict;
    use crate::types::{
        ExecutionId, Priority, StartSource, WorkflowIdConflictPolicy, WorkflowIdReusePolicy,
    };

    /// The constructor stores the input as a shared payload (issue #1733).
    /// A clone of the params must not copy the JSON.
    #[test]
    fn new_shares_the_input_with_the_caller() {
        let input = crate::shared_json::SharedJson::from(serde_json::json!({"k": 1}));
        let p = StartWorkflowParams::new("wf", "id", ExecutionId::new(), input.clone(), "q");
        assert!(crate::shared_json::SharedJson::ptr_eq(&p.input, &input));
        assert!(crate::shared_json::SharedJson::ptr_eq(
            &p.clone().input,
            &input
        ));
    }

    /// A plain `Value` still works at the constructor (issue #1733).
    #[test]
    fn new_accepts_a_plain_value() {
        let p = StartWorkflowParams::new(
            "wf",
            "id",
            ExecutionId::new(),
            serde_json::json!({"k": 1}),
            "q",
        );
        assert_eq!(p.input, serde_json::json!({"k": 1}));
    }

    /// `new` sets the five required fields and gives every other field its
    /// neutral default (issue #1448).
    ///
    /// The destructure has no `..`. A new field breaks this test until its
    /// default is pinned here.
    #[test]
    fn new_sets_required_fields_and_neutral_defaults() {
        let exec_id = ExecutionId::new();
        let input = serde_json::json!({"k": 1});
        let StartWorkflowParams {
            workflow_name,
            workflow_id,
            exec_id: got_exec_id,
            input: got_input,
            parent_id,
            queue_name,
            execution_timeout,
            memo,
            search_attrs,
            reuse_policy,
            conflict_policy,
            trace_context,
            max_execution_timeout_ceiling,
            chain_execution_timeout,
            max_workflow_chain_timeout_ceiling,
            inherited_chain_deadline_at,
            concurrency_key,
            concurrency_limit,
            concurrency_on_conflict,
            priority,
            fairness_key,
            max_workflow_input_bytes,
            start_at,
            delay,
            max_workflow_start_delay,
            owner,
            runbook_url,
            severity,
            context_headers,
            sla,
            schedule_id,
            scheduled_for,
            workflow_attempt,
            workflow_retry_policy,
            workflow_retry_source,
            retry_of_exec_id,
            max_workflow_attempts_ceiling,
            origin,
            completion_callbacks,
            start_source,
            start_source_ref,
            started_by,
            tenant,
        } = StartWorkflowParams::new("wf", "wf-1", exec_id, input.clone(), "default");

        assert_eq!(workflow_name, "wf");
        assert_eq!(workflow_id, "wf-1");
        assert_eq!(got_exec_id, exec_id);
        assert_eq!(got_input, input);
        assert_eq!(queue_name, "default");

        assert!(parent_id.is_none());
        assert!(execution_timeout.is_none());
        assert!(memo.is_none());
        assert!(search_attrs.is_none());
        assert_eq!(reuse_policy, WorkflowIdReusePolicy::AllowDuplicate);
        assert_eq!(conflict_policy, WorkflowIdConflictPolicy::Unspecified);
        assert!(trace_context.is_none());
        assert!(max_execution_timeout_ceiling.is_none());
        assert!(chain_execution_timeout.is_none());
        assert!(max_workflow_chain_timeout_ceiling.is_none());
        assert!(inherited_chain_deadline_at.is_none());
        assert!(concurrency_key.is_none());
        assert!(concurrency_limit.is_none());
        assert_eq!(concurrency_on_conflict, ConcurrencyOnConflict::Defer);
        assert_eq!(priority, Priority::Normal);
        assert_eq!(fairness_key, None);
        assert_eq!(max_workflow_input_bytes, 0);
        assert!(start_at.is_none());
        assert!(delay.is_none());
        assert!(max_workflow_start_delay.is_none());
        assert!(owner.is_none());
        assert!(runbook_url.is_none());
        assert!(severity.is_none());
        assert!(context_headers.is_none());
        assert!(sla.is_none());
        assert!(schedule_id.is_none());
        assert!(scheduled_for.is_none());
        assert_eq!(workflow_attempt, 1, "zero would grant an extra retry");
        assert!(workflow_retry_policy.is_none());
        assert_eq!(
            workflow_retry_source,
            crate::workflow_retry::RetryPolicySource::Type
        );
        assert!(retry_of_exec_id.is_none());
        assert!(max_workflow_attempts_ceiling.is_none());
        assert!(origin.is_none());
        assert!(completion_callbacks.is_none());
        assert_eq!(start_source, StartSource::Unknown);
        assert!(start_source_ref.is_none());
        assert!(started_by.is_none());
        assert!(tenant.is_none());
    }

    /// Struct-update syntax overrides only the named fields.
    #[test]
    fn struct_update_overrides_only_named_fields() {
        let params = StartWorkflowParams {
            owner: Some("team"),
            priority: Priority::High,
            ..StartWorkflowParams::new("wf", "id", ExecutionId::new(), serde_json::json!(null), "q")
        };
        assert_eq!(params.owner, Some("team"));
        assert_eq!(params.priority, Priority::High);
        assert_eq!(params.workflow_name, "wf");
        assert_eq!(params.workflow_id, "id");
        assert_eq!(params.queue_name, "q");
        assert_eq!(params.workflow_attempt, 1);
        assert_eq!(params.start_source, StartSource::Unknown);
    }
}

#[cfg(test)]
mod idempotent_reason_tests {
    use super::CancelledWorkflowExecution;

    /// Every named state maps to its exact reason (issue #1456). A loose
    /// `contains` check would still pass a reason that also says
    /// "cancelled" alongside the right word, so this pins the full string.
    #[test]
    fn named_states_map_to_exact_reasons() {
        let cases = [
            ("COMPLETED", "workflow already completed"),
            ("FAILED", "workflow already failed"),
            ("CANCELLED", "workflow already cancelled"),
            ("TIMED_OUT", "workflow already timed out"),
            ("CONTINUED_AS_NEW", "workflow already continued as new"),
            ("TERMINATED", "workflow already terminated"),
        ];
        for (state, expected) in cases {
            assert_eq!(
                CancelledWorkflowExecution::default_idempotent_reason(state),
                expected
            );
        }
    }

    /// No state but CANCELLED itself may claim a cancellation that never
    /// happened — the exact defect this issue reported for COMPLETED.
    #[test]
    fn only_cancelled_names_cancellation() {
        for state in crate::erase::TERMINAL_STATES {
            let reason = CancelledWorkflowExecution::default_idempotent_reason(state);
            if *state == "CANCELLED" {
                assert_eq!(reason, "workflow already cancelled");
            } else {
                assert!(
                    !reason.contains("cancelled"),
                    "reason for {state} must not claim cancellation, got: {reason}"
                );
            }
        }
    }

    /// MIGRATED gets the generic fallback, not a specific claim (issue
    /// #1456 review). The run is alive on another shard, not done, so
    /// the reason must not read as a completed termination.
    #[test]
    fn migrated_uses_the_generic_fallback() {
        assert_eq!(
            CancelledWorkflowExecution::default_idempotent_reason("MIGRATED"),
            "workflow already in terminal state migrated"
        );
    }

    /// A state outside `TERMINAL_STATES` still names itself instead of
    /// panicking or silently defaulting to cancel's text.
    #[test]
    fn unrecognised_state_names_itself() {
        assert_eq!(
            CancelledWorkflowExecution::default_idempotent_reason("SOME_FUTURE_STATE"),
            "workflow already in terminal state some_future_state"
        );
    }

    /// Every terminal state in `TERMINAL_STATES` gets a reason naming it,
    /// so a state added there without a matching arm here is caught.
    #[test]
    fn every_terminal_state_names_itself() {
        for state in crate::erase::TERMINAL_STATES {
            let reason = CancelledWorkflowExecution::default_idempotent_reason(state);
            let lowercase_state = state.to_lowercase().replace('_', " ");
            assert!(
                reason.contains(&lowercase_state),
                "reason for {state} must name it, got: {reason}"
            );
        }
    }
}

/// Evaluate the admission gate for a start against the process-global gate cache
/// (issue #618, PR #1014). Returns `Some((gate_id, reason, scope_kind))` on a
/// match, `None` when no gate matches or no cache is installed.
fn evaluate_start_gate(
    mode: crate::admission_gate::GateMode,
    workflow_name: &str,
    queue_name: &str,
    shard_id: i32,
    owner: Option<&str>,
) -> Option<(uuid::Uuid, String, &'static str)> {
    let cache = crate::admission_gate::global_admission_gate_cache()?;
    match mode {
        crate::admission_gate::GateMode::Check => {
            cache.check(workflow_name, queue_name, shard_id, owner)
        }
        crate::admission_gate::GateMode::CheckCached => {
            cache.check_cached(workflow_name, queue_name, shard_id, owner)
        }
    }
}

/// Admit or refuse a start that will create a new execution.
///
/// The manual gate runs first and returns [`HarvestError::AdmissionBlocked`].
/// Load shedding (issue #1794) runs second and returns
/// [`HarvestError::LoadShed`]. Each refusal records its metric once.
pub(crate) fn admit_fresh_start(
    mode: crate::admission_gate::GateMode,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    workflow_name: &str,
    queue_name: &str,
    shard_id: i32,
    owner: Option<&str>,
) -> HarvestResult<()> {
    if let Some((gate_id, reason, scope_kind)) =
        evaluate_start_gate(mode, workflow_name, queue_name, shard_id, owner)
    {
        record_start_gate_block(metrics, scope_kind, &reason);
        return Err(HarvestError::AdmissionBlocked { gate_id, reason });
    }
    if let Some(decision) = evaluate_load_shed(mode, queue_name) {
        record_load_shed_rejected(metrics, &decision.queue);
        return Err(HarvestError::LoadShed {
            queue: decision.queue,
            oldest_pending_age_secs: decision.oldest_pending_age_secs,
            retry_after_secs: decision.retry_after_secs,
        });
    }
    Ok(())
}

/// Ask the published load shedder whether to shed a start on `queue_name`.
///
/// Only [`GateMode::Check`](crate::admission_gate::GateMode::Check) sheds. A
/// `CheckCached` caller is an internal producer or a continuation. It cannot
/// act on `Retry-After`.
fn evaluate_load_shed(
    mode: crate::admission_gate::GateMode,
    queue_name: &str,
) -> Option<crate::load_shed::ShedDecision> {
    if mode != crate::admission_gate::GateMode::Check {
        return None;
    }
    let cache = crate::admission_gate::global_admission_gate_cache()?;
    cache
        .load_shedder()
        .check(queue_name, std::time::Instant::now())
}

/// Record a `harvest.load_shed.rejected` count (issue #1794).
///
/// The recorder choice is the same as in [`record_start_gate_block`].
fn record_load_shed_rejected(
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    queue: &str,
) {
    if let Some(m) = metrics {
        m.record_load_shed_rejected(queue);
    } else if let Some(g) = crate::admission_gate::global_admission_metrics() {
        g.record_load_shed_rejected(queue);
    }
}

/// Record a `harvest.admission.blocked` count for a gated start (issue #618, PR
/// #1014). Prefer the caller-supplied recorder, else the process-global one the
/// plugin publishes at boot. So a block on a metrics-less internal start path
/// (cancel / terminate / parent-close cascade) is still counted.
fn record_start_gate_block(
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    scope_kind: &str,
    reason: &str,
) {
    // Truncate to 64 *characters* (not bytes) for bounded metric cardinality;
    // char_indices avoids splitting a multi-byte code point.
    let label = match reason.char_indices().nth(64) {
        Some((i, _)) => &reason[..i],
        None => reason,
    };
    if let Some(m) = metrics {
        m.record_admission_blocked(scope_kind, label);
    } else if let Some(g) = crate::admission_gate::global_admission_metrics() {
        g.record_admission_blocked(scope_kind, label);
    }
}

/// Emit `harvest.quota.rejected{workflow, resource}` (issue #946) for a fresh
/// start rejected by a declared per-tenant [`crate::quota::QuotaPolicy`] cap.
///
/// Mirrors [`record_start_gate_block`] exactly. It prefers the caller-supplied
/// `metrics` recorder, which the live worker/HTTP-request path always has. It
/// falls back to the process-global admission-metrics recorder the plugin
/// publishes at boot. That serves the rarer background-scanner call sites that
/// carry no recorder of their own. The resolved tenant key is deliberately
/// never passed here -- see [`crate::telemetry::METRIC_QUOTA_REJECTED`] for why.
fn record_quota_rejected_metric(
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    workflow_name: &str,
    resource: crate::quota::QuotaResource,
) {
    if let Some(m) = metrics {
        m.record_quota_rejected(workflow_name, resource.as_str());
    } else if let Some(g) = crate::admission_gate::global_admission_metrics() {
        g.record_quota_rejected(workflow_name, resource.as_str());
    }
}

/// A `cancel_running` supersede pass that has not run yet.
///
/// Described so [`enforce_quota_admission`] can dry-run its own credit, under
/// its own quota lock. See that function's doc comment (issue #1228).
pub(crate) struct PendingSupersede<'a> {
    pub(crate) concurrency_key: &'a str,
    pub(crate) concurrency_limit: u32,
    pub(crate) self_exec_id: ExecutionId,
}

/// Enforce the declared per-tenant resource quota (issue #946) against a
/// row this transaction just inserted, before its `WorkflowStarted` event is
/// appended.
///
/// **The single source of truth for quota enforcement.** Both row-creation
/// branches inside [`start_or_load_workflow_execution_collect`]'s transaction
/// share it: the `on_conflict_do_nothing()` fresh-insert branch, and
/// [`replace_execution`]. The second is reached by
/// `AllowDuplicateFailedOnly`/`TerminateIfRunning`/a conflict-driven
/// `Terminate` replacing a prior row. Before this helper existed,
/// `replace_execution`'s three call sites bypassed enforcement entirely. A
/// caller could loop `TerminateIfRunning` or `AllowDuplicateFailedOnly`
/// against one stable `workflow_id`. That accumulated unbounded active
/// executions/history/DLQ rows for a key well past its declared cap.
///
/// `pub(crate)` (not private) so `worker.rs`'s spawned-child insertion paths
/// can call the SAME enforcement after inserting a child's row. These are
/// [`crate::worker::persist_all_started_child_workflows`]'s fan-out loop and
/// [`crate::worker::insert_awaited_child_execution`]. They do not duplicate
/// the "subtract 1 for the row this call just inserted" contract documented
/// below (issue #946). A spawned child accumulates its own
/// history/DLQ/active-execution footprint against its own declared quota,
/// exactly like any other registry-aware start. So it must not be invisible
/// to enforcement.
///
/// Two cases skip enforcement entirely. One is `has_any_cap()` false (a
/// declared `QuotaPolicy` with no `with_max_*` calls). The other is an
/// unresolvable key (missing/null/non-object input field). That mirrors the
/// fail-open behavior `concurrency_key IS NULL` already has at claim time for
/// issue #247. A no-policy workflow pays only the one cheap `Option` check
/// (AC9's "zero default overhead").
///
/// `pending_supersede` (issue #1228): describes a `cancel_running`
/// admission's supersede pass, which has not run yet. It WILL shed some
/// incumbents, and their history bytes, on the same key before the
/// transaction commits. This function dry-runs that shed count itself (see
/// below) and excludes those incumbents from usage, beyond the caller's own
/// row. Every caller except the fresh-insert path in
/// `start_or_load_workflow_execution_collect` and `replace_execution`
/// passes `None` (no effect).
///
/// The dry run happens HERE, after taking the quota lock below, not in the
/// caller (issue #1228). A scan taken before the lock can go
/// stale. A concurrent admission for the SAME quota key could consume the
/// credited capacity between the scan and this function's check. Taking the
/// lock first serializes every admission for this key through this
/// function. No such race survives.
///
/// `self_exec_id` (issue #1228) is always excluded from usage too,
/// via the SAME query as the credited incumbents -- see
/// [`crate::quota::load_quota_usage_excluding`]. It is not necessarily the
/// row `pending_supersede.self_exec_id` names. That field describes the
/// supersede pass specifically. `self_exec_id` here is whichever row THIS
/// admission's own quota check is being run for. They agree on the
/// fresh-insert and `replace_execution` paths, the only two that ever pass
/// `Some(pending_supersede)`. `self_exec_id` alone still matters on
/// [`run_latest_wins_supersede`]'s post-supersede recheck, which always
/// passes `None` for `pending_supersede`.
///
/// Returns the exact execution ids this admission credited (issue #1228).
/// The list is empty when `pending_supersede` was `None` or credited nothing.
/// The caller passes it on to [`run_latest_wins_supersede`], which reconciles
/// it against the real supersede pass's actual outcome once that pass runs.
pub(crate) async fn enforce_quota_admission(
    conn: &mut AsyncPgConnection,
    quota_policy: Option<crate::quota::QuotaPolicy>,
    quota_key: Option<&str>,
    workflow_name: &str,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    pending_supersede: Option<PendingSupersede<'_>>,
    self_exec_id: ExecutionId,
) -> HarvestResult<Vec<uuid::Uuid>> {
    let Some(policy) = quota_policy else {
        return Ok(Vec::new());
    };
    if !policy.has_any_cap() {
        return Ok(Vec::new());
    }
    let Some(key) = quota_key else {
        return Ok(Vec::new());
    };
    // The operator override of the caps applies here (issue #2408). Every
    // admission path calls this function, so none can skip the override.
    let policy = crate::run_defaults::current_quota_policy(workflow_name, policy);

    // Serialize check-then-admit for this key under a transaction-scoped
    // advisory lock (auto-released at commit or rollback). Concurrent starts
    // for the same key then cannot all observe stale pre-admission usage and
    // jointly overshoot the cap. `lock_concurrency_key` closes the same race
    // for issue #247. This lock uses a namespace-disjoint key, so the two
    // primitives' advisory locks can never collide.
    crate::quota::lock_quota_key(conn, workflow_name, key).await?;
    let credited_ids = if let Some(info) = pending_supersede {
        crate::concurrency::dry_run_supersede_credit(
            conn,
            workflow_name,
            info.concurrency_key,
            info.concurrency_limit,
            info.self_exec_id,
            key,
        )
        .await?
        .credited_ids
    } else {
        Vec::new()
    };
    // `self_exec_id` is excluded unconditionally. It is already `RUNNING`,
    // and would otherwise double-count itself against the very cap it is
    // being checked against (issue #946's original "-1" adjustment). That
    // adjustment is now folded into the same query as the credited
    // exclusions below, instead of a later, separately-computed
    // subtraction. See `load_quota_usage_excluding`'s own doc comment for
    // why that removes a staleness window rather than merely narrowing it.
    let mut excluded_ids = credited_ids.clone();
    excluded_ids.push(self_exec_id.as_uuid());
    let usage =
        crate::quota::load_quota_usage_excluding(conn, workflow_name, key, &excluded_ids).await?;
    if let Some(violation) = crate::quota::check_quota(&usage, &policy) {
        record_quota_rejected_metric(metrics, workflow_name, violation.resource);
        return Err(HarvestError::QuotaExceeded {
            workflow_name: workflow_name.to_string(),
            key: key.to_string(),
            resource: violation.resource,
            limit: violation.limit,
            current: violation.current,
        });
    }
    Ok(credited_ids)
}

/// Start a workflow execution or load the existing one, returning both the result
/// and any deferred completion-trigger starts **without spawning them**.
///
/// This is the low-level primitive for callers that run the start inside a
/// larger outer transaction. The `DeferredTriggerStart`s must only be spawned
/// *after* that outer transaction commits. Otherwise trigger workflows could
/// start for a start that later rolls back (issue #499 debounce scanner).
///
/// The plain [`start_or_load_workflow_execution`] wrapper spawns them itself for
/// the common standalone case.
///
/// ## Policy behaviour
///
/// | Prior state | `AllowDuplicate` | `RejectDuplicate` | `AllowDuplicateFailedOnly` | `TerminateIfRunning` |
/// |-------------|------------------|-------------------|---------------------------|----------------------|
/// | none | create | create | create | create |
/// | RUNNING | return existing | `Err(AlreadyExists)` | return existing | cancel + start fresh |
/// | COMPLETED | return existing | `Err(AlreadyExists)` | return existing | start fresh |
/// | FAILED | return existing | `Err(AlreadyExists)` | start fresh | start fresh |
/// | CANCELLED | return existing | `Err(AlreadyExists)` | start fresh | start fresh |
///
/// `in_outer_transaction` tells the function whether the caller is running it
/// inside the caller's own transaction. It matters only for the
/// `TerminateIfRunning` pre-check cancellation. That cancellation commits
/// (Transaction 1) before the replacement start (Transaction 2). If the
/// replacement start then fails, the prior run's completion-trigger /
/// parent-close follow-up starts must still be spawned for a **top-level**
/// caller (`false`). They must be **suppressed** for a caller inside an outer
/// transaction (`true`), whose rollback reverts that cancellation. On success
/// the follow-ups are always returned for the caller to spawn after its outer
/// commit.
///
/// `reject_fresh_if_debounced`, when `true`, makes the function return
/// [`HarvestError::DebounceFreshStart`] (rolling the transaction back) in one
/// case. That is when the reuse-policy decision under the `FOR UPDATE` lock
/// would create a **fresh** execution (insert, or a `replace_execution`
/// seal+insert). An attach / return-existing decision proceeds normally. The
/// debounce-aware HTTP entry points use this atomic gate. It allows
/// attach/idempotent calls and routes or rejects true fresh starts without a
/// TOCTOU (issue #499).
///
/// `gate`, when `Some`, enforces the admission gate AUTHORITATIVELY (issue
/// #618, PR #1014). It applies where this function decides, under a `FOR
/// UPDATE` lock on any prior run, that it will CREATE a new execution. This
/// closes the entire unlocked-pre-read TOCTOU class in one place: a caller no
/// longer needs an unlocked existence check to decide whether to gate.
///
/// For a non-`TerminateIfRunning` policy,
/// [`try_load_active_execution_for_update`] locks the prior at the top of the
/// start transaction. Its state feeds [`start_will_create_new_execution`]. The
/// gate applies iff a new execution will be created. An idempotent ATTACH
/// admits nothing and is never gated.
///
/// `TerminateIfRunning` always creates. So the gate applies ONCE, unlocked (a
/// constant decision), *before* the pre-check cancellation. A blocked start
/// therefore never cancels a prior. A blocked start returns
/// [`HarvestError::AdmissionBlocked`] and rolls the transaction back (no fresh
/// row, no events). It records `harvest.admission.blocked` exactly once.
/// [`GateMode`](crate::admission_gate::GateMode) selects the cache read
/// (fail-closed `Check` for fresh admissions, snapshot-only `CheckCached` for
/// continuation).
///
/// The quota key (declared [`crate::quota::QuotaPolicy`] key expression) is
/// always resolved against `request.input`. See
/// [`start_or_load_workflow_execution_collect_with_codecs_and_quota_override`]
/// for the crate-private variant [`crate::event_batch`] uses to override
/// that (issue #1230).
///
/// # Errors
///
/// - [`HarvestError::AlreadyExists`] when `RejectDuplicate` rejects.
/// - [`HarvestError::DebounceFreshStart`] when a fresh start is gated by
///   `reject_fresh_if_debounced`.
/// - [`HarvestError::AdmissionBlocked`] when `gate` matches an active gate on a
///   fresh admission.
/// - [`HarvestError::LoadShed`] when `gate` is `Check` and the queue sheds a
///   fresh admission (issue #1794).
/// - [`HarvestError::Database`] for insert/query failures.
/// - Propagates queue/event-store failures from the start transaction.
#[allow(clippy::too_many_lines)]
pub async fn start_or_load_workflow_execution_collect(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    in_outer_transaction: bool,
    reject_fresh_if_debounced: bool,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
) -> HarvestResult<(
    StartedWorkflowExecution,
    Vec<DeferredTriggerStart>,
    Vec<(ExecutionId, String)>,
    Vec<StartCancelledRun>,
)> {
    start_or_load_workflow_execution_collect_with_codecs(
        conn,
        request,
        in_outer_transaction,
        reject_fresh_if_debounced,
        metrics,
        gate,
        &store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`start_or_load_workflow_execution_collect`], encoding
/// `WorkflowStarted.input`/`last_completion_result` through `codecs` (issue
/// #1243) instead of the identity registry.
///
/// # Errors
///
/// Same as [`start_or_load_workflow_execution_collect`].
pub async fn start_or_load_workflow_execution_collect_with_codecs(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    in_outer_transaction: bool,
    reject_fresh_if_debounced: bool,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(
    StartedWorkflowExecution,
    Vec<DeferredTriggerStart>,
    Vec<(ExecutionId, String)>,
    Vec<StartCancelledRun>,
)> {
    start_or_load_workflow_execution_collect_with_codecs_and_quota_override(
        conn,
        request,
        in_outer_transaction,
        reject_fresh_if_debounced,
        metrics,
        gate,
        None,
        codecs,
    )
    .await
}

/// [`start_or_load_workflow_execution_collect_with_codecs`], with an extra
/// `quota_key_input_override` parameter. Crate-private: exposing this on
/// the public API would let an external embedder pass an arbitrary value,
/// e.g. `Some(&json!({}))`. That could make quota key resolution silently
/// return `None` for a request whose real `input` resolves one. Every
/// declared cap on that request would then go unenforced (issue #1230).
/// Only [`crate::event_batch`] calls this directly; every other caller goes
/// through the public, override-free wrapper above.
///
/// `quota_key_input_override`, when `Some`, is resolved against instead of
/// `request.input` for the declared [`crate::quota::QuotaPolicy`]'s key
/// expression (issue #1230). A batched fire's `request.input` is
/// the whole merged array of every admitted payload. That is not the
/// single admission a quota key expression is meant to resolve against.
/// `event_batch.rs` passes the first buffered payload here instead. Every
/// other caller passes `None`, so `request.input` resolves the key exactly
/// as before this parameter existed.
///
/// # Errors
///
/// Same as [`start_or_load_workflow_execution_collect`].
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(crate) async fn start_or_load_workflow_execution_collect_with_codecs_and_quota_override(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    in_outer_transaction: bool,
    reject_fresh_if_debounced: bool,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
    quota_key_input_override: Option<&serde_json::Value>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(
    StartedWorkflowExecution,
    Vec<DeferredTriggerStart>,
    Vec<(ExecutionId, String)>,
    Vec<StartCancelledRun>,
)> {
    let exec_id = request.exec_id;
    let shard_id_value = request.shard_id();

    // Reject an empty workflow_id here, at the one true engine primitive
    // every start path funnels through (issue #1353). The
    // `autumn-harvest-plugin` HTTP and outbox entry points already reject
    // it earlier, but this is the boundary a direct library embedder cannot
    // route around. An empty business id is a value the by-id management API
    // can never resolve consistently. That is issue #1353's root cause. It is
    // never a valid identifier for a live, addressable execution.
    if request.workflow_id.is_empty() {
        return Err(HarvestError::EmptyWorkflowId);
    }
    // Every start path funnels through here, so one check covers them all.
    if let Some(tenant) = request.tenant
        && let Err(e) = crate::tenant::validate_tenant(tenant)
    {
        return Err(HarvestError::Config(format!("invalid tenant: {e}")));
    }

    // Validate delayed start parameters (issue #322)
    if request.start_at.is_some() && request.delay.is_some() {
        return Err(HarvestError::Config(
            "Cannot specify both start_at and delay".to_string(),
        ));
    }

    let max_delay = request
        .max_workflow_start_delay
        .unwrap_or_else(|| crate::time::days(365));

    if let Some(d) = request.delay {
        if d < jiff::SignedDuration::ZERO {
            return Err(HarvestError::Config(
                "Start delay cannot be negative".to_string(),
            ));
        }
        if d > max_delay {
            return Err(HarvestError::Config(format!(
                "Requested delay ({d:?}) exceeds maximum permitted delay ({max_delay:?})",
            )));
        }
    }

    let now = Timestamp::now();

    if let Some(sa) = request.start_at {
        // A bound past the jiff range accepts every `start_at`, as the far
        // bound that `chrono` computed did.
        let max_start_at = now.checked_add(max_delay).unwrap_or(Timestamp::MAX);
        if sa > max_start_at {
            // The text keeps the `Debug` form that `chrono` printed.
            let debug =
                |at| crate::time::rfc3339_opts(at, crate::time::SecondsFormat::AutoSi, true);
            return Err(HarvestError::Config(format!(
                "Requested start_at ({}) exceeds maximum permitted delay ({})",
                debug(sa),
                debug(max_start_at),
            )));
        }
    }

    let target_start_time = if let Some(d) = request.delay {
        // A delay past the jiff range saturates, so the start never panics.
        now.checked_add(d).unwrap_or(Timestamp::MAX)
    } else if let Some(sa) = request.start_at {
        sa
    } else {
        now
    };

    // Look up the active build policy for this queue. If a policy exists, new
    // executions are stamped with its build_id so workers can enforce routing.
    // Resolved *before* the TerminateIfRunning pre-check so a build-policy DB
    // error returns without leaving a committed pre-check cancellation whose
    // follow-up starts would be lost.
    let policy = build_routing::get_build_policy(conn, request.queue_name).await?;
    let assigned_build = policy.map(|p| p.resolve_assigned_build(exec_id));

    // Resolve the declared per-tenant quota policy (issue #946) from the
    // process-global workflow metadata mirror. `concurrency`/`sla`/`retry_policy`
    // already use this registry-aware surface to reach a `WorkflowInfo`'s
    // admission-relevant fields. This core-crate function has no access to the
    // plugin's live `HandlerRegistry`. `QuotaPolicy` is `Copy`, so this is a
    // cheap read-lock + hashmap lookup, not a query. A no-policy workflow pays
    // only this (AC9 "zero default overhead"). The key is resolved via the SAME
    // dot-path resolver `ConcurrencyPolicy`/`ThrottlePolicy` use (AC1) -- no
    // second resolver.
    //
    // Resolved HERE, before the TerminateIfRunning pre-check below (issue
    // #946). So `quota_key` is known in time to decide whether that pre-check
    // even runs. A quota-governed key skips it entirely and falls through to
    // the atomic replace path instead. See the pre-check block's own comment
    // for the full rationale.
    let quota_policy: Option<crate::quota::QuotaPolicy> =
        crate::completion_trigger::GLOBAL_WORKFLOW_METADATA
            .read()
            .ok()
            .and_then(|lock| {
                lock.as_ref()
                    .and_then(|map| map.get(request.workflow_name))
                    .and_then(|meta| meta.quota)
            });
    // Resolve against `quota_key_input_override` when the caller supplies
    // one, not `request.input` (issue #1230). `event_batch.rs`
    // merges every buffered admission's payload into one JSON array before
    // calling this function. So `request.input` is that merged array, not
    // an object, for a batched-start fire. `resolve_quota_key` requires an
    // object at the first path segment. It returned `None` for that array.
    // That silently skipped all three quota dimensions for EVERY batched
    // execution. `event_batch.rs` now passes the FIRST buffered payload
    // (a plain object) as the override, restoring enforcement. See
    // `event_batch.rs`'s call sites for the first-admission-wins rationale.
    //
    // This is an explicit override, not a peek into `request.input`
    // itself. A direct (non-batched) start's `input` is caller-controlled
    // application data. Nothing in this crate requires it to be an
    // object. Peeking into a top-level array there would silently change
    // quota resolution for any embedder whose workflow legitimately takes
    // an array as its input. This fix must not do that. Only
    // `event_batch.rs`'s own known-shape aggregate is ever unwrapped this
    // way.
    // A run-only LLM policy does not use the key (issue #1997), so the key
    // is neither resolved nor checked.
    let quota_key: Option<String> = quota_policy
        .filter(crate::quota::QuotaPolicy::uses_key)
        .and_then(|p| {
            crate::quota::resolve_quota_key(
                p.key_expr,
                quota_key_input_override.unwrap_or(&request.input),
            )
        });
    // A resolved key is stamped onto the row for EVERY admission that has
    // one. That includes a retry-exempt admission below, which still tags its
    // row for future usage accounting. So this bound must be checked
    // unconditionally here, before that exemption is even computed. It must
    // also run before ANY DB work. Without it, an unbounded caller-controlled
    // string can reach the indexed `quota_key` column. Postgres then raises a
    // raw "index row size exceeds maximum" error instead of a clean, typed
    // rejection (issue #946). Rejecting rather than truncating/hashing is
    // deliberate -- see `quota::MAX_QUOTA_KEY_BYTES`'s doc comment for why.
    // An explicit fairness key is caller input. Check it before any DB work.
    if let Some(key) = request.fairness_key.as_deref() {
        crate::queue_fairness::validate_fairness_key(key)?;
    }
    if let Some(key) = quota_key.as_deref()
        && let Some(observed_bytes) = crate::quota::quota_key_over_cap(key)
    {
        return Err(crate::error::HarvestError::PayloadTooLarge {
            kind: crate::error::PayloadKind::QuotaKey,
            observed_bytes,
            cap_bytes: crate::quota::MAX_QUOTA_KEY_BYTES,
            workflow_type: request.workflow_name.to_string(),
            activity_name: None,
        });
    }
    // A workflow-level retry (#523) continuation must never be blocked by a
    // quota that has since filled up (issue #946). It is in-flight
    // continuation of an already-admitted logical run, not a fresh admission.
    // The `gate: None` and `concurrency_on_conflict: Defer` exemptions that
    // this function grants a retry continuation elsewhere follow the same rule.
    // `retry_of_exec_id` is set `Some` at exactly one call site in the whole
    // codebase: the retry continuation in `worker.rs`. So it is an
    // unambiguous signal here.
    // `quota_key` itself stays resolved unconditionally above, so the new
    // row is still correctly tagged for FUTURE usage accounting. Only the
    // *enforcement* is skipped for this one admission.
    let quota_enforcement_policy = if request.retry_of_exec_id.is_some() {
        None
    } else {
        quota_policy
    };

    // For TerminateIfRunning: if there is an existing RUNNING execution, cancel
    // it (Transaction 1) before the start transaction below (Transaction 2). A
    // crash between the two leaves the prior workflow CANCELLED with no new run.
    // A retry with the same policy then starts fresh, because TerminateIfRunning
    // treats the CANCELLED row as "start fresh".
    //
    // These collect the deferred follow-up starts that the pre-check's
    // cancellation produces (the prior run's completion-trigger / parent-close
    // cascade). The no-spawn cancel variant collects them, so nothing spawns
    // inline. This collect function may itself run inside a caller's
    // transaction (e.g. the debounce scanner's fire transaction). There the
    // spawning wrapper `cancel_workflow_execution` would launch follow-ups that
    // a later rollback of that outer transaction could orphan. They are
    // appended to the returned deferred list, so the caller spawns them only
    // after its outer commit.
    let mut pre_check_deferred: Vec<DeferredTriggerStart> = Vec::new();
    let mut deferred_checks: Vec<(ExecutionId, String)> = Vec::new();
    let mut pre_check_cancel_metrics: Vec<StartCancelledRun> = Vec::new();

    // Effective active-prior behavior from the two orthogonal axes (issue #685).
    // `terminate_via_pre_check` is the ONE case whose create-vs-attach decision
    // is state-independent AND resolves to Terminate. The
    // `reuse == TerminateIfRunning` policy creates for BOTH active and terminal
    // priors. So this case can use the unlocked POINT-1 gate + the
    // two-transaction pre-check cancel. For `Unspecified` this is exactly
    // `reuse == TerminateIfRunning`. So all four legacy reuse policies keep
    // their pre-#685 admission/pre-check behavior byte-for-byte.
    //
    // Every other conflict-driven Terminate (e.g. `AllowDuplicate` +
    // `TerminateExisting`) is handled atomically INSIDE the start transaction,
    // by the active branch's `inline_cancel` + `replace_execution`. There the
    // create-vs-attach decision uses the locked prior state. It never uses a
    // pre-check cancel, which would route the just-cancelled prior through a
    // reuse-policy attach branch.
    let effective_conflict =
        effective_active_conflict_behavior(request.reuse_policy, request.conflict_policy);
    let terminate_via_pre_check = request.reuse_policy == WorkflowIdReusePolicy::TerminateIfRunning
        && effective_conflict == ActiveConflictBehavior::Terminate;

    // POINT 1 (issue #618, PR #1014): `terminate_via_pre_check` ALWAYS creates a
    // replacement (state-independent). So its `will_create` is a constant `true`,
    // and the gate decision needs no lock. Apply it BEFORE the pre-check
    // cancellation below, so a blocked start never cancels the prior run first
    // (cancel-then-block). A block records the count once and returns without
    // touching the DB.
    if let Some(mode) = gate
        && terminate_via_pre_check
        && !reject_fresh_if_debounced
    {
        // A tenant conflict outranks a closed gate (issue #1977).
        if request.tenant.is_some()
            && let Some(prior) =
                try_load_by_key(conn, request.workflow_name, request.workflow_id).await?
        {
            refuse_other_tenant(&request, &prior)?;
        }
        admit_fresh_start(
            mode,
            metrics,
            request.workflow_name,
            request.queue_name,
            shard_id_value,
            request.owner,
        )?;
    }

    // Route a quota-governed key through the fully atomic `inline_cancel` +
    // `replace_execution` path instead (issue #946). The route is simple: never
    // enter this pre-check block when `quota_key.is_some()`. With the prior row
    // left un-cancelled, the INSERT below is a no-op. It falls through to the
    // FOR-UPDATE-locked `ActiveConflictBehavior::Terminate` branch. The
    // `effective_active_conflict_behavior` result is the same, because it is a
    // pure function of `request.reuse_policy`/`request.conflict_policy`.
    //
    // That branch does cancel-then-replace under ONE transaction and ONE row
    // lock. So no concurrent admission for the same key can observe the freed
    // slot between cancel and replace. `enforce_quota_admission` there runs
    // strictly AFTER the prior row is sealed. So the prior row is naturally
    // excluded from every usage dimension, not just `active_executions`. No
    // separate self-exemption logic is needed.
    //
    // A rejection there rolls the WHOLE sequence back, so the prior run is
    // never left cancelled without a successor. This is strictly safer than
    // the superseded pre-check-and-separately-commit shortcut. Its
    // `enforce_quota_before_terminate_pre_check` helper could not hold a lock
    // across the gap to the later authoritative check. A
    // non-quota-governed request (`quota_key.is_none()`, the common case)
    // keeps the pre-check-cancel shortcut byte-for-byte unchanged.

    // Encode `input` and `memo` now, but hold a failure (issue #2054). A
    // duplicate start writes nothing, so a broken codec must not change its
    // result. Each branch that writes a run raises the held error first.
    let (encoded_input, encoded_memo, encoded_headers, encode_failure) = match codecs
        .encode_shared_column(&request.input)
        .and_then(|input| {
            let memo = codecs.encode_column_opt(request.memo.as_ref())?;
            let headers = request
                .context_headers
                .as_ref()
                .map(|headers| codecs.encode_headers(headers))
                .transpose()?;
            Ok((input, memo, headers))
        }) {
        Ok((input, memo, headers)) => (input, memo, headers, None),
        // The placeholder is never stored: every write path checks the held error.
        Err(error) => (serde_json::Value::Null.into(), None, None, Some(error)),
    };

    if terminate_via_pre_check
        && quota_key.is_none()
        // The pre-check cancel is durable. Skip it when this start cannot
        // write a replacement; the locked branch below then refuses first.
        && encode_failure.is_none()
        // Skip the pre-check cancellation when this fresh start for a debounced
        // workflow is rejected. Otherwise it would cancel the prior run
        // (Transaction 1) and then reject, leaving it cancelled with no successor.
        && !reject_fresh_if_debounced
        && let Some(existing) =
            try_load_by_key(conn, request.workflow_name, request.workflow_id).await?
        && matches!(existing.state.as_str(), "RUNNING" | "PAUSED")
    {
        // Never cancel a run of another tenant (issue #1977).
        refuse_other_tenant(&request, &existing)?;
        let existing_exec_id = ExecutionId::from_uuid(existing.id);
        // Ignore Config errors: the execution may have transitioned to a terminal
        // state between the pre-check and the cancel lock. In that race the prior
        // run is already done, so we just continue to the start transaction below.
        match cancel_workflow_execution_collect_now(
            conn,
            existing_exec_id,
            "terminated to start new execution",
            metrics,
        )
        .await
        {
            Ok((_cancelled, mut deferred, mut checks, metrics_opt)) => {
                pre_check_deferred.append(&mut deferred);
                deferred_checks.append(&mut checks);
                if let Some((wf_name, q_name)) = metrics_opt {
                    pre_check_cancel_metrics.push(StartCancelledRun::terminated(wf_name, q_name));
                }
            }
            Err(HarvestError::Config(_)) => {}
            Err(e) => return Err(e),
        }
    }

    // The server-side ceiling caps the per-call timeout before the deadline is
    // computed. So callers cannot request arbitrarily long SLA windows, even
    // with an explicit timeout.
    let effective_timeout = match (
        request.execution_timeout,
        request.max_execution_timeout_ceiling,
    ) {
        (Some(t), Some(ceiling)) => Some(t.min(ceiling)),
        (other, _) => other,
    };

    // Compute deadline_at relative to target_start_time (issue #322).
    // `Timestamp + SignedDuration` panics past the jiff range, which ends in
    // year 9999. A deadline past it, but inside the `chrono` range, saturates
    // to `Timestamp::MAX`, so the timeout scanner still sees a deadline. A
    // deadline past the `chrono` range gives none. The builder accepts a
    // timeout of up to 292 million years.
    let deadline_at =
        effective_timeout.and_then(|d| crate::time::checked_add_chrono_range(target_start_time, d));

    // Clamp the SLA down to the hard timeout when sla > deadline (issue #487).
    // The hard timeout fires first, so the soft signal could never fire.
    // A non-positive SLA budget (<= 0) is treated as "no SLA". An
    // `sla_deadline_at` at or before `started_at` would flag the run as
    // breached on the very next scan, which is never a meaningful budget.
    let effective_sla = match (request.sla, effective_timeout) {
        (Some(sla), _) if sla <= jiff::SignedDuration::ZERO => None,
        (Some(sla), Some(hard)) => Some(sla.min(hard)),
        (Some(sla), None) => Some(sla),
        (None, _) => None,
    };
    let sla_deadline_at =
        effective_sla.and_then(|d| crate::time::checked_add_chrono_range(target_start_time, d));

    // Chain-scoped lifetime cap (issue #617). The ceiling here acts as BOTH a cap
    // AND a fleet-wide default (AC4): a workflow that under-specifies still gets
    // capped. That diverges deliberately from #243's per-run ceiling, which only
    // caps a *specified* value. See `effective_chain_timeout`.
    // `chain_deadline_at` is inherited verbatim on a same-logical-run
    // continuation (workflow retry #523) and computed fresh on a chain-origin
    // start.
    let effective_chain_timeout = crate::timeout::effective_chain_timeout(
        request.chain_execution_timeout,
        request.max_workflow_chain_timeout_ceiling,
    );
    // A checked sum (not `+`) because the chain ceiling doubles as the
    // effective value (AC4). An absurd operator ceiling can pass the jiff
    // range, and `Timestamp + SignedDuration` panics on overflow. A sum past
    // the `chrono` range gives `None` (no chain cap) and does not crash the
    // start path. A sum inside it saturates, as `chrono` held it.
    let chain_deadline_at = request.inherited_chain_deadline_at.or_else(|| {
        effective_chain_timeout
            .and_then(|d| crate::time::checked_add_chrono_range(target_start_time, d))
    });

    let row = NewWorkflowExecution {
        continued_from_exec_id: None,
        first_exec_id: None,
        chain_execution_timeout: effective_chain_timeout,
        chain_deadline_at,
        id: exec_id.as_uuid(),
        workflow_name: request.workflow_name,
        workflow_id: request.workflow_id,
        run_id: Uuid::new_v4(),
        shard_id: shard_id_value,
        input: encoded_input,
        parent_id: request.parent_id,
        queue_name: request.queue_name,
        execution_timeout: effective_timeout,
        deadline_at,
        sla: effective_sla,
        sla_deadline_at,
        memo: encoded_memo,
        search_attrs: request.search_attrs.clone(),
        assigned_build_id: assigned_build.clone(),
        parent_close_policy: None, // root or awaited child; detached uses worker path
        owner: request.owner,
        runbook_url: request.runbook_url,
        severity: request.severity,
        context_headers: encoded_headers,
        schedule_id: request.schedule_id,
        scheduled_for: request.scheduled_for,
        workflow_attempt: request.workflow_attempt.cast_signed(),
        workflow_retry_policy: request.workflow_retry_policy.as_ref().map(|p| {
            // Clamp max_attempts to ceiling before persisting.
            let mut p = p.clone();
            if let Some(ceiling) = request.max_workflow_attempts_ceiling {
                p.max_attempts = p.max_attempts.min(ceiling);
            }
            // A schedule policy carries its source (issue #2409).
            crate::workflow_retry::encode_stored(&p, request.workflow_retry_source)
        }),
        retry_of_exec_id: request.retry_of_exec_id,
        origin: request.origin,
        completion_callbacks: request.completion_callbacks.clone(),
        start_source: Some(request.start_source.as_str()),
        start_source_ref: request.start_source_ref,
        started_by: request.started_by,
        quota_key: quota_key.as_deref(),
        tenant: request.tenant,
    };
    let mut enqueue = EnqueueParams::new(
        request.queue_name.to_owned(),
        TaskType::Workflow,
        row.input.clone(),
    );
    enqueue.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue = enqueue.with_decision_partition(request.workflow_id);
    enqueue.required_build_id = assigned_build.clone();
    // ADR-0001 §3: store the caller's trace context so the worker can restore it.
    enqueue.trace_context.clone_from(&request.trace_context);
    enqueue.concurrency_key.clone_from(&request.concurrency_key);
    enqueue.max_concurrent = request.concurrency_limit;
    enqueue.priority = request.priority.as_i32();
    // The run's fairness key: the explicit key, else the quota key (issue
    // #1976). Activities take it from this row.
    enqueue.fairness_key = crate::queue_fairness::fairness_key_for(
        request.fairness_key.as_deref(),
        quota_key.as_deref(),
    );
    // A fresh admission yields to continuations at claim (issue #1824). A
    // workflow retry continues a failed run, so it does not yield.
    enqueue.new_start = request.retry_of_exec_id.is_none();
    if request
        .delay
        .is_some_and(|d| d > jiff::SignedDuration::ZERO)
        || request.start_at.is_some()
    {
        enqueue.scheduled_at = target_start_time;
    }

    let main_result = Box::pin(conn.transaction::<(
        StartedWorkflowExecution,
        Vec<DeferredTriggerStart>,
        Vec<(ExecutionId, String)>,
        Vec<StartCancelledRun>,
    ), HarvestError, _>(async |conn| {
        let row = row;
        let enqueue = enqueue;
        let mut encode_failure = encode_failure;
        let quota_key = quota_key.clone();
        // `gate`, `metrics`, `shard_id_value`, `quota_policy`, and
        // `quota_enforcement_policy` (issue #946) are all `Copy`, so the
        // `async |conn|` closure captures them directly from the enclosing
        // function's environment.
        let mut tx_deferred_checks = Vec::new();

        // Serialize this whole admission decision against every other start
        // racing the same business key (issue #948). Taken unconditionally,
        // before any occupant read. The occupant check below, the reconciled-seal
        // lookup, and the fresh `INSERT`, are then all atomic. A concurrent
        // transaction deciding the same key cannot interleave with any of
        // them. The active-uniqueness index alone does not serialize that,
        // because a reconciled seal is deliberately excluded from it. See
        // `lock_execution_admission`'s own doc comment for the race this
        // closes.
        lock_execution_admission(conn, request.workflow_name, request.workflow_id).await?;

        // `RejectDuplicate` must refuse against a reconciled `MIGRATED`
        // seal. `AllowDuplicateFailedOnly` must attach to one whose live
        // copy did NOT fail, not silently create past either. The
        // active-uniqueness index below excludes an observed-terminal
        // seal, so a fresh run succeeds with a plain `INSERT` under every
        // OTHER case. See
        // `an_allow_duplicate_start_creates_a_fresh_run_too_once_the_
        // seal_is_reconciled`, which deliberately pins that outcome for
        // plain `AllowDuplicate` (attaching to the seal's own stale,
        // un-refreshed row would be useless there).
        //
        // Neither policy below shares that "attach is useless" reasoning.
        // `RejectDuplicate` has no attach case at all: a reconciled seal
        // still means this business key has already run once, full stop.
        // `AllowDuplicateFailedOnly` promises to return a non-failed prior
        // UNCHANGED, precisely so a successful run is never silently
        // repeated. A fresh run for a `COMPLETED`/`TIMED_OUT` live copy
        // would be a genuine second admission, not merely fresher data.
        // Only a `FAILED`/`CANCELLED` live copy still wants the fresh
        // `INSERT` below to run, exactly as it already does.
        //
        // The `INSERT` cannot see any of this on its own, since the index
        // no longer protects a reconciled seal, so check explicitly
        // first. `FOR UPDATE` locks the row. A reconciler racing this
        // exact check then blocks until this transaction commits or
        // rolls back. It cannot reconcile the seal in the gap between
        // this read and the insert.
        //
        // This block runs BEFORE the admission-gate check below (issue
        // #1596 review, comment_id 4055454416). `try_load_active_execution_
        // for_update` deliberately excludes a reconciled seal, so the
        // gate's own occupant read sees `None` and treats the request as a
        // fresh create. Neither outcome below admits a new execution.
        // A `RejectDuplicate` refusal and an `AllowDuplicateFailedOnly`
        // attach both return an EXISTING row instead. Evaluating the gate
        // first would misreport a refusal as `AdmissionBlocked`, not the
        // promised `AlreadyExists`. It would also block an attach that
        // creates nothing for the gate to legitimately guard. Resolve the
        // seal first. Reach the gate only on a genuine fresh-create path:
        // no seal, or a FAILED/CANCELLED seal that falls through to the
        // INSERT below. That keeps the gate scoped to admissions it can
        // actually block.
        if matches!(
            request.reuse_policy,
            WorkflowIdReusePolicy::RejectDuplicate
                | WorkflowIdReusePolicy::AllowDuplicateFailedOnly
        ) {
            // A reconciled seal is only authoritative when nothing newer
            // occupies the key (fresh review, P1 follow-up). A run that
            // started after the seal was released is the real current
            // occupant. That includes an active run, and one already
            // terminal but not yet sealed or migrated itself.
            // `try_load_active_execution_for_update` already answers
            // exactly that question. It is safe to call again here, even
            // when the admission-gate block below already did. It is the
            // same lock, on the same connection, in the same
            // transaction. When it finds an occupant, skip the seal
            // check entirely. Let the ordinary insert/conflict path
            // below resolve the policy against the real occupant instead.
            let current_occupant = try_load_active_execution_for_update(
                conn,
                request.workflow_name,
                request.workflow_id,
            )
            .await?;
            if current_occupant.is_none() {
                // A business key can accumulate more than one reconciled
                // seal over time. Each repeat run gets its own row, and
                // any of them may have migrated and reconciled
                // independently. `started_at DESC` picks the newest one,
                // the same recency rule
                // `resolve_execution_id_by_workflow_id` already uses.
                // Without it, an unordered `LIMIT 1` could return an
                // older seal instead, attaching to a stale outcome or
                // replacing the wrong one.
                let reconciled_seal: Option<WorkflowExecution> = harvest_workflow_executions::table
                    .filter(harvest_workflow_executions::workflow_name.eq(request.workflow_name))
                    .filter(harvest_workflow_executions::workflow_id.eq(request.workflow_id))
                    .filter(harvest_workflow_executions::state.eq("MIGRATED"))
                    .filter(harvest_workflow_executions::migrated_run_terminal_at.is_not_null())
                    .order(harvest_workflow_executions::started_at.desc())
                    .select(WorkflowExecution::as_select())
                    .for_update()
                    .first(&mut *conn)
                    .await
                    .optional()
                    .map_err(database_error)?;
                if let Some(seal) = reconciled_seal {
                    // A seal of another tenant is still that tenant's run
                    // (issue #1977). Do not report, attach to or replace it.
                    refuse_other_tenant(&request, &seal)?;
                    if request.reuse_policy == WorkflowIdReusePolicy::RejectDuplicate {
                        // Report the effective terminal state, not the
                        // seal's own `MIGRATED` marker (issue #1596),
                        // matching the attach path just below.
                        // `MIGRATED` is an internal forwarding state; a
                        // caller checking this refusal for a specific
                        // outcome must not be told the run is still
                        // migrating.
                        return Err(HarvestError::AlreadyExists {
                            existing_exec_id: ExecutionId::from_uuid(seal.id),
                            existing_state: seal.effective_terminal_state().to_string(),
                        });
                    }
                    if !matches!(seal.effective_terminal_state(), "FAILED" | "CANCELLED") {
                        // Report the live copy's effective terminal state,
                        // not the seal's own `MIGRATED` marker (issue
                        // #1317). `MIGRATED` is an
                        // internal forwarding state. A public start API
                        // must not leak it as if the run were nonterminal.
                        let mut attached_seal = seal;
                        attached_seal.state = attached_seal.effective_terminal_state().to_string();
                        return Ok((
                            StartedWorkflowExecution::from_row(attached_seal, false),
                            Vec::new(),
                            tx_deferred_checks,
                            Vec::new(),
                        ));
                    }
                    // FAILED/CANCELLED: fall through, the INSERT below
                    // replaces it exactly as `AllowDuplicateFailedOnly`
                    // already does for any other failed/cancelled prior.
                }
            }
        }

        // Authoritative locked gate (issue #618, PR #1014).
        // TerminateIfRunning is gated unlocked at POINT 1 above. Every other
        // policy takes the `FOR UPDATE` lock on any non-sealed prior FIRST,
        // before the INSERT. So the create-vs-attach decision the gate keys
        // on is made on ONE stable, locked state. This closes the
        // seal-under-lock TOCTOU. A prior can seal (to CONTINUED_AS_NEW /
        // TERMINATED) between an unlocked pre-read and the start. The
        // `for_update()` filter excludes it, so this catches the fresh
        // replacement it would otherwise leak. The INSERT /
        // `..._by_key_for_update` load below reuses the lock.
        // `reject_fresh_if_debounced` starts pass `gate = None`, so this never
        // runs on the debounce path.
        //
        // Runs AFTER the reconciled-seal block above (issue #1596). That
        // block already returned for the two outcomes that admit no new
        // execution. Reaching here means one of two things: no reconciled
        // seal applies, or one did and was FAILED/CANCELLED. Either way, the
        // INSERT below is a genuine fresh create the gate may legitimately
        // block.
        //
        // Recompute the fast-path predicate from the (cloned) request.
        // POINT 1 + the pre-check already applied the unlocked gate for the
        // state-independent `terminate_via_pre_check` case, so skip it here.
        // Every other policy takes the locked read and keys the gate on the
        // create-vs-attach decision for the LOCKED prior state. That includes
        // conflict-driven Terminate with a non-`TerminateIfRunning` reuse, and
        // `TerminateIfRunning` + `UseExisting`/`Fail`.
        let terminate_via_pre_check = request.reuse_policy
            == WorkflowIdReusePolicy::TerminateIfRunning
            && effective_active_conflict_behavior(request.reuse_policy, request.conflict_policy)
                == ActiveConflictBehavior::Terminate;
        if let Some(mode) = gate
            && !terminate_via_pre_check
            && !reject_fresh_if_debounced
        {
            let prior = try_load_active_execution_for_update(
                conn,
                request.workflow_name,
                request.workflow_id,
            )
            .await?;
            // A tenant conflict outranks a closed gate (issue #1977).
            if let Some(prior) = prior.as_ref() {
                refuse_other_tenant(&request, prior)?;
            }
            if start_will_create_new_execution(
                prior.as_ref().map(|e| e.state.as_str()),
                request.reuse_policy,
                request.conflict_policy,
            ) {
                admit_fresh_start(
                    mode,
                    metrics,
                    request.workflow_name,
                    request.queue_name,
                    shard_id_value,
                    request.owner,
                )?;
            }
        }

        // `on_conflict_do_nothing()` (no explicit target) lets Postgres
        // arbitrate against the partial unique index from the continue-as-new
        // migration. That index only enforces uniqueness on rows whose state
        // is not sealed (`CONTINUED_AS_NEW` or `TERMINATED`). A previously
        // sealed continue-as-new chain or reset
        // source therefore does not block reusing the same
        // (workflow_name, workflow_id).
        let inserted = if encode_failure.is_some() {
            // The row holds a placeholder, so probe instead of insert. The
            // probe sees what the unique index would reject. With no
            // occupant this start needs a new run, so raise the codec error.
            if try_load_active_execution_for_update(
                conn,
                request.workflow_name,
                request.workflow_id,
            )
            .await?
            .is_none()
            {
                refuse_unencoded(&mut encode_failure)?;
            }
            None
        } else {
            diesel::insert_into(harvest_workflow_executions::table)
                .values(&row)
                .on_conflict_do_nothing()
                .returning(WorkflowExecution::as_returning())
                // Not marked with `cache_prepared` (issue #2651). Each `None`
                // of the row renders `DEFAULT`, and the caller of a start
                // chooses most of the 28 options. So this insert has one text
                // for each option set. A cached text costs each connection
                // about 150 KB, and nothing evicts it.
                .get_result(conn)
                .await
                .optional()
                .map_err(database_error)?
        };

        if let Some(execution) = inserted {
            // Atomic debounce gate: this INSERT is a fresh start. A debounced
            // workflow that must go through debounce admission rolls it back
            // and signals the caller. There is no TOCTOU: the decision is made
            // here under the inserted row, not via an unlocked pre-scan.
            if reject_fresh_if_debounced {
                return Err(HarvestError::DebounceFreshStart {
                    workflow_name: request.workflow_name.to_string(),
                    workflow_id: request.workflow_id.to_string(),
                });
            }
            if request.start_at.is_some_and(|sa| sa < now) {
                return Err(HarvestError::Config(
                    "Requested start_at is in the past".to_string(),
                ));
            }
            // Enforce the input cap only on the fresh-insert path. Duplicates
            // never reach here so the reuse-policy outcome is unaffected.
            if request.max_workflow_input_bytes > 0 {
                let observed = serde_json::to_string(&request.input).map_or(0, |s| s.len() as u64);
                if observed > request.max_workflow_input_bytes {
                    return Err(crate::error::HarvestError::PayloadTooLarge {
                        kind: crate::error::PayloadKind::WorkflowInput,
                        observed_bytes: observed,
                        cap_bytes: request.max_workflow_input_bytes,
                        workflow_type: request.workflow_name.to_string(),
                        activity_name: None,
                    });
                }
            }
            // Quota admission counts every non-terminal row on the key
            // (issue #1228, Finding 1). That count includes an incumbent
            // the `cancel_running` supersede pass below is about to cancel.
            // A quota check that ignores this sees the key at its cap and
            // rejects the newer request before supersede ever runs. This
            // silently defeats `cancel_running` under a tight cap.
            //
            // Fixed by a dry-run credit, not by moving supersede earlier.
            // The actual cancellation must stay AFTER this row's own
            // `WorkflowStarted` event and task are durable. See
            // `run_latest_wins_supersede`'s own doc comment for why. So
            // quota admission instead asks how many runs supersede WOULD
            // shed right now, and their history bytes. It cancels nothing
            // yet.
            //
            // The credit is computed INSIDE `enforce_quota_admission`,
            // after it takes the quota lock (issue #1228 review, P1). A
            // scan taken here, before that lock, could go stale. A
            // concurrent admission for the SAME quota key could race in
            // between the scan and the check. Only the description is
            // built here; see `PendingSupersede`.
            //
            // Skipped when quota enforcement cannot use the result. That
            // covers no policy, no declared cap, or no resolvable quota
            // key. A workflow with no quota pays no extra query for a
            // credit it can never spend (issue #1228).
            let pending_supersede = if request.concurrency_on_conflict.is_cancel_running()
                && let Some(concurrency_key) = request.concurrency_key.as_deref()
                && quota_enforcement_policy.is_some_and(|p| p.has_any_cap())
                && quota_key.is_some()
            {
                Some(PendingSupersede {
                    concurrency_key,
                    concurrency_limit: request.concurrency_limit.unwrap_or(1),
                    self_exec_id: exec_id,
                })
            } else {
                None
            };
            // Enforce the declared per-tenant resource quota (issue #946) on
            // the fresh-insert path only, exactly like the payload cap above.
            // An ATTACH to an existing execution never reaches here. So a
            // reuse-policy attach can never be rejected by a cap meant to
            // bound admission. `replace_execution`, the other row-creation
            // branch inside this same transaction, ALSO calls
            // `enforce_quota_admission`. So the two paths can never enforce
            // the cap differently. Pass
            // `quota_enforcement_policy` (not the bare `quota_policy`) so a
            // workflow-level retry continuation is exempt (see its
            // definition above) while a genuinely fresh start is not.
            let credited_ids = enforce_quota_admission(
                conn,
                quota_enforcement_policy,
                quota_key.as_deref(),
                request.workflow_name,
                metrics,
                pending_supersede,
                exec_id,
            )
            .await?;
            // Resolve last-completion-result carryover (issue #488).
            // Runs inside the same transaction on the same shard-local
            // connection so the read is consistent with the just-inserted
            // row. Excludes the new row (`id != exec_id`) as a safety
            // guard. The new row has state RUNNING, not COMPLETED, so it can
            // never match. The explicit exclusion is defensive.
            let (carryover_result, carryover_error) = if let Some(sched_id) = request.schedule_id {
                resolve_carryover(
                    conn,
                    sched_id,
                    exec_id.as_uuid(),
                    request.scheduled_for,
                    codecs,
                )
                .await?
            } else {
                (None, None)
            };
            let started_event = WorkflowEvent::WorkflowStarted {
                input: request.input.to_value(),
                timestamp: target_start_time,
                last_completion_result: carryover_result,
                last_error: carryover_error,
                scheduled_time: request.scheduled_for,
            };
            store::append_events_with_codecs(conn, exec_id, &[started_event], 0, codecs).await?;
            queue::enqueue(conn, &enqueue).await?;

            // Latest-wins supersede (issue #811). Runs HERE -- inside the start
            // transaction, AFTER our own row + task are durable, and only on the
            // fresh-insert path -- so:
            //   * a start never cancels the incumbent and then attaches to it, and
            //   * an attach (`created == false`) never cancels anything.
            // The advisory lock inside `supersede_running_for_key` serializes
            // concurrent admissions for the same key. That makes AC6's
            // "later-admitted run wins" a function of admission order rather
            // than wall-clock. It re-acquires the SAME per-key lock the dry-run
            // credit above already took, so this never contends with itself.
            let started = StartedWorkflowExecution::from_row(execution, true);
            let (tx_cancel_metrics, supersede_deferred) = run_latest_wins_supersede(
                conn,
                &request,
                exec_id,
                &mut tx_deferred_checks,
                metrics,
                &credited_ids,
                quota_enforcement_policy,
                quota_key.as_deref(),
            )
            .await?;

            return Ok((
                started,
                supersede_deferred,
                tx_deferred_checks,
                tx_cancel_metrics,
            ));
        }

        // INSERT was a no-op: a NON-SEALED prior existed at INSERT time
        // (the active-uniqueness partial index only covers non-sealed
        // states). Lock that prior row to decide what to do.
        //
        // Seal-race retry (issue #685). Concurrent `terminate_existing` (or
        // any replace-type) starts can race on the same
        // `(workflow_name, workflow_id)`. A LOSER can then reach this load
        // AFTER a concurrent winner has sealed the prior it locked and
        // inserted a fresh RUNNING replacement. The seal
        // (-> CONTINUED_AS_NEW/TERMINATED) excludes the prior from this
        // load's non-sealed filter.
        //
        // The loser's first `FOR UPDATE` SELECT took its statement snapshot
        // before the winner committed. It blocks on the prior's row lock. On
        // the winner's commit, EvalPlanQual filters the prior out. The
        // winner's freshly-inserted row is invisible to that same
        // statement's snapshot, so the load returns `None`.
        //
        // Under READ COMMITTED each SELECT statement gets a FRESH snapshot.
        // So a re-issued load after the winner's commit picks up the
        // replacement RUNNING row. The start then CONVERGES
        // (last-writer-wins) instead of surfacing a transient `NotFound`.
        // The loser holds no conflicting lock after a `None` load.
        // `ON CONFLICT DO NOTHING` never locks the conflicting row, and a
        // `None` `FOR UPDATE` locks nothing. So the retry is safe.
        //
        // Once a row IS found and `FOR UPDATE`-locked, no rival can seal it
        // out from under this transaction's `inline_cancel` +
        // `replace_execution`. A rival must first take the same lock, which
        // blocks until this transaction commits. Each retry's `FOR UPDATE`
        // blocks on the current lock holder, so this is not a busy-loop. The
        // small backoff only guards the "sealed without a replacement" case
        // (e.g. a concurrent reset). There the cap falls back to the
        // pre-existing `NotFound`.
        //
        // Non-racing requests never reach a `None` here, because the prior is
        // still non-sealed under the lock. So this is transparent to the
        // common path across every reuse/conflict policy.
        let existing = {
            let mut existing: Option<WorkflowExecution> = None;
            for attempt in 0..=SEAL_RACE_MAX_LOAD_RETRIES {
                match load_workflow_execution_by_key_for_update(
                    conn,
                    request.workflow_name,
                    request.workflow_id,
                )
                .await
                {
                    Ok(row) => {
                        existing = Some(row);
                        break;
                    }
                    // Seal race: retry with a fresh statement snapshot until
                    // the winner's replacement row is visible. Once the cap is
                    // exhausted, fall through to the terminal NotFound.
                    Err(HarvestError::NotFound(_)) if attempt < SEAL_RACE_MAX_LOAD_RETRIES => {
                        tokio::time::sleep(std::time::Duration::from_millis(
                            SEAL_RACE_LOAD_BACKOFF_MS,
                        ))
                        .await;
                    }
                    Err(e) => return Err(e),
                }
            }
            match existing {
                Some(row) => row,
                None => {
                    return Err(HarvestError::NotFound(format!(
                        "workflow execution {}/{}",
                        request.workflow_name, request.workflow_id
                    )));
                }
            }
        };

        // A MIGRATED seal whose live copy has since finished is not an
        // active conflict any more (issue #1317). `is_active_conflict_state`
        // classifies `MIGRATED` as active unconditionally. That is right
        // while the live run is going but wrong forever after. Nothing
        // else ever re-checks it, so a start of the same business key
        // attached to a dead seal permanently. `migrated_run_terminal_at`
        // is the reconciler's record that the live copy has finished;
        // treat that exactly like any other terminal prior below.
        // Issue #1977: a tenant-bound start must not attach to, cancel,
        // replace or seal a run of another tenant. The row lock is held, so
        // the check and every branch below see the same row.
        refuse_other_tenant(&request, &existing)?;

        let seal_observed_terminal =
            existing.state == "MIGRATED" && existing.migrated_run_terminal_at.is_some();

        // Branch on active-vs-terminal FIRST (issue #685). The orthogonal
        // conflict axis governs an ACTIVE (RUNNING/PAUSED) prior. The reuse
        // axis governs a terminal non-sealed prior exactly as before; the
        // conflict axis has no effect there.
        if is_active_conflict_state(&existing.state) && !seal_observed_terminal {
            match effective_active_conflict_behavior(request.reuse_policy, request.conflict_policy)
            {
                // Return the existing running/paused execution unchanged —
                // no new WorkflowStarted event, no task enqueued, no cancel.
                ActiveConflictBehavior::Attach => Ok((
                    StartedWorkflowExecution::from_row(existing, false),
                    Vec::new(),
                    tx_deferred_checks,
                    Vec::new(),
                )),

                ActiveConflictBehavior::Fail => Err(HarvestError::AlreadyExists {
                    existing_exec_id: ExecutionId::from_uuid(existing.id),
                    existing_state: existing.state,
                }),

                // Cancel the active prior and start fresh (this is exactly
                // the pre-#685 `TerminateIfRunning` active branch). Gate it
                // before cancelling anything so a debounced workflow is
                // routed to admission instead. PAUSED is active and occupies
                // the uniqueness slot, so it must be cancelled before
                // `replace_execution` seals it (issue #383). Reaching this
                // point after the two-transaction pre-check cancel means an
                // extreme-concurrency race: the prior is still active under
                // the lock. The cancel is inlined here, so the new start is
                // not silently blocked.
                //
                // Concurrency note (issue #685): concurrent
                // `terminate_existing` starts of the SAME
                // `(workflow_name, workflow_id)` against one live prior are
                // last-writer-wins and CONVERGE to a single surviving run.
                // `terminate_existing` has no pre-check, so more contenders
                // reach this inline branch than the pre-#685
                // `TerminateIfRunning` path did. A loser can observe the
                // winner seal the prior row it locked. The seal-race loop
                // around the load above retries it internally: a fresh READ
                // COMMITTED snapshot picks up the winner's replacement RUNNING
                // row. So no transient `NotFound` is surfaced. It does NOT
                // corrupt data, deadlock, or double-run (the seal + insert is
                // transactional; `use_existing` never enters this branch).
                ActiveConflictBehavior::Terminate => {
                    if reject_fresh_if_debounced {
                        return Err(HarvestError::DebounceFreshStart {
                            workflow_name: request.workflow_name.to_string(),
                            workflow_id: request.workflow_id.to_string(),
                        });
                    }
                    // A rebalanced prior (issue #964) cannot be terminated
                    // FROM HERE, and replacing it would be actively unsafe.
                    //
                    // `MIGRATED`/`MIGRATING` are active conflicts because the
                    // run is still live, just on another shard. But this
                    // branch's `inline_cancel` only matches `RUNNING`/`PAUSED`,
                    // so it would no-op against the seal. `replace_execution`
                    // would then seal that row `CONTINUED_AS_NEW` and insert a
                    // fresh run here. `CONTINUED_AS_NEW` is excluded from the
                    // active-uniqueness index. So the business key would be
                    // released while the real run keeps executing on its target
                    // shard. That gives TWO live runs for one key, the exact
                    // outcome that widening `is_active_conflict_state` exists
                    // to prevent.
                    //
                    // Terminating the live copy is not this function's job. It
                    // holds one connection to one shard, and the live copy is
                    // on another database. So refuse, retryably, naming where
                    // the run actually is. The caller cancels it there and
                    // starts again, or waits for the migration to settle.
                    if matches!(existing.state.as_str(), "MIGRATED" | "MIGRATING") {
                        return Err(HarvestError::ShardUnavailable {
                            shard_id: existing.migrated_to_shard.unwrap_or(existing.shard_id),
                            reason: format!(
                                "workflow_id '{}' is held by execution {} which has been \
                                 rebalanced onto another shard (state {}); its live copy \
                                 cannot be terminated from this shard, so the start is \
                                 refused rather than creating a second live run. Cancel or \
                                 terminate the execution by id, then retry.",
                                request.workflow_id,
                                ExecutionId::from_uuid(existing.id),
                                existing.state,
                            ),
                        });
                    }
                    refuse_unencoded(&mut encode_failure)?;
                    let mut tx_cancel_metrics = vec![StartCancelledRun::terminated(
                        existing.workflow_name.clone(),
                        existing.queue_name.clone(),
                    )];
                    let mut deferred = inline_cancel(
                        conn,
                        ExecutionId::from_uuid(existing.id),
                        &mut tx_deferred_checks,
                        codecs,
                    )
                    .await?;
                    let (started_wf, mut extra_deferred, credited_ids) = replace_execution(
                        conn,
                        existing,
                        &row,
                        &enqueue,
                        exec_id,
                        &request,
                        now,
                        quota_enforcement_policy,
                        quota_key.as_deref(),
                        metrics,
                        codecs,
                    )
                    .await?;
                    deferred.append(&mut extra_deferred);
                    // A replacement is a fresh admission too (issue #811): shed
                    // other runs on the key, not just our own prior.
                    let (mut sup_metrics, mut sup_deferred) = run_latest_wins_supersede(
                        conn,
                        &request,
                        exec_id,
                        &mut tx_deferred_checks,
                        metrics,
                        &credited_ids,
                        quota_enforcement_policy,
                        quota_key.as_deref(),
                    )
                    .await?;
                    tx_cancel_metrics.append(&mut sup_metrics);
                    deferred.append(&mut sup_deferred);
                    Ok((started_wf, deferred, tx_deferred_checks, tx_cancel_metrics))
                }
            }
        } else {
            // Terminal non-sealed prior (COMPLETED/FAILED/CANCELLED/
            // TIMED_OUT/SUSPENDED): reuse axis only, byte-for-byte identical
            // to the pre-#685 behavior.
            match request.reuse_policy {
                WorkflowIdReusePolicy::AllowDuplicate => Ok((
                    StartedWorkflowExecution::from_row(existing, false),
                    Vec::new(),
                    tx_deferred_checks,
                    Vec::new(),
                )),

                WorkflowIdReusePolicy::RejectDuplicate => Err(HarvestError::AlreadyExists {
                    existing_exec_id: ExecutionId::from_uuid(existing.id),
                    existing_state: existing.state,
                }),

                WorkflowIdReusePolicy::AllowDuplicateFailedOnly => {
                    // A reconciled `MIGRATED` seal's own `state` stays
                    // `MIGRATED` forever, never `FAILED`/`CANCELLED` (fresh
                    // review, P2 follow-up). `effective_terminal_state`
                    // reads the live copy's OWN observed terminal state
                    // for exactly that row. A failed live copy still
                    // replaces here, instead of silently attaching to a
                    // dead seal.
                    let effective_state = existing.effective_terminal_state().to_string();
                    match effective_state.as_str() {
                        "FAILED" | "CANCELLED" => {
                            // Replacing a terminal prior is a fresh start.
                            if reject_fresh_if_debounced {
                                return Err(HarvestError::DebounceFreshStart {
                                    workflow_name: request.workflow_name.to_string(),
                                    workflow_id: request.workflow_id.to_string(),
                                });
                            }
                            // Only these two explicitly abnormal states start fresh.
                            refuse_unencoded(&mut encode_failure)?;
                            let (started_wf, mut deferred, credited_ids) = replace_execution(
                                conn,
                                existing,
                                &row,
                                &enqueue,
                                exec_id,
                                &request,
                                now,
                                quota_enforcement_policy,
                                quota_key.as_deref(),
                                metrics,
                                codecs,
                            )
                            .await?;
                            // Replacing our own terminal prior still admits a new
                            // run into the key's population (issue #811).
                            let (sup_metrics, mut sup_deferred) = run_latest_wins_supersede(
                                conn,
                                &request,
                                exec_id,
                                &mut tx_deferred_checks,
                                metrics,
                                &credited_ids,
                                quota_enforcement_policy,
                                quota_key.as_deref(),
                            )
                            .await?;
                            deferred.append(&mut sup_deferred);
                            Ok((started_wf, deferred, tx_deferred_checks, sup_metrics))
                        }
                        _ => {
                            // COMPLETED, TIMED_OUT, SUSPENDED, or any other
                            // terminal state: return the existing execution
                            // unchanged.
                            Ok((
                                StartedWorkflowExecution::from_row(existing, false),
                                Vec::new(),
                                tx_deferred_checks,
                                Vec::new(),
                            ))
                        }
                    }
                }

                WorkflowIdReusePolicy::TerminateIfRunning => {
                    // TerminateIfRunning always starts fresh (replace). Gate
                    // it before replacing so a debounced workflow is routed
                    // to admission instead. The prior is terminal here (an
                    // active prior takes the branch above), so no inline
                    // cancel is needed.
                    if reject_fresh_if_debounced {
                        return Err(HarvestError::DebounceFreshStart {
                            workflow_name: request.workflow_name.to_string(),
                            workflow_id: request.workflow_id.to_string(),
                        });
                    }
                    refuse_unencoded(&mut encode_failure)?;
                    let (started_wf, mut extra_deferred, credited_ids) = replace_execution(
                        conn,
                        existing,
                        &row,
                        &enqueue,
                        exec_id,
                        &request,
                        now,
                        quota_enforcement_policy,
                        quota_key.as_deref(),
                        metrics,
                        codecs,
                    )
                    .await?;
                    // Same as the two arms above: a replacement admits a new run
                    // (issue #811).
                    let (sup_metrics, mut sup_deferred) = run_latest_wins_supersede(
                        conn,
                        &request,
                        exec_id,
                        &mut tx_deferred_checks,
                        metrics,
                        &credited_ids,
                        quota_enforcement_policy,
                        quota_key.as_deref(),
                    )
                    .await?;
                    extra_deferred.append(&mut sup_deferred);
                    Ok((started_wf, extra_deferred, tx_deferred_checks, sup_metrics))
                }
            }
        }
    }))
    .await;

    let mut cancel_metrics = pre_check_cancel_metrics;

    match main_result {
        Ok((
            cancel_result,
            mut deferred_starts,
            mut trans_deferred_checks,
            mut trans_cancel_metrics,
        )) => {
            // Spawn order: the pre-check cancellation's follow-ups first, then the
            // start's own deferred follow-ups — all returned for the caller to spawn
            // after its outer commit.
            pre_check_deferred.append(&mut deferred_starts);
            deferred_checks.append(&mut trans_deferred_checks);
            cancel_metrics.append(&mut trans_cancel_metrics);
            Ok((
                cancel_result,
                pre_check_deferred,
                deferred_checks,
                cancel_metrics,
            ))
        }
        Err(e) => {
            // The replacement start failed. A TerminateIfRunning pre-check cancel may
            // already be durable (Transaction 1 committed). For a top-level caller,
            // spawn its follow-ups now: the cancellation is permanent even though no
            // new run started. For a caller inside an outer transaction, that
            // transaction rolls the cancellation back. So suppress the spawn and let
            // the caller's rollback revert everything.
            if !in_outer_transaction {
                for start in pre_check_deferred {
                    start.spawn();
                }
                let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, metrics)
                    .await;
                if let Some(m) = metrics {
                    emit_start_cancel_metrics(m, &cancel_metrics);
                }
            }
            Err(e)
        }
    }
}

/// Raise the encode error a start held back (issue #2054).
///
/// Call it before any write of the start's payload columns.
fn refuse_unencoded(held: &mut Option<HarvestError>) -> HarvestResult<()> {
    held.take().map_or(Ok(()), Err)
}

/// Start a workflow execution or load the existing one, applying the caller's
/// [`WorkflowIdReusePolicy`] when a duplicate `(workflow_name, workflow_id)`
/// collision occurs.
///
/// Thin wrapper around [`start_or_load_workflow_execution_collect`] that spawns
/// any deferred completion-trigger starts before returning.
///
/// ## Policy behaviour
///
/// | Prior state | `AllowDuplicate` | `RejectDuplicate` | `AllowDuplicateFailedOnly` | `TerminateIfRunning` |
/// |-------------|------------------|-------------------|---------------------------|----------------------|
/// | none | create | create | create | create |
/// | RUNNING | return existing | `Err(AlreadyExists)` | return existing | cancel + start fresh |
/// | COMPLETED | return existing | `Err(AlreadyExists)` | return existing | start fresh |
/// | FAILED | return existing | `Err(AlreadyExists)` | start fresh | start fresh |
/// | CANCELLED | return existing | `Err(AlreadyExists)` | start fresh | start fresh |
///
/// For `TerminateIfRunning` + RUNNING the cancel is performed in a separate
/// transaction (Transaction 1) before the start transaction (Transaction 2). A
/// failure between the two leaves the prior workflow CANCELLED with no new run
/// started. The caller can retry with the same policy to get a fresh run.
///
/// # Errors
///
/// - [`HarvestError::AlreadyExists`] when `RejectDuplicate` rejects.
/// - [`HarvestError::Database`] for insert/query failures.
/// - Propagates queue/event-store failures from the start transaction.
pub async fn start_or_load_workflow_execution(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    gate: Option<crate::admission_gate::GateMode>,
) -> HarvestResult<StartedWorkflowExecution> {
    start_or_load_workflow_execution_with_codecs(
        conn,
        request,
        gate,
        &store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`start_or_load_workflow_execution`], encoding `WorkflowStarted.input` /
/// `last_completion_result` through `codecs` (issue #1243).
///
/// # Errors
///
/// Same as [`start_or_load_workflow_execution`].
pub async fn start_or_load_workflow_execution_with_codecs(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    gate: Option<crate::admission_gate::GateMode>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<StartedWorkflowExecution> {
    // Top-level caller (`in_outer_transaction = false`). A TerminateIfRunning
    // pre-check cancellation can commit and the replacement start then fail.
    // The collect fn then spawns the cancellation's follow-ups itself before
    // returning Err.
    // The start writes a `PENDING` task row, so it raises a dispatch hint
    // (issue #1312). Buffer it here and publish after the call returns: this is
    // the self-owned transaction path, so the row is durable by then.
    //
    // `Box::pin` keeps this future off the caller's stack. The collect future
    // is large, and every caller of this function inlines it. An unboxed future
    // here pushes each caller over the `clippy::large_futures` threshold.
    let (collected, hints) = Box::pin(crate::dispatch::buffered(
        start_or_load_workflow_execution_collect_with_codecs(
            conn, request, false, false, None, gate, codecs,
        ),
    ))
    .await;
    let (result, deferred_starts, deferred_checks, _cancel_metrics) = collected?;
    crate::dispatch::publish_now(hints).await;
    for start in deferred_starts {
        start.spawn();
    }
    let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, None).await;
    Ok(result)
}

pub async fn start_or_load_workflow_execution_with_metrics(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
) -> HarvestResult<StartedWorkflowExecution> {
    start_or_load_workflow_execution_with_metrics_and_codecs(
        conn,
        request,
        metrics,
        gate,
        &store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`start_or_load_workflow_execution_with_metrics`], encoding
/// `WorkflowStarted.input` / `last_completion_result` through `codecs` (issue
/// #1243).
///
/// # Errors
///
/// Same as [`start_or_load_workflow_execution_with_metrics`].
pub async fn start_or_load_workflow_execution_with_metrics_and_codecs(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<StartedWorkflowExecution> {
    // Same post-commit publish as `start_or_load_workflow_execution`.
    // `Box::pin` for the same reason as the call above.
    let (collected, hints) = Box::pin(crate::dispatch::buffered(
        start_or_load_workflow_execution_collect_with_codecs(
            conn, request, false, false, metrics, gate, codecs,
        ),
    ))
    .await;
    let (result, deferred_starts, deferred_checks, cancel_metrics) = collected?;
    crate::dispatch::publish_now(hints).await;
    for start in deferred_starts {
        start.spawn();
    }
    let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, metrics).await;
    if let Some(m) = metrics {
        emit_start_cancel_metrics(m, &cancel_metrics);
    }
    Ok(result)
}

/// Outcome of [`start_or_load_workflow_execution_idempotent`] (issue #808).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdempotentStartOutcome {
    /// This request reserved the `idempotency_key` and performed the start.
    Started(StartedWorkflowExecution),
    /// An earlier same-`idempotency_key` start already created the execution;
    /// this request was a no-op returning that existing run.
    Deduplicated {
        /// The already-created execution's id.
        exec_id: ExecutionId,
        /// The already-created execution's `workflow_id`.
        workflow_id: String,
        /// The already-created execution's current state string.
        state: String,
    },
}

/// Start a workflow with request-scoped idempotency (issue #808).
///
/// Reserves a `(workflow_name, idempotency_key)` claim and performs the start in
/// a **single transaction**, so the two are atomic. If the start fails (a
/// reuse-policy conflict, a validation error, ...), the reservation rolls back,
/// so a retry can start fresh. An earlier start may already have claimed the
/// same key, and its execution may still exist. Then this is a no-op that
/// returns that run ([`IdempotentStartOutcome::Deduplicated`]): no second
/// `WorkflowStarted` event, no second enqueued task.
///
/// The idempotency dedupe **precedes and short-circuits** the reuse-policy
/// matrix keyed on `workflow_id`: a duplicate key never even reaches
/// `start_or_load_workflow_execution_collect`. When the key is *fresh*, the
/// normal reuse-policy semantics apply unchanged.
///
/// Deferred trigger starts, unfinished-handler checks, and cancellation metrics
/// produced by an admitted start are dispatched after the transaction commits,
/// mirroring [`start_or_load_workflow_execution_with_metrics`].
///
/// `window_secs` is the retention window in seconds (see
/// [`crate::start_idempotency`]).
///
/// # Errors
/// - [`HarvestError::AlreadyExists`] when the underlying reuse policy rejects.
/// - Propagates database / queue / event-store failures (rolling the reservation
///   back).
pub async fn start_or_load_workflow_execution_idempotent(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    idempotency_key: &str,
    window_secs: f64,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
) -> HarvestResult<IdempotentStartOutcome> {
    start_or_load_workflow_execution_idempotent_with_codecs(
        conn,
        request,
        idempotency_key,
        window_secs,
        metrics,
        gate,
        &store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`start_or_load_workflow_execution_idempotent`], encoding
/// `WorkflowStarted.input` / `last_completion_result` through `codecs` (issue
/// #1243).
///
/// # Errors
///
/// Same as [`start_or_load_workflow_execution_idempotent`].
#[allow(clippy::too_many_arguments)]
pub async fn start_or_load_workflow_execution_idempotent_with_codecs(
    conn: &mut AsyncPgConnection,
    request: StartWorkflowParams<'_>,
    idempotency_key: &str,
    window_secs: f64,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<IdempotentStartOutcome> {
    let new_exec_id = request.exec_id;
    let shard_id = request.shard_id();

    let (outcome, deferred_starts, deferred_checks, cancel_metrics) =
        Box::pin(conn.transaction::<(
            IdempotentStartOutcome,
            Vec<DeferredTriggerStart>,
            Vec<(ExecutionId, String)>,
            Vec<StartCancelledRun>,
        ), HarvestError, _>(async |conn| {
            let request = request;
            // `gate` and `metrics` are `Copy`; captured directly by the `async |conn|` closure.
            match crate::start_idempotency::reserve_start_idempotency(
                conn,
                request.workflow_name,
                idempotency_key,
                new_exec_id,
                shard_id,
                window_secs,
            )
            .await?
            {
                crate::start_idempotency::StartIdempotencyReservation::Duplicate {
                    exec_id,
                    workflow_id,
                    state,
                } => {
                    refuse_other_tenant_claim(conn, &request, exec_id).await?;
                    Ok((
                        IdempotentStartOutcome::Deduplicated {
                            exec_id,
                            workflow_id,
                            state,
                        },
                        Vec::new(),
                        Vec::new(),
                        Vec::new(),
                    ))
                }
                crate::start_idempotency::StartIdempotencyReservation::Reserved => {
                    let workflow_name = request.workflow_name;
                    let (started, ds, dc, cm) =
                        start_or_load_workflow_execution_collect_with_codecs(
                            conn, request, true, false, metrics, gate, codecs,
                        )
                        .await?;
                    // The reserve wrote the claim pointing at `new_exec_id`.
                    // The reuse policy can resolve this fresh-key start to an
                    // *existing* run (e.g. AllowDuplicate attaching to a prior
                    // workflow_id collision). Then `new_exec_id` was never
                    // inserted. Repoint the claim at the real run, so a later
                    // same-key request deduplicates cleanly. Otherwise it hits
                    // the defensive reclaim path and re-runs the start.
                    if started.exec_id != new_exec_id {
                        crate::start_idempotency::repoint_start_idempotency_claim(
                            conn,
                            workflow_name,
                            idempotency_key,
                            started.exec_id,
                        )
                        .await?;
                    }
                    Ok((IdempotentStartOutcome::Started(started), ds, dc, cm))
                }
            }
        }))
        .await?;

    for start in deferred_starts {
        start.spawn();
    }
    let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, metrics).await;
    if let Some(m) = metrics {
        emit_start_cancel_metrics(m, &cancel_metrics);
    }
    Ok(outcome)
}

/// Will `start_or_load_workflow_execution_collect` CREATE a new execution (a new
/// admission), given the locked prior run's state and the reuse policy? (Issue
/// #618.)
///
/// Pure mirror of `start_or_load_workflow_execution_collect`'s attach-vs-create
/// decision. [`gate_checked_start_or_load`] uses it to apply the admission gate
/// exactly when a NEW execution is created. It skips the gate only for a
/// genuine idempotent ATTACH to an existing run.
///
/// `prior_state` is the state of the `(workflow_name, workflow_id)` row that
/// occupies the active-uniqueness index. That is the value
/// [`try_load_active_execution_for_update`] /
/// [`load_workflow_execution_by_key_for_update`] return. BOTH exclude the
/// sealed `CONTINUED_AS_NEW`/`TERMINATED` states. So `None` means "no
/// non-sealed prior" (no prior at all, or only a sealed one): the `INSERT`
/// succeeds and a fresh execution is created. `Some(state)` means the `INSERT`
/// is a no-op and the reuse policy decides attach-vs-replace.
///
/// The matrix mirrors `_collect` exactly. It was verified against the code,
/// not the `SignalWithStart` matrix. That matrix escalates terminal-prior
/// attaches to fresh starts, which `_collect` (the path this primitive calls)
/// does NOT do:
///
/// - `None` (no non-sealed prior) → CREATE.
/// - `AllowDuplicate` + any non-sealed prior → ATTACH (`from_row(existing, false)`,
///   unconditional — including a terminal `COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT`
///   prior; no new admission).
/// - `RejectDuplicate` + any non-sealed prior → `Err(AlreadyExists)`. Nothing
///   starts, so there is no admission. It counts as "no create" (the gate is
///   irrelevant).
/// - `AllowDuplicateFailedOnly` + prior `FAILED`/`CANCELLED` → CREATE
///   (`replace_execution`); any other non-sealed state → ATTACH.
/// - `TerminateIfRunning` + any non-sealed prior → CREATE (`replace_execution`,
///   always; the live-prior pre-check cancels first, then it replaces).
///
/// The `conflict_policy` axis (issue #685) overrides the behavior for an
/// *active* (RUNNING/PAUSED) prior. `Fail`/`UseExisting` never create a fresh
/// run; `TerminateExisting` always does. `Unspecified` defers to the reuse
/// policy's native active behavior, so the matrix above is preserved exactly.
#[must_use]
pub fn start_will_create_new_execution(
    prior_state: Option<&str>,
    reuse_policy: WorkflowIdReusePolicy,
    conflict_policy: WorkflowIdConflictPolicy,
) -> bool {
    // `None` = no non-sealed prior occupies the uniqueness slot → the INSERT
    // succeeds → a fresh execution is created (covers "no prior" and "sealed prior").
    prior_state.is_none_or(|state| {
        if is_active_conflict_state(state) {
            // Active prior: the conflict axis decides. Only a Terminate resolution
            // creates a fresh run (cancel-if-live, then replace).
            matches!(
                effective_active_conflict_behavior(reuse_policy, conflict_policy),
                ActiveConflictBehavior::Terminate
            )
        } else {
            // Terminal non-sealed prior (COMPLETED/FAILED/CANCELLED/TIMED_OUT/
            // SUSPENDED): the reuse axis decides, unchanged from today. The
            // conflict axis has no effect on a terminal prior.
            match reuse_policy {
                // AllowDuplicate ATTACHES; RejectDuplicate errors AlreadyExists —
                // neither creates a new execution.
                WorkflowIdReusePolicy::AllowDuplicate | WorkflowIdReusePolicy::RejectDuplicate => {
                    false
                }
                // Replace only a FAILED/CANCELLED prior; otherwise attach.
                WorkflowIdReusePolicy::AllowDuplicateFailedOnly => {
                    matches!(state, "FAILED" | "CANCELLED")
                }
                // Always replaces (cancel-if-live, then replace) → fresh create.
                WorkflowIdReusePolicy::TerminateIfRunning => true,
            }
        }
    })
}

/// The three possible resolutions of an ACTIVE-prior collision (issue #685).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActiveConflictBehavior {
    /// Return `Err(AlreadyExists)`.
    Fail,
    /// Return the existing running/paused execution's handle (`created == false`).
    Attach,
    /// Cancel the active prior and start a fresh run.
    Terminate,
}

/// True for the states that count as "active" for conflict purposes: RUNNING,
/// PAUSED (issue #685). Matches how `TerminateIfRunning`'s pre-check already
/// treats them. SUSPENDED is not a persisted state.
#[must_use]
pub fn is_active_conflict_state(state: &str) -> bool {
    // `MIGRATED` and `MIGRATING` (issue #964) are active conflicts even though
    // neither row will ever run again where it sits. A `MIGRATED` row is the
    // seal left behind when the run was rebalanced onto another shard. The run
    // is still live, just elsewhere. Treating it as a "terminal prior" would
    // let a start of the same business key create a SECOND live run. A
    // `MIGRATING` row is a staged copy holding the identity mid-migration.
    matches!(state, "RUNNING" | "PAUSED" | "MIGRATED" | "MIGRATING")
}

/// Resolve the effective active-prior behavior from the two orthogonal axes
/// (issue #685).
///
/// With `WorkflowIdConflictPolicy::Unspecified`, each reuse policy maps to its
/// documented native active behavior, so no existing caller changes.
#[must_use]
pub const fn effective_active_conflict_behavior(
    reuse: WorkflowIdReusePolicy,
    conflict: WorkflowIdConflictPolicy,
) -> ActiveConflictBehavior {
    match conflict {
        WorkflowIdConflictPolicy::Fail => ActiveConflictBehavior::Fail,
        WorkflowIdConflictPolicy::UseExisting => ActiveConflictBehavior::Attach,
        WorkflowIdConflictPolicy::TerminateExisting => ActiveConflictBehavior::Terminate,
        WorkflowIdConflictPolicy::Unspecified => match reuse {
            // NATIVE active behaviors of the 4 existing reuse policies. AllowDuplicate
            // and AllowDuplicateFailedOnly both natively attach to an active prior.
            WorkflowIdReusePolicy::AllowDuplicate
            | WorkflowIdReusePolicy::AllowDuplicateFailedOnly => ActiveConflictBehavior::Attach,
            WorkflowIdReusePolicy::RejectDuplicate => ActiveConflictBehavior::Fail,
            WorkflowIdReusePolicy::TerminateIfRunning => ActiveConflictBehavior::Terminate,
        },
    }
}

#[cfg(test)]
mod start_will_create_tests {
    use super::start_will_create_new_execution as will_create_impl;
    use crate::types::WorkflowIdConflictPolicy;
    use crate::types::WorkflowIdConflictPolicy::Unspecified;
    use crate::types::WorkflowIdReusePolicy::{
        AllowDuplicate, AllowDuplicateFailedOnly, RejectDuplicate, TerminateIfRunning,
    };

    // Thin shim preserving the pre-#685 2-arg call shape for the legacy cases
    // (conflict = Unspecified). The new active-conflict axis is exercised by the
    // sibling `active_conflict_tests` module.
    fn will_create(prior: Option<&str>, reuse: crate::types::WorkflowIdReusePolicy) -> bool {
        will_create_impl(prior, reuse, WorkflowIdConflictPolicy::Unspecified)
    }

    // The four non-sealed terminal states + the three non-sealed active states that
    // can occupy the uniqueness index. The index excludes CONTINUED_AS_NEW/TERMINATED,
    // so they surface as `None` here.
    const TERMINAL: [&str; 4] = ["COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"];
    const ACTIVE: [&str; 3] = ["RUNNING", "SUSPENDED", "PAUSED"];

    #[test]
    fn no_prior_always_creates() {
        for policy in [
            AllowDuplicate,
            RejectDuplicate,
            AllowDuplicateFailedOnly,
            TerminateIfRunning,
        ] {
            assert!(
                will_create(None, policy),
                "no non-sealed prior → INSERT succeeds → CREATE ({policy:?})"
            );
        }
    }

    #[test]
    fn allow_duplicate_always_attaches_to_a_non_sealed_prior() {
        // AllowDuplicate returns the existing run unconditionally (created=false) —
        // for BOTH live and terminal priors. It is NOT the SignalWithStart matrix
        // (which escalates a terminal-prior attach to a fresh start); this is the
        // standalone start_or_load path the primitive actually calls.
        for state in ACTIVE.iter().chain(TERMINAL.iter()) {
            assert!(
                !will_create(Some(state), AllowDuplicate),
                "AllowDuplicate attaches (no create) for prior state {state}"
            );
        }
    }

    #[test]
    fn reject_duplicate_never_creates_when_a_prior_exists() {
        // Err(AlreadyExists): nothing starts, so nothing is admitted.
        for state in ACTIVE.iter().chain(TERMINAL.iter()) {
            assert!(
                !will_create(Some(state), RejectDuplicate),
                "RejectDuplicate errors (no create) for prior state {state}"
            );
        }
    }

    #[test]
    fn allow_duplicate_failed_only_replaces_only_failed_or_cancelled() {
        assert!(will_create(Some("FAILED"), AllowDuplicateFailedOnly));
        assert!(will_create(Some("CANCELLED"), AllowDuplicateFailedOnly));
        // Every other non-sealed state attaches (no create).
        for state in ["RUNNING", "SUSPENDED", "PAUSED", "COMPLETED", "TIMED_OUT"] {
            assert!(
                !will_create(Some(state), AllowDuplicateFailedOnly),
                "AllowDuplicateFailedOnly attaches (no create) for prior state {state}"
            );
        }
    }

    #[test]
    fn terminate_if_running_always_replaces_a_non_sealed_prior() {
        for state in ACTIVE.iter().chain(TERMINAL.iter()) {
            assert!(
                will_create(Some(state), TerminateIfRunning),
                "TerminateIfRunning replaces (create) for prior state {state}"
            );
        }
    }

    // ---- issue #685: WorkflowIdConflictPolicy active-prior axis ----

    /// The pre-#685 truth table for `start_will_create_new_execution`, encoded
    /// explicitly. Any (reuse × state) with `conflict = Unspecified` MUST equal
    /// this value — the AC-6 no-regression guarantee.
    fn legacy_will_create(state: &str, reuse: crate::types::WorkflowIdReusePolicy) -> bool {
        match reuse {
            AllowDuplicate | RejectDuplicate => false,
            AllowDuplicateFailedOnly => matches!(state, "FAILED" | "CANCELLED"),
            TerminateIfRunning => true,
        }
    }

    #[test]
    fn unspecified_matches_today_for_every_state_and_reuse() {
        let states = [
            "RUNNING",
            "PAUSED",
            "SUSPENDED",
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
        ];
        for reuse in [
            AllowDuplicate,
            RejectDuplicate,
            AllowDuplicateFailedOnly,
            TerminateIfRunning,
        ] {
            for state in states {
                assert_eq!(
                    will_create_impl(Some(state), reuse, Unspecified),
                    legacy_will_create(state, reuse),
                    "Unspecified must equal legacy behavior for ({reuse:?}, {state})"
                );
            }
        }
    }

    #[test]
    fn active_prior_use_existing_never_creates() {
        for reuse in [
            AllowDuplicate,
            RejectDuplicate,
            AllowDuplicateFailedOnly,
            TerminateIfRunning,
        ] {
            for state in ["RUNNING", "PAUSED"] {
                assert!(
                    !will_create_impl(Some(state), reuse, WorkflowIdConflictPolicy::UseExisting),
                    "UseExisting attaches (no create) for active prior ({reuse:?}, {state})"
                );
            }
        }
    }

    #[test]
    fn active_prior_fail_never_creates() {
        for reuse in [
            AllowDuplicate,
            RejectDuplicate,
            AllowDuplicateFailedOnly,
            TerminateIfRunning,
        ] {
            for state in ["RUNNING", "PAUSED"] {
                assert!(
                    !will_create_impl(Some(state), reuse, WorkflowIdConflictPolicy::Fail),
                    "Fail errors (no create) for active prior ({reuse:?}, {state})"
                );
            }
        }
    }

    #[test]
    fn active_prior_terminate_existing_always_creates() {
        for reuse in [
            AllowDuplicate,
            RejectDuplicate,
            AllowDuplicateFailedOnly,
            TerminateIfRunning,
        ] {
            for state in ["RUNNING", "PAUSED"] {
                assert!(
                    will_create_impl(
                        Some(state),
                        reuse,
                        WorkflowIdConflictPolicy::TerminateExisting
                    ),
                    "TerminateExisting cancels + starts fresh for active prior ({reuse:?}, {state})"
                );
            }
        }
    }

    #[test]
    fn conflict_axis_has_no_effect_on_a_terminal_prior() {
        // The conflict axis governs ONLY active priors; a terminal prior is
        // decided entirely by the reuse axis regardless of conflict.
        for conflict in [
            WorkflowIdConflictPolicy::Unspecified,
            WorkflowIdConflictPolicy::Fail,
            WorkflowIdConflictPolicy::UseExisting,
            WorkflowIdConflictPolicy::TerminateExisting,
        ] {
            for reuse in [
                AllowDuplicate,
                RejectDuplicate,
                AllowDuplicateFailedOnly,
                TerminateIfRunning,
            ] {
                for state in ["COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"] {
                    assert_eq!(
                        will_create_impl(Some(state), reuse, conflict),
                        legacy_will_create(state, reuse),
                        "terminal prior ({state}) must ignore conflict {conflict:?} ({reuse:?})"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod active_conflict_tests {
    use super::{
        ActiveConflictBehavior, effective_active_conflict_behavior, is_active_conflict_state,
    };
    use crate::types::WorkflowIdConflictPolicy as C;
    use crate::types::WorkflowIdReusePolicy as R;

    #[test]
    fn active_states_are_the_live_and_the_migrated() {
        assert!(is_active_conflict_state("RUNNING"));
        assert!(is_active_conflict_state("PAUSED"));
        // Issue #964: a sealed source is a live run that lives on another
        // shard, and a staged copy holds the identity mid-migration. Treating
        // either as a terminal prior would let a start of the same business key
        // create a second live run.
        assert!(is_active_conflict_state("MIGRATED"));
        assert!(is_active_conflict_state("MIGRATING"));
        for other in [
            "SUSPENDED",
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
            "CONTINUED_AS_NEW",
            "TERMINATED",
        ] {
            assert!(
                !is_active_conflict_state(other),
                "{other} is not an active-conflict state"
            );
        }
    }

    #[test]
    fn explicit_conflict_overrides_every_reuse_policy() {
        for reuse in [
            R::AllowDuplicate,
            R::RejectDuplicate,
            R::AllowDuplicateFailedOnly,
            R::TerminateIfRunning,
        ] {
            assert_eq!(
                effective_active_conflict_behavior(reuse, C::Fail),
                ActiveConflictBehavior::Fail
            );
            assert_eq!(
                effective_active_conflict_behavior(reuse, C::UseExisting),
                ActiveConflictBehavior::Attach
            );
            assert_eq!(
                effective_active_conflict_behavior(reuse, C::TerminateExisting),
                ActiveConflictBehavior::Terminate
            );
        }
    }

    #[test]
    fn unspecified_maps_to_native_active_behavior() {
        assert_eq!(
            effective_active_conflict_behavior(R::AllowDuplicate, C::Unspecified),
            ActiveConflictBehavior::Attach
        );
        assert_eq!(
            effective_active_conflict_behavior(R::RejectDuplicate, C::Unspecified),
            ActiveConflictBehavior::Fail
        );
        assert_eq!(
            effective_active_conflict_behavior(R::AllowDuplicateFailedOnly, C::Unspecified),
            ActiveConflictBehavior::Attach
        );
        assert_eq!(
            effective_active_conflict_behavior(R::TerminateIfRunning, C::Unspecified),
            ActiveConflictBehavior::Terminate
        );
    }
}

#[cfg(test)]
mod resolve_by_workflow_id_tests {
    use super::{ResolvedRun, select_resolved_run};
    use crate::types::ExecutionId;
    use jiff::Timestamp;

    fn run(state: &str, minute: u32) -> ResolvedRun {
        ResolvedRun {
            exec_id: ExecutionId::new(),
            state: state.to_string(),
            started_at: at(minute),
        }
    }

    fn at(minute: u32) -> Timestamp {
        crate::time::utc_ymd_hms(2026, 1, 1, 0, minute, 0).unwrap()
    }

    #[test]
    fn empty_yields_none() {
        assert_eq!(select_resolved_run(Vec::new()), None);
    }

    #[test]
    fn single_terminal_is_returned() {
        let r = run("COMPLETED", 5);
        assert_eq!(select_resolved_run(vec![r.clone()]), Some(r));
    }

    #[test]
    fn only_active_is_returned() {
        let active = run("RUNNING", 3);
        assert_eq!(select_resolved_run(vec![active.clone()]), Some(active));
    }

    #[test]
    fn active_wins_over_terminals_regardless_of_started_at() {
        // The active run is OLDER than a terminal — it must still win (AC2).
        let active = run("RUNNING", 1);
        let newer_terminal = run("COMPLETED", 9);
        let older_terminal = run("FAILED", 2);
        let picked = select_resolved_run(vec![older_terminal, newer_terminal, active.clone()])
            .expect("some");
        assert_eq!(picked, active, "the non-terminal run wins even when older");
    }

    #[test]
    fn no_active_picks_most_recent_terminal_by_started_at() {
        let oldest = run("FAILED", 1);
        let newest = run("COMPLETED", 8);
        let middle = run("CANCELLED", 4);
        let picked = select_resolved_run(vec![oldest, newest.clone(), middle]).expect("some");
        assert_eq!(picked, newest, "most recent terminal by started_at");
    }

    #[test]
    fn paused_counts_as_active() {
        // PAUSED is a non-terminal active state (issue #383).
        let paused = run("PAUSED", 2);
        let terminal = run("COMPLETED", 7);
        let picked = select_resolved_run(vec![terminal, paused.clone()]).expect("some");
        assert_eq!(picked, paused);
    }

    #[test]
    fn sealed_states_are_terminal() {
        // CONTINUED_AS_NEW and TERMINATED are terminal (is_terminal_state), so a
        // fresh RUNNING successor must win over a sealed predecessor.
        let can = run("CONTINUED_AS_NEW", 1);
        let terminated = run("TERMINATED", 2);
        let successor = run("RUNNING", 3);
        let picked = select_resolved_run(vec![can, terminated, successor.clone()]).expect("some");
        assert_eq!(picked, successor);
    }

    #[test]
    fn two_actives_picks_most_recent_defensively() {
        // At most one active run should exist per (name,id), but if two are
        // observed across shards (writable-subset drift), pick the newest.
        let older = run("RUNNING", 1);
        let newer = run("PAUSED", 5);
        let picked = select_resolved_run(vec![older, newer.clone()]).expect("some");
        assert_eq!(picked, newer);
    }

    #[test]
    fn resolve_terminal_states_matches_is_terminal_state() {
        // The SQL filter list and the pure classification in
        // select_resolved_run both derive from crate::erase::TERMINAL_STATES.
        // So they are equal *by construction* (RESOLVE_TERMINAL_STATES is an
        // alias for that constant). This test asserts that identity plus exact
        // set equality against is_terminal_state in both directions. So a
        // future refactor that reintroduces a second literal list is caught.
        assert!(
            std::ptr::eq(
                super::RESOLVE_TERMINAL_STATES,
                crate::erase::TERMINAL_STATES
            ),
            "RESOLVE_TERMINAL_STATES must alias crate::erase::TERMINAL_STATES \
             (single source of truth)"
        );
        // Every state in the list is terminal.
        for state in super::RESOLVE_TERMINAL_STATES {
            assert!(
                crate::erase::is_terminal_state(state),
                "{state} in RESOLVE_TERMINAL_STATES must be terminal"
            );
        }
        // Every terminal state (per is_terminal_state) is in the list — the
        // reverse direction, so the two sets are exactly equal.
        for state in [
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
            "CONTINUED_AS_NEW",
            "TERMINATED",
        ] {
            assert!(
                crate::erase::is_terminal_state(state),
                "{state} must be terminal per is_terminal_state"
            );
            assert!(
                super::RESOLVE_TERMINAL_STATES.contains(&state),
                "{state} must be in RESOLVE_TERMINAL_STATES"
            );
        }
        for active in ["RUNNING", "PAUSED"] {
            assert!(
                !crate::erase::is_terminal_state(active),
                "{active} must not be terminal"
            );
            assert!(
                !super::RESOLVE_TERMINAL_STATES.contains(&active),
                "{active} must not be in RESOLVE_TERMINAL_STATES"
            );
        }
    }
}

/// Run the latest-wins supersede pass for an admission that created a fresh run
/// (issue #811).
///
/// Called from EVERY fresh-admission path inside the start transaction. These
/// are the plain `ON CONFLICT DO NOTHING` insert and all three
/// `replace_execution` arms. The arms are `ActiveConflictBehavior::Terminate`,
/// `AllowDuplicateFailedOnly` over a FAILED/CANCELLED prior, and
/// `TerminateIfRunning` over a terminal prior.
///
/// A replacement is a fresh admission too (issue #811). It seals THIS
/// `workflow_id`'s own prior. That says nothing about a *different*
/// `workflow_id` holding the same concurrency key. Skipping the pass there let a
/// `limit = 1` group retain both runs despite `cancel_running`.
///
/// A no-op (returns two empty vecs, issues zero statements) unless the request
/// declares `CancelRunning` AND resolved a concurrency key, so `Defer` starts are
/// byte-for-byte unchanged.
///
/// The caller's quota check (`enforce_quota_admission`) runs BEFORE this,
/// exactly as before issue #1228. It now gets a dry-run credit for however
/// many runs this pass is about to shed. The credit is scoped to the
/// checked quota key. It also covers their history bytes. See
/// [`crate::concurrency::dry_run_supersede_credit`]. That credit is what
/// makes a tight quota cap see the freed slot; the actual cancellation
/// stays here, unmoved.
///
/// `credited_ids` (issue #1228 review) is that same call's returned
/// credit: the exact executions it counted as shed. This pass can leave
/// one of them running instead. A candidate's own corrupted
/// `parent_close_policy`, or an unexpected `Config` error from its
/// terminal chokepoint, can make `supersede_inner` skip it. Or the
/// candidate can simply have changed state on its own. That can happen
/// between the dry run's deliberately unlocked scan and this pass's own,
/// later, independent re-scan. See `supersede_inner`'s own doc comment,
/// and [`crate::concurrency::dry_run_supersede_credit`]'s.
///
/// Either way, `enforce_quota_admission` already admitted on the
/// assumption that candidate would be gone. Fresh evidence (issue #1228
/// review): this function still runs INSIDE the same open transaction
/// that admission started. The row insert, the quota check, the
/// `WorkflowStarted` event, and the enqueued task have not committed
/// yet. So a real gap here is not a fait accompli.
///
/// When `credited_ids` and `outcome.superseded` disagree, this function
/// re-validates the SAME quota check against current usage. It uses the
/// real pass's actual outcome instead of the dry run's credit. `quota_
/// policy` and `quota_key` are `enforce_quota_admission`'s own inputs.
/// Every caller below passes them straight through. `None` for either
/// one means no policy, no cap, and so nothing to re-validate. The
/// recheck is then skipped entirely -- the same zero-overhead default
/// that call already keeps. A still-violating recheck returns
/// `QuotaExceeded`. That rolls the whole transaction back through the
/// same path an ordinary rejection already uses.
///
/// `emit_quota_supersede_credit_not_shed` still records the gap either
/// way. The rare cancellation-skip case, a corrupted
/// `parent_close_policy`, is worth alerting on. That holds even when
/// this recheck finds enough OTHER capacity freed to let the admission
/// stand.
#[cfg(feature = "db")]
#[allow(clippy::too_many_arguments)]
async fn run_latest_wins_supersede(
    conn: &mut AsyncPgConnection,
    request: &StartWorkflowParams<'_>,
    exec_id: ExecutionId,
    tx_deferred_checks: &mut Vec<(ExecutionId, String)>,
    // Issue #1197, item 2: passed on to `supersede_running_for_key`, so a
    // nested-admission residual can be counted, not just logged. A residual
    // is a key left transiently over its limit because the only over-limit
    // runs were protected in-flight admissions.
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    credited_ids: &[uuid::Uuid],
    quota_policy: Option<crate::quota::QuotaPolicy>,
    quota_key: Option<&str>,
) -> HarvestResult<(Vec<StartCancelledRun>, Vec<DeferredTriggerStart>)> {
    if !request.concurrency_on_conflict.is_cancel_running() {
        return Ok((Vec::new(), Vec::new()));
    }
    let Some(key) = request.concurrency_key.as_deref() else {
        return Ok((Vec::new(), Vec::new()));
    };

    // Every caller of this function already ran `enforce_quota_admission`
    // earlier in this same transaction. That call acquires `lock_quota_key`
    // under exactly this condition -- see its own early returns.
    // `supersede_running_for_key` needs to know whether that lock is
    // actually held. Waiting on a candidate's row lock could otherwise
    // complete an ABBA cycle against it (issue #1228 review, P1 on the
    // probe's own prior-round fix).
    let quota_lock_held = quota_policy.is_some_and(|p| p.has_any_cap()) && quota_key.is_some();
    let outcome = crate::concurrency::supersede_running_for_key(
        conn,
        request.workflow_name,
        key,
        request.concurrency_limit.unwrap_or(1),
        exec_id,
        metrics,
        quota_lock_held,
    )
    .await?;

    // Issue #1228 review: a credited id this pass did not actually shed
    // (see this function's own doc comment). Always recorded. Only
    // rejected below when the recheck finds the key still over cap.
    let shed_ids: Vec<uuid::Uuid> = outcome
        .superseded
        .iter()
        .map(|run| run.exec_id.as_uuid())
        .collect();
    let not_shed = crate::concurrency::credited_but_not_shed_count(credited_ids, &shed_ids);
    if let (Some(m), Ok(gap @ 1..)) = (metrics, u64::try_from(not_shed)) {
        crate::telemetry::emit_quota_supersede_credit_not_shed(m, request.workflow_name, gap);
    }
    if not_shed > 0 {
        // `pending_supersede: None` -- the real pass already ran above, so
        // there is nothing left to dry-run. This reloads usage and checks
        // it against `quota_policy`, exactly as the caller's own earlier
        // `enforce_quota_admission` call did. It uses the real, final
        // population instead of a credited guess.
        enforce_quota_admission(
            conn,
            quota_policy,
            quota_key,
            request.workflow_name,
            metrics,
            None,
            exec_id,
        )
        .await?;
    }

    let cancel_metrics = outcome
        .superseded
        .iter()
        .map(|run| StartCancelledRun {
            workflow_name: run.workflow_name.clone(),
            queue_name: run.queue_name.clone(),
            superseded: true,
        })
        .collect();
    tx_deferred_checks.extend(outcome.deferred_checks);
    Ok((cancel_metrics, outcome.deferred_starts))
}

/// Seal a finished prior `CONTINUED_AS_NEW` so a start can replace it.
///
/// The caller holds the row lock. The state is read again here because an
/// active prior is cancelled in the same transaction, after the caller read
/// it. Only a finished run can be sealed, and the write is a compare-and-set
/// on the state that was read.
///
/// The seal appends no event. The run's own terminal event stays last in its
/// history, so [`replaced_run_outcome`] can still name its real outcome.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the row is not in a finished state,
/// or when the compare-and-set updates no row.
async fn seal_replaced_execution(
    conn: &mut AsyncPgConnection,
    existing_id: uuid::Uuid,
) -> HarvestResult<()> {
    let current: String = harvest_workflow_executions::table
        .find(existing_id)
        .select(harvest_workflow_executions::state)
        .for_update()
        .first(conn)
        .await
        .map_err(database_error)?;
    if !REPLACEABLE_PRIOR_STATES.contains(&current.as_str()) {
        return Err(HarvestError::Config(format!(
            "workflow execution {} is {current}; a start can only replace a \
             COMPLETED, FAILED, CANCELLED or TIMED_OUT run",
            ExecutionId::from_uuid(existing_id)
        )));
    }
    let updated = diesel::update(
        harvest_workflow_executions::table
            .find(existing_id)
            .filter(harvest_workflow_executions::state.eq(&current)),
    )
    .set((
        harvest_workflow_executions::state.eq("CONTINUED_AS_NEW"),
        harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
    ))
    .execute(conn)
    .await
    .map_err(database_error)?;
    if updated == 0 {
        return Err(HarvestError::Config(format!(
            "workflow execution {} changed state while a start replaced it",
            ExecutionId::from_uuid(existing_id)
        )));
    }
    Ok(())
}

/// The finished states a start-replace may seal over.
pub(crate) const REPLACEABLE_PRIOR_STATES: &[&str] =
    &["COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"];

/// The outcome a `CONTINUED_AS_NEW` row's own history records.
///
/// A real continue-as-new ends its history with `WorkflowContinuedAsNew`.
/// A start-replace or a shard-staging vacate seals a finished run
/// `CONTINUED_AS_NEW` with no event. Its last lifecycle event is then the
/// outcome it really had. Returns `None` for a real continue-as-new, or when
/// the history names no outcome.
///
/// A workflow task timeout records `WorkflowFailed` for a `TIMED_OUT` run.
/// Its [`crate::failure::ERROR_TYPE_WORKFLOW_TASK_TIMED_OUT`] type makes such
/// a run read back as `TIMED_OUT`. A history written before that type existed
/// reads back as `FAILED`.
#[must_use]
pub fn replaced_run_outcome(events: &[WorkflowEvent]) -> Option<&'static str> {
    events.iter().rev().find_map(|event| match event {
        WorkflowEvent::WorkflowContinuedAsNew { .. }
        | WorkflowEvent::WorkflowResetTerminated { .. } => Some(None),
        WorkflowEvent::WorkflowCompleted { .. } => Some(Some("COMPLETED")),
        WorkflowEvent::WorkflowFailed { error_type, .. }
            if error_type.as_deref()
                == Some(crate::failure::ERROR_TYPE_WORKFLOW_TASK_TIMED_OUT) =>
        {
            Some(Some("TIMED_OUT"))
        }
        WorkflowEvent::WorkflowFailed { .. } => Some(Some("FAILED")),
        WorkflowEvent::WorkflowCancelled { .. } => Some(Some("CANCELLED")),
        WorkflowEvent::WorkflowExecutionTimedOut { .. } => Some(Some("TIMED_OUT")),
        _ => None,
    })?
}

/// The state a result reader reports for a row in `state`.
///
/// A `CONTINUED_AS_NEW` row reports its [`replaced_run_outcome`] when it has
/// one. Every other state reports itself. A value the schema does not allow
/// reports `UNKNOWN`, which the caller treats as not yet terminal.
async fn reported_outcome_state(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    state: &str,
) -> HarvestResult<&'static str> {
    if state == "CONTINUED_AS_NEW"
        && let Some(outcome) = replaced_run_outcome_state(conn, exec_id).await?
    {
        return Ok(outcome);
    }
    Ok(crate::lifecycle::WorkflowState::from_db(state).map_or("UNKNOWN", |s| s.as_str()))
}

/// Load `exec_id`'s history and apply [`replaced_run_outcome`] to it.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the history cannot be read.
pub async fn replaced_run_outcome_state(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Option<&'static str>> {
    let history = store::load_history_undecoded(conn, exec_id).await?;
    Ok(replaced_run_outcome(&history.events))
}

/// Seal `existing` as `CONTINUED_AS_NEW` and insert `new_row` as a fresh run.
///
/// The seal releases the partial unique index slot. The new row gets its own
/// `WorkflowStarted` event and task queue entry.
#[allow(clippy::too_many_arguments)]
async fn replace_execution(
    conn: &mut AsyncPgConnection,
    existing: WorkflowExecution,
    new_row: &NewWorkflowExecution<'_>,
    enqueue: &EnqueueParams,
    new_exec_id: ExecutionId,
    request: &StartWorkflowParams<'_>,
    now: jiff::Timestamp,
    quota_policy: Option<crate::quota::QuotaPolicy>,
    quota_key: Option<&str>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    // Issue #1243: `WorkflowStarted.input`/`last_completion_result` are
    // payload-bearing, so this write encodes under the configured registry.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(
    StartedWorkflowExecution,
    Vec<DeferredTriggerStart>,
    Vec<uuid::Uuid>,
)> {
    if request.start_at.is_some_and(|sa| sa < now) {
        return Err(HarvestError::Config(
            "Requested start_at is in the past".to_string(),
        ));
    }

    // Seal the prior execution row as CONTINUED_AS_NEW. That removes it from
    // the partial unique index scope (WHERE state NOT IN sealed states). The
    // new row then inserts without violating the constraint.
    //
    // A MIGRATED seal is the one exception (issue #1317). Only
    // `TerminateIfRunning` can reach this function with `existing.state ==
    // "MIGRATED"`, and only once its live copy is observed terminal (the
    // caller's `seal_observed_terminal` gate). Overwriting `state` here
    // would defeat retention's and erasure's protection of the forwarding
    // pointer, both keyed on `state = 'MIGRATED'` exactly. The active
    // partial index already excludes an observed-terminal seal via
    // `migrated_run_terminal_at IS NULL`. So this row is already outside
    // the uniqueness scope without touching its state at all.
    //
    // Nothing continued this run, so readers must still report its real
    // outcome. See `replaced_run_outcome`.
    if existing.state != "MIGRATED" {
        seal_replaced_execution(conn, existing.id).await?;
    }

    let new_execution = diesel::insert_into(harvest_workflow_executions::table)
        .values(new_row)
        .returning(WorkflowExecution::as_returning())
        .get_result(conn)
        .await
        .map_err(database_error)?;

    if request.max_workflow_input_bytes > 0 {
        let observed = serde_json::to_string(&request.input).map_or(0, |s| s.len() as u64);
        if observed > request.max_workflow_input_bytes {
            return Err(crate::error::HarvestError::PayloadTooLarge {
                kind: crate::error::PayloadKind::WorkflowInput,
                observed_bytes: observed,
                cap_bytes: request.max_workflow_input_bytes,
                workflow_type: request.workflow_name.to_string(),
                activity_name: None,
            });
        }
    }
    // Enforce the declared per-tenant resource quota (issue #946) on this
    // replacement admission too. `replace_execution` is a SECOND
    // row-creation path, reached by `AllowDuplicateFailedOnly`,
    // `TerminateIfRunning`, and a conflict-driven `Terminate`. Without this,
    // a caller could loop one of those reuse policies against a stable
    // `workflow_id`. That would accumulate unbounded active
    // executions/history/DLQ rows for a key well past its declared cap.
    // `existing` is already sealed above (CONTINUED_AS_NEW) when this runs.
    // So it contributes zero to `active_executions`. No double-adjustment is
    // needed beyond what `enforce_quota_admission` already does for the
    // just-inserted row.
    //
    // A `cancel_running` replacement can ALSO need the dry-run credit
    // (issue #1228). A DIFFERENT `workflow_id` can already
    // occupy the same concurrency key. Every caller of this function runs
    // `run_latest_wins_supersede` right after it returns, which would shed
    // that incumbent. Built the same way as the fresh-insert path's, using
    // this replacement's own new row as `self_exec_id`.
    let pending_supersede = if request.concurrency_on_conflict.is_cancel_running()
        && let Some(concurrency_key) = request.concurrency_key.as_deref()
        && quota_policy.is_some_and(|p| p.has_any_cap())
        && quota_key.is_some()
    {
        Some(PendingSupersede {
            concurrency_key,
            concurrency_limit: request.concurrency_limit.unwrap_or(1),
            self_exec_id: new_exec_id,
        })
    } else {
        None
    };
    let credited_ids = enforce_quota_admission(
        conn,
        quota_policy,
        quota_key,
        request.workflow_name,
        metrics,
        pending_supersede,
        new_exec_id,
    )
    .await?;
    let start_timestamp = if request
        .delay
        .is_some_and(|d| d > jiff::SignedDuration::ZERO)
        || request.start_at.is_some()
    {
        enqueue.scheduled_at
    } else {
        Timestamp::now()
    };
    // Resolve scheduled carryover on the replacement path too (issue #488). A reuse
    // policy that replaces a prior row still carries schedule_id/scheduled_for, e.g.
    // AllowDuplicateFailedOnly retrying a failed scheduled slot, or TerminateIfRunning.
    // So the rerun (and any continue-as-new fork from it) must see the previous fire's
    // carryover. It must not behave like a first scheduled run.
    let (carryover_result, carryover_error) = if let Some(sched_id) = request.schedule_id {
        resolve_carryover(
            conn,
            sched_id,
            new_exec_id.as_uuid(),
            request.scheduled_for,
            codecs,
        )
        .await?
    } else {
        (None, None)
    };
    let started_event = WorkflowEvent::WorkflowStarted {
        input: request.input.to_value(),
        timestamp: start_timestamp,
        last_completion_result: carryover_result,
        last_error: carryover_error,
        scheduled_time: request.scheduled_for,
    };
    store::append_events_with_codecs(conn, new_exec_id, &[started_event], 0, codecs).await?;
    queue::enqueue(conn, enqueue).await?;

    Ok((
        StartedWorkflowExecution::from_row(new_execution, true),
        Vec::new(),
        credited_ids,
    ))
}

/// Inline cancellation for the `TerminateIfRunning` race condition where a
/// RUNNING row appears inside the start transaction despite the pre-check.
/// Appends a `WorkflowCancelled` event, transitions to CANCELLED, and fails
/// open tasks — all within the caller's transaction.
async fn inline_cancel(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    deferred_checks: &mut Vec<(ExecutionId, String)>,
    // Issue #1243: `WorkflowCancelled.reason` is a plain string, never a
    // payload-bearing field. Every write still takes the configured registry
    // uniformly. No call site needs a payload/no-payload judgement call.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Vec<DeferredTriggerStart>> {
    let reason = "terminated to start new execution";
    // Undecoded: this reads `next_event_id` only (see the loader's docs).
    let history = store::load_history_undecoded(conn, exec_id).await?;
    store::append_events_with_codecs(
        conn,
        exec_id,
        &[WorkflowEvent::WorkflowCancelled {
            reason: reason.to_string(),
        }],
        history.next_event_id,
        codecs,
    )
    .await?;
    let updated = diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .set((
            harvest_workflow_executions::state.eq("CANCELLED"),
            harvest_workflow_executions::error.eq(Some(reason)),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            // Clear active-pause metadata when a paused prior run is sealed (#383).
            harvest_workflow_executions::paused_at.eq(None::<crate::time::sql::SqlTimestamp>),
            harvest_workflow_executions::pause_reason.eq(None::<String>),
            harvest_workflow_executions::pause_actor.eq(None::<String>),
        ))
        .execute(conn)
        .await
        .map_err(database_error)?;
    // The event above is already appended. A run that is not open must not
    // keep a cancel event that its state does not match, so roll back.
    if updated == 0 {
        return Err(HarvestError::Config(format!(
            "workflow execution {exec_id} is no longer running"
        )));
    }
    queue::fail_open_tasks_for_execution(conn, exec_id, &format!("workflow cancelled: {reason}"))
        .await?;
    let (mut deferred, closed_children) =
        Box::pin(apply_parent_close_cascade(conn, exec_id, codecs)).await?;
    // Issue #1197, item 1: this path never threads a metrics recorder. So the
    // plain wrapper's own throwaway collector is already correct here. No
    // collecting variant is needed, since there is nothing to collect.
    let triggers = crate::completion_trigger::evaluate_triggers_for_execution_with_codecs(
        conn,
        exec_id,
        crate::completion_trigger::TerminalState::Cancelled,
        None,
        codecs,
    )
    .await?;
    deferred.extend(triggers);

    let workflow_name = if let Ok(exec) = load_execution(conn, exec_id).await {
        exec.workflow_name
    } else {
        String::new()
    };
    if !workflow_name.is_empty() {
        deferred_checks.push((exec_id, workflow_name));
    }
    deferred_checks.extend(closed_children);

    Ok(deferred)
}

/// Notify an **awaited** parent that one of its children reached a terminal
/// state out-of-band (operator cancel/terminate), waking the parked parent.
///
/// When a parent blocks on `spawn_child_workflow().await`, the child's terminal
/// transition is normally propagated to the parent by the worker
/// (`wake_parent_for_child_failure`). Operator cancel/terminate seal the child
/// directly, bypassing the worker, so without this the parent parks forever.
///
/// Only **awaited** children are handled here (`parent_id` set,
/// `parent_close_policy` NULL). **Detached** children (policy set) are the
/// responsibility of the `apply_parent_close_cascade` parent→child path, so
/// this skips them. There is no `ChildWorkflowCancelled` event variant. So a
/// cancel and a terminate both surface to the parent as `ChildWorkflowFailed`
/// (the child-await resolves `Err`). That matches the worker failure path and
/// adds no new event variant.
///
/// # Shard scope (issue #956)
///
/// This appends on the **child's** connection, so it only reaches a parent that
/// lives on the child's own shard. That was universally true before cross-shard
/// child placement; it is now the common case rather than an invariant. A
/// cross-shard child's parent row is simply absent from this connection. So the
/// `parent_state` lookup below returns `None` and this function correctly does
/// nothing. The cross-shard relay (`cross_shard_child::deliver_terminal`) owes
/// the wake. It pulls the child's terminal state and appends on the *parent's*
/// shard. That handoff is by construction, not by luck. The relay polls a
/// durable row on the parent's shard and does not depend on this path having
/// run.
async fn notify_awaited_parent_of_child_terminal(
    conn: &mut AsyncPgConnection,
    child_exec_id: ExecutionId,
    execution: &WorkflowExecution,
    error: String,
    // Issue #1243: `error` here is always the engine's own untyped reason
    // string, never a payload field. Every `append_single_event` call site
    // still takes the configured registry uniformly.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    if let Some(parent_uuid) = execution.parent_id
        && execution.parent_close_policy.is_none()
    {
        let parent_exec_id = ExecutionId::from_uuid(parent_uuid);
        // Lock the parent row and skip the wake if it is already terminal (or
        // gone). An awaited child can outlive its parent, e.g. when the parent
        // hit its execution timeout while the child kept running. Appending a
        // command-consumable `ChildWorkflowFailed` after the parent's own
        // terminal event would add replay-visible history past closure. The
        // `FOR UPDATE` lock serializes against a concurrent parent termination,
        // which holds the same row lock. So this either observes the parent
        // terminal here and skips, or appends before it seals and the parent
        // consumes the event.
        let parent_state: Option<String> = harvest_workflow_executions::table
            .find(parent_exec_id.as_uuid())
            .select(harvest_workflow_executions::state)
            .for_update()
            .first(conn)
            .await
            .optional()
            .map_err(database_error)?;
        if matches!(parent_state, Some(state) if !crate::erase::is_terminal_state(&state)) {
            // Issue #779: order any DUE child-timeout deadline BEFORE the
            // child terminal (mirrors worker::wake_parent_for_child_completion/
            // _failure). So an over-deadline child that is operator-CANCELLED or
            // -TERMINATED resolves the parent's `spawn_child_workflow_timeout` to
            // the timeout branch (None), not Err. The parent row is already
            // locked FOR UPDATE above. `materialize_due_child_timeout_deadlines`
            // re-locks it (a same-transaction no-op) *before* it takes the due
            // timers FOR UPDATE. That is the unified execution-row → timer lock
            // order (see its convention comment, issue #779). So this operator
            // path and the worker-wake/child-timeout paths cannot ABBA against
            // each other on the same overdue parent. It then appends
            // `TimerFired` under the same parent-row MAX(event_id) discipline as
            // the child terminal below, so the deadline is ordered first.
            crate::worker::materialize_due_child_timeout_deadlines(conn, parent_exec_id).await?;
            store::append_single_event_with_codecs(
                conn,
                parent_exec_id,
                WorkflowEvent::child_workflow_failed(child_exec_id, error),
                codecs,
            )
            .await?;
            queue::wake_workflow_task(conn, parent_exec_id).await?;
        }
    }
    Ok(())
}

/// Cancel a running workflow execution, returning the deferred completion-trigger
/// starts to the caller **without spawning them** (and without recording the
/// terminal metric).
///
/// This is the building block for callers that run the cancellation inside a
/// larger outer transaction (the external-cancel inline persist and outbox
/// paths). The `DeferredTriggerStart`s must only be spawned *after* that outer
/// transaction commits. Otherwise trigger workflows could start for a
/// cancellation that later rolls back (issue #492). The plain
/// [`cancel_workflow_execution`] wrapper spawns them and records the metric
/// itself for the common standalone case.
///
/// # Errors
///
/// Same as [`cancel_workflow_execution`].
///
/// An open non-cancellable block defers the cancel (issue #1984). See
/// [`CancelledWorkflowExecution::deferred`].
pub async fn cancel_workflow_execution_collect(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    // issue #1197, item 2: threaded into this cancellation's own
    // completion-trigger evaluation below. A nested self-referential admission
    // recursing off of THIS cancel then sees the real caller-supplied recorder.
    // It does not fall back to the process-global one. `None` at every call
    // site that never had a recorder in scope.
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> HarvestResult<CancelCollected> {
    cancel_workflow_execution_collect_mode(conn, exec_id, reason, metrics, true).await
}

/// The result of [`cancel_workflow_execution_collect`]: the cancel, the
/// deferred starts, the handler checks and the terminal metric labels.
pub type CancelCollected = (
    CancelledWorkflowExecution,
    Vec<DeferredTriggerStart>,
    Vec<(ExecutionId, String)>,
    Option<(String, String)>,
);

/// [`cancel_workflow_execution_collect`] that an open non-cancellable block
/// does not defer (issue #1984).
///
/// For a caller that must end the run now: a start policy that replaces the
/// running execution.
///
/// # Errors
///
/// Same as [`cancel_workflow_execution`].
pub async fn cancel_workflow_execution_collect_now(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> HarvestResult<CancelCollected> {
    cancel_workflow_execution_collect_mode(conn, exec_id, reason, metrics, false).await
}

/// Complete a deferred cancel when no non-cancellable block is open
/// (issue #1984).
///
/// The worker calls this inside a decision transaction that closed a block.
/// Returns `None` when no cancel is pending or a block is still open.
///
/// # Errors
///
/// Same as [`cancel_workflow_execution`].
pub(crate) async fn complete_deferred_cancel(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> HarvestResult<Option<CancelCollected>> {
    let history = store::load_history_undecoded(conn, exec_id).await?;
    let state = DeferredCancelState::of(&history.events);
    match state.requested {
        Some(reason) if state.open_blocks == 0 => {
            cancel_workflow_execution_collect_mode(conn, exec_id, &reason, metrics, true)
                .await
                .map(Some)
        }
        _ => Ok(None),
    }
}

/// Defer a cancel while the run has an open non-cancellable block
/// (issue #1984).
///
/// The first request is recorded as `WorkflowCancelRequested`, and a later
/// request adds nothing. State and tasks stay as they are. A paused run
/// cannot close its block, so its cancel is not deferred. Returns the reason
/// that the deferred cancel will apply, or `None` when the cancel goes ahead.
async fn defer_cancel_for_open_block(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    state: &str,
    history: &store::EventHistory,
    reason: &str,
) -> HarvestResult<Option<String>> {
    if state != "RUNNING" {
        return Ok(None);
    }
    let pending = DeferredCancelState::of(&history.events);
    if pending.open_blocks == 0 {
        return Ok(None);
    }
    if let Some(first) = pending.requested {
        return Ok(Some(first));
    }
    store::append_events_with_codecs(
        conn,
        exec_id,
        &[WorkflowEvent::WorkflowCancelRequested {
            reason: reason.to_string(),
        }],
        history.next_event_id,
        &crate::store::DEFAULT_PAYLOAD_CODECS,
    )
    .await?;
    Ok(Some(reason.to_string()))
}

#[allow(clippy::too_many_lines)]
async fn cancel_workflow_execution_collect_mode(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    defer_for_open_blocks: bool,
) -> HarvestResult<CancelCollected> {
    let reason = reason.trim();
    let reason = if reason.is_empty() {
        "workflow cancellation requested".to_string()
    } else {
        reason.to_string()
    };

    let (cancel_result, deferred_starts, closed_children) =
        Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
            let execution = harvest_workflow_executions::table
                .find(exec_id.as_uuid())
                .select(WorkflowExecution::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(database_error)?
                .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?;

            // Cancellation beats pause (issue #383): a PAUSED execution
            // is cancellable just like a RUNNING one; the transition to
            // CANCELLED clears the pending pause record below.
            let prior_state = execution.state.clone();
            match execution.state.as_str() {
                "RUNNING" | "PAUSED" => {}
                "CANCELLED" => {
                    return Ok((
                        CancelledWorkflowExecution::idempotent(exec_id, execution),
                        Vec::new(),
                        Vec::new(),
                    ));
                }
                // A rebalanced seal is NOT a terminal prior (issue #964). The
                // run is alive on another shard. So answering `Config("already
                // terminal")` here would be a lie with teeth. The cancel
                // outbox maps that error to `ExternalCancelDelivered`. It
                // records a delivered cancellation in the sender's history for
                // a workflow that goes on running, never retrying.
                //
                // Every caller is supposed to have resolved the residence
                // before reaching this shard, so landing here means the
                // resolution failed or was skipped. A retryable
                // `ShardUnavailable` leaves the delivery pending, which is the
                // only safe answer for a cancel that has not happened.
                state @ ("MIGRATED" | "MIGRATING") => {
                    return Err(HarvestError::ShardUnavailable {
                        shard_id: execution.migrated_to_shard.unwrap_or(execution.shard_id),
                        reason: format!(
                            "workflow execution {exec_id} was rebalanced onto another \
                             shard (state {state}); this row is a forwarding seal, not \
                             the live run, so the cancellation is left pending rather \
                             than reported as delivered"
                        ),
                    });
                }
                state => {
                    return Err(HarvestError::Config(format!(
                        "workflow execution {exec_id} is already terminal ({state})"
                    )));
                }
            }

            // Undecoded: this reads `next_event_id` and the marker names only
            // (see the loader's docs). Payload codecs never encode those.
            let history = store::load_history_undecoded(conn, exec_id).await?;

            // Issue #1984: an open non-cancellable block defers the cancel.
            if defer_for_open_blocks
                && let Some(applied) =
                    defer_cancel_for_open_block(conn, exec_id, &execution.state, &history, &reason)
                        .await?
            {
                return Ok((
                    CancelledWorkflowExecution::deferred(exec_id, execution, applied),
                    Vec::new(),
                    Vec::new(),
                ));
            }

            let deleted_pending = diesel::delete(
                crate::schema::harvest_task_queue::table
                    .filter(
                        crate::schema::harvest_task_queue::workflow_exec_id
                            .eq(Some(exec_id.as_uuid())),
                    )
                    .filter(crate::row_guard::row_guard(
                        diesel::BoolExpressionMethods::and(
                            crate::schema::harvest_task_queue::task_type.eq("workflow"),
                            crate::schema::harvest_task_queue::state.eq("PENDING"),
                        ),
                    ))
                    .filter(
                        crate::schema::harvest_task_queue::scheduled_at
                            .gt(Timestamp::now().to_diesel()),
                    ),
            )
            .execute(conn)
            .await
            .map_err(database_error)?;

            store::append_events(
                conn,
                exec_id,
                &[WorkflowEvent::WorkflowCancelled {
                    reason: reason.clone(),
                }],
                history.next_event_id,
            )
            .await?;

            let completed_at = Timestamp::now();
            // Mirror resume_workflow_execution: if this execution was PAUSED,
            // push sla_deadline_at forward by the pause span. So the SLA scanner
            // does not record a false breach for time spent paused before cancel
            // (issue #383 × #487). Only extend a deadline that was still ahead
            // when the pause began. A deadline already elapsed while RUNNING
            // stays in the past, so the scanner still observes its breach.
            let new_sla_deadline_at = if prior_state == "PAUSED" {
                execution
                    .sla_deadline_at
                    .map(|d| shift_sla_for_pause(d, execution.paused_at, completed_at))
            } else {
                execution.sla_deadline_at
            };
            let updated =
                diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
                    .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
                    .set((
                        harvest_workflow_executions::state.eq("CANCELLED"),
                        harvest_workflow_executions::output.eq(None::<serde_json::Value>),
                        harvest_workflow_executions::error.eq(Some(reason.clone())),
                        harvest_workflow_executions::completed_at
                            .eq(Some(completed_at).to_diesel()),
                        SetExt(
                            harvest_workflow_executions_ext::sla_deadline_at
                                .eq(new_sla_deadline_at.to_diesel()),
                        ),
                        // Cancellation wins: clear the pending pause record.
                        harvest_workflow_executions::paused_at
                            .eq(None::<crate::time::sql::SqlTimestamp>),
                        harvest_workflow_executions::pause_reason.eq(None::<String>),
                        harvest_workflow_executions::pause_actor.eq(None::<String>),
                    ))
                    .execute(conn)
                    .await
                    .map_err(database_error)?;

            if updated == 0 {
                return Err(HarvestError::Config(format!(
                    "workflow execution {exec_id} is no longer running"
                )));
            }

            let failed_task_count = queue::fail_open_tasks_for_execution(
                conn,
                exec_id,
                &format!("workflow cancelled: {reason}"),
            )
            .await?;

            let total_failed_or_deleted = deleted_pending + failed_task_count;
            // Wake a parent blocked on this child's await (#787): cancelling
            // an awaited child out-of-band must surface to the parent.
            // Issue #1243: neither write below carries a payload-bearing
            // field (a plain reason string and a cascade bookkeeping event).
            // `cancel_workflow_execution_collect` is a public entry point
            // with no configured registry threaded through its many external
            // callers. The identity registry is exact here, not a shortcut.
            notify_awaited_parent_of_child_terminal(
                conn,
                exec_id,
                &execution,
                format!("child workflow cancelled: {reason}"),
                &crate::store::DEFAULT_PAYLOAD_CODECS,
            )
            .await?;
            let (mut deferred, closed_children) =
                apply_parent_close_cascade(conn, exec_id, &crate::store::DEFAULT_PAYLOAD_CODECS)
                    .await?;
            // issue #1197, item 1: the plain wrapper's throwaway collector still
            // discards this evaluation's own supersede/cancel metrics. In the
            // common case this transaction is a nested SAVEPOINT from the
            // caller's perspective, so nothing here could safely emit
            // post-commit anyway. But `metrics`, when the caller has one, is
            // passed through rather than hardcoded to `None` (issue #1197, item
            // 2). A nested self-referential admission that this cancellation's
            // own trigger evaluation recurses into then sees the real recorder.
            // It does not fall back to the process-global one.
            // Issue #1243: a completion trigger fired here can start a new
            // workflow. Its `WorkflowStarted.input` is payload-bearing, but
            // `cancel_workflow_execution_collect` has no configured registry
            // threaded through its many external callers. See the "known
            // residual gap" note in `docs/operations/codec-key-rotation.md`.
            let triggers = crate::completion_trigger::evaluate_triggers_for_execution_with_codecs(
                conn,
                exec_id,
                crate::completion_trigger::TerminalState::Cancelled,
                metrics,
                &crate::store::DEFAULT_PAYLOAD_CODECS,
            )
            .await?;
            deferred.extend(triggers);

            Ok((
                CancelledWorkflowExecution::newly_cancelled(
                    exec_id,
                    "CANCELLED",
                    reason,
                    total_failed_or_deleted,
                    execution.workflow_name.clone(),
                    execution.queue_name.clone(),
                    prior_state,
                ),
                deferred,
                closed_children,
            ))
        }))
        .await?;

    let mut deferred_checks = Vec::new();
    let cancel_metrics = if cancel_result.newly_cancelled {
        deferred_checks.push((exec_id, cancel_result.workflow_name.clone()));
        Some((
            cancel_result.workflow_name.clone(),
            cancel_result.queue_name.clone(),
        ))
    } else {
        None
    };
    deferred_checks.extend(closed_children);

    Ok((
        cancel_result,
        deferred_starts,
        deferred_checks,
        cancel_metrics,
    ))
}

/// Cancel a running workflow execution.
///
/// Cancellation is a durable terminal transition. It appends a
/// `WorkflowCancelled` event, marks the execution `CANCELLED`, and fails every
/// pending or running task of the execution. Repeating the same operation
/// against an already-cancelled execution is idempotent and does not append
/// another event.
///
/// Completion-trigger / parent-close-cascade follow-up starts are spawned after
/// the cancellation transaction commits, and the terminal metric is recorded.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist,
/// [`HarvestError::Config`] when the execution is already terminal for another
/// reason, and [`HarvestError::Database`] for persistence failures.
pub async fn cancel_workflow_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<CancelledWorkflowExecution> {
    let (cancel_result, deferred_starts, deferred_checks, deferred_terminal) =
        cancel_workflow_execution_collect(conn, exec_id, reason, Some(metrics)).await?;

    let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, Some(metrics)).await;
    if let Some((workflow_name, queue_name)) = deferred_terminal {
        crate::telemetry::emit_workflow_terminal(
            metrics,
            &workflow_name,
            &queue_name,
            crate::telemetry::WorkflowStatus::Cancelled,
        );
    }

    for start in deferred_starts {
        start.spawn();
    }

    Ok(cancel_result)
}

// ── Logical-handle routing across the workflow-level retry chain (#843) ────

/// Upper bound on how far [`resolve_live_attempt`] walks the workflow-level
/// retry chain (issue #523).
///
/// A cycle is impossible by construction, because every retry is inserted with
/// a fresh `exec_id`. So this is a defensive backstop, not a correctness
/// dependency.
/// It sits far above any realistic `max_attempts` for *workflow-level* retry,
/// where each attempt is a whole fresh execution.
///
/// The bound is **not** an enforced invariant. [`crate::policy::RetryPolicy`]
/// accepts an arbitrary `u32` `max_attempts`, and the builder's
/// `max_workflow_attempts` ceiling is optional. So a chain deeper than this is
/// expressible. Exhausting the walk is therefore treated as a pathological
/// chain and **fails closed** with [`HarvestError::RetryChainMaxDepthExceeded`].
/// It does not return the deepest row reached. That row may itself be `FAILED`
/// with a live successor beyond the bound. Returning it would silently route
/// every routed operation to a stale attempt: the exact bug issue #843 fixes.
pub const RETRY_CHAIN_MAX_DEPTH: usize = 256;

/// Bound on how many times a mutating operation is re-driven when the retry
/// chain advanced underneath it (see [`redrive_target`]).
///
/// Each re-drive strictly descends the chain, so the walk terminates well
/// before this bound. The bound exists only so a pathological database state
/// can never spin an operator request forever.
pub const RETRY_CHAIN_MAX_REDRIVES: usize = RETRY_CHAIN_MAX_DEPTH;

/// Follow the workflow-level retry chain (issue #523) from `exec_id` to the
/// **live attempt** and return it.
///
/// While the current row is `FAILED` *and* a successor with
/// `retry_of_exec_id = id` exists, advance to that successor; otherwise stop.
/// The returned execution is therefore:
///
/// * the row itself, for any non-`FAILED` state (including a live `RUNNING` or
///   `PAUSED` run, and every non-retry workflow) — a strict no-op;
/// * the row itself, for a `FAILED` run whose failure is the chain's final
///   outcome (no retry was scheduled), so post-mortem operations still target
///   it;
/// * otherwise the deepest (most recent) attempt.
///
/// **There is no window in which the chain has no execution row.** The retry
/// successor is inserted in the *same transaction* that seals the predecessor
/// `FAILED` and appends `WorkflowRetryScheduled`. So an external reader either
/// sees the predecessor still live, or sees it `FAILED` with its successor
/// already present. The successor's *task* may still be delayed (a queued
/// retry), but the row it routes to always exists.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when `exec_id` does not exist,
/// [`HarvestError::Database`] for query failures, and
/// [`HarvestError::RetryChainMaxDepthExceeded`] when the chain exceeds [`RETRY_CHAIN_MAX_DEPTH`]
/// (fail-closed — see that constant).
///
/// `pool`/`held_shard` name the shard `conn` is already checked out from.
/// That lets a hop which has itself been rebalanced be followed to its live
/// shard (issue #1596). See [`walk_retry_chain`] for why that residence check
/// exists.
///
/// Also returns the shard the live attempt actually lives on (issue #1596),
/// which can differ from `held_shard`. `conn` itself is not moved. A caller
/// that runs any follow-up query against the returned execution must first
/// [`crate::shard_rebalance::bind_to_shard`] using this shard. It must not
/// reuse `conn` unconditionally. Otherwise a follow-up against a live
/// attempt that hopped shards silently runs against the wrong database.
/// That is exactly the class of bug this whole primitive exists to close.
pub async fn resolve_live_attempt(
    conn: &mut AsyncPgConnection,
    pool: &ShardedDbPool,
    held_shard: ShardId,
    exec_id: ExecutionId,
) -> HarvestResult<(WorkflowExecution, ShardId)> {
    let mut chain = walk_retry_chain(conn, pool, held_shard, exec_id).await?;
    chain
        .pop()
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
}

/// Walk the workflow-level retry chain (issue #523) from `exec_id`.
///
/// Returns every attempt in walk order: `exec_id` itself at index 0, the live
/// attempt last. A workflow that never retried yields a one-element vector.
///
/// This is the shared primitive behind [`resolve_live_attempt`] (which takes
/// the last element) and [`retry_chain_ids`]. It costs exactly the same number
/// of row loads the plain resolve already performed. The walk had to load
/// every intermediate row anyway to read its `state`.
///
/// # Residence, not just origin (issue #1596)
///
/// A retry successor is minted on its predecessor's shard. Nothing stops it
/// from being rebalanced away afterwards. Shard rebalancing (issue #964)
/// moves any quiescent execution, and a parked retry successor qualifies
/// like any other. `conn`/`held_shard` are only ever resolved for `exec_id`
/// as the CALLER understands its residence, typically its origin shard.
///
/// Reading a later hop on that same connection would find whatever row
/// physically exists there. After a rebalance, that is the origin shard's
/// sealed `MIGRATED` stub, not the live copy. `"MIGRATED" != "FAILED"`. The
/// old walk stopped right there and returned the stub as the live attempt.
/// That is silently wrong for every consumer, `load_effective_execution`
/// above all. A result waiter would poll a nonterminal seal forever. A
/// listener rebind would keep watching the wrong execution.
///
/// This holds for `exec_id` itself, the walk's seed, exactly as much as it
/// holds for a later retry hop (issue #1596 follow-up review, comment
/// 4053840606). The addressed execution can have been migrated
/// independent of any retry of its own. A caller's `conn` is typically
/// resolved for its origin shard alone, with no reason to know about a
/// migration. Reading the seed there first, before any hop check ever
/// runs, would see the same stale `MIGRATED` stub and stop the walk before
/// it starts. The seed's own residence is therefore resolved first, via
/// the same [`crate::shard_rebalance::resolve_execution_shard_holding`]
/// every later hop uses.
///
/// So every hop's residence is resolved before its state is trusted, via
/// [`crate::shard_rebalance::resolve_execution_shard_holding`]. A hop that
/// lands on the connection already in hand costs nothing extra. Only a hop
/// that has actually moved pays for a fresh checkout.
///
/// Every checkout past the seed is guarded by
/// [`crate::shard_rebalance::forwarding_hop_conflict`]. It checks both
/// `held_shard` (the caller's own connection, held for this whole call) and
/// the walk's own previous hop. This mirrors
/// [`crate::shard_rebalance::live_copy_is_terminal`]'s identical discipline.
/// Otherwise a hop landing back on either one could deadlock a
/// pool-size-one shard against a connection this call already holds open.
/// The seed's own checkout needs no such guard: it is the walk's first
/// read, so no other hop's connection is open yet to alias.
///
/// Each row is paired with the shard it was actually read from (issue #1596
/// follow-up review, comment 4052389744). That shard is not necessarily
/// `held_shard`, once a hop has moved, or even for the seed itself, once
/// its own migration is resolved. A caller that must act on a specific
/// element needs that element's own shard. [`retry_chain_ids`]'s own
/// consumers sometimes must act on an element other than the last one. Use
/// [`crate::shard_rebalance::bind_to_shard`] before running any follow-up
/// query against it. No index is guaranteed to sit on `conn`'s own shard.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when `exec_id` does not exist.
/// Returns [`HarvestError::Database`] for query failures. Returns
/// [`HarvestError::RetryChainMaxDepthExceeded`] when the chain exceeds
/// [`RETRY_CHAIN_MAX_DEPTH`] (see the fail-closed rationale on that
/// constant). Returns [`HarvestError::ShardUnavailable`] when a hop's live
/// shard cannot be reached from this node, or would deadlock a connection
/// already held.
pub async fn walk_retry_chain(
    conn: &mut AsyncPgConnection,
    pool: &ShardedDbPool,
    held_shard: ShardId,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<(WorkflowExecution, ShardId)>> {
    // Tracks which connection is actually being read right now. It stays the
    // caller's own `conn` until a hop moves off `held_shard`, then switches
    // to this walk's own checked-out connection. Reusing `conn` for as long
    // as possible keeps the common, never-rebalanced case free of any extra
    // checkout.
    enum ActiveConn<'a> {
        Held(&'a mut AsyncPgConnection),
        Owned(Box<crate::replication::FencedConn>),
    }
    impl ActiveConn<'_> {
        fn as_mut(&mut self) -> &mut AsyncPgConnection {
            match self {
                Self::Held(conn) => conn,
                Self::Owned(conn) => conn,
            }
        }
    }

    let mut active = ActiveConn::Held(conn);
    let mut current_shard = held_shard;

    // Resolve the SEED's own residence before trusting its state, exactly
    // as every later hop already does below (issue #1596 follow-up
    // review, comment 4053840606). The addressed execution can itself
    // have been migrated, independent of any retry. Reading it on
    // `held_shard` alone would then see the origin-side `MIGRATED` seal.
    // `"MIGRATED" != "FAILED"` stops the walk immediately, before it ever
    // reaches the seed's own retry successor on its new shard.
    //
    // No [`crate::shard_rebalance::forwarding_hop_conflict`] check is
    // needed here, unlike every later hop. This is the walk's very first
    // read. `held_shard` is the only connection held so far. It is also
    // the reference point a move away from it is compared against, so
    // aliasing it is not possible yet.
    let seed_shard = crate::shard_rebalance::resolve_execution_shard_holding(
        active.as_mut(),
        pool,
        exec_id,
        held_shard,
    )
    .await?;
    if seed_shard != held_shard && !pool.same_physical_pool(seed_shard, held_shard) {
        active = ActiveConn::Owned(Box::new(
            crate::shard_rebalance::conn_for_shard(pool, seed_shard).await?,
        ));
        current_shard = seed_shard;
    }
    let mut chain = vec![(
        load_execution_row(active.as_mut(), exec_id).await?,
        current_shard,
    )];
    for _ in 0..RETRY_CHAIN_MAX_DEPTH {
        let (current_id, current_failed) = {
            #[expect(clippy::expect_used, reason = "the chain starts with one row")]
            let (current, _) = chain
                .last()
                .expect("the chain is seeded with the addressed row");
            (current.id, current.state == "FAILED")
        };
        if !current_failed {
            return Ok(chain);
        }
        // Exactly one successor can exist: `update_workflow_execution_failed`
        // filters `state = 'RUNNING'`, so only one transaction can seal a row
        // `FAILED`, and only that transaction inserts its successor. The
        // `ORDER BY` is defensive. It makes the walk total, and stable across
        // the two resolutions of a re-drive loop, even if that invariant were
        // ever broken. Without it the walk could pick arbitrarily and oscillate.
        let next: Option<Uuid> = harvest_workflow_executions::table
            .filter(harvest_workflow_executions::retry_of_exec_id.eq(Some(current_id)))
            .order((
                harvest_workflow_executions::started_at.asc(),
                harvest_workflow_executions::id.asc(),
            ))
            .select(harvest_workflow_executions::id)
            .first(active.as_mut())
            .await
            .optional()
            .map_err(database_error)?;
        let Some(next_id) = next else {
            return Ok(chain);
        };
        let next_id = ExecutionId::from_uuid(next_id);

        // Resolve where `next_id` actually lives before loading it, relative
        // to whichever connection this walk currently holds.
        let next_shard = crate::shard_rebalance::resolve_execution_shard_holding(
            active.as_mut(),
            pool,
            next_id,
            current_shard,
        )
        .await?;
        if next_shard != current_shard && !pool.same_physical_pool(next_shard, current_shard) {
            // The hop moved off the connection this walk is currently
            // reading. Refuse a checkout that would alias `held_shard` (the
            // caller's own connection, held for this entire call). Also
            // refuse one that aliases the walk's own previous hop, past the
            // very first one. Either would deadlock a pool-size-one shard
            // against a connection already checked out.
            let previous_hop = (current_shard != held_shard).then_some(current_shard);
            if let Some(err) = crate::shard_rebalance::forwarding_hop_conflict(
                pool,
                next_shard,
                previous_hop,
                held_shard,
                exec_id,
            ) {
                return Err(err);
            }
            active = ActiveConn::Owned(Box::new(
                crate::shard_rebalance::conn_for_shard(pool, next_shard).await?,
            ));
            current_shard = next_shard;
        }
        chain.push((
            load_execution_row(active.as_mut(), next_id).await?,
            current_shard,
        ));
    }
    // Unreachable for any real chain (see `RETRY_CHAIN_MAX_DEPTH`). Reaching it
    // means the chain is pathological: a cycle, or a `max_attempts` far above
    // the bound. FAIL CLOSED: the deepest row reached may itself be `FAILED`
    // with a live successor beyond the bound. Returning it would silently
    // route every signal / cancel / terminate / query / update / result to a
    // stale attempt. That is exactly the bug issue #843 exists to fix. An operator
    // seeing this error has a corrupted chain (or a `max_attempts` that needs
    // capping), not a bad request.
    tracing::error!(
        execution_id = %exec_id,
        max_depth = RETRY_CHAIN_MAX_DEPTH,
        "harvest: retry chain exceeded the maximum walk depth; refusing to route \
         to a possibly-stale attempt"
    );
    Err(HarvestError::RetryChainMaxDepthExceeded {
        exec_id,
        max_depth: RETRY_CHAIN_MAX_DEPTH,
    })
}

/// [`walk_retry_chain`], returning only the [`ExecutionId`]s, each paired
/// with the shard it was actually read from (issue #1596 follow-up review,
/// comment 4052389744).
///
/// Ordered `exec_id` first, live attempt last. A caller that must act on any
/// element other than the last needs each one's own shard. The management
/// API's search for which attempt carries a given update admission is one
/// example. No index is guaranteed to sit on `conn`'s own shard. Even index
/// 0 may have moved, if `exec_id` itself was migrated (issue #1596
/// follow-up review, comment 4053840606).
///
/// # Errors
///
/// See [`walk_retry_chain`].
pub async fn retry_chain_ids(
    conn: &mut AsyncPgConnection,
    pool: &ShardedDbPool,
    held_shard: ShardId,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<(ExecutionId, ShardId)>> {
    Ok(walk_retry_chain(conn, pool, held_shard, exec_id)
        .await?
        .into_iter()
        .map(|(e, shard)| (ExecutionId::from_uuid(e.id), shard))
        .collect())
}

/// [`resolve_live_attempt`], returning only the resolved [`ExecutionId`] and
/// its shard.
///
/// # Errors
///
/// See [`resolve_live_attempt`].
pub async fn resolve_live_attempt_id(
    conn: &mut AsyncPgConnection,
    pool: &ShardedDbPool,
    held_shard: ShardId,
    exec_id: ExecutionId,
) -> HarvestResult<(ExecutionId, ShardId)> {
    resolve_live_attempt(conn, pool, held_shard, exec_id)
        .await
        .map(|(e, shard)| (ExecutionId::from_uuid(e.id), shard))
}

/// The pre-#1596 walk: every hop read on `conn` alone, with no residence
/// check. This is [`resolve_live_attempt_id_best_effort`]'s fallback when it
/// cannot recover a [`ShardedDbPool`] or a held shard for `exec_id`.
///
/// # Errors
///
/// See [`walk_retry_chain`].
async fn walk_retry_chain_on_conn_only(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Vec<WorkflowExecution>> {
    let mut chain = vec![load_execution_row(conn, exec_id).await?];
    for _ in 0..RETRY_CHAIN_MAX_DEPTH {
        let (current_id, current_failed) = {
            #[expect(clippy::expect_used, reason = "the chain starts with one row")]
            let current = chain
                .last()
                .expect("the chain is seeded with the addressed row");
            (current.id, current.state == "FAILED")
        };
        if !current_failed {
            return Ok(chain);
        }
        let next: Option<Uuid> = harvest_workflow_executions::table
            .filter(harvest_workflow_executions::retry_of_exec_id.eq(Some(current_id)))
            .order((
                harvest_workflow_executions::started_at.asc(),
                harvest_workflow_executions::id.asc(),
            ))
            .select(harvest_workflow_executions::id)
            .first(conn)
            .await
            .optional()
            .map_err(database_error)?;
        let Some(next_id) = next else {
            return Ok(chain);
        };
        chain.push(load_execution_row(conn, ExecutionId::from_uuid(next_id)).await?);
    }
    tracing::error!(
        execution_id = %exec_id,
        max_depth = RETRY_CHAIN_MAX_DEPTH,
        "harvest: retry chain exceeded the maximum walk depth; refusing to route \
         to a possibly-stale attempt"
    );
    Err(HarvestError::RetryChainMaxDepthExceeded {
        exec_id,
        max_depth: RETRY_CHAIN_MAX_DEPTH,
    })
}

/// A connection this call checked out itself, for a caller of
/// [`resolve_live_attempt_id_best_effort`] to use for every follow-up
/// operation against the resolved live attempt.
pub type BestEffortRebind = Box<crate::replication::FencedConn>;

/// [`resolve_live_attempt_id`], for a caller with no [`ShardedDbPool`] of its
/// own to pass in (issue #1596 review).
///
/// Signal delivery and in-process update admission are public entry points.
/// Their `conn` is supplied by application code generated at compile time by
/// `autumn-harvest-macros`. Their signature predates sharding, and cannot
/// grow a pool parameter without breaking every generated caller. This
/// recovers the pieces of context [`resolve_live_attempt_id`] needs from
/// [`crate::shard::GLOBAL_SHARDED_POOL`] and
/// [`crate::shard_rebalance::shard_of_held_row`] instead.
///
/// Also returns a connection for the caller to run every follow-up
/// operation against the resolved live attempt through (issue #1596
/// follow-up review, comment 4052389744). Resolving the id alone is not
/// enough. A hop the walk follows internally can land on a different shard
/// than `conn`. Reusing `conn` for the follow-up would then silently
/// operate on the wrong database. That is the same class of bug the
/// retry-chain walker itself was fixed for, one layer up.
///
/// The returned connection is `Some` fresh checkout exactly when the live
/// attempt's shard differs from `conn`'s own. It is `None` in every other
/// case, meaning `conn` itself is already correct. Three cases give `None`.
/// No sharded pool was ever installed: a single-shard embedder, or a test
/// harness wired with a bare connection. Or `exec_id`'s row is not on this
/// connection at all. Or the live attempt never left `conn`'s shard. The
/// first two fall back to walking on `conn` alone, exactly as this function
/// did before issue #1596. That is not a silent downgrade. With no pool to
/// move it to, a retry successor cannot have been rebalanced anywhere.
///
/// # Errors
///
/// See [`walk_retry_chain`].
pub async fn resolve_live_attempt_id_best_effort(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<(ExecutionId, Option<BestEffortRebind>)> {
    let pool = crate::shard::GLOBAL_SHARDED_POOL
        .read()
        .ok()
        .and_then(|p| p.clone());
    let held_shard = match &pool {
        Some(_) => crate::shard_rebalance::shard_of_held_row(conn, exec_id).await,
        None => None,
    };
    let Some((pool, held_shard)) = pool.zip(held_shard) else {
        let chain = walk_retry_chain_on_conn_only(conn, exec_id).await?;
        let target = chain
            .last()
            .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?
            .id;
        return Ok((ExecutionId::from_uuid(target), None));
    };
    let (target, target_shard) = resolve_live_attempt_id(conn, &pool, held_shard, exec_id).await?;
    if target_shard == held_shard || pool.same_physical_pool(target_shard, held_shard) {
        return Ok((target, None));
    }
    let fresh = crate::shard_rebalance::conn_for_shard(&pool, target_shard).await?;
    Ok((target, Some(Box::new(fresh))))
}

/// Bind to `exec_id`'s own shard for a caller with no [`ShardedDbPool`] of
/// its own (issue #1596 follow-up review, comment 4052389744).
///
/// This is the building block [`resolve_live_attempt_id_best_effort`] uses
/// for the id it resolves. It is exposed here for a caller that already has
/// an `ExecutionId` in hand. That caller only needs to make sure `conn` is
/// actually positioned on it.
///
/// `send_signal_from_resolved` is the motivating case. It can be called
/// with a `resolved` id a caller obtained independently: the management
/// API's own pool-aware resolve. So `conn` is not guaranteed to be bound to
/// it the way a fresh [`resolve_live_attempt_id_best_effort`] call would
/// guarantee for ITS OWN result.
///
/// Returns `None` when `conn` is already correct. That covers two cases:
/// no sharded pool was ever installed, or `exec_id`'s row is visible on
/// `conn` and is not itself a forwarding seal. Returns `Some` freshly
/// checked-out connection, resolved through `exec_id`'s own forwarding
/// chain, otherwise.
///
/// A row's mere presence on `conn` does not prove `conn` is correct (issue
/// #1596 follow-up review, comment 4053705972). A retry successor migrated
/// off `conn`'s shard still leaves its `MIGRATED` seal visible there. The
/// row exists, but it is not the live copy. Trusting presence alone sent
/// every follow-up query to that stale seal instead of the shard the
/// successor actually runs on now. This checks the row's forwarding
/// pointer first, and only trusts `conn` when the row is present and NOT
/// forwarding.
///
/// # Errors
///
/// [`HarvestError::ShardUnavailable`] when `exec_id`'s live shard cannot be
/// reached from this node.
pub async fn bind_to_shard_best_effort(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Option<BestEffortRebind>> {
    let Some(pool) = crate::shard::GLOBAL_SHARDED_POOL
        .read()
        .ok()
        .and_then(|p| p.clone())
    else {
        return Ok(None);
    };
    let held = crate::shard_rebalance::shard_of_held_row(conn, exec_id).await;
    if held.is_some()
        && crate::shard_rebalance::forward_of_held_row(conn, exec_id)
            .await
            .is_none()
    {
        return Ok(None);
    }
    let fresh = crate::shard_rebalance::conn_for_execution_forwarded(&pool, exec_id).await?;
    Ok(Some(Box::new(fresh)))
}

/// Load one execution row by id.
async fn load_execution_row(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<WorkflowExecution> {
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        // A load by primary key has one plan. `first` adds this limit.
        .limit(1)
        .cache_prepared()
        .get_result(conn)
        .await
        .optional()
        .map_err(database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
}

/// Pure decision helper for the mutating-operation re-drive loop (issue #843).
///
/// A mutating operation resolves the live attempt and acts on it. Only when the
/// act provably did **not** take effect does it ask whether to try again against
/// a freshly resolved target. Re-driving is correct exactly when the chain
/// advanced underneath the operation. The attempt acted on sealed `FAILED` and
/// spawned its successor between the resolution and the act.
///
/// Returning `false` when the target is unchanged makes the loop terminate. It
/// also stops a genuine error from being retried forever: an unknown id, or an
/// exhausted chain whose final outcome really is `FAILED`.
///
/// This is deliberately **never** consulted after an operation that DID take
/// effect: re-driving a delivered signal would double-deliver it.
///
/// Every redrive site below drops its current `rebind` before calling
/// [`resolve_live_attempt_id_best_effort`] again. The attempt just acted on can
/// have moved shards, so `rebind` still holds that shard's connection open. A
/// migrated attempt's retry successor is usually inserted on that SAME shard.
/// Re-resolving while the old connection is still held would then need a
/// second connection to that same pool. The documented single-connection
/// configuration cannot supply one, so the resolve blocks until checkout
/// times out instead of redriving.
#[must_use]
pub const fn redrive_target(acted_on: ExecutionId, freshly_resolved: ExecutionId) -> bool {
    acted_on.as_uuid().as_u128() != freshly_resolved.as_uuid().as_u128()
}

/// Cancel the **live attempt** of the logical run named by `exec_id` (#843).
///
/// Resolves the workflow-level retry chain (#523) and cancels the deepest
/// attempt. So a caller still holding the id returned by `start` stops the run
/// that is actually executing. It does not no-op against a sealed `FAILED`
/// predecessor. For a workflow with no retry policy this is exactly
/// [`cancel_workflow_execution`].
///
/// The same routing covers the queued-retry case. A retry whose start delay has
/// not elapsed has its delayed task row deleted by the cancel. A retry whose
/// task is already claimable is sealed `CANCELLED` before it can commit any
/// non-cancelled terminal. Both the completion and failure writers filter on
/// `state = 'RUNNING'`. So the chain cannot escape the cancel.
///
/// Race handling: the resolved attempt can seal `FAILED` between the resolution
/// and the cancel. Then the cancel fails and the chain has advanced, so the
/// operation is re-driven against the new live attempt.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist,
/// [`HarvestError::Config`] when the resolved live attempt is already terminal
/// (an exhausted chain), and [`HarvestError::Database`] for persistence
/// failures.
///
/// `conn` is supplied by the caller. This function's signature predates
/// sharding. It is a public part of the crate's API surface. A direct
/// embedder can call it with a bare connection, so its shard is not known
/// here. [`resolve_live_attempt_id_best_effort`] (issue #1596 review;
/// follow-up review, comment 4052389744) recovers it from the row itself.
/// It binds every hop it resolves to that hop's own real shard before the
/// cancel runs against it. Resolving the id alone is not enough when the
/// live attempt has moved, because `conn` itself does not move with it.
pub async fn cancel_live_attempt(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<CancelledWorkflowExecution> {
    let (mut target, mut rebind) = resolve_live_attempt_id_best_effort(conn, exec_id).await?;
    for _ in 0..RETRY_CHAIN_MAX_REDRIVES {
        let active: &mut AsyncPgConnection = match &mut rebind {
            Some(fresh) => fresh,
            None => conn,
        };
        let result = cancel_workflow_execution(active, target, reason, metrics).await;
        match result {
            Ok(result) => return Ok(result),
            Err(error) => {
                drop(rebind.take());
                let (fresh, fresh_rebind) = resolve_live_attempt_id_best_effort(conn, exec_id)
                    .await
                    .unwrap_or((target, None));
                if !redrive_target(target, fresh) {
                    return Err(error);
                }
                target = fresh;
                rebind = fresh_rebind;
            }
        }
    }
    let active: &mut AsyncPgConnection = match &mut rebind {
        Some(fresh) => fresh,
        None => conn,
    };
    cancel_workflow_execution(active, target, reason, metrics).await
}

/// Terminate the **live attempt** of the logical run named by `exec_id` (#843).
///
/// The routed sibling of [`terminate_workflow_execution`]. Terminate is an
/// idempotent no-op against any already-terminal state. So without routing, a
/// terminate against a sealed `FAILED` predecessor would silently succeed while
/// the retry kept running. That is the sharpest failure mode this routing closes.
///
/// Terminate fails every open (`PENDING`/`RUNNING`) task row of the attempt it
/// seals, so a queued retry cannot subsequently be claimed.
///
/// Race handling: an idempotent no-op that landed on a row which has since
/// sealed `FAILED` is re-driven against the freshly resolved live attempt.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist and
/// [`HarvestError::Database`] for persistence failures.
///
/// `conn` is supplied by the caller. This function's signature predates
/// sharding, so its shard is not known here.
/// [`resolve_live_attempt_id_best_effort`] (issue #1596 review; follow-up
/// review, comment 4052389744) recovers it from the row itself. It binds
/// every hop it resolves to that hop's own real shard before the terminate
/// runs against it.
pub async fn terminate_live_attempt(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<CancelledWorkflowExecution> {
    let (mut target, mut rebind) = resolve_live_attempt_id_best_effort(conn, exec_id).await?;
    for _ in 0..RETRY_CHAIN_MAX_REDRIVES {
        let active: &mut AsyncPgConnection = match &mut rebind {
            Some(fresh) => fresh,
            None => conn,
        };
        let result = terminate_workflow_execution(active, target, reason, metrics).await;
        match result {
            // A genuine seal, or an idempotent no-op against a row that is
            // terminal for a reason OTHER than a retryable failure, is the
            // final answer. Only a no-op against a `FAILED` row can mean the
            // chain advanced underneath us.
            Ok(result) if result.newly_cancelled || result.state != "FAILED" => {
                return Ok(result);
            }
            Ok(result) => {
                drop(rebind.take());
                let (fresh, fresh_rebind) = resolve_live_attempt_id_best_effort(conn, exec_id)
                    .await
                    .unwrap_or((target, None));
                if !redrive_target(target, fresh) {
                    return Ok(result);
                }
                target = fresh;
                rebind = fresh_rebind;
            }
            Err(error) => {
                drop(rebind.take());
                let (fresh, fresh_rebind) = resolve_live_attempt_id_best_effort(conn, exec_id)
                    .await
                    .unwrap_or((target, None));
                if !redrive_target(target, fresh) {
                    return Err(error);
                }
                target = fresh;
                rebind = fresh_rebind;
            }
        }
    }
    let active: &mut AsyncPgConnection = match &mut rebind {
        Some(fresh) => fresh,
        None => conn,
    };
    terminate_workflow_execution(active, target, reason, metrics).await
}

/// Pause the **live attempt** of the logical run named by `exec_id` (#843).
///
/// The routed sibling of [`pause_workflow_execution`]. Pause only accepts a
/// `RUNNING`/`PAUSED` execution. So without routing, an operator holding the id
/// returned by `start` would be told a retried run "is already terminal
/// (FAILED)". The operator could not reach for the reversible containment
/// lever at all, and only the destructive cancel/terminate escalation would
/// remain.
///
/// Race handling: pause errors against a terminal row, so an `Err` that
/// coincides with a chain advance is re-driven against the new live attempt.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist,
/// [`HarvestError::Config`] when the resolved live attempt is terminal (an
/// exhausted chain), and [`HarvestError::Database`] for persistence failures.
///
/// `conn` is supplied by the caller. This function's signature predates
/// sharding, so its shard is not known here.
/// [`resolve_live_attempt_id_best_effort`] (issue #1596 review; follow-up
/// review, comment 4052389744) recovers it from the row itself. It binds
/// every hop it resolves to that hop's own real shard before the pause
/// runs against it.
pub async fn pause_live_attempt(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: Option<&str>,
    actor: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<PausedWorkflowExecution> {
    let (mut target, mut rebind) = resolve_live_attempt_id_best_effort(conn, exec_id).await?;
    for _ in 0..RETRY_CHAIN_MAX_REDRIVES {
        let active: &mut AsyncPgConnection = match &mut rebind {
            Some(fresh) => fresh,
            None => conn,
        };
        let result = pause_workflow_execution(active, target, reason, actor, metrics).await;
        match result {
            Ok(result) => return Ok(result),
            Err(error) => {
                drop(rebind.take());
                let (fresh, fresh_rebind) = resolve_live_attempt_id_best_effort(conn, exec_id)
                    .await
                    .unwrap_or((target, None));
                if !redrive_target(target, fresh) {
                    return Err(error);
                }
                target = fresh;
                rebind = fresh_rebind;
            }
        }
    }
    let active: &mut AsyncPgConnection = match &mut rebind {
        Some(fresh) => fresh,
        None => conn,
    };
    pause_workflow_execution(active, target, reason, actor, metrics).await
}

/// Resume the **live attempt** of the logical run named by `exec_id` (#843).
///
/// The routed sibling of [`resume_workflow_execution`]. Resume is an idempotent
/// success no-op against any non-paused execution (issue #609 AC7). So without
/// routing, a resume against a sealed `FAILED` predecessor would report success
/// while the paused retry stayed parked. That is the same silent-no-op failure
/// mode that routing closes for terminate.
///
/// Race handling: a no-op against a row that is `FAILED` is re-driven against
/// the freshly resolved live attempt. `FAILED` is the only terminal state a
/// chain advance can produce. Every other outcome is final.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist and
/// [`HarvestError::Database`] for persistence failures.
///
/// `conn` is supplied by the caller. This function's signature predates
/// sharding, so its shard is not known here.
/// [`resolve_live_attempt_id_best_effort`] (issue #1596 review; follow-up
/// review, comment 4052389744) recovers it from the row itself. It binds
/// every hop it resolves to that hop's own real shard before the resume
/// runs against it.
pub async fn resume_live_attempt(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    actor: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<ResumedWorkflowExecution> {
    let (mut target, mut rebind) = resolve_live_attempt_id_best_effort(conn, exec_id).await?;
    for _ in 0..RETRY_CHAIN_MAX_REDRIVES {
        let active: &mut AsyncPgConnection = match &mut rebind {
            Some(fresh) => fresh,
            None => conn,
        };
        let result = resume_workflow_execution(active, target, actor, metrics).await;
        match result {
            Ok(result) if result.newly_resumed || result.state != "FAILED" => {
                return Ok(result);
            }
            Ok(result) => {
                drop(rebind.take());
                let (fresh, fresh_rebind) = resolve_live_attempt_id_best_effort(conn, exec_id)
                    .await
                    .unwrap_or((target, None));
                if !redrive_target(target, fresh) {
                    return Ok(result);
                }
                target = fresh;
                rebind = fresh_rebind;
            }
            Err(error) => {
                drop(rebind.take());
                let (fresh, fresh_rebind) = resolve_live_attempt_id_best_effort(conn, exec_id)
                    .await
                    .unwrap_or((target, None));
                if !redrive_target(target, fresh) {
                    return Err(error);
                }
                target = fresh;
                rebind = fresh_rebind;
            }
        }
    }
    let active: &mut AsyncPgConnection = match &mut rebind {
        Some(fresh) => fresh,
        None => conn,
    };
    resume_workflow_execution(active, target, actor, metrics).await
}

/// Maximum length of an operator-supplied pause reason (issue #383).
pub const MAX_PAUSE_REASON_LEN: usize = 500;

/// Result of a workflow pause request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PausedWorkflowExecution {
    /// Paused workflow execution ID.
    pub exec_id: ExecutionId,
    /// Execution state after the request (always `"PAUSED"`).
    pub state: String,
    /// Stored pause reason, if any.
    pub reason: Option<String>,
    /// Actor that requested the pause.
    pub actor: String,
    /// `true` when this request performed the `RUNNING → PAUSED` transition;
    /// `false` when the execution was already paused (idempotent).
    pub newly_paused: bool,
    /// When the pause took effect (issue #609): the timestamp recorded by this
    /// request, or the original pause instant for an idempotent repeat.
    pub paused_at: Option<jiff::Timestamp>,
    /// Workflow type name (for per-workflow metrics without a re-query).
    pub workflow_name: String,
    /// Task queue the execution was dispatched on.
    pub queue_name: String,
}

/// Result of a workflow resume request.
#[derive(Debug, Clone, PartialEq)]
pub struct ResumedWorkflowExecution {
    /// Resumed workflow execution ID.
    pub exec_id: ExecutionId,
    /// Execution state after the request (`"RUNNING"` after a real resume; the
    /// unchanged current state after a no-op resume of a non-paused run).
    pub state: String,
    /// Actor that requested the resume.
    pub actor: String,
    /// Wall-clock seconds the execution spent paused (`0.0` for a no-op).
    pub pause_duration_secs: f64,
    /// `true` when this request performed the `PAUSED → RUNNING` transition;
    /// `false` when the execution was not paused and nothing was mutated
    /// (idempotent no-op, issue #609 AC7).
    pub newly_resumed: bool,
    /// Workflow type name (for per-workflow metrics without a re-query).
    pub workflow_name: String,
    /// Task queue the execution was dispatched on.
    pub queue_name: String,
}

/// Returns `true` when a pause that started at `paused_at` has exceeded the
/// bounded-pause ceiling `max` as of `now` (issue #383).
///
/// Pure helper used by the auto-resume scanner so the expiry decision can be
/// unit-tested without a database. A non-positive `max` is treated as "expire
/// immediately" so a misconfigured zero ceiling does not strand a paused
/// execution forever.
#[must_use]
pub fn pause_timeout_exceeded(
    paused_at: jiff::Timestamp,
    now: jiff::Timestamp,
    max: std::time::Duration,
) -> bool {
    // An overflowing ceiling (absurdly large) effectively never expires → false.
    jiff::SignedDuration::try_from(max).is_ok_and(|max| now - paused_at >= max)
}

/// Reject a pause while a deferred cancel is pending (issue #1984).
///
/// A paused run claims no task, so its open block cannot close. A pending
/// cancel would then wait without end.
fn reject_pause_with_pending_cancel(
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
) -> HarvestResult<()> {
    if DeferredCancelState::of(events).requested.is_some() {
        return Err(HarvestError::Config(format!(
            "workflow execution {exec_id} has a pending cancel; it completes when its \
             non-cancellable block closes, so the run cannot be paused"
        )));
    }
    Ok(())
}

/// Pause a running workflow execution (issue #383).
///
/// Pausing is a durable, **non-terminal** transition: it appends a
/// [`WorkflowEvent::WorkflowExecutionPaused`] event, marks the execution
/// `PAUSED`, and records the pause audit metadata. The executor enforces the
/// pause at the claim layer. A workflow task of a `PAUSED` execution is never
/// claimed, so no new commands are dispatched. In-flight activities
/// continue to completion; their results are recorded normally and remain
/// queued behind the pause until [`resume_workflow_execution`].
///
/// Repeating the request against an already-paused execution is idempotent and
/// does not append a second event.
///
/// # Errors
///
/// - [`HarvestError::NotFound`] when the execution does not exist (→ 404).
/// - [`HarvestError::Config`] when the execution is already terminal (→ 409),
///   or the reason exceeds [`MAX_PAUSE_REASON_LEN`] (→ 400).
/// - [`HarvestError::Database`] for persistence failures.
pub async fn pause_workflow_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: Option<&str>,
    actor: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<PausedWorkflowExecution> {
    let actor = if actor.trim().is_empty() {
        "anonymous".to_string()
    } else {
        actor.trim().to_string()
    };
    let reason = reason.map(str::trim).filter(|r| !r.is_empty());
    if let Some(r) = reason
        && r.chars().count() > MAX_PAUSE_REASON_LEN
    {
        return Err(HarvestError::Config(format!(
            "pause reason exceeds {MAX_PAUSE_REASON_LEN} characters"
        )));
    }
    let reason = reason.map(ToOwned::to_owned);

    let paused_at = Timestamp::now();
    let result = Box::pin(
        conn.transaction::<PausedWorkflowExecution, HarvestError, _>(async |conn| {
            let reason = reason.clone();
            let actor = actor.clone();
            let execution = harvest_workflow_executions::table
                .find(exec_id.as_uuid())
                .select(WorkflowExecution::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(database_error)?
                .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?;

            match execution.state.as_str() {
                "RUNNING" => {}
                "PAUSED" => {
                    return Ok(PausedWorkflowExecution {
                        exec_id,
                        state: "PAUSED".to_string(),
                        reason: execution.pause_reason,
                        actor: execution.pause_actor.unwrap_or(actor),
                        newly_paused: false,
                        paused_at: execution.paused_at,
                        workflow_name: execution.workflow_name,
                        queue_name: execution.queue_name,
                    });
                }
                state => {
                    return Err(HarvestError::Config(format!(
                        "workflow execution {exec_id} is already terminal ({state})"
                    )));
                }
            }

            // Undecoded: this reads `next_event_id` and the event types only
            // (see the loader's docs).
            let history = store::load_history_undecoded(conn, exec_id).await?;
            reject_pause_with_pending_cancel(exec_id, &history.events)?;
            store::append_events(
                conn,
                exec_id,
                &[WorkflowEvent::WorkflowExecutionPaused {
                    paused_at,
                    reason: reason.clone(),
                    actor: actor.clone(),
                }],
                history.next_event_id,
            )
            .await?;

            let updated =
                diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
                    .filter(harvest_workflow_executions::state.eq("RUNNING"))
                    .set((
                        harvest_workflow_executions::state.eq("PAUSED"),
                        harvest_workflow_executions::paused_at.eq(Some(paused_at).to_diesel()),
                        harvest_workflow_executions::pause_reason.eq(reason.clone()),
                        harvest_workflow_executions::pause_actor.eq(Some(actor.clone())),
                    ))
                    .execute(conn)
                    .await
                    .map_err(database_error)?;

            if updated == 0 {
                return Err(HarvestError::Config(format!(
                    "workflow execution {exec_id} is no longer running"
                )));
            }

            Ok(PausedWorkflowExecution {
                exec_id,
                state: "PAUSED".to_string(),
                reason,
                actor,
                newly_paused: true,
                paused_at: Some(paused_at),
                workflow_name: execution.workflow_name,
                queue_name: execution.queue_name,
            })
        }),
    )
    .await?;

    if result.newly_paused {
        metrics.record_workflow_paused(&result.workflow_name, &result.queue_name);
    }

    Ok(result)
}

/// SQL for [`release_claim_if_workflow_paused`], exposed for shape tests.
///
/// One statement. It takes a fresh `READ COMMITTED` snapshot. It sees any
/// pause committed before it began.
///
/// Restores `attempt`. The task never ran, so a hold must not consume retry
/// budget. The queue-pause and activity-pause siblings do the same.
///
/// Scoped to `task_type = 'workflow'`. A pause holds new workflow dispatch
/// only. An activity task can carry the same `workflow_exec_id`. This
/// statement must never release that activity task. See
/// [`pause_workflow_execution`]'s doc comment: the hold does not block
/// in-flight or pending activities.
#[must_use]
pub const fn release_claim_if_workflow_paused_query() -> &'static str {
    concat!(
        "UPDATE harvest_task_queue \
         SET state = 'PENDING', \
             worker_id = NULL, \
             started_at = NULL, \
             attempt = GREATEST(attempt - 1, 0) \
         WHERE id = $1 AND ",
        crate::row_guard::row_guard_sql!(
            "state = 'RUNNING' AND worker_id = $2 AND task_type = 'workflow'"
        ),
        " AND EXISTS (SELECT 1 FROM harvest_workflow_executions e \
           WHERE e.id = harvest_task_queue.workflow_exec_id \
             AND e.state = 'PAUSED')"
    )
}

/// Releases a just-claimed workflow task back to `PENDING` when its owning
/// execution turns out to be paused (issue #1640).
///
/// # Why a second statement is required
///
/// The claim is a single CTE statement. Under `READ COMMITTED`, its whole
/// body — including the anti-join against `harvest_workflow_executions` —
/// evaluates against **one snapshot taken at statement start**. A
/// [`pause_workflow_execution`] commit landing after that snapshot stays
/// invisible to it. A claim already in flight can then still move its task to
/// `RUNNING`. It hands the task to a worker that dispatches into the pause.
/// Re-checking in a **fresh statement** gets a fresh snapshot. The cost is one
/// indexed probe per *successful workflow claim*. A pause committed before
/// this re-check's statement begins always wins.
///
/// # Residual window (deliberate)
///
/// This re-check's verdict is authoritative as of *its own snapshot*, not
/// through commit. This is the same accepted trade-off as
/// [`crate::activity_pause::release_claim_if_activity_paused`]. A pause can
/// commit in the window between this statement and the claim transaction's
/// `COMMIT`. The operator can see it acknowledged, while one already-claimed
/// task still dispatches.
///
/// Queue pause closes that last window with a shared advisory lock on the
/// queue key (issue #619). This path deliberately does not, for the same
/// reasons that check gave. The two-argument advisory keyspace is single-user
/// for `queue_pause`. The single-argument keyspace is already shared by five
/// subsystems on this same hot claim path. The exposure here is a
/// sub-millisecond window. It is bounded to at most one already-claimed task
/// per racing worker. The leaked task's *next* attempt is held like any
/// other.
///
/// Returns `true` when the claim was released (the caller must behave as if
/// no task was claimed).
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn release_claim_if_workflow_paused(
    conn: &AsyncPgConnection,
    task_id: Uuid,
    worker_id: &str,
) -> HarvestResult<bool> {
    queue::release_claim_via(
        conn,
        release_claim_if_workflow_paused_query(),
        task_id,
        worker_id,
    )
    .await
}

#[cfg(test)]
mod workflow_pause_recheck_tests {
    use super::release_claim_if_workflow_paused_query;

    /// A hold must never consume retry budget: the release restores the
    /// attempt the claim incremented. Scoped to `task_type = 'workflow'` so an
    /// activity row sharing the paused execution's `workflow_exec_id` is never
    /// released by this statement (issue #1640).
    #[test]
    fn release_claim_restores_the_attempt_and_is_scoped_to_workflow_rows() {
        let sql = release_claim_if_workflow_paused_query();
        assert!(sql.contains("attempt = GREATEST(attempt - 1, 0)"));
        assert!(sql.contains("state = 'RUNNING'"));
        assert!(sql.contains("worker_id = $2"));
        assert!(
            sql.contains("task_type = 'workflow'"),
            "the release must never touch an activity row that shares the \
             paused execution's workflow_exec_id; got: {sql}"
        );
        assert!(sql.contains("e.state = 'PAUSED'"));
    }
}

/// SQL to shift still-open task rows' cross-retry wall-clock deadline
/// (`schedule_to_close_at`, issue #378) forward by the pause span on resume
/// (issue #609, AC5).
///
/// Binds: `$1` = pause span in microseconds (`BIGINT`), `$2` = the resumed
/// execution's UUID. Only `PENDING`/`RUNNING` rows that actually carry a
/// deadline are touched, mirroring the scanner's enforcement scope.
///
/// **Frozen rows also get their `scheduled_at` shifted** (issue #609). A
/// `PENDING` row whose pre-shift `schedule_to_close_at` has already elapsed was
/// *frozen* for the rest of the pause. It was unclaimable throughout, since the
/// claim query requires `schedule_to_close_at > NOW()`. Both the pause-aware
/// `ScheduleToClose` scanner and the frozen-row-aware `ScheduleToStart` scanner
/// spared it.
///
/// Shifting its `scheduled_at` forward by the same span is harmless. Nothing
/// could have claimed it while frozen. Claim ordering by `scheduled_at` is only
/// perturbed for rows that were out of the running anyway. The shift restores
/// both its `schedule_to_start` budget and its retry-backoff position relative
/// to the resume instant. Without it, the next `ScheduleToStart` scan would
/// instantly kill the row post-resume. The pause consumed its entire
/// `scheduled_at + schedule_to_start` window.
///
/// The shift deliberately does NOT apply to unfrozen `PENDING` rows. They stayed
/// claimable during the pause, because activities are not pause-gated. So their
/// queue position and genuine worker-capacity signal must stay untouched. Nor
/// does it apply to `RUNNING` rows, where `scheduled_at` is meaningless
/// in-flight. The `CASE` reads the pre-update `schedule_to_close_at`, since
/// every `SET` expression of an SQL `UPDATE` sees the old row. So the frozen
/// test is evaluated against the pre-shift deadline.
#[must_use]
pub const fn shift_schedule_to_close_on_resume_query() -> &'static str {
    concat!(
        "UPDATE harvest_task_queue \
         SET schedule_to_close_at = schedule_to_close_at + ($1::bigint * INTERVAL '1 microsecond'), \
             scheduled_at = CASE \
                 WHEN state = 'PENDING' AND schedule_to_close_at <= NOW() \
                 THEN scheduled_at + ($1::bigint * INTERVAL '1 microsecond') \
                 ELSE scheduled_at END \
         WHERE workflow_exec_id = $2 AND ",
        crate::row_guard::row_guard_sql!("state IN ('PENDING', 'RUNNING')"),
        " AND schedule_to_close_at IS NOT NULL"
    )
}

/// SQL to shift still-open **external** tasks' wall-clock deadline
/// (`harvest_external_tasks.schedule_to_close_at`) forward by the pause span
/// on resume (issue #609).
///
/// Binds: `$1` = pause span in microseconds (`BIGINT`), `$2` = the resumed
/// execution's UUID. Mirrors [`shift_schedule_to_close_on_resume_query`] for
/// the external-task table. Only `PENDING` rows are open; every other external
/// state (`COMPLETED`/`FAILED`/`TIMED_OUT`/`CANCELLED`) is terminal.
/// `schedule_to_close_at` is `NOT NULL` there, so no null guard is needed.
///
/// **Lock ordering (issue #609):** the `harvest_external_tasks` convention is
/// *task row → execution row*. The completion paths in `external_task.rs` set
/// it, and `timeout::enforce_external_task_timeouts` follows it. But this query
/// runs inside the resume transaction, which already holds the execution row
/// lock: the inverted (execution-first) order. Waiting on a task row from here
/// would therefore be an ABBA deadlock. A concurrent completion/scanner could
/// hold that task row and wait on this transaction's execution lock. The
/// `FOR UPDATE SKIP LOCKED` subselect makes this shift *never wait* on a task
/// row, so it cannot participate in a lock cycle.
///
/// Skipping a locked row is semantically safe in every case:
///
/// - A row locked by `complete_externally`/`fail_externally` becomes terminal
///   once this transaction commits (no shift needed).
/// - A row locked by `extend_deadline` gets a fresh `NOW()`-anchored deadline
///   (no paused time charged).
/// - A row locked by the timeout scanner was already expired *before* the pause
///   began, because the scan excludes PAUSED executions. So the shift would not
///   have rescued it anyway. A deadline elapsed before the pause is still
///   elapsed after shifting by exactly the pause span.
#[must_use]
pub const fn shift_external_schedule_to_close_on_resume_query() -> &'static str {
    "UPDATE harvest_external_tasks \
     SET schedule_to_close_at = schedule_to_close_at + ($1::bigint * INTERVAL '1 microsecond'), \
         updated_at = NOW() \
     WHERE id IN (\
         SELECT id FROM harvest_external_tasks \
         WHERE workflow_exec_id = $2 \
         AND state = 'PENDING' \
         FOR UPDATE SKIP LOCKED\
     )"
}

/// Resume-time pause-span and deadline arithmetic, extracted from
/// [`resume_workflow_execution`].
struct ResumeDeadlineShifts {
    pause_span: jiff::SignedDuration,
    pause_duration_secs: f64,
    new_deadline_at: Option<jiff::Timestamp>,
    new_sla_deadline_at: Option<jiff::Timestamp>,
}

/// Returns the latest `paused_at` that the auto-resume scan resumes.
///
/// A ceiling past the `chrono` duration range gives `None`, as `from_std`
/// did. A cutoff before the jiff range also gives `None`. No stored
/// `paused_at` is that early, so the scan resumes nothing and never panics.
fn auto_resume_cutoff(
    now: jiff::Timestamp,
    max_pause_duration: std::time::Duration,
) -> Option<jiff::Timestamp> {
    crate::time::from_std_bounded(max_pause_duration).and_then(|max| now.checked_sub(max).ok())
}

/// Pure resume-time deadline arithmetic (issues #243/#487 × #383).
fn resume_deadline_shifts(
    execution: &WorkflowExecution,
    resumed_at: jiff::Timestamp,
) -> ResumeDeadlineShifts {
    // Clamp the pause span to a non-negative duration. A clock skew can put
    // `paused_at` ahead of `resumed_at`. The clamp then neither reports a
    // negative pause nor rewinds the deadline.
    let pause_span = execution
        .paused_at
        .map(|p| resumed_at - p)
        .filter(|span| *span > SignedDuration::ZERO)
        .unwrap_or(SignedDuration::ZERO);
    let pause_duration_secs =
        std::time::Duration::try_from(pause_span).map_or(0.0, |d| d.as_secs_f64());

    // Pause suspends the SLA clock (issue #383 × #243). Push the absolute
    // execution deadline forward by the time spent paused, so paused
    // wall-clock does not count against the workflow's `execution_timeout`.
    // `None` (no deadline) stays `None`.
    // A shift past the jiff range saturates, so the deadline stays "not due".
    let new_deadline_at = execution
        .deadline_at
        .map(|d| d.checked_add(pause_span).unwrap_or(jiff::Timestamp::MAX));
    // Also push the soft SLA deadline forward (issue #487). A workflow paused
    // mid-flight should not breach its SLA while paused. BUT only suspend a
    // deadline that was still ahead when the pause began. A deadline already
    // passed before the pause stays in the past. The scanner then still
    // observes the breach (which occurred while RUNNING) on the next tick
    // after resume. It is not silently pushed into the future.
    let new_sla_deadline_at = execution
        .sla_deadline_at
        .map(|d| shift_sla_for_pause(d, execution.paused_at, resumed_at));

    ResumeDeadlineShifts {
        pause_span,
        pause_duration_secs,
        new_deadline_at,
        new_sla_deadline_at,
    }
}

/// Pushes a soft SLA deadline forward by the time a run spent paused.
///
/// Resume, cancel and terminate share this rule (issues #383 and #487). Only
/// a deadline that was still ahead at `paused_at` moves. A clock skew can
/// put `paused_at` after `at`, so the pause span is never negative. A stored
/// deadline can read back as [`jiff::Timestamp::MAX`]. A shift past the jiff
/// range saturates to that value, so the deadline stays "not due".
fn shift_sla_for_pause(
    sla_deadline_at: jiff::Timestamp,
    paused_at: Option<jiff::Timestamp>,
    at: jiff::Timestamp,
) -> jiff::Timestamp {
    match paused_at {
        Some(p) if sla_deadline_at > p => {
            let pause_span = (at - p).max(SignedDuration::ZERO);
            sla_deadline_at
                .checked_add(pause_span)
                .unwrap_or(jiff::Timestamp::MAX)
        }
        _ => sla_deadline_at,
    }
}

/// Upper bound for the resume-time pause-span shift, in microseconds:
/// 100 years (~3.15e15 µs).
///
/// `crate::time::num_microseconds` returns `None` for a span too long to
/// represent in `i64` microseconds (> ~292,471 years). An `i64::MAX` fallback
/// bound into the `... * INTERVAL '1 microsecond'` shift SQL would raise a
/// Postgres "timestamp/interval out of range" error. That rolls back the whole
/// resume transaction. An unrepresentable (or merely astronomically long) span
/// instead clamps to this finite bound. The bound sits far below Postgres's
/// interval/timestamp range (timestamps top out at year 294276). So the shift
/// SQL can never raise "out of range", and the resume always commits.
const MAX_PAUSE_SHIFT_MICROS: i64 = 100 * 365 * 24 * 3600 * 1_000_000;

/// Pure clamp for the pause-span → microseconds conversion used by
/// [`shift_schedule_to_close_for_resume`]. Non-positive spans pass through,
/// because the caller skips the shift entirely for them. The upper end is
/// bounded by [`MAX_PAUSE_SHIFT_MICROS`], so the bound value is always safe to
/// add to a real timestamp in SQL.
fn clamped_pause_shift_micros(pause_span: jiff::SignedDuration) -> i64 {
    crate::time::num_microseconds(pause_span)
        .unwrap_or(i64::MAX)
        .min(MAX_PAUSE_SHIFT_MICROS)
}

/// AC5 (issue #609) × #378: pause also suspends the per-activity cross-retry
/// wall-clock deadline. Shifts `schedule_to_close_at` of each still-open task
/// row forward by the clamped pause span. For pause-frozen `PENDING` rows it
/// also shifts `scheduled_at` (see [`shift_schedule_to_close_on_resume_query`]).
/// It also shifts `schedule_to_close_at` of each still-`PENDING` external task
/// (see [`shift_external_schedule_to_close_on_resume_query`]; issue #609
/// post-review hardening, finding 2). Runs on the caller's connection so it
/// joins the resume transaction.
///
/// This mirrors the unconditional shift of `deadline_at`, not the
/// elapsed-deadline carve-out of `sla_deadline_at`. A shift by exactly the
/// pause span never grants extra budget. A deadline that elapsed before the
/// pause (`deadline < paused_at`) is still in the past after the shift
/// (`deadline + span < paused_at + span = resumed_at`). So the scanner times it
/// out on its next tick after resume. A deadline still ahead keeps exactly its
/// remaining budget.
async fn shift_schedule_to_close_for_resume(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    pause_span: jiff::SignedDuration,
) -> HarvestResult<()> {
    let pause_span_micros = clamped_pause_shift_micros(pause_span);
    if pause_span_micros > 0 {
        diesel::sql_query(shift_schedule_to_close_on_resume_query())
            .bind::<diesel::sql_types::BigInt, _>(pause_span_micros)
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .execute(conn)
            .await
            .map_err(database_error)?;
        diesel::sql_query(shift_external_schedule_to_close_on_resume_query())
            .bind::<diesel::sql_types::BigInt, _>(pause_span_micros)
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .execute(conn)
            .await
            .map_err(database_error)?;
    }
    Ok(())
}

/// Resume a paused workflow execution (issue #383).
///
/// Appends a [`WorkflowEvent::WorkflowExecutionResumed`] event and moves the
/// execution back to `RUNNING`. It clears the pause audit metadata and wakes
/// the parked workflow task, so the workflow advances on its next decision.
/// Timers that came due while paused fire on the next decision, in their
/// original order. Signals queued during the pause are delivered in order.
///
/// A resume of an execution that is *not* paused is a **success no-op**
/// (issue #609, AC7). This covers `RUNNING` and every terminal state. Nothing
/// is mutated and no event is appended. The result reports
/// `newly_resumed: false` with a zero pause duration. Rationale: idempotent
/// operator retry. A resume retried after the run already resumed, or
/// completed after resume, must not error. This mirrors the Phase 3.32
/// terminate `newly_terminated: false` no-op precedent.
///
/// # Errors
///
/// - [`HarvestError::NotFound`] when the execution does not exist (→ 404).
/// - [`HarvestError::Database`] for persistence failures.
#[allow(clippy::too_many_lines)]
pub async fn resume_workflow_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    actor: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<ResumedWorkflowExecution> {
    let actor = if actor.trim().is_empty() {
        "anonymous".to_string()
    } else {
        actor.trim().to_string()
    };

    let resumed_at = Timestamp::now();
    let result = Box::pin(
        conn.transaction::<ResumedWorkflowExecution, HarvestError, _>(async |conn| {
            let actor = actor.clone();
            let execution = harvest_workflow_executions::table
                .find(exec_id.as_uuid())
                .select(WorkflowExecution::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(database_error)?
                .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?;

            if execution.state != "PAUSED" {
                // Success no-op (issue #609, AC7): idempotent operator
                // retry — see the function doc comment.
                return Ok(ResumedWorkflowExecution {
                    exec_id,
                    state: execution.state,
                    actor,
                    pause_duration_secs: 0.0,
                    newly_resumed: false,
                    workflow_name: execution.workflow_name,
                    queue_name: execution.queue_name,
                });
            }

            let ResumeDeadlineShifts {
                pause_span,
                pause_duration_secs,
                new_deadline_at,
                new_sla_deadline_at,
            } = resume_deadline_shifts(&execution, resumed_at);

            // Undecoded: this reads `next_event_id` only (see the loader's docs).
            let history = store::load_history_undecoded(conn, exec_id).await?;
            store::append_events(
                conn,
                exec_id,
                &[WorkflowEvent::WorkflowExecutionResumed {
                    resumed_at,
                    actor: actor.clone(),
                }],
                history.next_event_id,
            )
            .await?;

            let updated =
                diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
                    .filter(harvest_workflow_executions::state.eq("PAUSED"))
                    .set((
                        harvest_workflow_executions::state.eq("RUNNING"),
                        harvest_workflow_executions::paused_at
                            .eq(None::<crate::time::sql::SqlTimestamp>),
                        harvest_workflow_executions::pause_reason.eq(None::<String>),
                        harvest_workflow_executions::pause_actor.eq(None::<String>),
                        harvest_workflow_executions::deadline_at.eq(new_deadline_at.to_diesel()),
                        SetExt(
                            harvest_workflow_executions_ext::sla_deadline_at
                                .eq(new_sla_deadline_at.to_diesel()),
                        ),
                    ))
                    .execute(conn)
                    .await
                    .map_err(database_error)?;

            if updated == 0 {
                return Err(HarvestError::Config(format!(
                    "workflow execution {exec_id} is no longer paused"
                )));
            }

            // Refresh any durable-mutex leases this holder owns (issue
            // #691). A PAUSED holder runs no decision cycles, so it stops
            // renewing its leases. The lease-reclaim scanner skips PAUSED
            // holders, but on resume the lease may be stale. So push it
            // forward now, in the transaction that flips PAUSED->RUNNING, to
            // keep mutual exclusion. A no-op when the mutex tables are
            // absent (guarded). The terminal sweep in
            // `evaluate_triggers_for_execution` covers cancel/terminate.
            // Best-effort, like the per-cycle renewal at the top of
            // `process_workflow_task`. A transient renewal failure is logged
            // and tolerated, and does not roll back the resume. The TTL
            // exceeds several decision cycles, and the reclaim path
            // re-checks under the advisory lock. So a lease renewal hiccup
            // never fails a healthy resume. The resumed holder renews again
            // on its next cycle.
            if let Err(e) = crate::mutex::renew_leases_for_holder(
                conn,
                exec_id,
                crate::mutex::effective_mutex_lease_ttl(),
            )
            .await
            {
                tracing::warn!(
                    exec_id = %exec_id,
                    error = %e,
                    "failed to renew durable-mutex leases on resume (best-effort)"
                );
            }

            shift_schedule_to_close_for_resume(conn, exec_id, pause_span).await?;

            // Re-arm the executor: wake the parked workflow task so the
            // workflow advances on its next decision attempt. Any timer that
            // fired while paused, or signal queued during the pause, is
            // processed when the woken task is claimed.
            queue::wake_workflow_task(conn, exec_id).await?;

            Ok(ResumedWorkflowExecution {
                exec_id,
                state: "RUNNING".to_string(),
                actor,
                pause_duration_secs,
                newly_resumed: true,
                workflow_name: execution.workflow_name,
                queue_name: execution.queue_name,
            })
        }),
    )
    .await?;

    // A no-op resume never actually resumed anything: skip the duration
    // histogram so zero-length phantom samples do not skew percentiles
    // (mirrors pause gating `record_workflow_paused` on `newly_paused`).
    if result.newly_resumed {
        metrics.record_workflow_pause_duration(
            &result.workflow_name,
            &result.queue_name,
            result.pause_duration_secs,
        );
    }

    Ok(result)
}

// ── Operator-mutable triage tags (issue #759) ─────────────────────────────────

/// A partial, tri-state update to an execution's operator-mutable triage
/// metadata (issue #759): `owner`, `severity`, and a free-text `note`.
///
/// Each field has three states, like the `WorkflowSchedulePatch` (issue #771)
/// PATCH contract. `None` (absent from the request) leaves the field
/// unchanged. `Some(None)` (explicit JSON `null`) clears it to NULL.
/// `Some(Some(v))` sets it to `v`.
#[allow(clippy::option_option)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TriagePatch {
    pub owner: Option<Option<String>>,
    pub severity: Option<Option<String>>,
    pub note: Option<Option<String>>,
}

/// A single triage-field mutation captured for the audit trail (issue #759, AC5).
///
/// Deliberately **not** part of the public shape of [`TriageOutcome`]. The
/// management API handler uses it to build a compact old->new audit summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriageFieldChange {
    pub field: &'static str,
    pub old: Option<String>,
    pub new: Option<String>,
}

/// Result of an [`annotate_workflow_execution`] call: the execution's current
/// triage view (issue #759, AC4/AC7) plus the set of fields this call
/// actually changed.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TriageOutcome {
    pub execution_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub severity: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub triage_note: Option<String>,
    /// Fields this call actually changed (old -> new). Never serialized into
    /// the public HTTP response (issue #759 AC5) -- `Vec<TriageFieldChange>`
    /// implements `Default`, which is all `#[serde(skip)]` requires to still
    /// round-trip `Deserialize`.
    #[serde(skip)]
    pub changed_fields: Vec<TriageFieldChange>,
}

/// Resolve a single tri-state triage field against its current stored value
/// (issue #759). Pure -- no I/O, fully unit-testable without a database.
///
/// Returns the resolved (post-patch) value. It also returns a
/// [`TriageFieldChange`] when the request has the field (`incoming.is_some()`)
/// *and* its new value differs from the current one. A field absent from the
/// request always resolves to the unchanged current value with no change.
#[allow(clippy::option_option)]
fn resolve_triage_field(
    field: &'static str,
    incoming: Option<Option<String>>,
    current: Option<String>,
) -> (Option<String>, Option<TriageFieldChange>) {
    match incoming {
        None => (current, None),
        Some(new_val) => {
            let change = (new_val != current).then(|| TriageFieldChange {
                field,
                old: current.clone(),
                new: new_val.clone(),
            });
            (new_val, change)
        }
    }
}

type TriageColumns = (Option<String>, Option<String>, Option<String>);

async fn load_triage_for_update(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<TriageColumns> {
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select((
            harvest_workflow_executions::owner,
            harvest_workflow_executions::severity,
            harvest_workflow_executions_ext::triage_note,
        ))
        .for_update()
        .first::<TriageColumns>(conn)
        .await
        .optional()
        .map_err(database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
}

/// Set, update, or clear an execution's operator-mutable triage tags --
/// `owner`, `severity`, and a free-text `note` -- at any point in its life
/// (issue #759).
///
/// A plain metadata update on `harvest_workflow_executions`. It appends **no**
/// [`WorkflowEvent`], the workflow function never reads it, and it has zero
/// replay-determinism impact (AC2). These columns are operator metadata, not
/// event-sourced workflow state, and differ from author-controlled
/// `search_attrs`. Works on any non-purged execution in any lifecycle state
/// (AC6). A `RUNNING`, `PAUSED`, `FAILED`, or `COMPLETED` execution is
/// annotated identically.
///
/// Idempotent by construction (AC4): the same patch applied twice yields the
/// same final row. Each field is set unconditionally from the locked, resolved
/// value, not modified incrementally. An empty patch (every field absent) writes nothing
/// and reports no changed fields. It only locks and re-reads the row.
///
/// Shard-local: the caller routes `conn` to the execution's own shard via
/// [`ExecutionId::shard`].
///
/// # Errors
///
/// - [`HarvestError::NotFound`] when the execution does not exist (-> 404).
/// - [`HarvestError::Database`] for persistence failures.
pub async fn annotate_workflow_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    patch: TriagePatch,
) -> HarvestResult<TriageOutcome> {
    // The read + update share one transaction. So the `FOR UPDATE` lock in
    // `load_triage_for_update` serializes the read-modify-write against a
    // concurrent annotate call. In autocommit mode it would release at
    // statement end (mirrors `set_legal_hold`, issue #747).
    Box::pin(
        conn.transaction::<TriageOutcome, HarvestError, _>(async |conn| {
            let (cur_owner, cur_severity, cur_note) = load_triage_for_update(conn, exec_id).await?;

            let any_field_present =
                patch.owner.is_some() || patch.severity.is_some() || patch.note.is_some();

            let (new_owner, owner_change) = resolve_triage_field("owner", patch.owner, cur_owner);
            let (new_severity, severity_change) =
                resolve_triage_field("severity", patch.severity, cur_severity);
            let (new_note, note_change) = resolve_triage_field("note", patch.note, cur_note);

            let changed_fields: Vec<TriageFieldChange> =
                [owner_change, severity_change, note_change]
                    .into_iter()
                    .flatten()
                    .collect();

            if any_field_present {
                diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
                    .set((
                        harvest_workflow_executions::owner.eq(new_owner.clone()),
                        harvest_workflow_executions::severity.eq(new_severity.clone()),
                        SetExt(harvest_workflow_executions_ext::triage_note.eq(new_note.clone())),
                    ))
                    .execute(conn)
                    .await
                    .map_err(database_error)?;
            }
            // A triage update appends no event, but `owner` and `severity`
            // are list filters (issue #1982). A zero-count wake on the
            // events channel tells live list views to fetch again.
            if !changed_fields.is_empty() {
                crate::notify::notify_workflow_events_appended(
                    conn,
                    exec_id.as_uuid(),
                    0,
                    "WorkflowTriaged",
                )
                .await?;
            }

            Ok(TriageOutcome {
                execution_id: exec_id.to_string(),
                owner: new_owner,
                severity: new_severity,
                triage_note: new_note,
                changed_fields,
            })
        }),
    )
    .await
}

/// Reactivate a `FAILED` workflow execution so a redriven dead-letter task can
/// resume from existing history (issue #510).
///
/// This is what sets redrive apart from replay. Every DLQ write path seals the
/// owning execution `FAILED` at quarantine time and appends a terminal
/// `WorkflowFailed` event. So a redrive must reopen the run before it
/// re-enqueues. It:
///
/// 1. appends a [`WorkflowEvent::WorkflowRedriven`] event **after** the
///    superseded terminal `WorkflowFailed` (append-only — no existing event is
///    rewritten, removed, or reordered), and
/// 2. transitions the execution `FAILED → RUNNING`, clearing the recorded
///    failure (`error`/`output`/`completed_at`).
///
/// The matcher marks the `WorkflowRedriven` event and the superseded
/// `WorkflowFailed` as transparent. So the re-enqueued task replays existing
/// history and re-issues the failed step live (see
/// [`crate::replay::HistoryMatcher`]).
///
/// Runs on the caller's connection so it **joins the caller's transaction**.
/// The caller re-enqueues the workflow task. The caller should already hold
/// the execution row `FOR UPDATE` and have confirmed `FAILED`. The guards here
/// are defensive and roll the transaction back if the state has changed.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] if the execution does not exist,
/// [`HarvestError::Config`] if it is not `FAILED`, or [`HarvestError::Database`]
/// on persistence failure.
pub async fn reactivate_failed_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    dead_letter_id: Uuid,
    reason: Option<&str>,
) -> HarvestResult<()> {
    reactivate_failed_execution_at(conn, exec_id, dead_letter_id, reason, None).await
}

/// [`reactivate_failed_execution`] for a task that becomes due at
/// `not_before` (issue #1832).
///
/// A bulk redrive spreads its tasks over a window. The fresh timeout and SLA
/// windows start when the task becomes due, not at the redrive. So a late
/// slot cannot use up the execution timeout before the task runs. `None`
/// starts both windows now.
///
/// A redrive passes the later of the slot's database-clock and host-clock
/// readings. The claim gate and the timeout scanner read `deadline_at` on
/// those two clocks.
///
/// # Errors
///
/// The same as [`reactivate_failed_execution`].
pub async fn reactivate_failed_execution_at(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    dead_letter_id: Uuid,
    reason: Option<&str>,
    not_before: Option<jiff::Timestamp>,
) -> HarvestResult<()> {
    let execution = harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        .for_update()
        .first(conn)
        .await
        .optional()
        .map_err(database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?;

    if execution.state != "FAILED" {
        return Err(HarvestError::Config(format!(
            "cannot redrive: workflow execution {exec_id} is {} (only FAILED is reactivatable)",
            execution.state
        )));
    }

    // A redrive replays history and runs the failed step again, live. Erasure
    // is allowed on a FAILED run and replaces its payloads with tombstones. A
    // redrive would then run user code on those tombstones, so refuse it. The
    // check is under the row lock, so it cannot race an erasure.
    if crate::erase::execution_input_is_erased(&execution.input) {
        return Err(HarvestError::Config(format!(
            "cannot redrive: workflow execution {exec_id} has erased payloads"
        )));
    }

    // Re-anchor the hard deadline and soft SLA deadline from now. The timeout
    // and SLA scanners then see a fresh window, not the stale past deadlines
    // from the first start. Without this, `enforce_workflow_execution_timeouts`
    // kills a FAILED execution with a past `deadline_at` again on its next tick.
    // A spread redrive starts both windows at the task's slot (issue #1832).
    let now = Timestamp::now();
    let window_start = not_before.map_or(now, |at| at.max(now));
    // A window past the jiff range saturates inside the `chrono` range, as at
    // the start path. It does not panic.
    let new_deadline_at = execution
        .execution_timeout
        .and_then(|d| crate::time::checked_add_chrono_range(window_start, d));
    let new_sla_deadline_at = execution
        .sla
        .and_then(|d| crate::time::checked_add_chrono_range(window_start, d));

    // Undecoded: this reads `next_event_id` only (see the loader's docs).
    let history = store::load_history_undecoded(conn, exec_id).await?;
    store::append_events(
        conn,
        exec_id,
        &[WorkflowEvent::WorkflowRedriven {
            redriven_at: now,
            dead_letter_id,
            reason: reason.map(str::to_string),
        }],
        history.next_event_id,
    )
    .await?;

    let updated = diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .filter(harvest_workflow_executions::state.eq("FAILED"))
        .set((
            harvest_workflow_executions::state.eq("RUNNING"),
            harvest_workflow_executions::error.eq(None::<String>),
            harvest_workflow_executions::output.eq(None::<serde_json::Value>),
            harvest_workflow_executions::completed_at.eq(None::<crate::time::sql::SqlTimestamp>),
            harvest_workflow_executions::paused_at.eq(None::<crate::time::sql::SqlTimestamp>),
            harvest_workflow_executions::pause_reason.eq(None::<String>),
            harvest_workflow_executions::pause_actor.eq(None::<String>),
            harvest_workflow_executions::deadline_at.eq(new_deadline_at.to_diesel()),
            SetExt(
                harvest_workflow_executions_ext::sla_deadline_at
                    .eq(new_sla_deadline_at.to_diesel()),
            ),
            SetExt(harvest_workflow_executions_ext::sla_breached.eq(false)),
            SetExt(
                harvest_workflow_executions_ext::sla_breached_at
                    .eq(None::<crate::time::sql::SqlTimestamp>),
            ),
        ))
        .execute(conn)
        .await
        .map_err(database_error)?;

    if updated == 0 {
        // The FOR UPDATE-locked row changed state out from under us — roll the
        // transaction back so the appended WorkflowRedriven event is discarded.
        return Err(HarvestError::Config(format!(
            "workflow execution {exec_id} is no longer FAILED"
        )));
    }

    Ok(())
}

/// Auto-resume executions that have been paused longer than `max_pause_duration`
/// (issue #383, bounded pause).
///
/// Scans `PAUSED` executions whose `paused_at` exceeds the ceiling and resumes
/// each with `actor = "auto-resume(timeout)"`. This prevents orphaned-pause
/// backlogs when an operator pauses during an incident and forgets to resume.
///
/// Returns the number of executions auto-resumed.
///
/// # Errors
///
/// Returns the first database or persistence error encountered. Per-execution
/// races (an execution resumed or cancelled concurrently) are skipped, not
/// treated as fatal.
pub async fn auto_resume_expired_pauses(
    conn: &mut AsyncPgConnection,
    max_pause_duration: std::time::Duration,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<usize> {
    let Some(cutoff) = auto_resume_cutoff(Timestamp::now(), max_pause_duration) else {
        return Ok(0);
    };

    let expired: Vec<ExecutionId> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::state.eq("PAUSED"))
        .filter(harvest_workflow_executions::paused_at.is_not_null())
        .filter(harvest_workflow_executions::paused_at.le(Some(cutoff).to_diesel()))
        .select(harvest_workflow_executions::id)
        .load::<Uuid>(conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .map(ExecutionId::from_uuid)
        .collect();

    let mut resumed = 0;
    for exec_id in expired {
        match resume_workflow_execution(conn, exec_id, "auto-resume(timeout)", metrics).await {
            Ok(r) if r.newly_resumed => {
                resumed += 1;
                tracing::warn!(
                    exec_id = %exec_id,
                    "auto-resumed workflow execution after exceeding max pause duration"
                );
            }
            // The execution was resumed or cancelled between the scan and the
            // claim. Since issue #609 this is a `newly_resumed: false` no-op.
            // It is not fatal for the sweep.
            Ok(_) | Err(HarvestError::Config(_) | HarvestError::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
    }

    Ok(resumed)
}

/// Count running detached children that would append a parent cascade event.
pub(crate) async fn parent_close_cascade_event_count(
    conn: &mut AsyncPgConnection,
    parent_exec_id: ExecutionId,
) -> HarvestResult<u64> {
    let policies: Vec<String> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq(Some(parent_exec_id.as_uuid())))
        .filter(harvest_workflow_executions::parent_close_policy.is_not_null())
        // Must mirror apply_parent_close_cascade's RUNNING|PAUSED selection so the
        // history-cap preflight count matches the events actually appended (#383).
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .select(harvest_workflow_executions::parent_close_policy.assume_not_null())
        .load::<String>(conn)
        .await
        .map_err(database_error)?;

    policies.into_iter().try_fold(0_u64, |count, policy| {
        let policy = policy
            .parse::<ParentClosePolicy>()
            .map_err(HarvestError::Config)?;
        Ok(count + u64::from(policy != ParentClosePolicy::Abandon))
    })
}

/// Apply parent-close cascade to all active detached children of `parent_exec_id`.
///
/// Queries children with `parent_close_policy IS NOT NULL AND state IN
/// ('RUNNING','PAUSED')` — a paused child is still active (issue #383).
/// - Abandon: no-op
/// - `RequestCancel`: appends `WorkflowCancelled`, transitions to CANCELLED, fails tasks
/// - `Terminate`: appends `WorkflowFailed`, transitions to FAILED, fails tasks
///
/// Appends a `ChildWorkflowCascadeApplied` event to the parent history for each
/// non-Abandon action. Idempotent: acts only on RUNNING/PAUSED children.
pub(crate) async fn apply_parent_close_cascade(
    conn: &mut AsyncPgConnection,
    parent_exec_id: ExecutionId,
    // Issue #1243: none of this cascade's own events carry a payload-bearing
    // field. Every `append_single_event` call site still takes the configured
    // registry uniformly, so no site needs a payload/no-payload judgement.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(Vec<DeferredTriggerStart>, Vec<(ExecutionId, String)>)> {
    use crate::store;

    // PAUSED is a non-terminal active state (issue #383). A paused child is
    // still an active child, so the parent-close cascade must reach it too.
    // Otherwise it could resume after the parent closed, despite a
    // RequestCancel/Terminate policy.
    let running_children: Vec<(Uuid, String, String)> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq(Some(parent_exec_id.as_uuid())))
        .filter(harvest_workflow_executions::parent_close_policy.is_not_null())
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::workflow_name,
            harvest_workflow_executions::parent_close_policy.assume_not_null(),
        ))
        .load::<(Uuid, String, String)>(conn)
        .await
        .map_err(database_error)?;

    let mut deferred = Vec::new();
    let mut closed_children = Vec::new();

    for (child_uuid, child_workflow_name, policy_str) in running_children {
        let child_exec_id = ExecutionId::from_uuid(child_uuid);
        let policy = policy_str.parse::<ParentClosePolicy>().map_err(|_| {
            HarvestError::InvalidParentClosePolicy {
                child_exec_id,
                raw: policy_str,
            }
        })?;

        let (action, mut child_deferred, mut child_closed) = match policy {
            ParentClosePolicy::Abandon => (None, Vec::new(), Vec::new()),
            ParentClosePolicy::RequestCancel => {
                let (success, d, c) = cascade_cancel_detached_child(
                    conn,
                    child_exec_id,
                    &child_workflow_name,
                    "parent closed",
                    codecs,
                )
                .await?;
                (success.then_some("request_cancel"), d, c)
            }
            ParentClosePolicy::Terminate => {
                let (success, d, c) = cascade_terminate_detached_child(
                    conn,
                    child_exec_id,
                    &child_workflow_name,
                    "ParentClosed",
                    codecs,
                )
                .await?;
                (success.then_some("terminate"), d, c)
            }
        };

        let Some(action_str) = action else {
            continue;
        };

        deferred.append(&mut child_deferred);
        closed_children.append(&mut child_closed);

        store::append_single_event_with_codecs(
            conn,
            parent_exec_id,
            crate::event::WorkflowEvent::ChildWorkflowCascadeApplied {
                child_id: child_exec_id,
                policy,
                action: action_str.to_string(),
            },
            codecs,
        )
        .await?;
    }

    Ok((deferred, closed_children))
}

async fn cascade_cancel_detached_child(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    workflow_name: &str,
    reason: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(bool, Vec<DeferredTriggerStart>, Vec<(ExecutionId, String)>)> {
    let mut deferred_starts = Vec::new();
    let mut closed_executions = Vec::new();

    // Issue #1984: an open non-cancellable block defers this cancel, as it
    // does for a cross-shard child.
    let state: Option<String> = harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(harvest_workflow_executions::state)
        .for_update()
        .first(conn)
        .await
        .optional()
        .map_err(database_error)?;
    if let Some(state) = state {
        let history = store::load_history_undecoded(conn, exec_id).await?;
        if defer_cancel_for_open_block(conn, exec_id, &state, &history, reason)
            .await?
            .is_some()
        {
            return Ok((true, deferred_starts, closed_executions));
        }
    }

    let updated = diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .set((
            harvest_workflow_executions::state.eq("CANCELLED"),
            harvest_workflow_executions::error.eq(Some(reason.to_string())),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            // Clear active-pause metadata when a paused child is made terminal so
            // it does not appear "terminal and still paused" in APIs/UI (#383).
            harvest_workflow_executions::paused_at.eq(None::<crate::time::sql::SqlTimestamp>),
            harvest_workflow_executions::pause_reason.eq(None::<String>),
            harvest_workflow_executions::pause_actor.eq(None::<String>),
        ))
        .execute(conn)
        .await
        .map_err(database_error)?;
    if updated == 0 {
        return Ok((false, deferred_starts, closed_executions));
    }
    closed_executions.push((exec_id, workflow_name.to_string()));

    store::append_single_event_with_codecs(
        conn,
        exec_id,
        WorkflowEvent::WorkflowCancelled {
            reason: reason.to_string(),
        },
        codecs,
    )
    .await?;
    queue::fail_open_tasks_for_execution(
        conn,
        exec_id,
        &format!("workflow cancelled by parent close: {reason}"),
    )
    .await?;
    let (mut child_deferred, mut child_closed) =
        Box::pin(apply_parent_close_cascade(conn, exec_id, codecs)).await?;
    deferred_starts.append(&mut child_deferred);
    closed_executions.append(&mut child_closed);

    // issue #1197, item 1: this cascade never threads a metrics recorder, so
    // the plain wrapper's own throwaway collector is already correct here.
    let triggers = crate::completion_trigger::evaluate_triggers_for_execution_with_codecs(
        conn,
        exec_id,
        crate::completion_trigger::TerminalState::Cancelled,
        None,
        codecs,
    )
    .await?;
    deferred_starts.extend(triggers);
    Ok((true, deferred_starts, closed_executions))
}

async fn cascade_terminate_detached_child(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    workflow_name: &str,
    reason: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(bool, Vec<DeferredTriggerStart>, Vec<(ExecutionId, String)>)> {
    let mut deferred_starts = Vec::new();
    let mut closed_executions = Vec::new();

    let updated = diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .set((
            harvest_workflow_executions::state.eq("FAILED"),
            harvest_workflow_executions::error.eq(Some(reason.to_string())),
            harvest_workflow_executions::completed_at.eq(Some(Timestamp::now()).to_diesel()),
            // Clear active-pause metadata when a paused child is made terminal so
            // it does not appear "terminal and still paused" in APIs/UI (#383).
            harvest_workflow_executions::paused_at.eq(None::<crate::time::sql::SqlTimestamp>),
            harvest_workflow_executions::pause_reason.eq(None::<String>),
            harvest_workflow_executions::pause_actor.eq(None::<String>),
        ))
        .execute(conn)
        .await
        .map_err(database_error)?;
    if updated == 0 {
        return Ok((false, deferred_starts, closed_executions));
    }
    closed_executions.push((exec_id, workflow_name.to_string()));

    store::append_single_event_with_codecs(
        conn,
        exec_id,
        WorkflowEvent::workflow_failed(reason.to_string()),
        codecs,
    )
    .await?;
    queue::fail_open_tasks_for_execution(
        conn,
        exec_id,
        &format!("workflow terminated by parent close: {reason}"),
    )
    .await?;
    let (mut child_deferred, mut child_closed) =
        Box::pin(apply_parent_close_cascade(conn, exec_id, codecs)).await?;
    deferred_starts.append(&mut child_deferred);
    closed_executions.append(&mut child_closed);

    // issue #1197, item 1: this cascade never threads a metrics recorder, so
    // the plain wrapper's own throwaway collector is already correct here.
    let triggers = crate::completion_trigger::evaluate_triggers_for_execution_with_codecs(
        conn,
        exec_id,
        crate::completion_trigger::TerminalState::Failed,
        None,
        codecs,
    )
    .await?;
    deferred_starts.extend(triggers);
    Ok((true, deferred_starts, closed_executions))
}

/// Hard-finalize a workflow execution to `TERMINATED` regardless of its
/// current live state.
///
/// `cancel_workflow_execution` is the graceful path: it requires the
/// execution to be `RUNNING`/`PAUSED` and the workflow body must observe
/// the cancellation cooperatively (`is_cancelled`/`check_cancellation`).
/// `terminate_workflow_execution` is the forceful operator escape hatch.
/// It seals a live run (`RUNNING`/`SUSPENDED`/`PAUSED`) in the `TERMINATED`
/// state unilaterally. Result-awaiting callers see
/// [`HarvestError::Terminated`], distinct from a cooperative `CANCELLED` and
/// from a `FAILED`. Open task rows are still failed, so workers stop work on
/// a torn-down execution.
///
/// This emits a [`WorkflowEvent::WorkflowCancelled`] (no new event variant —
/// the append-only contract is intact) and records the supplied reason on
/// the row. It is **idempotent against any already-terminal state**
/// (`COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT`/`CONTINUED_AS_NEW`/
/// `TERMINATED`): the call is a non-mutating no-op that appends no second
/// terminal transition.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist
/// and [`HarvestError::Database`] for persistence failures.
#[allow(clippy::too_many_lines)]
pub async fn terminate_workflow_execution_collect(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
) -> HarvestResult<(
    CancelledWorkflowExecution,
    Vec<DeferredTriggerStart>,
    Vec<(ExecutionId, String)>,
    Option<(String, String)>,
)> {
    let reason = reason.trim();
    let reason = if reason.is_empty() {
        "workflow termination requested".to_string()
    } else {
        reason.to_string()
    };

    let (cancel_result, deferred_starts, closed_children) =
        Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
            let execution = harvest_workflow_executions::table
                .find(exec_id.as_uuid())
                .select(WorkflowExecution::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(database_error)?
                .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?;

            // A rebalanced seal is not a terminal prior (issue #964). The run
            // is alive on another shard. An idempotent success here would tell
            // the operator, or a parent-close cascade, that the run stopped
            // when it did not. Refuse retryably, as cancel does. A seal whose
            // live copy is already observed terminal stays an idempotent no-op.
            if execution.state == "MIGRATED" && execution.migrated_run_terminal_at.is_none() {
                return Err(HarvestError::ShardUnavailable {
                    shard_id: execution.migrated_to_shard.unwrap_or(execution.shard_id),
                    reason: format!(
                        "workflow execution {exec_id} was rebalanced onto another shard \
                         (state MIGRATED); this row is a forwarding seal, not the live \
                         run, so it cannot be terminated here"
                    ),
                });
            }

            // Idempotent no-op against any already-terminal state
            // (issue #504, AC #7): never append a duplicate terminal
            // transition. `idempotent` returns the existing state with
            // `newly_cancelled = false`.
            if crate::erase::is_terminal_state(&execution.state) {
                return Ok((
                    CancelledWorkflowExecution::idempotent(exec_id, execution),
                    Vec::new(),
                    Vec::new(),
                ));
            }

            // Undecoded: this reads `next_event_id` only (see the loader's docs).
            let history = store::load_history_undecoded(conn, exec_id).await?;
            store::append_events(
                conn,
                exec_id,
                &[WorkflowEvent::WorkflowCancelled {
                    reason: reason.clone(),
                }],
                history.next_event_id,
            )
            .await?;

            let completed_at = Timestamp::now();
            // Mirror cancel/resume: if this execution was PAUSED, push
            // sla_deadline_at forward by the pause span. Then the SLA scanner
            // records no false breach for time spent paused before terminate
            // (issue #383 × #487). The scanner judges terminal rows by
            // `sla_deadline_at < COALESCE(completed_at, NOW())`. A stale
            // deadline that elapsed during the pause would count a
            // suspended-clock run as breached. Only extend a deadline that was
            // still ahead when the pause began. A deadline that elapsed while
            // RUNNING stays in the past, so its breach is still observed.
            let new_sla_deadline_at = if execution.state == "PAUSED" {
                execution
                    .sla_deadline_at
                    .map(|d| shift_sla_for_pause(d, execution.paused_at, completed_at))
            } else {
                execution.sla_deadline_at
            };

            // No state-precondition filter: operator override force-writes
            // the live run to the sealed TERMINATED state.
            diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
                .set((
                    harvest_workflow_executions::state.eq("TERMINATED"),
                    harvest_workflow_executions::output.eq(None::<serde_json::Value>),
                    harvest_workflow_executions::error.eq(Some(reason.clone())),
                    harvest_workflow_executions::completed_at.eq(Some(completed_at).to_diesel()),
                    SetExt(
                        harvest_workflow_executions_ext::sla_deadline_at
                            .eq(new_sla_deadline_at.to_diesel()),
                    ),
                    // Clear active-pause metadata when terminating a paused
                    // run so it does not appear terminal-and-paused (#383).
                    harvest_workflow_executions::paused_at
                        .eq(None::<crate::time::sql::SqlTimestamp>),
                    harvest_workflow_executions::pause_reason.eq(None::<String>),
                    harvest_workflow_executions::pause_actor.eq(None::<String>),
                ))
                .execute(conn)
                .await
                .map_err(database_error)?;

            let failed_task_count = queue::fail_open_tasks_for_execution(
                conn,
                exec_id,
                &format!("workflow terminated: {reason}"),
            )
            .await?;
            // Wake a parent blocked on this child's await (#787):
            // force-terminating an awaited child out-of-band must surface
            // to the parent so it does not park forever.
            // Issue #1243: same identity-registry rationale as
            // `cancel_workflow_execution_collect` above. Neither write
            // carries a payload-bearing field. This public entry point has
            // no configured registry threaded through it.
            notify_awaited_parent_of_child_terminal(
                conn,
                exec_id,
                &execution,
                format!("child workflow terminated: {reason}"),
                &crate::store::DEFAULT_PAYLOAD_CODECS,
            )
            .await?;
            let (mut deferred, closed_children) =
                apply_parent_close_cascade(conn, exec_id, &crate::store::DEFAULT_PAYLOAD_CODECS)
                    .await?;
            // Force-terminate fires `Terminated` completion triggers, NOT
            // `Cancelled` — a force-kill is distinct from a cooperative
            // cancellation downstream (issue #504). Operators opt into
            // terminate cascades by registering `terminal_states:
            // ["Terminated"]`.
            // issue #1197, item 1: this path never threads a metrics recorder,
            // so the plain wrapper's own throwaway collector is already
            // correct here.
            // Issue #1243: same residual gap as `cancel_workflow_execution_collect`
            // — no configured registry reaches this public entry point.
            let triggers = crate::completion_trigger::evaluate_triggers_for_execution_with_codecs(
                conn,
                exec_id,
                crate::completion_trigger::TerminalState::Terminated,
                None,
                &crate::store::DEFAULT_PAYLOAD_CODECS,
            )
            .await?;
            deferred.extend(triggers);

            let prior_state = execution.state.clone();
            Ok((
                CancelledWorkflowExecution::newly_cancelled(
                    exec_id,
                    "TERMINATED",
                    reason,
                    failed_task_count,
                    execution.workflow_name.clone(),
                    execution.queue_name.clone(),
                    prior_state,
                ),
                deferred,
                closed_children,
            ))
        }))
        .await?;

    let mut deferred_checks = Vec::new();
    let mut terminate_metrics = None;
    if cancel_result.newly_cancelled {
        deferred_checks.push((exec_id, cancel_result.workflow_name.clone()));
        if matches!(
            cancel_result.prior_state.as_str(),
            "RUNNING" | "SUSPENDED" | "PAUSED"
        ) {
            terminate_metrics = Some((
                cancel_result.workflow_name.clone(),
                cancel_result.queue_name.clone(),
            ));
        }
    }
    deferred_checks.extend(closed_children);

    Ok((
        cancel_result,
        deferred_starts,
        deferred_checks,
        terminate_metrics,
    ))
}

/// Hard-finalize a workflow execution to `TERMINATED` regardless of its
/// current live state.
///
/// `cancel_workflow_execution` is the graceful path: it requires the
/// execution to be `RUNNING`/`PAUSED` and the workflow body must observe
/// the cancellation cooperatively (`is_cancelled`/`check_cancellation`).
/// `terminate_workflow_execution` is the forceful operator escape hatch.
/// It seals a live run (`RUNNING`/`SUSPENDED`/`PAUSED`) in the `TERMINATED`
/// state unilaterally. Result-awaiting callers see
/// [`HarvestError::Terminated`], distinct from a cooperative `CANCELLED` and
/// from a `FAILED`. Open task rows are still failed, so workers stop work on
/// a torn-down execution.
///
/// This emits a [`WorkflowEvent::WorkflowCancelled`] (no new event variant —
/// the append-only contract is intact) and records the supplied reason on
/// the row. It is **idempotent against any already-terminal state**
/// (`COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT`/`CONTINUED_AS_NEW`/
/// `TERMINATED`): the call is a non-mutating no-op that appends no second
/// terminal transition.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when the execution does not exist
/// and [`HarvestError::Database`] for persistence failures.
pub async fn terminate_workflow_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<CancelledWorkflowExecution> {
    let (cancel_result, deferred_starts, deferred_checks, deferred_terminal) =
        terminate_workflow_execution_collect(conn, exec_id, reason).await?;

    let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, Some(metrics)).await;
    if let Some((workflow_name, queue_name)) = deferred_terminal {
        crate::telemetry::emit_workflow_terminal(
            metrics,
            &workflow_name,
            &queue_name,
            crate::telemetry::WorkflowStatus::Terminated,
        );
    }
    for start in deferred_starts {
        start.spawn();
    }

    Ok(cancel_result)
}

/// Whether `state` releases the `(workflow_name, workflow_id)` uniqueness
/// slot (issue #1308).
///
/// Exactly `CONTINUED_AS_NEW` and `TERMINATED` — the two states the partial
/// unique index `harvest_we_workflow_name_workflow_id_active_key` excludes.
/// An ordinary terminal run (`COMPLETED`, `FAILED`, `CANCELLED`,
/// `TIMED_OUT`) still occupies the key: `worker::resolve_successor_slot` and
/// the re-run `RejectDuplicate` check both reject on it.
///
/// This is narrower than [`crate::erase::is_terminal_state`], which governs
/// replay and delivery semantics, not uniqueness. A cross-shard occupancy
/// check must use this definition, not that one. Otherwise it disagrees with
/// the same-shard checks it stands in for.
#[must_use]
pub fn workflow_id_slot_is_released(state: &str) -> bool {
    matches!(state, "CONTINUED_AS_NEW" | "TERMINATED")
}

/// Non-locking lookup used for the `TerminateIfRunning` pre-check outside
/// any transaction.
///
/// Also used by [`crate::throttle::resolve_bypass`] to predict the
/// authoritative start path's attach-vs-create decision ahead of it.
/// Returns `None` if no non-sealed execution exists.
///
/// An observed-terminal `MIGRATED` seal no longer occupies the
/// active-uniqueness slot (issue #1317). The widened index already excludes
/// it. So a fresh start of any reuse policy succeeds against it via a plain
/// `INSERT`. This function's callers care about the reuse-policy branch
/// (`load_workflow_execution_by_key_for_update`'s ATTACH/CREATE decision).
/// That branch is never even reached for a SOLE reconciled seal, because
/// nothing conflicts with the insert.
///
/// Returning the seal as `Some` here would read as a live prior. That
/// would wrongly tell `resolve_bypass` to skip the throttle reservation
/// for what is actually a fresh admission (fresh review, P2 follow-up
/// considered and rejected). See
/// `an_allow_duplicate_start_creates_a_fresh_run_too_once_the_seal_is_reconciled`
/// and `a_reconciled_seal_alone_does_not_bypass_the_throttle_token`. Both
/// pin the fresh-create outcome this exclusion must keep agreeing with.
pub async fn try_load_by_key(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<Option<WorkflowExecution>> {
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_workflow_executions::state.ne_all(["CONTINUED_AS_NEW", "TERMINATED"]))
        .filter(harvest_workflow_executions::migrated_run_terminal_at.is_null())
        .select(WorkflowExecution::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(database_error)
}

/// Any-state existence check keyed on `(workflow_name, workflow_id)`.
///
/// Returns `true` when a row exists in ANY state. That includes the sealed
/// `CONTINUED_AS_NEW`/`TERMINATED` states, which [`try_load_by_key`] and
/// [`try_load_active_execution_for_update`] both exclude. It also includes
/// the terminal `COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT` states, which the
/// active-only lock excludes.
///
/// The completion-trigger cross-shard relay (issue #618) uses this to
/// recognise a stale one-shot outbox row whose deterministic target already
/// ran. A target sealed or completed since its first start counts as
/// DELIVERED, never as a fresh (gated) admission. Read-only and unlocked. The
/// exactly-one-path-per-row invariant of the relay keeps it stable (see
/// `completion_trigger::relay_gate_checked_start`). Do NOT use this as a
/// create/attach existence lock. That is the job of
/// [`try_load_active_execution_for_update`], which must stay active-only for
/// the webhook and fresh-create paths.
pub async fn execution_exists_by_key(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<bool> {
    diesel::select(diesel::dsl::exists(
        harvest_workflow_executions::table
            .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
            .filter(harvest_workflow_executions::workflow_id.eq(workflow_id)),
    ))
    .get_result::<bool>(conn)
    .await
    .map_err(database_error)
}

/// Does a `harvest_execution_summaries` row prove a `(workflow_name,
/// workflow_id)` execution completed and was later retention-collected?
///
/// Retention can remove a `harvest_workflow_executions` row shortly after
/// completion (`--summary-age` as low as one second). So
/// [`execution_exists_by_key`] returning `false` is not proof an execution
/// never ran. It only proves the execution is not LIVE right now.
/// Summaries are opt-in. This can also return `false` for a genuinely
/// retained execution when summaries are disabled. Callers must not treat
/// that as proof of absence either.
pub async fn execution_summary_exists_by_key(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<bool> {
    diesel::select(diesel::dsl::exists(
        harvest_execution_summaries::table
            .filter(harvest_execution_summaries::workflow_name.eq(workflow_name))
            .filter(harvest_execution_summaries::workflow_id.eq(workflow_id)),
    ))
    .get_result::<bool>(conn)
    .await
    .map_err(database_error)
}

// ─────────────────────────────────────────────────────────────────────────────
// Business-id ("latest run") resolution (issue #805)
// ─────────────────────────────────────────────────────────────────────────────

/// A single candidate run resolved for a `(workflow_name, workflow_id)` pair
/// on one shard (issue #805).
///
/// Deliberately lightweight — only the fields the "latest run" ranking needs —
/// so business-id resolution never loads a full [`WorkflowExecution`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRun {
    /// The internal execution id of the resolved run.
    pub exec_id: ExecutionId,
    /// The run's execution state (e.g. `RUNNING`, `COMPLETED`).
    pub state: String,
    /// When the run started; used to break ties among terminal runs.
    pub started_at: jiff::Timestamp,
}

/// The terminal states used by the SQL ranking filter in
/// [`resolve_execution_id_by_workflow_id`].
///
/// This is an alias for [`crate::erase::TERMINAL_STATES`], the single source of
/// truth for terminal-state classification. The SQL filter and the pure
/// [`select_resolved_run`] ranking both derive from this constant. The ranking
/// delegates to [`crate::erase::is_terminal_state`], a
/// `TERMINAL_STATES.contains`. So the two can never disagree about which
/// states are terminal. The drift is gone by construction, not only guarded by
/// a test.
const RESOLVE_TERMINAL_STATES: &[&str] = crate::erase::TERMINAL_STATES;

/// Pick the single best "latest run" from per-shard candidates (issue #805).
///
/// Ranking, matching the business-id resolution rule:
/// 1. the **non-terminal** candidate with the greatest `started_at`. This is
///    an active run, and at most one should exist per
///    `(workflow_name, workflow_id)`.
/// 2. otherwise the **most recent terminal** run by `started_at`.
/// 3. otherwise `None`.
///
/// Pure and no-DB: the plugin resolver fans out across shards, collects each
/// shard's best candidate, and calls this to pick the global winner. Terminal
/// classification delegates to [`crate::erase::is_terminal_state`] so it cannot
/// drift from the rest of the engine.
#[must_use]
pub fn select_resolved_run(candidates: Vec<ResolvedRun>) -> Option<ResolvedRun> {
    if let Some(active) = candidates
        .iter()
        .filter(|c| !crate::erase::is_terminal_state(&c.state))
        .max_by_key(|c| c.started_at)
        .cloned()
    {
        return Some(active);
    }
    candidates.into_iter().max_by_key(|c| c.started_at)
}

/// Resolve the best "latest run" for `(workflow_name, workflow_id)` on ONE
/// shard (issue #805).
///
/// Returns the single best candidate of the shard, ranked as in
/// [`select_resolved_run`]. Read-only.
///
/// The plugin fans this out across every shard and merges the results with
/// [`select_resolved_run`]. So a terminal here, while another shard holds an
/// active run, still resolves correctly.
///
/// Both queries are index-backed, but not by the same index — worth stating
/// since issue #1146 multiplies this lookup by the shard count. The active-run
/// probe's predicate implies that of the partial unique index
/// `harvest_we_workflow_name_workflow_id_active_key`. The terminal fallback has
/// no state predicate and so cannot use it; it is covered by the non-partial
/// `idx_harvest_wfx_workflow_identity (workflow_name, workflow_id, shard_id)`.
/// (The plain `UNIQUE (workflow_name, workflow_id)` this comment used to name
/// was dropped by the `20260427000000_harvest_continue_as_new` migration.)
pub async fn resolve_execution_id_by_workflow_id(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<Option<ResolvedRun>> {
    // Active-first: a non-terminal run for this key (at most one per shard via
    // the partial unique index). `started_at DESC` is defensive.
    let active = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_workflow_executions::state.ne_all(RESOLVE_TERMINAL_STATES))
        .order(harvest_workflow_executions::started_at.desc())
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::state,
            harvest_workflow_executions::started_at,
        ))
        .first::<(Uuid, String, crate::time::sql::SqlTimestamp)>(conn)
        .await
        .optional()
        .map_err(database_error)?;
    if let Some((id, state, started_at)) = active {
        return Ok(Some(ResolvedRun {
            exec_id: ExecutionId::from_uuid(id),
            state,
            started_at: started_at.to_jiff(),
        }));
    }

    // No active run on this shard: the most-recently-started row is the
    // most-recent terminal.
    //
    // A reconciled `MIGRATED` seal (`migrated_run_terminal_at` set) is
    // excluded outright rather than left to lose an ordinary `started_at`
    // tie-break (issue #1317 review, P1 follow-up). In practice a fresh
    // same-key run can only start after this seal's business key was
    // released. Its own `started_at` is therefore always later and already
    // wins here. The explicit exclusion removes the dependency on that
    // timing invariant instead of relying on it. It matches every other
    // "is this key still occupied" predicate in the engine.
    let terminal = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_workflow_executions::migrated_run_terminal_at.is_null())
        .order(harvest_workflow_executions::started_at.desc())
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::state,
            harvest_workflow_executions::started_at,
        ))
        .first::<(Uuid, String, crate::time::sql::SqlTimestamp)>(conn)
        .await
        .optional()
        .map_err(database_error)?;
    Ok(terminal.map(|(id, state, started_at)| ResolvedRun {
        exec_id: ExecutionId::from_uuid(id),
        state,
        started_at: started_at.to_jiff(),
    }))
}

/// The largest page that [`list_running_with_search_attrs`] returns.
pub const MAX_SEARCH_ATTR_PAGE: u32 = 1000;

/// List the running executions of `workflow_name` whose search attributes
/// contain `attrs`, in execution id order, on ONE shard.
///
/// `after` is the last execution id of the previous page, or `None` for the
/// first page. A page holds at most `limit` rows, capped at
/// [`MAX_SEARCH_ATTR_PAGE`]. The test is JSON containment, so
/// `{"agent_mesh": "desk"}` matches each run that carries that pair. The GIN
/// index `idx_harvest_we_search` serves the containment test.
///
/// The agent crate pauses a mesh with this scan. It returns the workflow id
/// of each run too, because the agent id is the workflow id.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the query fails.
pub async fn list_running_with_search_attrs(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    attrs: &serde_json::Value,
    after: Option<ExecutionId>,
    limit: u32,
) -> HarvestResult<Vec<(ExecutionId, String)>> {
    use diesel::PgJsonbExpressionMethods as _;

    let mut query = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::state.eq("RUNNING"))
        .filter(harvest_workflow_executions::search_attrs.contains(attrs.clone()))
        .order(harvest_workflow_executions::id.asc())
        .limit(i64::from(limit.min(MAX_SEARCH_ATTR_PAGE)))
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::workflow_id,
        ))
        .into_boxed();
    if let Some(after) = after {
        query = query.filter(harvest_workflow_executions::id.gt(after.as_uuid()));
    }
    let rows = query
        .load::<(Uuid, String)>(conn)
        .await
        .map_err(database_error)?;
    Ok(rows
        .into_iter()
        .map(|(id, workflow_id)| (ExecutionId::from_uuid(id), workflow_id))
        .collect())
}

/// The state and start time of the newest execution of `workflow_name`
/// whose search attributes contain `attrs`, on ONE shard (issue #2540).
///
/// A running execution comes first, so the state reads `RUNNING` when any
/// match still runs. Else the newest start wins. The test is JSON
/// containment, as in [`list_running_with_search_attrs`]. The agent crate
/// reads the last consolidation pass of an agent with it.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the query fails.
pub async fn latest_with_search_attrs(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    attrs: &serde_json::Value,
) -> HarvestResult<Option<(String, jiff::Timestamp)>> {
    use diesel::PgJsonbExpressionMethods as _;

    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::search_attrs.contains(attrs.clone()))
        .order((
            harvest_workflow_executions::state.eq("RUNNING").desc(),
            harvest_workflow_executions::started_at.desc(),
        ))
        .select((
            harvest_workflow_executions::state,
            harvest_workflow_executions::started_at,
        ))
        .first::<(String, crate::time::sql::SqlTimestamp)>(conn)
        .await
        .optional()
        .map(|row| row.map(|(state, started_at)| (state, started_at.to_jiff())))
        .map_err(database_error)
}

/// The search attribute that names the agent of a consolidation pass.
///
/// The agent crate publishes it on each pass that no agent run started
/// (issue #2540). `idx_harvest_we_consolidation_pass` keys on it.
pub const CONSOLIDATION_PASS_ATTR: &str = "agent_consolidation_of";

/// SQL for [`latest_consolidation_pass`].
///
/// `$1` is the workflow name. `$2` is the agent id as a JSON string. The
/// read returns what [`latest_with_search_attrs`] returns for
/// `{"agent_consolidation_of": agent}`, with the same order.
///
/// The containment read found the passes through the GIN index on
/// `search_attrs`. That index names every pass of the agent that retention
/// keeps. So the read fetched each of them from the heap, then sorted them to
/// return one row.
///
/// `idx_harvest_we_consolidation_pass` holds the same sort key in its order.
/// A backward scan of it returns the first row and stops. The `ORDER BY`
/// writes `state = 'RUNNING'` as a literal on purpose. A bound state value
/// does not match the index expression, so the plan would sort again.
///
/// For a scalar value, `@>` and the equality of `->` match the same runs.
/// An array or an object under the key matches neither.
pub const LATEST_CONSOLIDATION_PASS_SQL: &str = "SELECT state, started_at \
     FROM harvest_workflow_executions \
     WHERE workflow_name = $1 \
       AND (search_attrs -> 'agent_consolidation_of') = $2 \
     ORDER BY (state = 'RUNNING') DESC, started_at DESC \
     LIMIT 1";

/// The state and start time of the newest consolidation pass of `agent`, on
/// ONE shard (issue #2540).
///
/// It equals [`latest_with_search_attrs`] with
/// `{"agent_consolidation_of": agent}`. A running pass comes first, so the
/// state reads `RUNNING` when any pass of the agent still runs. Else the
/// newest start wins. Its cost does not grow with the passes that
/// retention keeps. See [`LATEST_CONSOLIDATION_PASS_SQL`].
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the query fails.
pub async fn latest_consolidation_pass(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    agent: &str,
) -> HarvestResult<Option<(String, jiff::Timestamp)>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
        started_at: jiff::Timestamp,
    }

    let rows: Vec<Row> = diesel::sql_query(LATEST_CONSOLIDATION_PASS_SQL)
        .bind::<diesel::sql_types::Text, _>(workflow_name)
        .bind::<diesel::sql_types::Jsonb, _>(serde_json::Value::String(agent.to_owned()))
        .cache_prepared()
        .load(conn)
        .await
        .map_err(database_error)?;
    Ok(rows
        .into_iter()
        .next()
        .map(|row| (row.state, row.started_at)))
}

/// Returns `true` when `err` reports that a target resolved by
/// [`resolve_execution_id_by_workflow_id`] raced to `CONTINUED_AS_NEW`
/// between resolution and a delivery/cancel attempt on it (issue #751).
///
/// A `CONTINUED_AS_NEW` predecessor always commits atomically with its
/// successor (see [`crate::worker::persist_workflow_continue_as_new`]). So
/// when this fires, a live successor already exists under the same
/// `(workflow_name, workflow_id)` key. The caller must re-resolve and retry.
/// It must not treat this as success (cancel) or as a definitive failure
/// (signal). Every *other* terminal state is a conclusive dead end.
///
/// Both [`cancel_workflow_execution_collect`] and
/// [`crate::signal::send_signal_idempotent`] report this as a
/// [`HarvestError::Config`] whose message ends in `"(CONTINUED_AS_NEW)"`. The
/// two prefixes are worded independently. So a match on the suffix alone is
/// stable across both call sites and couples to neither wording.
pub(crate) fn is_continued_as_new_race(err: &HarvestError) -> bool {
    matches!(err, HarvestError::Config(msg) if msg.ends_with("(CONTINUED_AS_NEW)"))
}

/// Outcome of resolving a `workflow_id`-targeted cancel request to a concrete
/// execution and attempting to cancel it (issue #751).
#[derive(Debug)]
pub enum ByIdCancelOutcome {
    /// The resolved run was cancelled. Carries the same payload
    /// [`cancel_workflow_execution_collect`] returns on success, so callers
    /// can spawn deferred starts / record metrics identically to the
    /// `ExecutionId`-targeted path.
    Cancelled {
        cancelled: Box<CancelledWorkflowExecution>,
        deferred: Vec<DeferredTriggerStart>,
        closed_children: Vec<(ExecutionId, String)>,
        metrics: Option<(String, String)>,
    },
    /// No run has ever existed for this `(workflow_name, workflow_id)`.
    /// Callers apply the same grace-window policy used for an unrecognized
    /// `ExecutionId` before reporting a definitive `target_unknown` failure.
    NoRunFound,
    /// The resolved run — whichever run was "current" at resolution time —
    /// is already terminal. The goal ("nothing is running under this
    /// business key") is already met: a no-op success, never an error.
    AlreadyTerminal,
    /// The resolved run raced to `CONTINUED_AS_NEW` between resolution and
    /// the cancel attempt: a live successor now exists under the same
    /// business key. Not success, not failure. The caller should leave this
    /// attempt unresolved. A later attempt (an inline retry or the next
    /// outbox tick) then re-resolves and finds the live successor.
    RacedToSuccessor,
}

/// Resolve a `(workflow_name, workflow_id)` target to its current run and
/// cancel it, closing the continue-as-new race by construction (issue #751,
/// AC2/AC3/AC5).
///
/// The "active" query of [`resolve_execution_id_by_workflow_id`] excludes
/// every [`crate::erase::TERMINAL_STATES`] state, `CONTINUED_AS_NEW`
/// included. The successor of a `CONTINUED_AS_NEW` predecessor always commits
/// in the same transaction. So a **direct** resolution never returns
/// `state == "CONTINUED_AS_NEW"`. The successor wins the "active" query. If
/// the successor is terminal too, it sorts later and wins the "most recent"
/// fallback query. So a terminal state seen directly here is genuine, not a
/// masked live run.
///
/// The one race to handle is the small window between the resolve step and
/// the cancel attempt. If the resolved run continues-as-new in that window,
/// [`is_continued_as_new_race`] recognises it. This function then reports
/// [`ByIdCancelOutcome::RacedToSuccessor`], not success or failure.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] for persistence failures. Every other
/// outcome (no run found, already terminal, raced to a successor, or
/// cancelled) is reported as `Ok`.
pub async fn resolve_and_cancel_by_workflow_id(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    reason: &str,
) -> HarvestResult<ByIdCancelOutcome> {
    let Some(run) = resolve_execution_id_by_workflow_id(conn, workflow_name, workflow_id).await?
    else {
        return Ok(ByIdCancelOutcome::NoRunFound);
    };
    if crate::erase::is_terminal_state(&run.state) {
        return Ok(ByIdCancelOutcome::AlreadyTerminal);
    }
    match cancel_workflow_execution_collect(conn, run.exec_id, reason, None).await {
        Ok((cancelled, deferred, closed_children, metrics)) => Ok(ByIdCancelOutcome::Cancelled {
            cancelled: Box::new(cancelled),
            deferred,
            closed_children,
            metrics,
        }),
        Err(HarvestError::NotFound(_)) => {
            // Vanishingly unlikely (the row existed a moment ago under this
            // same connection) but not impossible under a concurrent retention
            // sweep; treat identically to "never existed".
            Ok(ByIdCancelOutcome::NoRunFound)
        }
        Err(ref e) if is_continued_as_new_race(e) => Ok(ByIdCancelOutcome::RacedToSuccessor),
        Err(HarvestError::Config(_)) => {
            // Any other terminal state discovered via the race window between
            // our resolve and the cancel attempt's own lock — the target
            // completed/failed/etc. on its own; goal still met.
            Ok(ByIdCancelOutcome::AlreadyTerminal)
        }
        Err(e) => Err(e),
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Shared with-start step (issue #1440)
// ─────────────────────────────────────────────────────────────────────────────
//
// Signal-with-start and update-with-start run the same admission steps. They
// differ in the second action, the live states, and the start provenance. The
// items below hold the shared steps. Each route passes its differences as data.

/// States in which signal-with-start attaches to a prior run.
const SWS_LIVE_STATES: &[&str] = &["RUNNING", "PAUSED"];

/// States in which update-with-start attaches to a prior run.
///
/// The engine does not store `SUSPENDED` today. Update-with-start accepts it
/// as a defensive measure.
const UWS_LIVE_STATES: &[&str] = &["RUNNING", "SUSPENDED", "PAUSED"];

fn is_live_state(state: &str, live_states: &[&str]) -> bool {
    live_states.contains(&state)
}

/// Whether a start that loaded a terminal prior must start a fresh run.
///
/// The second action cannot land on a terminal run. A debounced call never
/// escalates, because a fresh start must go through debounce admission.
fn should_escalate_terminal_prior(
    state: &str,
    live_states: &[&str],
    reject_fresh_if_debounced: bool,
    reuse_policy: WorkflowIdReusePolicy,
) -> bool {
    !is_live_state(state, live_states)
        && !reject_fresh_if_debounced
        && matches!(
            reuse_policy,
            WorkflowIdReusePolicy::AllowDuplicate | WorkflowIdReusePolicy::AllowDuplicateFailedOnly
        )
}

/// Build a [`StartWorkflowParams`] from a with-start request.
///
/// `$request` must expose the shared fields of [`SignalWithStartParams`] and
/// [`UpdateWithStartParams`]. The caller passes the start provenance as data,
/// so the macro never derives it.
///
/// A with-start call always begins a fresh chain origin, so the macro sets no
/// inherited chain deadline (issue #617). The start step enforces the input
/// cap, so the macro sets none. The macro leaves priority, the fairness key
/// and `started_by` at their defaults. The run then takes its quota key as
/// its fairness key.
macro_rules! with_start_params {
    ($request:ident, $exec_id:expr, $policy:expr, $source:expr, $source_ref:expr) => {
        crate::execution::StartWorkflowParams {
            workflow_name: $request.workflow_name,
            workflow_id: $request.workflow_id,
            exec_id: $exec_id,
            input: $request.input.clone().into(),
            parent_id: $request.parent_id,
            queue_name: $request.queue_name,
            execution_timeout: $request.execution_timeout,
            memo: $request.memo.clone(),
            search_attrs: $request.search_attrs.clone(),
            reuse_policy: $policy,
            conflict_policy: crate::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: $request.trace_context.clone(),
            max_execution_timeout_ceiling: $request.max_execution_timeout_ceiling,
            chain_execution_timeout: $request.chain_execution_timeout,
            max_workflow_chain_timeout_ceiling: $request.max_workflow_chain_timeout_ceiling,
            inherited_chain_deadline_at: None,
            concurrency_key: $request.concurrency_key.clone(),
            concurrency_limit: $request.concurrency_limit,
            concurrency_on_conflict: $request.concurrency_on_conflict,
            priority: crate::types::Priority::default(),
            fairness_key: None,
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,
            owner: $request.owner,
            runbook_url: $request.runbook_url,
            severity: $request.severity,
            context_headers: $request.context_headers.clone(),
            sla: $request.sla,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: $request
                .workflow_retry_policy
                .as_ref()
                .and_then(crate::workflow_retry::decode_stored)
                .map(|(policy, _)| policy),
            workflow_retry_source: $request.workflow_retry_policy.as_ref().map_or(
                crate::workflow_retry::RetryPolicySource::Type,
                crate::workflow_retry::stored_source,
            ),
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: $request.max_workflow_attempts_ceiling,
            origin: None,
            completion_callbacks: None,
            start_source: $source,
            start_source_ref: $source_ref,
            started_by: None,
            tenant: $request.tenant,
        }
    };
}

/// Deferred starts, unfinished-handler checks, and cancel metrics of one start.
type DeferredStartWork = (
    Vec<DeferredTriggerStart>,
    Vec<(ExecutionId, String)>,
    Vec<StartCancelledRun>,
);

/// Work that start calls defer until the outer transaction commits.
#[derive(Default)]
struct StartEffects {
    starts: Vec<DeferredTriggerStart>,
    checks: Vec<(ExecutionId, String)>,
    cancels: Vec<StartCancelledRun>,
}

impl StartEffects {
    fn absorb(&mut self, (mut starts, mut checks, mut cancels): DeferredStartWork) {
        self.starts.append(&mut starts);
        self.checks.append(&mut checks);
        self.cancels.append(&mut cancels);
    }

    /// Run the deferred work after the outer transaction commits.
    async fn run_after_commit(
        self,
        conn: &mut AsyncPgConnection,
        metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    ) {
        for start in self.starts {
            start.spawn();
        }
        let _ = check_and_report_unfinished_handlers_batch(conn, &self.checks, metrics).await;
        if let Some(m) = metrics {
            emit_start_cancel_metrics(m, &self.cancels);
        }
    }
}

/// Inputs of the shared start step. Each route fills it from its request.
struct WithStartStep<'a> {
    workflow_name: &'a str,
    workflow_id: &'a str,
    exec_id: ExecutionId,
    reuse_policy: WorkflowIdReusePolicy,
    debounced: bool,
    input: &'a serde_json::Value,
    max_workflow_input_bytes: u64,
    /// Schema source for the fresh-start input check. `None` skips the check.
    workflow_info: Option<&'a WorkflowInfo>,
    live_states: &'static [&'static str],
    metrics: Option<&'a (dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
    codecs: &'a crate::payload_codec::PayloadCodecs,
}

impl WithStartStep<'_> {
    /// Start or load one run and collect its deferred work.
    ///
    /// A debounced call runs without the admission gate. Debounce owns its own
    /// admission (issue #618).
    async fn start_collecting(
        &self,
        conn: &mut AsyncPgConnection,
        params: StartWorkflowParams<'_>,
        reject_fresh: bool,
        effects: &mut StartEffects,
    ) -> HarvestResult<StartedWorkflowExecution> {
        let gate = if reject_fresh { None } else { self.gate };
        let (started, starts, checks, cancels) =
            start_or_load_workflow_execution_collect_with_codecs(
                conn,
                params,
                true,
                reject_fresh,
                self.metrics,
                gate,
                self.codecs,
            )
            .await?;
        effects.absorb((starts, checks, cancels));
        Ok(started)
    }

    /// Enforce the input cap and schema. Only a fresh start writes the input.
    fn check_fresh_input(&self) -> HarvestResult<()> {
        check_sws_payload_cap(
            self.input,
            crate::error::PayloadKind::WorkflowInput,
            self.max_workflow_input_bytes,
            self.workflow_name,
        )?;
        check_sws_input_schema(self.input, self.workflow_info)
    }
}

/// Resolve the reuse policy, then start a fresh run or attach to a live one.
///
/// Steps, in order:
/// 1. Resolve the effective reuse policy under the row lock. The resolver
///    upgrades `AllowDuplicate` to `TerminateIfRunning` when the prior run is
///    terminal. The second action then lands on a live run (issue #244).
/// 2. Start or load the run.
/// 3. Check the input cap and schema when the start created a run. An attach
///    writes no input, so it skips the check (issue #918).
/// 4. Escalate a terminal prior to a fresh start (TOCTOU guard).
/// 5. Reject a debounced call that did not attach to a live run.
///
/// Step 4 covers a concurrent completion between the policy lock and the
/// start. The second action must land on a live run, not drop silently. A
/// PAUSED run is live (issue #383). The second action attaches to it and does
/// not cancel it.
///
/// A debounced call may only attach to a live run. A fresh start returns
/// `DebounceFreshStart` and rolls back. The rollback cancels no prior run and
/// spawns no follow-up work (issue #499). The caller holds the transaction
/// lock, so the decision is atomic.
async fn start_or_attach<'p>(
    conn: &mut AsyncPgConnection,
    step: &WithStartStep<'_>,
    build: impl Fn(ExecutionId, WorkflowIdReusePolicy) -> StartWorkflowParams<'p>,
    effects: &mut StartEffects,
) -> HarvestResult<StartedWorkflowExecution> {
    let debounced = step.debounced;
    let effective_policy = if debounced {
        step.reuse_policy
    } else {
        resolve_effective_signal_with_start_policy(
            conn,
            step.workflow_name,
            step.workflow_id,
            step.reuse_policy,
        )
        .await?
    };

    let started = step
        .start_collecting(
            conn,
            build(step.exec_id, effective_policy),
            debounced,
            effects,
        )
        .await?;
    if started.created {
        step.check_fresh_input()?;
    }

    let started = if should_escalate_terminal_prior(
        &started.state,
        step.live_states,
        debounced,
        step.reuse_policy,
    ) {
        let fresh_exec_id = ExecutionId::new_for_shard(started.exec_id.shard());
        let params = build(fresh_exec_id, WorkflowIdReusePolicy::TerminateIfRunning);
        let fresh = step.start_collecting(conn, params, false, effects).await?;
        if fresh.created {
            step.check_fresh_input()?;
        }
        fresh
    } else {
        started
    };

    if debounced && (started.created || !is_live_state(&started.state, step.live_states)) {
        return Err(HarvestError::DebounceFreshStart {
            workflow_name: step.workflow_name.to_string(),
            workflow_id: step.workflow_id.to_string(),
        });
    }
    Ok(started)
}

// ─────────────────────────────────────────────────────────────────────────────
// SignalWithStart (issue #244)
// ─────────────────────────────────────────────────────────────────────────────

/// Parameters for the atomic `signal_with_start` primitive.
///
/// Combines the inputs of [`StartWorkflowParams`] with the signal name,
/// payload, and optional idempotency key. So one shard-local transaction can
/// start a fresh execution and stage the signal for its first dispatch. Or it
/// can attach the signal to an existing live execution.
#[derive(Debug, Clone)]
pub struct SignalWithStartParams<'a> {
    pub workflow_name: &'a str,
    pub workflow_id: &'a str,
    pub exec_id: ExecutionId,
    pub input: serde_json::Value,
    pub parent_id: Option<Uuid>,
    pub queue_name: &'a str,
    pub execution_timeout: Option<jiff::SignedDuration>,
    pub memo: Option<serde_json::Value>,
    pub search_attrs: Option<serde_json::Value>,
    pub reuse_policy: WorkflowIdReusePolicy,
    pub trace_context: Option<TraceContextCarrier>,
    /// Server-side ceiling applied to `execution_timeout`. Forwarded to
    /// [`StartWorkflowParams::max_execution_timeout_ceiling`].
    pub max_execution_timeout_ceiling: Option<jiff::SignedDuration>,
    /// Chain-scoped lifetime cap DURATION for a fresh chain-origin start (issue
    /// #617). Forwarded to [`StartWorkflowParams::chain_execution_timeout`]. A
    /// signal-with-start always begins a fresh chain origin, so there is no
    /// `inherited_chain_deadline_at`. `None` = caller specified no chain cap.
    pub chain_execution_timeout: Option<jiff::SignedDuration>,
    /// Server-side ceiling on the chain cap, doubling as a fleet-wide default
    /// (issue #617). Forwarded to
    /// [`StartWorkflowParams::max_workflow_chain_timeout_ceiling`].
    pub max_workflow_chain_timeout_ceiling: Option<jiff::SignedDuration>,
    /// Pre-resolved concurrency group key. Forwarded to
    /// [`StartWorkflowParams::concurrency_key`].
    pub concurrency_key: Option<String>,
    /// Per-key concurrency cap. Forwarded to
    /// [`StartWorkflowParams::concurrency_limit`].
    pub concurrency_limit: Option<u32>,
    /// Per-key overflow strategy. Forwarded to
    /// [`StartWorkflowParams::concurrency_on_conflict`].
    ///
    /// A fresh start through this route is a genuine admission for the key.
    /// So the declared strategy of the workflow applies here as on the plain
    /// start route. Otherwise an author who declares `cancel_running` could
    /// silently get `defer` semantics, depending on the route of the start
    /// (issue #811). An *attach* admits nothing and never supersedes.
    pub concurrency_on_conflict: crate::concurrency::ConcurrencyOnConflict,
    pub signal_name: &'a str,
    pub signal_payload: serde_json::Value,
    /// Optional dedup key. When present, repeated calls with the same
    /// `(workflow_exec_id, idempotency_key)` deliver the signal exactly once.
    /// Backed by a partial unique index on `harvest_signals`; the `NULL` case
    /// preserves the pre-existing `send_signal` behaviour.
    pub idempotency_key: Option<String>,
    /// Payload cap for `start_input` (bytes). Enforced only on the fresh-start
    /// path — attach paths ignore this field. Zero means no cap.
    pub max_workflow_input_bytes: u64,
    /// Payload cap for `signal_payload` (bytes). Zero means no cap.
    pub max_signal_payload_bytes: u64,
    pub owner: Option<&'a str>,
    pub runbook_url: Option<&'a str>,
    pub severity: Option<&'a str>,
    pub context_headers: Option<std::collections::HashMap<String, String>>,
    /// Soft SLA budget forwarded to [`StartWorkflowParams::sla`] (issue #487).
    pub sla: Option<jiff::SignedDuration>,
    /// When `true`, reject (with [`HarvestError::DebounceFreshStart`]) any call
    /// that would create a **fresh** execution rather than attach to a live
    /// (RUNNING/PAUSED) prior. The HTTP handler sets it for a debounced
    /// workflow. An attach/idempotent call then succeeds and a fresh start is
    /// rejected, decided atomically under the lock of this call (issue #499).
    pub reject_fresh_if_debounced: bool,
    /// Effective workflow-level retry policy (issue #523). Forwarded to
    /// [`StartWorkflowParams::workflow_retry_policy`] on fresh starts.
    pub workflow_retry_policy: Option<serde_json::Value>,
    /// Server-side ceiling on retry attempts. Forwarded to
    /// [`StartWorkflowParams::max_workflow_attempts_ceiling`].
    pub max_workflow_attempts_ceiling: Option<u32>,
    /// The registered [`WorkflowInfo`] of the target workflow. It is used only
    /// to validate `input` against its published JSON Schema (issue #373). It
    /// applies only on a genuine fresh start, never on attach (see
    /// [`HarvestError::InputValidationFailed`]). `None` skips validation: a
    /// schema-less workflow, or a caller that never validates (e.g. the typed
    /// client stub). Every other schema-validation site is at the HTTP JSON
    /// boundary only.
    pub workflow_info: Option<&'a WorkflowInfo>,
    /// Workflow-start provenance override for a fresh start (issue #740).
    /// `None` records the default [`StartSource::SignalWithStart`]; a webhook
    /// `SignalsWithStart` delegation sets `Some(StartSource::Webhook)` so the
    /// fresh run records `webhook` provenance.
    pub start_source_override: Option<StartSource>,
    /// Workflow-start provenance *reference* override for a fresh start
    /// (issue #740).
    ///
    /// `None` keeps the default: the idempotency key, else the `workflow_id`.
    /// The `SignalsWithStart` binding of a broker connector sets the rendered
    /// message coordinates here (issue #944). A broker-triggered run then
    /// records the **same** `start_source_ref` shape for each binding kind.
    /// Without it, the signal-with-start path records the *derived, bounded*
    /// idempotency key of the connector, not the coordinates. The documented
    /// provenance query would then return a different string per binding kind.
    pub start_source_ref_override: Option<String>,
    /// Tenant of a fresh run (issue #1977). An attach ignores it. See
    /// [`StartWorkflowParams::tenant`].
    pub tenant: Option<&'a str>,
}

/// Result of a [`signal_with_start_workflow_execution`] call.
///
/// `started_fresh` distinguishes a freshly inserted run from one attached to
/// an existing live execution. `signal_delivered` reports whether the signal
/// row was queued. It is `false` when the prior execution is terminal (no
/// signal can land). It is also `false` when the idempotency key matched an
/// already enqueued row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalWithStartOutcome {
    pub exec_id: ExecutionId,
    pub workflow_name: String,
    pub workflow_id: String,
    pub state: String,
    pub started_fresh: bool,
    pub signal_delivered: bool,
}

/// Check a payload value against a byte cap, returning `PayloadTooLarge` when exceeded.
/// Zero cap means uncapped (no check performed).
fn check_sws_payload_cap(
    value: &serde_json::Value,
    kind: crate::error::PayloadKind,
    cap: u64,
    workflow_type: &str,
) -> HarvestResult<()> {
    if cap == 0 {
        return Ok(());
    }
    let observed = serde_json::to_string(value).map_or(0, |s| s.len() as u64);
    if observed > cap {
        return Err(crate::error::HarvestError::PayloadTooLarge {
            kind,
            observed_bytes: observed,
            cap_bytes: cap,
            workflow_type: workflow_type.to_string(),
            activity_name: None,
        });
    }
    Ok(())
}

/// Validate `input` against `workflow_info`'s published JSON Schema
/// (issue #373), when one is registered. Called only on a genuine fresh
/// start (see the two call sites in
/// [`signal_with_start_workflow_execution_with_metrics`]). An attach never
/// writes `start_input`. Validation there would reject a call that never
/// uses the value it rejects (issue #918 review).
fn check_sws_input_schema(
    input: &serde_json::Value,
    workflow_info: Option<&WorkflowInfo>,
) -> HarvestResult<()> {
    let Some(info) = workflow_info else {
        return Ok(());
    };
    info.validate_input(input)
        .map_err(|violations| HarvestError::InputValidationFailed { violations })
}
/// Atomically start a workflow if no live run for `(workflow_name, workflow_id)`
/// exists (subject to `reuse_policy`), or signal the existing run otherwise.
///
/// ## Outcome matrix (4 reuse policies × prior execution state)
///
/// | Prior state          | `AllowDuplicate`            | `RejectDuplicate`     | `AllowDuplicateFailedOnly`   | `TerminateIfRunning`         |
/// |----------------------|-----------------------------|-----------------------|------------------------------|------------------------------|
/// | none                 | start + signal              | start + signal        | start + signal               | start + signal               |
/// | RUNNING / SUSPENDED  | signal existing             | `Err(AlreadyExists)`  | signal existing              | cancel + start + signal      |
/// | COMPLETED            | start fresh + signal        | `Err(AlreadyExists)`  | start fresh + signal         | start fresh + signal         |
/// | FAILED               | start fresh + signal        | `Err(AlreadyExists)`  | start fresh + signal         | start fresh + signal         |
/// | CANCELLED            | start fresh + signal        | `Err(AlreadyExists)`  | start fresh + signal         | start fresh + signal         |
/// | TERMINATED           | start fresh + signal        | start fresh + signal  | start fresh + signal         | start fresh + signal         |
///
/// The engine sees "Suspended" workflows as `RUNNING`: running executions
/// whose handler awaits external input. So they behave like `RUNNING` here.
///
/// `TERMINATED` is the *sealed* state set by the reset path (`reset.rs`): the
/// row is released from the partial unique index over
/// `(workflow_name, workflow_id) WHERE state NOT IN ('CONTINUED_AS_NEW',
/// 'TERMINATED')`. A `TERMINATED` row is treated as if the `workflow_id` were
/// free, including under `RejectDuplicate`. This matches the broader
/// [`start_or_load_workflow_execution`] semantics; the reset operator
/// explicitly opted the prior row out of the uniqueness scope.
///
/// `AllowDuplicate` and `AllowDuplicateFailedOnly` diverge from the standalone
/// [`start_or_load_workflow_execution`] for terminal priors. The standalone
/// start returns the existing terminal row. Signal-with-start escalates to a
/// fresh start so the signal can land. This keeps the "no signal silently
/// dropped" invariant of the spec intact. `RejectDuplicate` and
/// `TerminateIfRunning` keep their original semantics.
///
/// ## Event ordering
///
/// On a **fresh start**, this call appends only `WorkflowStarted`. The signal
/// is staged as a pending `harvest_signals` row with the supplied idempotency
/// key. The existing `ingest_pending_signals` path of the worker promotes it
/// to a `SignalReceived` event. That happens *before* the first dispatch of
/// the workflow function. No new `WorkflowEvent` variant is needed.
///
/// On an **attach**, the signal row is queued in the same transaction and the
/// task of the running workflow is woken. The existing signal-delivery path
/// picks it up at the next dispatch boundary.
///
/// On a **cancel + start** (`TerminateIfRunning` + RUNNING prior), the prior
/// execution receives a `WorkflowCancelled` event and moves to `CANCELLED`.
/// Then the fresh start + signal lands, all inside the outer transaction of
/// this function. Diesel-async demotes the inner `conn.transaction(..)`
/// blocks in `cancel_workflow_execution` and
/// `start_or_load_workflow_execution` to savepoints under the outer one. So a
/// crash mid-flight rolls back the cancellation as well. The prior workflow
/// stays RUNNING and the caller can retry from a clean state. This is
/// strictly safer than the two-transaction shape of the standalone
/// `start_or_load_workflow_execution`. That shape can leave a CANCELLED
/// orphan on a crash. The wrapping transaction here makes it all-or-nothing.
///
/// # Errors
///
/// - [`HarvestError::AlreadyExists`] when `RejectDuplicate` rejects.
/// - Propagates queue/event-store failures from the start transaction.
#[allow(clippy::too_many_lines)] // orchestrates idempotency, cap checks, start, TOCTOU retry, and signal atomically
pub async fn signal_with_start_workflow_execution(
    conn: &mut AsyncPgConnection,
    request: SignalWithStartParams<'_>,
) -> HarvestResult<SignalWithStartOutcome> {
    signal_with_start_workflow_execution_with_metrics(conn, request, None, None).await
}

/// Runs [`signal_with_start_workflow_execution`] with an optional metrics
/// recorder and an optional admission-gate mode.
///
/// # Errors
///
/// - [`HarvestError::AlreadyExists`] when `RejectDuplicate` rejects.
/// - Propagates queue/event-store failures from the start transaction.
#[allow(clippy::too_many_lines)] // orchestrates idempotency, cap checks, start, TOCTOU retry, and signal atomically
pub async fn signal_with_start_workflow_execution_with_metrics(
    conn: &mut AsyncPgConnection,
    request: SignalWithStartParams<'_>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
) -> HarvestResult<SignalWithStartOutcome> {
    signal_with_start_workflow_execution_with_metrics_and_codecs(
        conn,
        request,
        metrics,
        gate,
        &store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`signal_with_start_workflow_execution_with_metrics`], encoding
/// `WorkflowStarted.input` / `last_completion_result` through `codecs` (issue
/// #1243).
///
/// # Errors
///
/// Same as [`signal_with_start_workflow_execution_with_metrics`].
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub async fn signal_with_start_workflow_execution_with_metrics_and_codecs(
    conn: &mut AsyncPgConnection,
    request: SignalWithStartParams<'_>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    // Admission gate (issue #618, PR #1014). The fresh-create start calls below
    // take it. So a signal-with-start that CREATES a new execution is gated
    // AUTHORITATIVELY under the `FOR UPDATE` lock of the primitive. That closes
    // the request-internal TOCTOU that an unlocked pre-check leaves open. It is
    // the seal-under-lock/gate-raised-mid-request window that moved the plain
    // `api` start route off an unlocked pre-read. `None` for the
    // continuation/example callers; the HTTP route passes `Some(GateMode::Check)`.
    // The `reject_fresh_if_debounced` branch stays `None`. Debounce owns its own
    // admission (bypass-counted scanner relay).
    gate: Option<crate::admission_gate::GateMode>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<SignalWithStartOutcome> {
    // Single outer transaction: pre-cancel + start (or attach) + signal insert commit
    // atomically. Inner conn.transaction calls become savepoints under this wrapper.
    let (outcome, effects) = Box::pin(
        conn.transaction::<(SignalWithStartOutcome, StartEffects), HarvestError, _>(async |conn| {
            let request = request;
            let mut effects = StartEffects::default();

            // Acquire the business-key admission lock FIRST, before any row
            // lock this transaction takes (issue #1596 review, comment_id
            // 4055601101). `resolve_effective_signal_with_start_policy`
            // below takes `FOR UPDATE` on the incumbent row for
            // `AllowDuplicate`/`AllowDuplicateFailedOnly`. A concurrent
            // ordinary start (`start_or_load_workflow_execution_collect_
            // with_codecs_and_quota_override`) takes this SAME advisory
            // lock before its own row lock. Taking the row lock first here
            // would let the two transactions form a row-lock/advisory-lock
            // cycle, which Postgres resolves by aborting one as a
            // deadlock. One lock order, taken first everywhere, closes it.
            lock_execution_admission(conn, request.workflow_name, request.workflow_id).await?;

            // Issue #1985: a durable promise settles once on this path too.
            // The settlement rules can force or refuse the signal key.
            let signal_key = crate::durable_promise::settlement_idempotency_key(
                request.signal_name,
                &request.signal_payload,
                request.idempotency_key.as_deref(),
            )?
            .map(str::to_owned);

            // Cross-execution dedupe: scope by (workflow_name, workflow_id, key)
            // so escalation/reset paths on a new exec_id do not re-queue the signal.
            // A promise belongs to one run, so its key dedupes per execution
            // only, at the insert below (issue #1985).
            let promise_signal = request
                .signal_name
                .starts_with(crate::durable_promise::PROMISE_SIGNAL_PREFIX);
            if let Some(key) = signal_key.as_deref().filter(|_| !promise_signal)
                && let Some(prior) = lookup_idempotent_signal_dedupe(
                    conn,
                    request.workflow_name,
                    request.workflow_id,
                    key,
                )
                .await?
            {
                return Ok((
                    SignalWithStartOutcome {
                        exec_id: ExecutionId::from_uuid(prior.id),
                        workflow_name: prior.workflow_name,
                        workflow_id: prior.workflow_id,
                        state: prior.state,
                        started_fresh: false,
                        signal_delivered: false,
                    },
                    effects,
                ));
            }

            // 1. Resolve build routing policy for this queue (pre-lock lookup)
            let policy = build_routing::get_build_policy(conn, request.queue_name).await?;
            let _effective_policy = policy.clone().map(|p| p.build_id);

            // 2. Pre-cancel active execution under TerminateIfRunning before start,
            // matching the pre-check pattern in start_or_load_workflow_execution.
            // Runs in a savepoint: if the signal or start cap checks fail below,
            // the cancellation is rolled back.
            if request.reuse_policy == WorkflowIdReusePolicy::TerminateIfRunning
                && !request.reject_fresh_if_debounced
                && let Some(prior) =
                    try_load_by_key(conn, request.workflow_name, request.workflow_id).await?
                && matches!(prior.state.as_str(), "RUNNING" | "PAUSED")
            {
                let prior_exec_id = ExecutionId::from_uuid(prior.id);
                match cancel_workflow_execution_collect_now(
                    conn,
                    prior_exec_id,
                    "terminated by signal-with-start",
                    metrics,
                )
                .await
                {
                    Ok((_cancelled, mut deferred, mut checks, metrics_opt)) => {
                        effects.starts.append(&mut deferred);
                        effects.checks.append(&mut checks);
                        if let Some((wf_name, q_name)) = metrics_opt {
                            effects
                                .cancels
                                .push(StartCancelledRun::terminated(wf_name, q_name));
                        }
                    }
                    Err(HarvestError::NotFound(_)) => {}
                    Err(e) => return Err(e),
                }
            }
            let step = WithStartStep {
                workflow_name: request.workflow_name,
                workflow_id: request.workflow_id,
                exec_id: request.exec_id,
                reuse_policy: request.reuse_policy,
                debounced: request.reject_fresh_if_debounced,
                input: &request.input,
                max_workflow_input_bytes: request.max_workflow_input_bytes,
                workflow_info: request.workflow_info,
                live_states: SWS_LIVE_STATES,
                metrics,
                gate,
                codecs,
            };
            // Provenance is data: a webhook or broker delegation overrides it.
            let start_source = request
                .start_source_override
                .unwrap_or(crate::types::StartSource::SignalWithStart);
            let start_source_ref = request
                .start_source_ref_override
                .as_deref()
                .or(request.idempotency_key.as_deref())
                .or(Some(request.workflow_id));
            let started = start_or_attach(
                conn,
                &step,
                |exec_id, policy| {
                    with_start_params!(request, exec_id, policy, start_source, start_source_ref)
                },
                &mut effects,
            )
            .await?;

            // Issue #1985: a promise skips the cross-run dedupe above. A retry
            // against the same run must still dedupe before the payload cap,
            // so a tightened cap cannot turn a settled retry into an error.
            if promise_signal
                && !started.created
                && let Some(key) = signal_key.as_deref()
                && crate::signal::signal_idempotency_key_exists(conn, started.exec_id, key).await?
            {
                return Ok((
                    SignalWithStartOutcome {
                        exec_id: started.exec_id,
                        workflow_name: started.workflow_name,
                        workflow_id: started.workflow_id,
                        state: started.state,
                        started_fresh: false,
                        signal_delivered: false,
                    },
                    effects,
                ));
            }

            // Check the signal payload cap after start/attach/AlreadyExists
            // resolution. So a RejectDuplicate conflict surfaces as 409
            // AlreadyExists, not 413 PayloadTooLarge, when the payload is also
            // oversized. PAUSED counts as live: the signal is staged and
            // delivered on resume.
            if is_live_state(&started.state, SWS_LIVE_STATES) {
                check_sws_payload_cap(
                    &request.signal_payload,
                    crate::error::PayloadKind::SignalPayload,
                    request.max_signal_payload_bytes,
                    request.workflow_name,
                )?;
            }

            let signal_delivered = if is_live_state(&started.state, SWS_LIVE_STATES) {
                stage_signal_with_idempotency(
                    conn,
                    started.exec_id,
                    request.signal_name,
                    request.signal_payload,
                    signal_key.as_deref(),
                    codecs,
                )
                .await?
            } else {
                false
            };

            Ok((
                SignalWithStartOutcome {
                    exec_id: started.exec_id,
                    workflow_name: started.workflow_name,
                    workflow_id: started.workflow_id,
                    state: started.state,
                    started_fresh: started.created,
                    signal_delivered,
                },
                effects,
            ))
        }),
    )
    .await?;

    effects.run_after_commit(conn, metrics).await;

    Ok(outcome)
}

// ---------------------------------------------------------------------------
// Operator re-run of a terminal workflow (issue #777)
// ---------------------------------------------------------------------------

/// The execution states a re-run SOURCE may be in (issue #777, AC2).
///
/// Deliberately NOT the set of [`crate::erase::is_terminal_state`]. That set
/// includes `CONTINUED_AS_NEW`. A re-run of a chain predecessor would
/// duplicate the work its successor does or did. The LATEST run of the chain
/// is the re-runnable one.
pub const RERUNNABLE_SOURCE_STATES: &[&str] = &[
    "COMPLETED",
    "FAILED",
    "CANCELLED",
    "TIMED_OUT",
    "TERMINATED",
];

/// Caller-supplied inputs for [`rerun_workflow_execution`] (issue #777).
///
/// Everything the new run needs that is NOT cloned from the source row. That
/// is the optional operator overrides, the attribution actor, and the
/// server-side ceilings/caps that the calling layer resolves.
pub struct RerunRequest<'a> {
    /// Replacement input for the new run. `None` = clone the stored input of
    /// the source VERBATIM. `Some(Value::Null)` IS a real override: it
    /// replaces the clone with `null`. The `Option` distinguishes "field
    /// absent" from "explicit JSON null", which a bare `Value` could not.
    pub input_override: Option<serde_json::Value>,
    /// Business-key override. `None` = reuse the source's `workflow_id`.
    pub workflow_id_override: Option<&'a str>,
    /// Operator attribution stamped on the new run's `started_by` column
    /// (issue #740). Re-run joins the existing actor-attribution writers
    /// (the plain start, signal-/update-with-start, batch start, manual
    /// schedule trigger, and the Vantage UI trigger all stamp it too).
    pub started_by: Option<&'a str>,
    /// Pre-resolved per-key concurrency group key (issue #247), resolved by the
    /// caller from the target `WorkflowInfo` against the EFFECTIVE input.
    pub concurrency_key: Option<String>,
    /// Per-key concurrency cap (issue #247); required whenever
    /// [`Self::concurrency_key`] is `Some`.
    pub concurrency_limit: Option<u32>,
    /// Per-key overflow strategy (issue #811).
    ///
    /// A re-run is a **new** admission for the key, so a workflow declaring
    /// `cancel_running` supersedes the incumbent here too. With `Defer`, an
    /// operator re-run could wait behind the very run the author declared
    /// should be superseded. Then the "at most N non-terminal runs per key,
    /// newest wins" invariant would hold on the start route but not here.
    pub concurrency_on_conflict: crate::concurrency::ConcurrencyOnConflict,
    /// Effective workflow-input byte cap (issue #252).
    pub max_workflow_input_bytes: u64,
    /// Server-side ceiling on the per-run execution timeout (issue #243).
    pub max_execution_timeout_ceiling: Option<jiff::SignedDuration>,
    /// Server-side ceiling on the chain-scoped lifetime cap (issue #617).
    pub max_workflow_chain_timeout_ceiling: Option<jiff::SignedDuration>,
    /// Server-side ceiling on workflow-level retry attempts (issue #523).
    pub max_workflow_attempts_ceiling: Option<u32>,
    /// W3C trace context captured at the call site (ADR-0001 §3).
    pub trace_context: Option<TraceContextCarrier>,
}

/// Outcome of a successful [`rerun_workflow_execution`] (issue #777).
#[derive(Debug, Clone)]
pub struct RerunOutcome {
    /// The brand-new execution started by the re-run.
    pub exec_id: ExecutionId,
    /// Workflow type (always the source's — a re-run never changes it).
    pub workflow_name: String,
    /// Business key the new run was started under.
    pub workflow_id: String,
    /// State of the new run (normally `RUNNING`).
    pub state: String,
    /// The source execution this run was re-run from.
    pub reran_from: ExecutionId,
    /// The terminal state of the source as observed BEFORE any sealing. After
    /// the seal to `CONTINUED_AS_NEW`, this and the `workflow.rerun` audit row
    /// that carries it are the only ROW-level record of how the source
    /// finished. The `harvest_events` history of the source survives the seal
    /// untouched. So the terminal event is still the authoritative forensic
    /// record.
    pub source_prior_state: String,
    /// Whether the source row was sealed to `CONTINUED_AS_NEW` to free its
    /// business key for the new run.
    pub source_sealed: bool,
}

/// Run the shard-consistency guard's occupancy fan-out for a `workflow_id`
/// override, reusing the source's own connection for its own shard (issue
/// #1308).
///
/// Reports [`crate::external_target_location::CrossShardOccupancy::Indeterminate`]
/// with no uninspected shards when no sharded pool is configured. That
/// matches the fail-closed posture the pre-#1308 hash rejection took for
/// every divergent override. So an embedder that never wires one up sees no
/// behavior change.
pub(crate) async fn rerun_cross_shard_occupancy(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    target_wf_id: &str,
    source_shard: crate::types::ShardId,
) -> crate::external_target_location::CrossShardOccupancy {
    let Some(pool) = crate::shard::GLOBAL_SHARDED_POOL
        .read()
        .ok()
        .and_then(|p| p.clone())
    else {
        return crate::external_target_location::CrossShardOccupancy::Indeterminate {
            uninspected: Vec::new(),
        };
    };
    let router = crate::shard::GLOBAL_SHARD_ROUTER
        .read()
        .ok()
        .and_then(|g| g.clone());
    crate::external_target_location::check_cross_shard_occupancy(
        &pool,
        router.as_ref(),
        workflow_name,
        target_wf_id,
        Some((source_shard, conn)),
    )
    .await
}

/// Re-run a terminal workflow execution: start a BRAND-NEW execution from the
/// source run's recorded start parameters (issue #777).
///
/// The complement to reset (issue #148), which forks an execution *mid-history*
/// so the surviving prefix is replayed. A re-run replays nothing. It starts the
/// whole workflow over with the same inputs. An operator wants that after a fix
/// to a transient downstream failure.
///
/// ## Cloned from the source row
///
/// - input (unless overridden), queue, and memo.
/// - search attributes, minus the six replay-non-determinism diagnostic keys
///   (issue #603). They are dropped entirely when the source was PII-erased
///   (issue #495).
/// - execution timeout, chain timeout, SLA, and `owner`/`runbook_url`/`severity`.
/// - context headers, workflow retry policy, and completion callbacks.
///
/// The input is passed VERBATIM and is never decoded. The stored bytes are
/// byte-for-byte what the original start wrote. So an encrypted or
/// codec-encoded input re-runs identically.
///
/// ## NOT carried over
///
/// - `priority` (issue #249) is not stored on the execution row, so it cannot
///   be recovered; the new run starts at [`Priority::default`].
/// - `schedule_id` / `scheduled_for` / `origin` are cleared, like a reset fork.
///   Scheduled carryover deliberately excludes an operator intervention (issue
///   #488). So a re-run of an old slot cannot roll the incremental cursor of a
///   later run backward.
/// - Continue-as-new backlinks and the retry chain: the new run is a fresh
///   chain origin at attempt 1.
///
/// ## Business-key handling
///
/// When the new run reuses the `workflow_id` of the source (the default), the
/// source row is SEALED to `CONTINUED_AS_NEW`. The partial active-uniqueness
/// index then frees the key. Its `output` and `error` stay untouched. An
/// explicit repair keeps its original `completed_at`. So the seal loses no
/// forensic information beyond the state string, which is returned as
/// [`RerunOutcome::source_prior_state`].
///
/// A **schedule-attributed** source (`schedule_id IS NOT NULL`) may NOT be
/// sealed. `CONTINUED_AS_NEW` falls outside the state sets of
/// `resolve_carryover`. A seal of the most recent slot would roll the
/// incremental cursor of the next fire backward (issue #488). It would also
/// deflate the success ratio of the schedule (issue #534). Such a source is
/// rejected with [`HarvestError::Config`]; re-run it under an explicit
/// `workflow_id` override, which never seals.
///
/// ## Lock ordering
///
/// This is the only primitive that locks TWO execution rows. It locks in
/// **source-PK order first, then business-key-occupant order**. The source
/// row is taken `FOR UPDATE` by primary key (step 1). Only then is the current
/// holder of the target `workflow_id` locked (step 4). Two concurrent re-runs
/// of the SAME source serialize correctly on the first lock. The loser sees
/// the sealed `CONTINUED_AS_NEW` state and is rejected, not double-started.
///
/// The one contrived ABBA window is two concurrent re-runs that cross-reference
/// each other's `workflow_id` override (A's source is B's target key and vice
/// versa). Postgres self-heals that via `deadlock_timeout`, aborting one side —
/// which surfaces as a `Database` error (500) the operator simply retries. It is
/// not prevented by construction because no total order over the two rows exists
/// without a lookup that would itself need a lock. Compare the per-table
/// conventions documented in `timeout.rs`.
///
/// ## Errors
///
/// - [`HarvestError::NotFound`] when `source_exec_id` does not exist.
/// - [`HarvestError::Config`] (a 409-shaped state conflict). This covers
///   several source states and guard failures:
///   - the source is non-terminal, or is `CONTINUED_AS_NEW`.
///   - the source already has an automatic workflow-level retry successor
///     (issue #523 — see the retry-chain gate above).
///   - the source has an erased input (issue #495) and no explicit override
///     was supplied.
///   - the source is schedule-attributed and would need to be sealed (see
///     above).
///   - the source's shard has been drained out of `writable_shards` (see the
///     shard-writability gate above).
///   - the target business key is held by a different live execution.
///   - a `workflow_id` override routes to a different shard than the source.
///     That shard is occupied by a live run elsewhere, or could not be
///     checked (see the shard-consistency guard above).
///   - a stored `context_headers` / `workflow_retry_policy` value cannot be
///     parsed. A faithful clone must never silently drop a field.
/// - [`HarvestError::AlreadyExists`] when a `workflow_id` override collides with
///   a live execution.
/// - [`HarvestError::AdmissionBlocked`] when an active gate blocks the start.
/// - [`HarvestError::Database`] for query failures.
#[allow(clippy::too_many_lines)] // one atomic transaction: lock, gate, clone, start, seal-repair
pub async fn rerun_workflow_execution(
    conn: &mut AsyncPgConnection,
    source_exec_id: ExecutionId,
    request: RerunRequest<'_>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> HarvestResult<RerunOutcome> {
    rerun_workflow_execution_with_codecs(
        conn,
        source_exec_id,
        request,
        metrics,
        &store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`rerun_workflow_execution`], encoding `WorkflowStarted.input` /
/// `last_completion_result` through `codecs` (issue #1243).
///
/// # Errors
///
/// Same as [`rerun_workflow_execution`].
#[allow(clippy::too_many_lines)]
pub async fn rerun_workflow_execution_with_codecs(
    conn: &mut AsyncPgConnection,
    source_exec_id: ExecutionId,
    request: RerunRequest<'_>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<RerunOutcome> {
    let (outcome, deferred_starts, deferred_checks, cancel_metrics) =
        Box::pin(conn.transaction::<(
            RerunOutcome,
            Vec<DeferredTriggerStart>,
            Vec<(ExecutionId, String)>,
            Vec<StartCancelledRun>,
        ), HarvestError, _>(async |conn| {
            let request = request;

            // 1. Lock the source row FIRST, checks after. Two concurrent
            // re-runs of the same source must serialize. The loser then sees
            // the sealed CONTINUED_AS_NEW state and is rejected, so only one
            // run starts.
            let source: WorkflowExecution = harvest_workflow_executions::table
                .find(source_exec_id.as_uuid())
                .select(WorkflowExecution::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(database_error)?
                .ok_or_else(|| {
                    HarvestError::NotFound(format!("workflow execution {source_exec_id}"))
                })?;

            // 2. Source-state gate (AC2), with distinct operator-actionable messages.
            if !RERUNNABLE_SOURCE_STATES.contains(&source.state.as_str()) {
                return Err(HarvestError::Config(
                    if source.state == "CONTINUED_AS_NEW" {
                        format!(
                            "workflow execution {source_exec_id} continued-as-new; \
                         re-run the chain's latest run instead"
                        )
                    } else {
                        format!(
                            "workflow execution {source_exec_id} is not terminal (state {}); \
                         re-run is for finished work — cancel or terminate it first, \
                         or use reset to fork a live run",
                            source.state
                        )
                    },
                ));
            }

            // 2b. Retry-chain gate (issue #777 PR #1152). A FAILED source may
            // already have an automatic workflow-level retry successor (issue
            // #523). While attempts remain, `persist_workflow_failure` starts
            // one atomically, with `retry_of_exec_id` pointing back here. It
            // does so in the SAME transaction that seals this row FAILED. A
            // re-run of such a predecessor races a THIRD execution against the
            // successor the engine already started. That duplicates the side
            // effects of the workflow. The CONTINUED_AS_NEW branch above
            // enforces the same rule: the LATEST run of the chain is the
            // re-runnable one. This applies it to the retry chain. Existence
            // alone disqualifies, whatever the state of the successor. Even a
            // successor that SINCE completed means this failure was already
            // superseded. Only FAILED sources can have a retry successor.
            // Workflow-level retry never fires from
            // COMPLETED/CANCELLED/TIMED_OUT/TERMINATED. So the query is
            // skipped for the other four re-runnable states.
            if source.state == "FAILED" {
                let has_retry_successor: bool = diesel::select(diesel::dsl::exists(
                    harvest_workflow_executions::table.filter(
                        harvest_workflow_executions::retry_of_exec_id
                            .eq(Some(source_exec_id.as_uuid())),
                    ),
                ))
                .get_result(conn)
                .await
                .map_err(database_error)?;
                if has_retry_successor {
                    return Err(HarvestError::Config(format!(
                        "workflow execution {source_exec_id} already has an automatic retry \
                         successor (issue #523); re-run the chain's latest attempt instead"
                    )));
                }
            }

            // 3. Erasure gate (issue #495): a tombstoned input would re-run the
            // workflow against `{"_harvest_erased": true}`. Applies only when
            // the input would be cloned.
            if request.input_override.is_none()
                && crate::erase::execution_input_is_erased(&source.input)
            {
                return Err(HarvestError::Config(format!(
                    "workflow execution {source_exec_id} has had its input erased (issue #495); \
                     supply an explicit `input` to re-run"
                )));
            }

            // 2c. Shard-writability gate (issue #777 PR #1152). The caller
            // pins this whole transaction to `source.shard_id`. It acquires
            // the connection via `db_conn_for_execution(source_exec_id)`
            // before this function runs. So a re-run can only land the NEW
            // execution on that same physical shard, with or without a
            // `workflow_id` override. A re-run is a brand-new admission (a
            // fresh `WorkflowStarted`). That is exactly the operation
            // `writable_shards` gates: "placing new work on a shard the
            // operator is draining contradicts the drain" (`docs/sharding.md`).
            // The override path is protected indirectly. The
            // shard-consistency guard below uses
            // `ShardRouter::pick_for_new_workflow`, which resolves only to a
            // WRITABLE shard. The DEFAULT (no-override) path had no
            // protection. So reject up front, and never land the new run on
            // a shard the operator removed from `writable_shards`. When the
            // process-global router is unavailable, assume writable. The
            // shard-consistency guard below uses the same documented fallback.
            let source_shard = crate::types::ShardId::new(source.shard_id);
            let source_shard_writable = crate::shard::GLOBAL_SHARD_ROUTER
                .read()
                .ok()
                .and_then(|guard| guard.as_ref().cloned())
                .is_none_or(|router| router.is_writable(source_shard));
            if !source_shard_writable {
                return Err(HarvestError::Config(format!(
                    "source execution {source_exec_id} lives on shard {source_shard}, which \
                     is not currently accepting new workflows; it is being drained — re-run \
                     is not supported while its shard is non-writable"
                )));
            }

            let target_wf_id = request
                .workflow_id_override
                .unwrap_or(source.workflow_id.as_str());

            // 3b. Shard-consistency guard (issue #777 PR #1152; occupancy
            // check added for issue #1308). A `workflow_id` override
            // routing to a DIFFERENT shard than the source's is not itself
            // refused any more. This whole transaction runs on ONE connection.
            // That connection is pinned to `source.shard_id`, acquired by the
            // caller before this function is even entered. So the new run can
            // only ever be created THERE — never on the override's
            // hash-derived shard. That is fine when the override key is
            // actually free. The new run lands on the source's shard,
            // residency-correct when the source was pinned there (issue
            // #697), and reachable by business key (issue #1146). It is
            // unsafe only when a live run of the override key already exists
            // elsewhere. The override's own `RejectDuplicate` check below can
            // see only the source's shard. So this asks
            // [`crate::external_target_location::check_cross_shard_occupancy`]
            // (issue #1146's observation-based fan-out) instead of refusing on
            // the hash mismatch alone.
            //
            // The occupancy fan-out is a READ, not a lock. A live run of the
            // key could still be created elsewhere between this check and the
            // insert below. This narrows the pre-#1308 race window rather
            // than closing it. The pre-#1308 window was the whole operation,
            // unconditionally refused. A shard that cannot be inspected is
            // reported `Indeterminate` and rejected exactly like a confirmed
            // occupant. This transaction must decide now, with no retry queue
            // to fall back on, matching the pre-#1308 posture for every
            // divergent override.
            //
            // When the process-global router is unavailable, no divergence is
            // knowable, so do not refuse. The doc of
            // `shard::external_target_owning_shard` records the same rule for
            // its remaining callers. This guard calls `pick_for_new_workflow`
            // directly, not through that function.
            if target_wf_id != source.workflow_id {
                let expected_shard = crate::shard::GLOBAL_SHARD_ROUTER
                    .read()
                    .ok()
                    .and_then(|guard| guard.as_ref().cloned())
                    .map(|router| {
                        router.pick_for_new_workflow(&source.workflow_name, target_wf_id)
                    });
                if let Some(expected) = expected_shard
                    && expected != source_shard
                {
                    let occupancy = rerun_cross_shard_occupancy(
                        conn,
                        &source.workflow_name,
                        target_wf_id,
                        source_shard,
                    )
                    .await;
                    match occupancy {
                        crate::external_target_location::CrossShardOccupancy::Free => {}
                        crate::external_target_location::CrossShardOccupancy::Occupied {
                            shard,
                        } => {
                            return Err(HarvestError::Config(format!(
                                "workflow_id override '{target_wf_id}' is already held by a \
                                 live run on shard {shard}; re-run without an override, or \
                                 start a fresh execution directly under the target \
                                 workflow_id"
                            )));
                        }
                        crate::external_target_location::CrossShardOccupancy::Indeterminate {
                            uninspected,
                        } => {
                            let uninspected = uninspected
                                .iter()
                                .map(|u| format!("shard {} ({})", u.shard, u.reason))
                                .collect::<Vec<_>>()
                                .join(", ");
                            return Err(HarvestError::Config(format!(
                                "workflow_id override '{target_wf_id}' routes to shard \
                                 {expected}, but the fan-out could not check every expected \
                                 shard for a live run of the key: {uninspected}. Refusing to \
                                 risk two live runs sharing one business key — retry the re-run"
                            )));
                        }
                    }
                }
            }

            // 4. Resolve the reuse policy against whoever currently holds the
            // target business key, under this transaction's lock.
            let (reuse_policy, will_seal) = if target_wf_id == source.workflow_id {
                match try_load_active_execution_for_update(
                    conn,
                    &source.workflow_name,
                    target_wf_id,
                )
                .await?
                {
                    // The source itself still holds the key (COMPLETED / FAILED /
                    // CANCELLED / TIMED_OUT are all inside the active-uniqueness
                    // index). Seal it via the replace path to free the key.
                    Some(other) if other.id == source.id => {
                        (WorkflowIdReusePolicy::TerminateIfRunning, true)
                    }
                    // A DIFFERENT execution now holds the key — never seal it.
                    Some(other) => {
                        return Err(HarvestError::Config(format!(
                            "workflow_id '{target_wf_id}' is now held by a different execution \
                             {} (state {}); re-run that execution instead, or supply a \
                             workflow_id override",
                            ExecutionId::from_uuid(other.id),
                            other.state
                        )));
                    }
                    // The source is sealed (TERMINATED) and nothing holds the
                    // key: a plain fresh insert.
                    None => (WorkflowIdReusePolicy::RejectDuplicate, false),
                }
            } else {
                // An override key: create only if free (an occupied key surfaces
                // as AlreadyExists → 409).
                (WorkflowIdReusePolicy::RejectDuplicate, false)
            };

            // 4b. A schedule-attributed source may NOT be sealed (issues #488 /
            // #534). `replace_execution` sets only `state` + `completed_at`.
            // So the sealed row keeps its `schedule_id`/`scheduled_for`, and
            // its state becomes `CONTINUED_AS_NEW`. That state is in NEITHER
            // set of `resolve_carryover`. The next scheduled fire would then
            // resolve `last_completion_result` from the PRIOR slot. That would
            // roll an incremental cursor BACKWARD. Also `schedule_run_state_summary`
            // would silently move the slot out of `succeeded` and deflate the
            // cadence success ratio. The `workflow_id`-override path does not
            // seal and stays fully available. Its new run carries
            // `schedule_id: None`, like a reset fork: scheduled carryover
            // excludes operator interventions.
            if will_seal && source.schedule_id.is_some() {
                return Err(HarvestError::Config(format!(
                    "source execution {source_exec_id} is schedule-attributed (schedule {}, \
                     slot {}); sealing it would break the schedule's carryover and \
                     run-history lineage — re-run with an explicit workflow_id override \
                     instead",
                    source
                        .schedule_id
                        .map_or_else(|| "?".to_string(), |s| s.to_string()),
                    source
                        .scheduled_for
                        .map_or_else(|| "?".to_string(), crate::time::rfc3339),
                )));
            }

            // 5. Capture the pre-seal forensic values BEFORE the start path can
            // overwrite them: the state string is otherwise lost to the seal, and
            // `replace_execution` stamps `completed_at = now()`.
            let source_prior_state = source.state.clone();
            let source_completed_at = source.completed_at;
            let source_exec_id_str = source_exec_id.to_string();

            // issue #495 interaction: `erase_workflow_payloads` tombstones the
            // `memo` and `search_attrs` columns to `{"_harvest_erased": true}`
            // as well as `input`. The erasure gate in step 3 inspects only
            // `input`, and an override skips it. Without this, a re-run with
            // an override of an erased source clones those tombstones verbatim
            // onto a fresh, NEVER-erased run. That pollutes `?search_attr=`
            // filtering. It also misleads compliance tooling into the belief
            // that the new run was erased. Drop them.
            // (`context_headers` is NULLed rather than tombstoned by the row
            // scrub. So it needs no equivalent test.)
            //
            // The start path below encodes memo and input itself, so it needs
            // the plaintext (issue #1979). A tombstone is not an envelope, so
            // it decodes to itself and the filter still sees it.
            let source_memo = codecs
                .decode_column_opt(source.memo.as_ref())?
                .filter(|v| !crate::erase::is_erasure_tombstone(v));
            let source_input = match &request.input_override {
                Some(input) => input.clone(),
                None => codecs.decode_column(&source.input)?,
            };

            // Strip the six replay-non-determinism diagnostic keys (issue
            // #603). A re-run has never diverged, so it must not show a phantom
            // "blocked" reason from the source. Guarded on `Some` so a source
            // with no search_attrs does not gain a stray `{}`.
            let rerun_search_attrs = source
                .search_attrs
                .clone()
                .filter(|v| !crate::erase::is_erasure_tombstone(v))
                .map(|attrs| {
                    crate::worker::apply_raw_search_attrs_patch_in_memory(
                        Some(attrs),
                        &crate::worker::nd_search_attrs_clear_patch(),
                    )
                    .unwrap_or_default()
                });

            // Faithful clone of the two stored-JSON start parameters (issue
            // #777). A parse failure must NOT silently DROP the field. The new
            // run would then start without the retry policy or the context
            // headers the operator believes it inherited. A validated start
            // path wrote both values, so this is defensive. A corrupt stored
            // value fails loudly on an operator route and does not degrade
            // the re-run. That matches the fail-loud posture of the repo.
            let rerun_context_headers = match source.context_headers.clone() {
                None => None,
                // The start path encodes the headers again (issue #2043). The
                // error text names no value, because the value is plaintext.
                Some(v) => Some(serde_json::from_value(codecs.decode_column(&v)?).map_err(
                    |_| {
                        HarvestError::Config(format!(
                            "source execution {source_exec_id} has an unparseable stored \
                             `context_headers` value; re-run cannot faithfully clone it"
                        ))
                    },
                )?),
            };
            // A re-run keeps the source of the stored policy too (issue #2409).
            let (rerun_retry_policy, rerun_retry_source) = match &source.workflow_retry_policy {
                None => (None, crate::workflow_retry::RetryPolicySource::Type),
                Some(v) => {
                    let (policy, source_of_policy) = crate::workflow_retry::decode_stored(v)
                        .ok_or_else(|| {
                            HarvestError::Config(format!(
                                "source execution {source_exec_id} has an unparseable stored \
                                 `workflow_retry_policy` value; re-run cannot faithfully \
                                 clone it"
                            ))
                        })?;
                    (Some(policy), source_of_policy)
                }
            };

            let params = StartWorkflowParams {
                workflow_name: &source.workflow_name,
                workflow_id: target_wf_id,
                // Stay on the source's shard: a re-run is the same logical work.
                exec_id: ExecutionId::new_for_shard(source_shard),
                // Decoded above. The start path encodes it once more, under
                // the active key (issue #1979).
                input: source_input.into(),
                parent_id: None,
                queue_name: &source.queue_name,
                // The row value IS the effective (already ceiling-clamped) timeout.
                execution_timeout: source.execution_timeout,
                memo: source_memo,
                search_attrs: rerun_search_attrs,
                reuse_policy,
                conflict_policy: crate::types::WorkflowIdConflictPolicy::Unspecified,
                trace_context: request.trace_context.clone(),
                max_execution_timeout_ceiling: request.max_execution_timeout_ceiling,
                chain_execution_timeout: source.chain_execution_timeout,
                max_workflow_chain_timeout_ceiling: request.max_workflow_chain_timeout_ceiling,
                // A re-run is a fresh chain ORIGIN, never a continuation.
                inherited_chain_deadline_at: None,
                concurrency_key: request.concurrency_key.clone(),
                concurrency_limit: request.concurrency_limit,
                concurrency_on_conflict: request.concurrency_on_conflict,
                // Documented gap: priority (issue #249) lives on the task-queue
                // row, not the execution row, so it cannot be recovered here.
                priority: Priority::default(),
                // The re-run keeps the source run's tenant: a valid source
                // quota key is its fairness key (issue #1976).
                fairness_key: crate::queue_fairness::fairness_key_for(
                    None,
                    source.quota_key.as_deref(),
                ),
                max_workflow_input_bytes: request.max_workflow_input_bytes,
                start_at: None,
                delay: None,
                max_workflow_start_delay: None,
                owner: source.owner.as_deref(),
                runbook_url: source.runbook_url.as_deref(),
                severity: source.severity.as_deref(),
                context_headers: rerun_context_headers,
                sla: source.sla,
                // Reset-fork precedent: an operator intervention is excluded
                // from scheduled carryover (issue #488), so re-running an old
                // slot cannot roll a later run's cursor backward.
                schedule_id: None,
                scheduled_for: None,
                origin: None,
                // A fresh retry chain.
                workflow_attempt: 1,
                workflow_retry_policy: rerun_retry_policy,
                workflow_retry_source: rerun_retry_source,
                retry_of_exec_id: None,
                max_workflow_attempts_ceiling: request.max_workflow_attempts_ceiling,
                completion_callbacks: source.completion_callbacks.clone(),
                start_source: StartSource::Rerun,
                start_source_ref: Some(source_exec_id_str.as_str()),
                started_by: request.started_by,
                // A re-run belongs to the tenant of its source (issue #1977).
                tenant: source.tenant.as_deref(),
            };

            let (started, deferred_starts, deferred_checks, cancel_metrics) =
                start_or_load_workflow_execution_collect_with_codecs(
                    conn,
                    params,
                    /* in_outer_transaction = */ true,
                    /* reject_fresh_if_debounced = */ false,
                    metrics,
                    Some(crate::admission_gate::GateMode::Check),
                    codecs,
                )
                .await?;

            // 6. A re-run MUST create. An attach would return 201 for a run the
            // operator did not start — reject it and roll the transaction back.
            if !started.created {
                return Err(HarvestError::Config(format!(
                    "re-run of workflow execution {source_exec_id} did not create a new \
                     execution (attached to {} in state {}); re-run that execution instead",
                    started.exec_id, started.state
                )));
            }

            // 7. `completed_at` repair. `replace_execution` stamps the seal with
            // `now()`. That rewrites the real finish time of the source, the
            // one durable record of when the original work ended. Restore it,
            // and touch NOTHING else (never state/output/error).
            //
            // Guarded on `Some`. A NULL write would UNDO the `now()` stamp of
            // `replace_execution`. The sealed row would then never be eligible
            // for retention, which requires `completed_at IS NOT NULL`. So a
            // source with no recorded finish time keeps the stamp of the seal.
            // Defensive — every engine writer that reaches a re-runnable terminal
            // state stamps `completed_at`, so a `None` here is not reachable today.
            if let (true, Some(completed_at)) = (will_seal, source_completed_at) {
                diesel::update(
                    harvest_workflow_executions::table
                        .find(source.id)
                        .filter(harvest_workflow_executions::state.eq("CONTINUED_AS_NEW")),
                )
                .set(harvest_workflow_executions::completed_at.eq(completed_at.to_diesel()))
                .execute(conn)
                .await
                .map_err(database_error)?;
            }

            Ok((
                RerunOutcome {
                    exec_id: started.exec_id,
                    workflow_name: started.workflow_name,
                    workflow_id: started.workflow_id,
                    state: started.state,
                    reran_from: source_exec_id,
                    source_prior_state,
                    source_sealed: will_seal,
                },
                deferred_starts,
                deferred_checks,
                cancel_metrics,
            ))
        }))
        .await?;

    // Post-commit side effects (mirrors `signal_with_start_workflow_execution_with_metrics`):
    // a rolled-back transaction must never leave trigger workflows started.
    for start in deferred_starts {
        start.spawn();
    }
    let _ = check_and_report_unfinished_handlers_batch(conn, &deferred_checks, metrics).await;
    if let Some(m) = metrics {
        emit_start_cancel_metrics(m, &cancel_metrics);
    }

    Ok(outcome)
}

/// Pick the policy for `start_or_load_workflow_execution`, from the requested
/// policy and the current prior-run state. For signal-with-start,
/// `AllowDuplicate` and `AllowDuplicateFailedOnly` become `TerminateIfRunning`
/// when the prior run is non-RUNNING. So the "no signal silently dropped"
/// invariant of the spec holds on terminal priors. `RejectDuplicate` and
/// `TerminateIfRunning` are returned unchanged.
async fn resolve_effective_signal_with_start_policy(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    requested: WorkflowIdReusePolicy,
) -> HarvestResult<WorkflowIdReusePolicy> {
    if !matches!(
        requested,
        WorkflowIdReusePolicy::AllowDuplicate | WorkflowIdReusePolicy::AllowDuplicateFailedOnly
    ) {
        return Ok(requested);
    }
    // Take the row lock here so the observed state persists through the
    // `FOR UPDATE` lookup of `start_or_load_workflow_execution` below.
    // Without it, a workflow could go RUNNING -> terminal between this read
    // and the lock of the start path. The spec-prohibited "attach to
    // terminal, drop signal" outcome could then come back. Both calls share
    // one connection and outer transaction. So this lock is held through the
    // start path and released only on outer commit or rollback.
    let Some(existing) =
        try_load_active_execution_for_update(conn, workflow_name, workflow_id).await?
    else {
        return Ok(requested);
    };
    if matches!(existing.state.as_str(), "RUNNING" | "PAUSED") {
        // PAUSED is a non-terminal active state (issue #383). Keep the
        // requested policy so the start path attaches to the existing run.
        // The signal is queued for delivery on resume, as with a direct
        // send_signal. Only a truly terminal prior is upgraded below.
        Ok(requested)
    } else {
        // Non-RUNNING prior under a non-rejecting policy. Upgrade, so the
        // start transaction takes the `replace_execution` path (seal prior,
        // insert fresh, append WorkflowStarted). Then the signal can land.
        Ok(WorkflowIdReusePolicy::TerminateIfRunning)
    }
}

/// Domain-separated advisory-lock namespace for one `(workflow_name,
/// workflow_id)` business key (issue #948, comment 4053489196).
///
/// Length-prefixes `workflow_name` so two distinct keys can never resolve to
/// the same namespace string. A bare `format!("{workflow_name}:{workflow_id}")`
/// would let `("ab", "c")` and `("a", "b:c")` hash identically, since both
/// join to `"ab:c"`-shaped text once either field itself contains the `:`
/// separator. Recording the decimal length up front fixes exactly where
/// `workflow_name` ends, so no content in either field can shift the
/// boundary.
#[cfg(feature = "db")]
fn admission_lock_namespace(workflow_name: &str, workflow_id: &str) -> String {
    format!(
        "exec_admission:v1:{}:{workflow_name}:{workflow_id}",
        workflow_name.len()
    )
}

/// Serialize the whole admission decision for one `(workflow_name,
/// workflow_id)` business key behind a transaction-scoped advisory lock
/// (issue #948, comment 4053489196, follow-up to c52d895).
///
/// Taken unconditionally, first, inside the admission transaction in
/// [`start_or_load_workflow_execution_collect_with_codecs_and_quota_override`].
/// Every reuse policy funnels through that one transaction. This single
/// call point therefore serializes the occupant check, the reconciled-seal
/// lookup, and the fresh `INSERT`, against every other start racing the
/// same key.
///
/// Also taken first, for the same reason, at the top of the outer
/// transactions in `signal_with_start_workflow_execution_with_metrics_and_
/// codecs` and `update_with_start_workflow_execution_with_metrics_and_
/// codecs` (issue #1596 review, `comment_id` 4055601101). Both resolve their
/// effective reuse policy through a `FOR UPDATE` row lock on the incumbent
/// row. Taking that row lock before this advisory lock would let a
/// concurrent ordinary start -- which takes this lock first -- form a
/// row-lock/advisory-lock cycle. One lock order, taken first on every
/// admission path, closes it.
///
/// # Why the partial unique index does not already do this
///
/// The active-uniqueness index only covers non-sealed rows. A reconciled
/// `MIGRATED` seal is deliberately excluded from it too (issue #1317). Two
/// concurrent starts can therefore both find no occupant, and both read
/// the same reconciled seal, and both act on it. A third transaction's
/// plain `INSERT` for the same key can land in between. Nothing in the
/// index serializes that interleaving. This lock closes the window for
/// every reuse policy, not only the two that read the reconciled seal.
///
/// `pg_advisory_xact_lock` releases automatically at commit or rollback, so
/// it needs no explicit unlock and cannot outlive the admission
/// transaction it guards.
#[cfg(feature = "db")]
async fn lock_execution_admission(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<()> {
    let namespace = admission_lock_namespace(workflow_name, workflow_id);
    diesel::sql_query("SELECT pg_advisory_xact_lock(hashtext($1)::bigint)")
        .bind::<diesel::sql_types::Text, _>(namespace)
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(database_error)?;
    Ok(())
}

/// Locking variant of [`try_load_by_key`] used by
/// [`signal_with_start_workflow_execution`]'s resolver. Returns `None` when
/// no active execution exists. Takes `FOR UPDATE`, so the outer transaction
/// of the caller holds the row lock until commit. That prevents a RUNNING ->
/// terminal race between the resolver decision and the `FOR UPDATE` lookup of
/// the start path.
async fn try_load_active_execution_for_update(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<Option<WorkflowExecution>> {
    // An observed-terminal `MIGRATED` seal no longer occupies the
    // active-uniqueness slot (issue #1317). The widened index already
    // excludes it. Callers of this function read `Some` as "a prior
    // occupies the slot": the admission gate's
    // `start_will_create_new_execution` check, and the `signal_with_start`
    // policy resolver. Neither has a `seal_observed_terminal` check of its
    // own. A sole reconciled seal must therefore read as `None` here,
    // matching the INSERT it would not actually block.
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_workflow_executions::state.ne_all(["CONTINUED_AS_NEW", "TERMINATED"]))
        .filter(harvest_workflow_executions::migrated_run_terminal_at.is_null())
        .select(WorkflowExecution::as_select())
        .for_update()
        .first(conn)
        .await
        .optional()
        .map_err(database_error)
}

/// Cross-execution idempotency dedupe for `signal_with_start`.
///
/// Returns the most recent workflow execution of `(workflow_name, workflow_id)`
/// that has a `harvest_signals` row with this `idempotency_key`. The per-shard
/// partial unique index on `(workflow_exec_id, idempotency_key)` enforces
/// uniqueness within one execution only. This query scopes the dedupe to the
/// logical workflow. A webhook retry can arrive after the prior signal drove
/// its execution to a terminal state. It is then recognised as a duplicate
/// and short-circuited before any fresh start or replacement.
/// Read-only shared committed-replay lookup for `signal_with_start`
/// idempotency, scoped `(workflow_name, workflow_id, idempotency_key)`, joining
/// `harvest_signals` → `harvest_workflow_executions` (no state filter, newest
/// signal first). BOTH the in-lock authoritative dedup and the read-only
/// handler-edge fast-path probe use it. One source of truth means the two can
/// never drift.
pub async fn lookup_idempotent_signal_dedupe(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    idempotency_key: &str,
) -> HarvestResult<Option<WorkflowExecution>> {
    use diesel::JoinOnDsl;

    harvest_signals::table
        .inner_join(
            harvest_workflow_executions::table
                .on(harvest_signals::workflow_exec_id.eq(harvest_workflow_executions::id)),
        )
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_signals::idempotency_key.eq(idempotency_key))
        // A reset with the `Buffer` policy copies a keyed row onto the fork
        // with the source `received_at` (issue #2004). The source row stays.
        // On a tie, the newer execution is the live run.
        .order_by((
            harvest_signals::received_at.desc(),
            harvest_workflow_executions::created_at.desc(),
        ))
        .select(WorkflowExecution::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(database_error)
}

/// Insert a signal row, returning `false` when the idempotency key collides
/// with an already-staged signal for the same execution.
async fn stage_signal_with_idempotency(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    signal_name: &str,
    payload: serde_json::Value,
    idempotency_key: Option<&str>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<bool> {
    let row = NewHarvestSignal {
        workflow_exec_id: exec_id.as_uuid(),
        signal_name,
        payload: codecs.encode_column(&payload)?,
        idempotency_key,
    };

    let inserted = diesel::insert_into(harvest_signals::table)
        .values(&row)
        .on_conflict_do_nothing()
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(database_error)?;

    if inserted == 0 {
        // Idempotency-key collision — the prior insert already queued an
        // equivalent signal. This is the dedup happy path.
        return Ok(false);
    }

    queue::wake_workflow_task(conn, exec_id).await?;
    Ok(true)
}

/// Locking lookup used inside the start transaction when a policy decision may
/// modify or replace the existing row.
async fn load_workflow_execution_by_key_for_update(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<WorkflowExecution> {
    // A reconciled `MIGRATED` seal (`migrated_run_terminal_at` set) and a
    // fresh replacement row can both match this filter at once (issue
    // #1317 review). The seal is excluded from the active partial index.
    // It is not excluded from this non-sealed filter, which only excludes
    // `CONTINUED_AS_NEW`/`TERMINATED`. Order the released seal LAST so a
    // live replacement always wins the `for_update` lock. The seal is
    // only ever returned when it is the sole match.
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_workflow_executions::state.ne_all(["CONTINUED_AS_NEW", "TERMINATED"]))
        .order(
            harvest_workflow_executions::migrated_run_terminal_at
                .is_null()
                .desc(),
        )
        .select(WorkflowExecution::as_select())
        .for_update()
        .first(conn)
        .await
        .optional()
        .map_err(database_error)?
        .ok_or_else(|| {
            HarvestError::NotFound(format!("workflow execution {workflow_name}/{workflow_id}"))
        })
}

// ─────────────────────────────────────────────────────────────────────────────
// UpdateWithStart (issue #479)
// ─────────────────────────────────────────────────────────────────────────────

/// Parameters for the atomic `update_with_start` primitive.
///
/// Combines the inputs of [`StartWorkflowParams`] with the update name,
/// arguments, and optional idempotency key. So one shard-local transaction can
/// start a fresh execution and admit the update for its first dispatch. Or it
/// can attach the update to an existing live execution.
#[derive(Debug, Clone)]
pub struct UpdateWithStartParams<'a> {
    pub workflow_name: &'a str,
    pub workflow_id: &'a str,
    pub exec_id: ExecutionId,
    pub input: serde_json::Value,
    pub parent_id: Option<Uuid>,
    pub queue_name: &'a str,
    pub execution_timeout: Option<jiff::SignedDuration>,
    pub memo: Option<serde_json::Value>,
    pub search_attrs: Option<serde_json::Value>,
    pub reuse_policy: WorkflowIdReusePolicy,
    pub trace_context: Option<TraceContextCarrier>,
    /// Server-side ceiling applied to `execution_timeout`.
    pub max_execution_timeout_ceiling: Option<jiff::SignedDuration>,
    /// Chain-scoped lifetime cap DURATION for a fresh chain-origin start (issue
    /// #617). Forwarded to [`StartWorkflowParams::chain_execution_timeout`]. An
    /// update-with-start always begins a fresh chain origin, so there is no
    /// `inherited_chain_deadline_at`. `None` = caller specified no chain cap.
    pub chain_execution_timeout: Option<jiff::SignedDuration>,
    /// Server-side ceiling on the chain cap, doubling as a fleet-wide default
    /// (issue #617). Forwarded to
    /// [`StartWorkflowParams::max_workflow_chain_timeout_ceiling`].
    pub max_workflow_chain_timeout_ceiling: Option<jiff::SignedDuration>,
    /// Pre-resolved concurrency group key.
    pub concurrency_key: Option<String>,
    /// Per-key concurrency cap.
    pub concurrency_limit: Option<u32>,
    /// Per-key overflow strategy. Forwarded to
    /// [`StartWorkflowParams::concurrency_on_conflict`].
    ///
    /// A fresh start through this route is a genuine admission for the key.
    /// So the declared strategy of the workflow applies here as on the plain
    /// start route (issue #811). An *attach* admits nothing and never
    /// supersedes.
    pub concurrency_on_conflict: crate::concurrency::ConcurrencyOnConflict,
    /// Pre-generated update ID. When `idempotency_key` is `Some`, callers
    /// should derive this deterministically (e.g. `UUIDv5`) so the dedup lookup
    /// matches prior admitted updates.
    pub update_id: crate::types::UpdateId,
    /// The name of the update handler to invoke.
    pub update_name: String,
    /// JSON-serialised update arguments.
    pub update_args: serde_json::Value,
    /// Optional dedup key, scoped to `(workflow_name, workflow_id)`. A retry
    /// with the same key returns the previous outcome without re-admitting.
    pub idempotency_key: Option<String>,
    /// Payload cap for `input` (bytes). Enforced only on the fresh-start path.
    pub max_workflow_input_bytes: u64,
    pub owner: Option<&'a str>,
    pub runbook_url: Option<&'a str>,
    pub severity: Option<&'a str>,
    pub context_headers: Option<std::collections::HashMap<String, String>>,
    /// Soft SLA budget forwarded to [`StartWorkflowParams::sla`] (issue #487).
    pub sla: Option<jiff::SignedDuration>,
    /// Effective workflow-level retry policy (issue #523). Forwarded to
    /// [`StartWorkflowParams::workflow_retry_policy`] on fresh starts.
    pub workflow_retry_policy: Option<serde_json::Value>,
    /// Server-side ceiling on retry attempts. Forwarded to
    /// [`StartWorkflowParams::max_workflow_attempts_ceiling`].
    pub max_workflow_attempts_ceiling: Option<u32>,
    /// When `true`, reject (with [`HarvestError::DebounceFreshStart`]) any call
    /// that would create a **fresh** execution rather than attach to a live
    /// (RUNNING/PAUSED) prior. The HTTP handler sets it for a debounced
    /// workflow. An attach/idempotent call then succeeds and a fresh start is
    /// rejected, decided atomically under the lock of this call (issue #499).
    pub reject_fresh_if_debounced: bool,
    /// Tenant of a fresh run (issue #1977). An attach ignores it. See
    /// [`StartWorkflowParams::tenant`].
    pub tenant: Option<&'a str>,
}

/// Result of an [`update_with_start_workflow_execution`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateWithStartOutcome {
    pub exec_id: ExecutionId,
    pub workflow_name: String,
    pub workflow_id: String,
    pub state: String,
    pub started_fresh: bool,
    /// The update ID the caller can poll to retrieve the typed result.
    pub update_id: crate::types::UpdateId,
    /// `false` on an idempotency-key cache hit (update was already admitted).
    pub update_admitted: bool,
}

/// Atomically start or attach to a workflow and admit one update.
///
/// Applies the same reuse-policy matrix as `signal_with_start_workflow_execution`
/// but admits exactly one update instead of a signal.
///
/// ## Outcome matrix (mirrors signal-with-start except PAUSED rejects updates)
///
/// | Prior state         | `AllowDuplicate`       | `RejectDuplicate`   | `AllowDupFailedOnly`   | `TerminateIfRunning`      |
/// |---------------------|------------------------|---------------------|------------------------|---------------------------|
/// | none                | start + admit          | start + admit       | start + admit          | start + admit             |
/// | RUNNING             | admit to existing      | `Err(AlreadyExists)`| admit to existing      | cancel + start + admit    |
/// | PAUSED              | `Err(WorkflowPaused)`  | `Err(AlreadyExists)`| `Err(WorkflowPaused)`  | cancel + start + admit    |
/// | COMPLETED/FAILED    | start fresh + admit    | `Err(AlreadyExists)`| start fresh + admit    | start fresh + admit       |
/// | CANCELLED           | start fresh + admit    | `Err(AlreadyExists)`| start fresh + admit    | start fresh + admit       |
/// | TERMINATED          | start fresh + admit    | start fresh + admit | start fresh + admit    | start fresh + admit       |
///
/// ## Event ordering
///
/// On a **fresh start** `WorkflowStarted` is appended and then
/// `UpdateAdmitted` is appended in the same outer transaction. The worker
/// picks up the already-admitted update before first dispatch.
///
/// On an **attach**, `UpdateAdmitted` is appended and the workflow task is
/// woken — both inside the outer transaction.
///
/// ## Idempotency
///
/// When `idempotency_key` is `Some`, the call checks `harvest_events` for an
/// existing `UpdateAdmitted` event with the same `update_id` scoped to
/// `(workflow_name, workflow_id)`. A match returns the prior outcome without
/// re-starting or re-admitting.
///
/// # Errors
///
/// - [`HarvestError::AlreadyExists`] when `RejectDuplicate` rejects.
/// - [`HarvestError::WorkflowPaused`] when attaching to a PAUSED execution.
/// - Propagates queue/event-store failures from the start/admit transactions.
#[allow(clippy::too_many_lines)]
pub async fn update_with_start_workflow_execution(
    conn: &mut AsyncPgConnection,
    request: UpdateWithStartParams<'_>,
) -> HarvestResult<UpdateWithStartOutcome> {
    update_with_start_workflow_execution_with_metrics(conn, request, None, None).await
}

#[allow(clippy::too_many_lines)]
pub async fn update_with_start_workflow_execution_with_metrics(
    conn: &mut AsyncPgConnection,
    request: UpdateWithStartParams<'_>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    gate: Option<crate::admission_gate::GateMode>,
) -> HarvestResult<UpdateWithStartOutcome> {
    update_with_start_workflow_execution_with_metrics_and_codecs(
        conn,
        request,
        metrics,
        gate,
        &store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`update_with_start_workflow_execution_with_metrics`], encoding
/// `WorkflowStarted.input` / `last_completion_result` through `codecs` (issue
/// #1243).
///
/// # Errors
///
/// Same as [`update_with_start_workflow_execution_with_metrics`].
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub async fn update_with_start_workflow_execution_with_metrics_and_codecs(
    conn: &mut AsyncPgConnection,
    request: UpdateWithStartParams<'_>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    // Admission gate (issue #618, PR #1014). See the sibling doc on
    // `signal_with_start_workflow_execution_with_metrics`. The fresh-create
    // start calls take it, so an update-with-start that CREATES is gated
    // authoritatively under the lock of the primitive. The HTTP route passes
    // `Some(GateMode::Check)`, continuation/example callers pass `None`, and the
    // `reject_fresh_if_debounced` branch stays `None`.
    gate: Option<crate::admission_gate::GateMode>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<UpdateWithStartOutcome> {
    // Capture the queue for the post-commit update.admitted metric (issue #684)
    // before `request` moves into the transaction closure. The update name is
    // deliberately NOT a label. The admission site cannot bound an unregistered
    // name (see `admit_update_event`). So the counter is labeled by
    // `workflow` and `queue` only.
    let queue_for_metric = request.queue_name.to_owned();
    let (outcome, effects) = Box::pin(
        conn.transaction::<(UpdateWithStartOutcome, StartEffects), HarvestError, _>(async |conn| {
            let request = request;
            let mut effects = StartEffects::default();

            // Acquire the business-key admission lock FIRST, before any row
            // lock this transaction takes (issue #1596 review, comment_id
            // 4055601101). See the sibling comment in
            // `signal_with_start_workflow_execution_with_metrics_and_codecs`
            // for the deadlock this ordering closes.
            lock_execution_admission(conn, request.workflow_name, request.workflow_id).await?;

            // Cross-execution idempotency dedupe scoped to (workflow_name, workflow_id).
            // When an idempotency key is provided we look up by the supplied update_id
            // (callers should derive it deterministically from the key, e.g. UUIDv5).
            if request.idempotency_key.is_some()
                && let Some(prior) = lookup_idempotent_update_dedupe(
                    conn,
                    request.workflow_name,
                    request.workflow_id,
                    &request.update_id,
                )
                .await?
            {
                return Ok((
                    UpdateWithStartOutcome {
                        exec_id: prior.exec_id,
                        workflow_name: prior.workflow_name,
                        workflow_id: prior.workflow_id,
                        state: prior.state,
                        started_fresh: false,
                        update_id: request.update_id,
                        update_admitted: false,
                    },
                    effects,
                ));
            }

            let step = WithStartStep {
                workflow_name: request.workflow_name,
                workflow_id: request.workflow_id,
                exec_id: request.exec_id,
                reuse_policy: request.reuse_policy,
                debounced: request.reject_fresh_if_debounced,
                input: &request.input,
                max_workflow_input_bytes: request.max_workflow_input_bytes,
                workflow_info: None,
                live_states: UWS_LIVE_STATES,
                metrics,
                gate,
                codecs,
            };
            let start_source_ref = request
                .idempotency_key
                .as_deref()
                .or(Some(request.workflow_id));
            // The admit step below rejects a PAUSED run (`WorkflowPaused`) and
            // rolls the whole transaction back.
            let started = start_or_attach(
                conn,
                &step,
                |exec_id, policy| {
                    with_start_params!(
                        request,
                        exec_id,
                        policy,
                        crate::types::StartSource::UpdateWithStart,
                        start_source_ref
                    )
                },
                &mut effects,
            )
            .await?;

            // Post-lock idempotency re-check. Two concurrent calls with the same
            // idempotency_key may both pass the early dedupe query, which runs
            // before the execution row lock. Under the lock, a prior admission
            // that a racing transaction committed is visible. So re-check, and
            // the loser returns the cached outcome instead of a second admission.
            if request.idempotency_key.is_some()
                && let Some(prior) = lookup_idempotent_update_dedupe(
                    conn,
                    request.workflow_name,
                    request.workflow_id,
                    &request.update_id,
                )
                .await?
            {
                return Ok((
                    UpdateWithStartOutcome {
                        exec_id: prior.exec_id,
                        workflow_name: prior.workflow_name,
                        workflow_id: prior.workflow_id,
                        state: prior.state,
                        started_fresh: false,
                        update_id: request.update_id,
                        update_admitted: false,
                    },
                    effects,
                ));
            }

            // Admit the update against the resolved execution.
            //
            // `admit_update_event` acquires a FOR UPDATE row lock and rejects:
            //   - PAUSED   → HarvestError::WorkflowPaused (rolls back entire tx)
            //   - non-RUNNING → HarvestError::UpdateRejected
            //
            // On fresh start the execution is RUNNING so admission succeeds.
            // The admitted update shares the outer transaction with the
            // WorkflowStarted event. So a crash never leaves a half-started
            // execution with no admitted update.
            // Pass `None`: this admission is part of the outer transaction.
            // So update.admitted (issue #684) is emitted after the outer commit
            // below, gated on `outcome.update_admitted`, not at the inner
            // savepoint. A later outer rollback then never over-counts.
            store::admit_update_event_with_codecs(
                conn,
                started.exec_id,
                request.update_id,
                request.update_name.clone(),
                request.update_args.clone(),
                None,
                codecs,
            )
            .await?;

            // Wake the workflow task. For fresh starts, `start_or_load_workflow_execution`
            // already inserted a task queue row; wake_workflow_task is idempotent
            // (it updates the wakeup timestamp) and harmless to call again.
            queue::wake_workflow_task(conn, started.exec_id).await?;

            Ok((
                UpdateWithStartOutcome {
                    exec_id: started.exec_id,
                    workflow_name: started.workflow_name,
                    workflow_id: started.workflow_id,
                    state: started.state,
                    started_fresh: started.created,
                    update_id: request.update_id,
                    update_admitted: true,
                },
                effects,
            ))
        }),
    )
    .await?;

    effects.run_after_commit(conn, metrics).await;
    if let Some(m) = metrics {
        // Post-outer-commit: emit update.admitted (issue #684) only when an
        // update was actually admitted (an idempotency dedup short-circuit
        // reports update_admitted == false and admits nothing).
        if outcome.update_admitted {
            m.record_update_admitted(&outcome.workflow_name, &queue_for_metric);
        }
    }

    Ok(outcome)
}

/// Minimal row returned by the `update_with_start` idempotency dedupe query.
///
/// Public so the read-only handler-edge committed-replay probe of the plugin
/// can build an [`UpdateWithStartOutcome`] from a dedupe hit. It shares the
/// exact lookup ([`lookup_idempotent_update_dedupe`]) of the in-lock
/// authoritative path. One source of truth means the two can never drift.
#[derive(Debug, Clone)]
pub struct UpdateDedupeRow {
    /// The execution that already admitted the update for this key.
    pub exec_id: ExecutionId,
    /// The owning workflow type.
    pub workflow_name: String,
    /// The owning `workflow_id`.
    pub workflow_id: String,
    /// The execution's current state string.
    pub state: String,
}

/// Cross-execution idempotency dedupe for `update_with_start`.
///
/// Searches `harvest_events` for an `UpdateAdmitted` event with the given
/// `update_id` across all executions of `(workflow_name, workflow_id)`.
/// Returns the owning execution if found, so a retried call can short-circuit
/// without re-starting or re-admitting.
///
/// The lookup uses JSON operators on `event_data` (Postgres JSONB). This is a
/// cold-path read (retries only) so index coverage is not critical.
///
/// Public so the read-only handler-edge committed-replay probe of the plugin
/// shares the exact lookup of the in-lock authoritative dedup. One source of
/// truth means the two can never drift.
pub async fn lookup_idempotent_update_dedupe(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    update_id: &crate::types::UpdateId,
) -> HarvestResult<Option<UpdateDedupeRow>> {
    use diesel::sql_query;
    use diesel::sql_types::Text;

    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        id: Uuid,
        #[diesel(sql_type = diesel::sql_types::Text)]
        workflow_name: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        workflow_id: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
    }

    let row: Option<Row> = sql_query(
        "SELECT wf.id, wf.workflow_name, wf.workflow_id, wf.state \
         FROM harvest_events e \
         JOIN harvest_workflow_executions wf ON e.workflow_exec_id = wf.id \
         WHERE wf.workflow_name = $1 \
           AND wf.workflow_id = $2 \
           AND e.event_data->>'type' = 'UpdateAdmitted' \
           AND e.event_data->'data'->>'update_id' = $3 \
         ORDER BY e.event_id DESC \
         LIMIT 1",
    )
    .bind::<Text, _>(workflow_name)
    .bind::<Text, _>(workflow_id)
    .bind::<Text, _>(update_id.to_string())
    .get_result(conn)
    .await
    .optional()
    .map_err(database_error)?;

    Ok(row.map(|r| UpdateDedupeRow {
        exec_id: ExecutionId::from_uuid(r.id),
        workflow_name: r.workflow_name,
        workflow_id: r.workflow_id,
        state: r.state,
    }))
}

/// Resolve the last-completion-result and last-error carryover for a schedule (issue #488).
///
/// Queries are shard-local, run on the same `conn` inside the start transaction,
/// and exclude the just-inserted execution by `current_exec_id`.
///
/// Selection is by the **scheduled slot** (`scheduled_for`), not completion time.
/// The carryover source is the COMPLETED fire with the **greatest `scheduled_for`
/// strictly before the slot of this run** (`current_scheduled_for`). That is the
/// previous logical fire. The lookup is bounded to earlier slots. A backfill or
/// trigger-now run can start an *older* slot after a newer slot completed. It
/// then sees the cursor as of its own slot, never the output of a future fire.
/// And an older slot that finishes late never rolls the cursor of a newer run
/// backward. A `completed_at` ordering would have that bug. Rows without a slot
/// (`scheduled_for IS NULL`) are excluded; post-migration every scheduled run
/// carries a slot. When the current run has no slot, no carryover is resolved
/// (`current_scheduled_for == None`; defensive, as scheduled starts always set it).
///
/// Within a slot, ties are broken by `completed_at DESC, id DESC`. A slot can run
/// more than once: a `TERMINATED` row leaves the active uniqueness index, so the
/// slot can be re-run. The **latest** attempt of that slot then wins, not an
/// arbitrary older terminated row.
///
/// Returns `(last_completion_result, last_error)` where:
/// - `last_completion_result` = `output` of the highest earlier-slot COMPLETED fire,
///   decoded with `codecs` (issue #1979).
/// - `last_error` = `error` of the highest earlier-slot terminal fire if it was
///   `FAILED`/`TIMED_OUT`; `None` if that fire `COMPLETED`/`CANCELLED`/`TERMINATED`.
async fn resolve_carryover(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    current_exec_id: uuid::Uuid,
    current_scheduled_for: Option<jiff::Timestamp>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(Option<serde_json::Value>, Option<String>)> {
    use crate::schema::harvest_workflow_executions::dsl;
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    // No slot on the current run → cannot bound to earlier slots; resolve nothing.
    let Some(current_slot) = current_scheduled_for else {
        return Ok((None, None));
    };

    // Highest earlier-slot COMPLETED fire for this schedule.
    let last_completion_result: Option<serde_json::Value> = harvest_workflow_executions::table
        .filter(dsl::schedule_id.eq(schedule_id))
        .filter(dsl::state.eq("COMPLETED"))
        .filter(dsl::completed_at.is_not_null())
        .filter(harvest_workflow_executions_ext::scheduled_for.lt(current_slot.to_diesel()))
        .filter(dsl::id.ne(current_exec_id))
        .order((
            harvest_workflow_executions_ext::scheduled_for.desc(),
            dsl::completed_at.desc(),
            dsl::id.desc(),
        ))
        .limit(1)
        .select(dsl::output)
        .get_result::<Option<serde_json::Value>>(conn)
        .await
        .optional()
        .map_err(database_error)?
        .flatten();
    // The new `WorkflowStarted` event encodes the carryover itself, so it
    // needs the plaintext, not a stored envelope (issue #1979).
    let last_completion_result = codecs.decode_column_opt(last_completion_result.as_ref())?;

    // Highest earlier-slot terminal fire for this schedule, across *all* terminal states
    // (COMPLETED, FAILED, TIMED_OUT, CANCELLED, TERMINATED). Surfacing an error only
    // when it is FAILED/TIMED_OUT means a more recent CANCELLED/TERMINATED fire (e.g.
    // via OverlapPolicy::CancelOther / TerminateOther) masks an older failure.
    let last_terminal: Option<(String, Option<String>)> = harvest_workflow_executions::table
        .filter(dsl::schedule_id.eq(schedule_id))
        .filter(dsl::state.eq_any([
            "COMPLETED",
            "FAILED",
            "TIMED_OUT",
            "CANCELLED",
            "TERMINATED",
        ]))
        .filter(dsl::completed_at.is_not_null())
        .filter(harvest_workflow_executions_ext::scheduled_for.lt(current_slot.to_diesel()))
        .filter(dsl::id.ne(current_exec_id))
        .order((
            harvest_workflow_executions_ext::scheduled_for.desc(),
            dsl::completed_at.desc(),
            dsl::id.desc(),
        ))
        .limit(1)
        .select((dsl::state, dsl::error))
        .get_result::<(String, Option<String>)>(conn)
        .await
        .optional()
        .map_err(database_error)?;

    let last_error = last_terminal.and_then(|(state, error)| {
        if state == "FAILED" || state == "TIMED_OUT" {
            error
        } else {
            None
        }
    });

    Ok((last_completion_result, last_error))
}

/// One row of the per-schedule run-history listing (issue #534).
///
/// Each row is one workflow execution that a schedule launched (attributed via
/// [`StartWorkflowParams::schedule_id`]). It has the columns an operator needs to
/// triage a flaky cron: the originating slot, its timing, and its terminal
/// `state`. It also has the dispatch [`origin`](StartWorkflowParams::origin)
/// marker, so a backfill storm or manual fire does not look like normal cadence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleRunRow {
    /// Execution id of the run.
    pub execution_id: Uuid,
    /// Logical schedule slot this run fired for (`scheduled_for`). `None` for a
    /// `manual_trigger` fire, which is attributed to the schedule but carries no slot.
    pub nominal_fire_time: Option<jiff::Timestamp>,
    /// When the run started.
    pub started_at: jiff::Timestamp,
    /// When the run reached a terminal state, or `None` while still active.
    pub completed_at: Option<jiff::Timestamp>,
    /// Current execution state (`RUNNING`/`COMPLETED`/`FAILED`/`TIMED_OUT`/…).
    pub state: String,
    /// Dispatch origin: `scheduled` / `backfill` / `manual_trigger`. `None` only for
    /// pre-migration rows whose origin could not be reconstructed.
    pub origin: Option<String>,
    /// Terminal failure cause, as stored on the execution row. Carries the raw
    /// `error` column verbatim. The plugin layer gates it to terminally-failed
    /// runs and truncates it to the first line for display. `None` when the run
    /// has no recorded error.
    pub error: Option<String>,
}

impl ScheduleRunRow {
    /// The logical-slot sort key: the run's `scheduled_for` slot, falling back to
    /// `started_at` for a slot-less (`manual_trigger`) fire.
    ///
    /// This is the newest-slot-first ordering key (issue #762). Runs are ordered by
    /// `COALESCE(scheduled_for, started_at) DESC`. So a scheduled run sorts by the
    /// slot it fired for, like the carryover ordering of #488, not by completion or
    /// start time. A slot-less manual fire keeps a deterministic position via its
    /// `started_at`. The plugin cross-shard merge and keyset cursor use the same
    /// key so pagination stays consistent.
    #[must_use]
    pub fn sort_key(&self) -> jiff::Timestamp {
        self.nominal_fire_time.unwrap_or(self.started_at)
    }
}

/// Filters + keyset cursor for [`list_schedule_runs`] (issue #534).
///
/// Mirrors the #514 execution-list conventions. It has `state` and `origin`
/// filters and optional time bounds on `started_at`. A `(sort_key, id)` keyset cursor on the
/// logical-slot key `COALESCE(scheduled_for, started_at)` gives stable
/// newest-first pagination that merges cleanly across shards.
#[derive(Debug, Clone, Default)]
pub struct ScheduleRunQuery {
    /// Restrict to these terminal/active states. Empty = all states.
    pub states: Vec<String>,
    /// Restrict to these origins (`scheduled`/`backfill`/`manual_trigger`). Empty = all.
    pub origins: Vec<String>,
    /// Lower bound (inclusive) on `started_at`.
    pub since: Option<jiff::Timestamp>,
    /// Upper bound (exclusive) on `started_at`.
    pub until: Option<jiff::Timestamp>,
    /// Keyset cursor: return only rows strictly before `(sort_key, id)` in the
    /// `COALESCE(scheduled_for, started_at) DESC, id DESC` ordering, where `sort_key`
    /// is the logical-slot key ([`ScheduleRunRow::sort_key`]).
    pub cursor: Option<(jiff::Timestamp, Uuid)>,
    /// Maximum rows to return. The caller typically passes `limit + 1` to detect
    /// whether a further page exists.
    pub limit: i64,
}

/// SQL for [`list_schedule_runs`] (issue #762).
///
/// Ordered by the logical-slot key `COALESCE(scheduled_for, started_at) DESC, id
/// DESC`. That is newest-slot-first, like the carryover ordering of #488. A
/// slot-less `manual_trigger` fire keeps a deterministic position via its
/// `started_at`. The same coalesced key drives the keyset cursor, so pagination is
/// stable and the cross-shard merge is well-defined.
///
/// Params:
/// - `$1` = `schedule_id`.
/// - `$2` = `shard_id`. It prevents double counts when two logical shards share
///   one physical database.
/// - `$3` = state filter array (empty = all).
/// - `$4` = origin filter array (empty = all).
/// - `$5`/`$6` = optional `since`/`until` bounds on `started_at`.
/// - `$7`/`$8` = optional keyset cursor `(sort_key, id)`.
/// - `$9` = row limit.
const LIST_SCHEDULE_RUNS_SQL: &str = "
SELECT
    id,
    scheduled_for,
    started_at,
    completed_at,
    state::TEXT AS state,
    origin,
    error
FROM harvest_workflow_executions
WHERE schedule_id = $1::UUID
  AND shard_id    = $2::INT4
  AND (cardinality($3::TEXT[]) = 0 OR state = ANY($3::TEXT[]))
  AND (cardinality($4::TEXT[]) = 0 OR origin = ANY($4::TEXT[]))
  AND ($5::TIMESTAMPTZ IS NULL OR started_at >= $5::TIMESTAMPTZ)
  AND ($6::TIMESTAMPTZ IS NULL OR started_at <  $6::TIMESTAMPTZ)
  AND ($7::TIMESTAMPTZ IS NULL
       OR COALESCE(scheduled_for, started_at) < $7::TIMESTAMPTZ
       OR (COALESCE(scheduled_for, started_at) = $7::TIMESTAMPTZ AND id < $8::UUID))
ORDER BY COALESCE(scheduled_for, started_at) DESC, id DESC
LIMIT $9::BIGINT
";

#[derive(Debug, diesel::QueryableByName)]
struct ScheduleRunSqlRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: Uuid,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    scheduled_for: Option<jiff::Timestamp>,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    started_at: jiff::Timestamp,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    completed_at: Option<jiff::Timestamp>,
    #[diesel(sql_type = diesel::sql_types::Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    origin: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    error: Option<String>,
}

/// List the executions a schedule launched, newest-slot-first (issues #534, #762).
///
/// Shard-local. The runs of a schedule may span shards, so the plugin layer fans
/// this out across `iter_shards()` and merges the per-shard results by keyset.
/// Ordered `COALESCE(scheduled_for, started_at) DESC, id DESC` (the
/// logical-slot key) so the cursor is stable, slot-less manual fires keep a
/// deterministic position, and the cross-shard merge is well-defined.
pub async fn list_schedule_runs(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    shard_id: i32,
    query: &ScheduleRunQuery,
) -> HarvestResult<Vec<ScheduleRunRow>> {
    use diesel::sql_types::Uuid as SqlUuid;
    use diesel::sql_types::{Array, BigInt, Integer, Nullable, Text, Timestamptz};
    use diesel_async::RunQueryDsl;

    let (cursor_ts, cursor_id) = match query.cursor {
        Some((ts, id)) => (Some(ts), Some(id)),
        None => (None, None),
    };

    let rows = diesel::sql_query(LIST_SCHEDULE_RUNS_SQL)
        .bind::<SqlUuid, _>(schedule_id)
        .bind::<Integer, _>(shard_id)
        .bind::<Array<Text>, _>(query.states.clone())
        .bind::<Array<Text>, _>(query.origins.clone())
        .bind::<Nullable<Timestamptz>, _>(query.since.to_diesel())
        .bind::<Nullable<Timestamptz>, _>(query.until.to_diesel())
        .bind::<Nullable<Timestamptz>, _>(cursor_ts.to_diesel())
        .bind::<Nullable<SqlUuid>, _>(cursor_id)
        .bind::<BigInt, _>(query.limit.max(0).saturating_add(1))
        .load::<ScheduleRunSqlRow>(conn)
        .await
        .map_err(database_error)?;

    Ok(rows
        .into_iter()
        .map(|r| ScheduleRunRow {
            execution_id: r.id,
            nominal_fire_time: r.scheduled_for,
            started_at: r.started_at,
            completed_at: r.completed_at,
            state: r.state,
            origin: r.origin,
            error: r.error,
        })
        .collect())
}

/// A `(state, count)` pair from the per-schedule cadence summary (issue #534).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleRunStateCount {
    /// Execution state.
    pub state: String,
    /// Number of `scheduled`-origin runs in this state within the window.
    pub count: i64,
}

/// SQL for [`schedule_run_state_summary`].
///
/// `GROUP BY state` + `COUNT(*)` in the database so the admin endpoint never
/// transfers millions of rows for a high-frequency schedule. Restricted to
/// `origin = 'scheduled'` so backfill/manual fires never inflate cadence counts.
///
/// Params:
/// - `$1` = `schedule_id`.
/// - `$2` = `shard_id`. It prevents double counts when two logical shards share
///   one physical Postgres database.
/// - `$3` = optional `since` bound on `started_at`.
/// - `$4` = optional `until` bound on `started_at`.
const SCHEDULE_RUN_SUMMARY_SQL: &str = "
SELECT
    state::TEXT AS state,
    COUNT(*)::BIGINT AS count
FROM harvest_workflow_executions
WHERE schedule_id  = $1::UUID
  AND shard_id     = $2::INT4
  AND origin       = 'scheduled'
  AND ($3::TIMESTAMPTZ IS NULL OR started_at >= $3::TIMESTAMPTZ)
  AND ($4::TIMESTAMPTZ IS NULL OR started_at <  $4::TIMESTAMPTZ)
GROUP BY state
ORDER BY state
";

#[derive(Debug, diesel::QueryableByName)]
struct ScheduleRunStateSqlRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    count: i64,
}

/// Count a schedule's **scheduled-origin** runs by terminal state (issue #534).
///
/// Restricted to `origin = 'scheduled'` so a backfill storm or ad-hoc manual fire
/// never inflates the failure ratio an operator reads off the cadence summary.
/// Shard-local; the plugin sums the per-shard counts. Uses a SQL `GROUP BY` so
/// a high-frequency schedule never transfers millions of rows to the app layer.
pub async fn schedule_run_state_summary(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    shard_id: i32,
    since: Option<jiff::Timestamp>,
    until: Option<jiff::Timestamp>,
) -> HarvestResult<Vec<ScheduleRunStateCount>> {
    let rows = diesel::sql_query(SCHEDULE_RUN_SUMMARY_SQL)
        .bind::<diesel::sql_types::Uuid, _>(schedule_id)
        .bind::<diesel::sql_types::Integer, _>(shard_id)
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>, _>(since.to_diesel())
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>, _>(until.to_diesel())
        .load::<ScheduleRunStateSqlRow>(conn)
        .await
        .map_err(database_error)?;

    Ok(rows
        .into_iter()
        .map(|r| ScheduleRunStateCount {
            state: r.state,
            count: r.count,
        })
        .collect())
}

/// Maximum number of representative non-terminal execution ids returned per
/// workflow type by [`non_terminal_counts_by_workflow_name`] (issue #700 AC2).
///
/// A bounded sample lets an operator drill straight into stuck runs of an
/// orphaned type without paginating `GET /workflows`. The per-shard SQL caps
/// the contribution of each shard with a hardcoded `ARRAY_AGG(...)[1:5]`
/// slice. Diesel `sql_query` cannot interpolate this const, so a guard unit
/// test keeps the literal `5` in sync with `REACHABILITY_SAMPLE_CAP`. The
/// plugin caps the cross-shard union to the same value.
pub const REACHABILITY_SAMPLE_CAP: usize = 5;

/// One workflow-type row from the per-shard non-terminal execution count
/// (issue #520, workflow-type reachability).
///
/// Each row groups the **non-terminal** executions on a single shard by
/// `workflow_name`. A non-terminal execution has a state outside the terminal
/// set of [`crate::erase::is_terminal_state`]
/// (`COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT`/`CONTINUED_AS_NEW`/`TERMINATED`).
/// That is a `RUNNING`, `SUSPENDED`, or `PAUSED` run. Its next replay still
/// requires the `#[workflow]` handler that `workflow_name` names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowTypeNonTerminalCount {
    /// Workflow type name — the handler its non-terminal executions replay against.
    pub workflow_name: String,
    /// Count of non-terminal executions of this type on the queried shard.
    pub non_terminal_count: i64,
    /// Start time of the oldest non-terminal execution of this type on the shard.
    pub oldest_started_at: jiff::Timestamp,
    /// A bounded (`REACHABILITY_SAMPLE_CAP`) set of representative non-terminal
    /// execution ids of this type on the shard, ordered oldest-first
    /// (`started_at ASC, id ASC`). Never empty here, as a row exists only when
    /// `non_terminal_count >= 1`. The aggregating plugin returns an empty vec
    /// for `safe_to_remove` types with no rows at all.
    pub sample_execution_ids: Vec<Uuid>,
}

#[derive(Debug, diesel::QueryableByName)]
struct WorkflowTypeNonTerminalSqlRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    workflow_name: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    non_terminal_count: i64,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    oldest_started_at: jiff::Timestamp,
    #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Uuid>)]
    sample_execution_ids: Vec<Uuid>,
}

/// SQL for [`non_terminal_counts_by_workflow_name`].
///
/// Read-only `GROUP BY workflow_name` over `harvest_workflow_executions`,
/// filtered to non-terminal states. The state set is the exact complement of
/// [`crate::erase::is_terminal_state`]. `$1` optionally narrows to a single
/// workflow type. `$2` scopes the query to a single logical shard. That mirrors
/// the `shard_id` predicate in the version-usage query, so two logical shards
/// that share one Postgres database are never double-counted. Both params are
/// nullable; `NULL` means "no filter". Side-effect-free: no claims, no writes,
/// no events appended.
///
/// `sample_execution_ids` (issue #700 AC2) is a bounded, oldest-first sample of
/// the non-terminal execution ids of the group. `ARRAY_AGG(id ORDER BY
/// started_at ASC, id ASC)` materialises the full ordered id array of the
/// group. Then the `[1:5]` (`REACHABILITY_SAMPLE_CAP`) slice keeps only the
/// first few. Transient memory grows with group size. That is acceptable at the
/// target scale (well under the < 2 s / 100k-execution budget). If full-array
/// materialisation of a very large group becomes a concern, the drop-in
/// fallback is a `LATERAL (SELECT ... ORDER BY started_at LIMIT n)` per group.
const NON_TERMINAL_COUNTS_SQL_TEMPLATE: &str = r"
SELECT
    workflow_name::TEXT AS workflow_name,
    COUNT(*)::BIGINT AS non_terminal_count,
    MIN(started_at) AS oldest_started_at,
    -- [1:5] MUST stay in sync with REACHABILITY_SAMPLE_CAP (guarded by a unit test)
    (ARRAY_AGG(id ORDER BY started_at ASC, id ASC))[1:5] AS sample_execution_ids
FROM harvest_workflow_executions
WHERE state NOT IN ({states})
  AND ($1::TEXT IS NULL OR workflow_name = $1::TEXT)
  AND ($2::INT4 IS NULL OR shard_id = $2::INT4)
GROUP BY workflow_name
ORDER BY workflow_name
";

static NON_TERMINAL_COUNTS_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    crate::erase::render_states(
        NON_TERMINAL_COUNTS_SQL_TEMPLATE,
        crate::erase::TERMINAL_STATES_WITHOUT_MIGRATED,
    )
});

/// Returns the reachability query, rendered once.
///
/// `MIGRATED` stays outside the list, so a seal counts as active here.
fn non_terminal_counts_sql() -> &'static str {
    &NON_TERMINAL_COUNTS_SQL
}

/// Count non-terminal workflow executions grouped by `workflow_name` on one shard.
///
/// Powers the workflow-type reachability check (issue #520). Through
/// `workflow_name`, a non-terminal execution names the `#[workflow]` handler
/// its next replay requires. So a non-zero count means that a delete or rename
/// of that handler strands in-flight runs in permanent replay failure.
///
/// `shard_id` scopes the query to a single logical shard. Pass `Some(id)` from
/// the per-shard fan-out so that two logical shards sharing the same Postgres
/// database are never double-counted (mirrors the `shard_id` predicate in
/// `load_version_usage`). Pass `None` only in tests or single-shard contexts
/// where the database is exclusively owned by one shard.
///
/// The optional `workflow_type` filter narrows to a single type. The result
/// shape is unchanged: an empty `Vec` when that type has no non-terminal
/// executions on this shard.
///
/// This is a read-only query: it claims nothing, mutates no state, and appends
/// no [`WorkflowEvent`].
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the query fails.
pub async fn non_terminal_counts_by_workflow_name(
    conn: &mut AsyncPgConnection,
    shard_id: Option<i32>,
    workflow_type: Option<&str>,
) -> HarvestResult<Vec<WorkflowTypeNonTerminalCount>> {
    let rows = diesel::sql_query(non_terminal_counts_sql())
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(workflow_type)
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Integer>, _>(shard_id)
        .load::<WorkflowTypeNonTerminalSqlRow>(conn)
        .await
        .map_err(database_error)?;

    Ok(rows
        .into_iter()
        .map(|row| WorkflowTypeNonTerminalCount {
            workflow_name: row.workflow_name,
            non_terminal_count: row.non_terminal_count,
            oldest_started_at: row.oldest_started_at,
            sample_execution_ids: row.sample_execution_ids,
        })
        .collect())
}

// ---------------------------------------------------------------------------
// Grouped workflow-count snapshot (issue #544)
// ---------------------------------------------------------------------------
//
// Answers "how many RUNNING/FAILED/... per workflow type, right now, across
// every shard?" in one request instead of paginating `GET /workflows` or
// hand-querying every shard database. A real SQL `GROUP BY … COUNT(*)`
// computes the count, so the response stays cheap even at millions of live
// executions. It never loads per-execution rows into the app layer.

/// Dimension to group `GET /workflows/count` results by (issue #544).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowCountDimension {
    /// Group by `state`.
    State,
    /// Group by `workflow_name`.
    WorkflowName,
}

impl WorkflowCountDimension {
    /// Wire name used in the `group_by` query parameter and response keys.
    #[must_use]
    pub const fn as_wire(self) -> &'static str {
        match self {
            Self::State => "state",
            Self::WorkflowName => "workflow_name",
        }
    }

    /// Parse a dimension from its wire name, or `None` if unknown.
    #[must_use]
    pub fn from_wire(s: &str) -> Option<Self> {
        match s {
            "state" => Some(Self::State),
            "workflow_name" => Some(Self::WorkflowName),
            _ => None,
        }
    }
}

/// Filters + grouping dimensions for the grouped workflow-count snapshot (issue #544).
///
/// Shard-local: the plugin layer fans this out across `iter_shards()` and
/// sums per-group counts across shards.
#[derive(Debug, Clone, Default)]
pub struct WorkflowCountQuery {
    /// Ordered, de-duplicated grouping dimensions. Empty means "no grouping"
    /// (a single total row).
    pub group_by: Vec<WorkflowCountDimension>,
    /// Filter: exact workflow name.
    pub workflow_name: Option<String>,
    /// Filter: restrict to these states (empty = all states).
    pub states: Vec<String>,
    /// Filter: inclusive lower bound on `started_at`.
    pub started_after: Option<jiff::Timestamp>,
    /// Filter: inclusive upper bound on `started_at` (mirrors the `/workflows`
    /// list endpoint's `started_before`, which is also inclusive).
    pub started_before: Option<jiff::Timestamp>,
}

/// One grouped count row, either raw from a single shard or already summed across shards (issue #544).
///
/// `state`/`workflow_name` are `None` exactly when that dimension was not
/// part of the query's `group_by`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowCountRow {
    /// Grouped state value, or `None` when not grouping by state.
    pub state: Option<String>,
    /// Grouped workflow name value, or `None` when not grouping by workflow name.
    pub workflow_name: Option<String>,
    /// Number of executions in this group on the queried shard.
    pub count: i64,
}

/// `WHERE` clause shared by all four `COUNT_*_SQL` shapes below (issue #544).
///
/// One constant, so a future filter (e.g. `queue_name`) is added in exactly one
/// place, not in four SQL strings kept in lockstep by hand. A mismatch between
/// them would silently give a filter that works for some `group_by`
/// combinations but not others. No compiler check would catch the omission.
// The trailing `starts_with(...)` clause UNCONDITIONALLY excludes built-in
// synthetic liveness-canary runs (issue #796, AC8) so probe executions never
// pollute fleet-count snapshots. The literal mirrors
// `canary::CANARY_WORKFLOW_NAME_PREFIX` (kept in sync by
// `count_where_clause_excludes_the_canary_prefix`). `starts_with` is used, not
// `LIKE '…%'`, because `_` is a single-character wildcard in SQL `LIKE` and the
// prefix is underscore-heavy — a `LIKE` form would over-match. Distinct from
// the #512 replay canary.
const COUNT_WHERE_CLAUSE: &str = r"
WHERE shard_id = $1::INT4
  AND ($2::TEXT IS NULL OR workflow_name = $2::TEXT)
  AND ($3::TEXT[] IS NULL OR state = ANY($3::TEXT[]))
  AND ($4::TIMESTAMPTZ IS NULL OR started_at >= $4::TIMESTAMPTZ)
  AND ($5::TIMESTAMPTZ IS NULL OR started_at <= $5::TIMESTAMPTZ)
  AND NOT starts_with(workflow_name, '__harvest_canary_probe')
";

fn count_total_sql() -> String {
    format!(
        "SELECT COUNT(*)::BIGINT AS count\nFROM harvest_workflow_executions\n{COUNT_WHERE_CLAUSE}"
    )
}

fn count_by_state_sql() -> String {
    format!(
        "SELECT state::TEXT AS state, COUNT(*)::BIGINT AS count\n\
         FROM harvest_workflow_executions\n\
         {COUNT_WHERE_CLAUSE}GROUP BY state"
    )
}

fn count_by_workflow_name_sql() -> String {
    format!(
        "SELECT workflow_name::TEXT AS workflow_name, COUNT(*)::BIGINT AS count\n\
         FROM harvest_workflow_executions\n\
         {COUNT_WHERE_CLAUSE}GROUP BY workflow_name"
    )
}

fn count_by_state_and_workflow_name_sql() -> String {
    format!(
        "SELECT state::TEXT AS state, workflow_name::TEXT AS workflow_name, COUNT(*)::BIGINT AS count\n\
         FROM harvest_workflow_executions\n\
         {COUNT_WHERE_CLAUSE}GROUP BY state, workflow_name"
    )
}

#[derive(Debug, diesel::QueryableByName)]
struct CountTotalSqlRow {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    count: i64,
}

#[derive(Debug, diesel::QueryableByName)]
struct CountByStateSqlRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    count: i64,
}

#[derive(Debug, diesel::QueryableByName)]
struct CountByWorkflowNameSqlRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    workflow_name: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    count: i64,
}

#[derive(Debug, diesel::QueryableByName)]
struct CountByStateAndWorkflowNameSqlRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    workflow_name: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    count: i64,
}

/// Count workflow executions grouped by the requested dimensions on one shard
/// (issue #544).
///
/// Uses a real SQL `GROUP BY … COUNT(*)`, one of four static queries selected
/// by the requested dimensions. So the response stays cheap at any execution
/// volume. This function never loads per-execution rows into the app layer.
/// `shard_id` scopes the query to a single logical shard. So two logical shards
/// that share one physical database are never double-counted (mirrors
/// [`non_terminal_counts_by_workflow_name`] and [`schedule_run_state_summary`]).
///
/// This is a read-only, eventually-consistent point-in-time snapshot: it
/// reflects committed `harvest_workflow_executions.state` at query time and
/// carries no replay or ordering guarantee under concurrent writes.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the query fails.
pub async fn count_workflow_executions_grouped(
    conn: &mut AsyncPgConnection,
    shard_id: i32,
    query: &WorkflowCountQuery,
) -> HarvestResult<Vec<WorkflowCountRow>> {
    use diesel::sql_types::{Array, Integer, Nullable, Text, Timestamptz};

    let workflow_name = query.workflow_name.clone();
    let states: Option<Vec<String>> = if query.states.is_empty() {
        None
    } else {
        Some(query.states.clone())
    };
    let started_after = query.started_after;
    let started_before = query.started_before;

    let group_state = query.group_by.contains(&WorkflowCountDimension::State);
    let group_workflow_name = query
        .group_by
        .contains(&WorkflowCountDimension::WorkflowName);

    match (group_state, group_workflow_name) {
        (true, true) => {
            let rows = diesel::sql_query(count_by_state_and_workflow_name_sql())
                .bind::<Integer, _>(shard_id)
                .bind::<Nullable<Text>, _>(workflow_name)
                .bind::<Nullable<Array<Text>>, _>(states)
                .bind::<Nullable<Timestamptz>, _>(started_after.to_diesel())
                .bind::<Nullable<Timestamptz>, _>(started_before.to_diesel())
                .load::<CountByStateAndWorkflowNameSqlRow>(conn)
                .await
                .map_err(database_error)?;
            Ok(rows
                .into_iter()
                .map(|r| WorkflowCountRow {
                    state: Some(r.state),
                    workflow_name: Some(r.workflow_name),
                    count: r.count,
                })
                .collect())
        }
        (true, false) => {
            let rows = diesel::sql_query(count_by_state_sql())
                .bind::<Integer, _>(shard_id)
                .bind::<Nullable<Text>, _>(workflow_name)
                .bind::<Nullable<Array<Text>>, _>(states)
                .bind::<Nullable<Timestamptz>, _>(started_after.to_diesel())
                .bind::<Nullable<Timestamptz>, _>(started_before.to_diesel())
                .load::<CountByStateSqlRow>(conn)
                .await
                .map_err(database_error)?;
            Ok(rows
                .into_iter()
                .map(|r| WorkflowCountRow {
                    state: Some(r.state),
                    workflow_name: None,
                    count: r.count,
                })
                .collect())
        }
        (false, true) => {
            let rows = diesel::sql_query(count_by_workflow_name_sql())
                .bind::<Integer, _>(shard_id)
                .bind::<Nullable<Text>, _>(workflow_name)
                .bind::<Nullable<Array<Text>>, _>(states)
                .bind::<Nullable<Timestamptz>, _>(started_after.to_diesel())
                .bind::<Nullable<Timestamptz>, _>(started_before.to_diesel())
                .load::<CountByWorkflowNameSqlRow>(conn)
                .await
                .map_err(database_error)?;
            Ok(rows
                .into_iter()
                .map(|r| WorkflowCountRow {
                    state: None,
                    workflow_name: Some(r.workflow_name),
                    count: r.count,
                })
                .collect())
        }
        (false, false) => {
            let row = diesel::sql_query(count_total_sql())
                .bind::<Integer, _>(shard_id)
                .bind::<Nullable<Text>, _>(workflow_name)
                .bind::<Nullable<Array<Text>>, _>(states)
                .bind::<Nullable<Timestamptz>, _>(started_after.to_diesel())
                .bind::<Nullable<Timestamptz>, _>(started_before.to_diesel())
                .get_result::<CountTotalSqlRow>(conn)
                .await
                .map_err(database_error)?;
            Ok(vec![WorkflowCountRow {
                state: None,
                workflow_name: None,
                count: row.count,
            }])
        }
    }
}

#[cfg(test)]
mod workflow_count_tests {
    use super::WorkflowCountDimension;

    #[test]
    fn dimension_wire_round_trips() {
        for dim in [
            WorkflowCountDimension::State,
            WorkflowCountDimension::WorkflowName,
        ] {
            assert_eq!(WorkflowCountDimension::from_wire(dim.as_wire()), Some(dim));
        }
    }

    #[test]
    fn dimension_from_wire_rejects_unknown() {
        assert_eq!(WorkflowCountDimension::from_wire("queue_name"), None);
        assert_eq!(WorkflowCountDimension::from_wire(""), None);
    }

    #[test]
    fn dimension_as_wire_matches_query_param_vocabulary() {
        // AC2: group_by accepts 'state', 'workflow_name', or 'state,workflow_name'.
        assert_eq!(WorkflowCountDimension::State.as_wire(), "state");
        assert_eq!(
            WorkflowCountDimension::WorkflowName.as_wire(),
            "workflow_name"
        );
    }

    /// Synthetic liveness-canary runs (issue #796) must be excluded from every
    /// fleet-count snapshot shape (AC8). All four SQL variants share
    /// `COUNT_WHERE_CLAUSE`, so the exclusion appears in each; the literal
    /// prefix must stay in sync with `canary::CANARY_WORKFLOW_NAME_PREFIX`.
    #[test]
    fn count_where_clause_excludes_the_canary_prefix() {
        let prefix = crate::canary::CANARY_WORKFLOW_NAME_PREFIX;
        let clause = format!("NOT starts_with(workflow_name, '{prefix}')");
        for sql in [
            super::count_total_sql(),
            super::count_by_state_sql(),
            super::count_by_workflow_name_sql(),
            super::count_by_state_and_workflow_name_sql(),
        ] {
            assert!(
                sql.contains(&clause),
                "count SQL must exclude the canary prefix `{prefix}` from fleet \
                 counts (AC8); missing `{clause}` in:\n{sql}"
            );
        }
    }
}

/// Load a workflow execution row by execution ID without locking.
pub async fn load_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<WorkflowExecution> {
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        // A load by primary key has one plan. `first` adds this limit.
        .limit(1)
        .cache_prepared()
        .get_result(conn)
        .await
        .optional()
        .map_err(database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))
}

/// The terminal outcome of an awaited target workflow (issue #757), resolved by
/// [`read_external_await_outcome`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExternalAwaitOutcome {
    /// Target reached `COMPLETED` — carries its recorded (inflated) output.
    Completed(serde_json::Value),
    /// Target reached a non-`COMPLETED` terminal state.
    Terminal {
        /// Machine-readable reason code
        /// (`target_failed`/`target_timed_out`/`target_cancelled`/`target_terminated`).
        reason_code: String,
        /// Human-readable message from the target's terminal cause.
        message: Option<String>,
        /// Stable error-type name from a typed target failure.
        error_type: Option<String>,
        /// Structured details from a typed target failure.
        details: Option<serde_json::Value>,
        /// Advisory non-retryable flag from a typed target failure.
        non_retryable: Option<bool>,
    },
}

/// Upper bound on `WorkflowContinuedAsNew` chain hops the await-outcome reader
/// follows before giving up (matches the plugin `/result` chain-walk bound).
const AWAIT_OUTCOME_CHAIN_MAX_HOPS: usize = 128;

/// Three-state result of [`read_external_await_outcome`] (issue #757).
///
/// It tells "still running" from "not found" without a second existence probe.
/// The outbox uses that to drive the grace window (`NotFound` + grace-expired →
/// `target_unknown`). The inline path uses it to choose re-park or append.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExternalAwaitReadResult {
    /// Target reached a terminal state — carries the resolved outcome.
    Terminal(ExternalAwaitOutcome),
    /// Target exists but is still non-terminal (`RUNNING`/`PAUSED`/…), or an
    /// in-flight `CONTINUED_AS_NEW` successor is not yet visible.
    NotYetTerminal,
    /// No execution with this id was found (drives the outbox grace window).
    NotFound,
}

/// Observe-only reader (issue #757): resolve the terminal outcome of `target`
/// for `await_external_workflow`.
///
/// Returns:
/// - [`ExternalAwaitReadResult::NotYetTerminal`] when the target is still
///   `RUNNING`/`PAUSED`.
/// - [`ExternalAwaitReadResult::NotFound`] when no such execution exists. The
///   outbox grace window, not this reader, turns a persistent `NotFound` into
///   `target_unknown`.
/// - [`ExternalAwaitReadResult::Terminal`] otherwise.
///
/// A `CONTINUED_AS_NEW` target is followed through its successor chain
/// (same-shard) to the true terminal.
///
/// **Never mutates the target or creates any linkage** — a pure read.
///
/// This form decodes the target's output with the identity registry. An
/// envelope under another codec reads as still pending. Use
/// [`read_external_await_outcome_with_codecs`] on a deployment that encodes
/// columns (issue #1979).
///
/// # Errors
///
/// As [`read_external_await_outcome_with_codecs`].
pub async fn read_external_await_outcome(
    conn: &mut AsyncPgConnection,
    target: ExecutionId,
) -> HarvestResult<ExternalAwaitReadResult> {
    read_external_await_outcome_with_codecs(conn, target, &store::DEFAULT_PAYLOAD_CODECS).await
}

/// The target's decoded output for an external await (issue #1979), or
/// `None` when this registry cannot decode it.
///
/// A missing key must not fail the whole outbox tick, so the caller keeps the
/// await pending. The codec error text is not logged.
fn decoded_await_output(
    codecs: &crate::payload_codec::PayloadCodecs,
    target: ExecutionId,
    execution: &WorkflowExecution,
) -> Option<serde_json::Value> {
    codecs
        .decode_column_opt(execution.output.as_ref())
        .map_or_else(
            |_| {
                tracing::warn!(
                    target_exec_id = %target,
                    "external await: the target output could not be decoded; staying pending"
                );
                None
            },
            |output| Some(output.unwrap_or(serde_json::Value::Null)),
        )
}

/// [`read_external_await_outcome`], decoding the target's output column with
/// `codecs` (issue #1979).
///
/// An output this registry cannot decode reads as
/// [`ExternalAwaitReadResult::NotYetTerminal`], so the await stays pending
/// and the outbox retries it.
///
/// # Errors
///
/// Propagates database failures.
pub async fn read_external_await_outcome_with_codecs(
    conn: &mut AsyncPgConnection,
    target: ExecutionId,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<ExternalAwaitReadResult> {
    let mut current = target;
    for hop in 0..AWAIT_OUTCOME_CHAIN_MAX_HOPS {
        let execution = match load_execution(conn, current).await {
            Ok(e) => e,
            // The target itself (hop 0) is absent → drive the grace window.
            // A later hop (a `CONTINUED_AS_NEW` successor not yet visible) is
            // transient. The ORIGINAL target exists, so never report unknown.
            // Treat it as still in flight and let the outbox retry next tick.
            Err(HarvestError::NotFound(_)) => {
                return Ok(if hop == 0 {
                    ExternalAwaitReadResult::NotFound
                } else {
                    ExternalAwaitReadResult::NotYetTerminal
                });
            }
            Err(e) => return Err(e),
        };

        // A replaced run reports the outcome it had before the seal. Only a
        // real continue-as-new reaches the successor-chain arm below.
        let state = reported_outcome_state(conn, current, &execution.state).await?;
        let outcome = match state {
            "COMPLETED" => {
                // The `output` column can hold an envelope (issue #1979). The
                // awaiter freezes the plaintext into its history, where the
                // event codec encodes it again. A large output is copied
                // inline, not offloaded (issue #757).
                let Some(output) = decoded_await_output(codecs, current, &execution) else {
                    return Ok(ExternalAwaitReadResult::NotYetTerminal);
                };
                ExternalAwaitOutcome::Completed(output)
            }
            "FAILED" => {
                // The typed failure cause (issue #767) lives in the fields of
                // the terminal `WorkflowFailed` event. The `error` column of the
                // execution row carries only the human message. Read the
                // history of the target undecoded and extract the LAST
                // `WorkflowFailed`. `error`/`error_type`/`non_retryable` are in
                // the clear. `details` may be an opaque codec envelope on an
                // encrypted deployment, as in the plugin chain-walk.
                let history = store::load_history_undecoded(conn, current).await?;
                let typed = history.events.into_iter().rev().find_map(|event| {
                    if let WorkflowEvent::WorkflowFailed {
                        error,
                        error_type,
                        details,
                        non_retryable,
                    } = event
                    {
                        Some((error, error_type, details, non_retryable))
                    } else {
                        None
                    }
                });
                match typed {
                    Some((message, error_type, details, non_retryable)) => {
                        ExternalAwaitOutcome::Terminal {
                            reason_code: "target_failed".to_string(),
                            message: Some(message),
                            error_type,
                            details,
                            non_retryable,
                        }
                    }
                    // No WorkflowFailed event (defensive) — fall back to the row's
                    // human message.
                    None => ExternalAwaitOutcome::Terminal {
                        reason_code: "target_failed".to_string(),
                        message: execution.error.clone(),
                        error_type: None,
                        details: None,
                        non_retryable: None,
                    },
                }
            }
            // Non-`COMPLETED` terminals carry `error_type = Some(reason_code)`
            // (issue #757 review) so a coordinator can branch cancelled vs
            // timed-out vs terminated via `err.workflow_error_type()` instead of
            // string-matching the human message.
            "TIMED_OUT" => ExternalAwaitOutcome::Terminal {
                reason_code: "target_timed_out".to_string(),
                message: execution.error.clone(),
                error_type: Some("target_timed_out".to_string()),
                details: None,
                non_retryable: None,
            },
            "CANCELLED" => ExternalAwaitOutcome::Terminal {
                reason_code: "target_cancelled".to_string(),
                message: execution.error.clone(),
                error_type: Some("target_cancelled".to_string()),
                details: None,
                non_retryable: None,
            },
            "TERMINATED" => ExternalAwaitOutcome::Terminal {
                reason_code: "target_terminated".to_string(),
                message: execution.error.clone(),
                error_type: Some("target_terminated".to_string()),
                details: None,
                non_retryable: None,
            },
            "CONTINUED_AS_NEW" => {
                // Follow the successor chain (same shard) to the true terminal.
                let history = store::load_history_undecoded(conn, current).await?;
                let successor = history.events.into_iter().find_map(|event| {
                    if let WorkflowEvent::WorkflowContinuedAsNew { new_exec_id, .. } = event {
                        Some(new_exec_id)
                    } else {
                        None
                    }
                });
                match successor {
                    Some(next) => {
                        current = next;
                        continue;
                    }
                    // No successor recorded yet — treat as still-in-flight.
                    None => return Ok(ExternalAwaitReadResult::NotYetTerminal),
                }
            }
            // RUNNING / PAUSED / SUSPENDED (or any non-terminal): still in flight.
            _ => return Ok(ExternalAwaitReadResult::NotYetTerminal),
        };
        return Ok(ExternalAwaitReadResult::Terminal(outcome));
    }
    // Exceeded chain depth — treat as still in flight rather than fabricating a
    // terminal (the outbox retries next tick).
    Ok(ExternalAwaitReadResult::NotYetTerminal)
}

/// Scans workflow history for unresolved update handlers and records warning logs/metrics if any exist.
pub async fn check_and_report_unfinished_handlers(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    workflow_name: &str,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> HarvestResult<()> {
    // Undecoded: this reads `next_event_id` only (see the loader's docs).
    let history = store::load_history_undecoded(conn, exec_id).await?;
    let matcher = crate::replay::HistoryMatcher::new(history.events);
    let count = matcher.unfinished_update_handler_count_at_end();
    if count > 0 {
        tracing::warn!(
            workflow_name = workflow_name,
            execution_id = %exec_id,
            unfinished_update_handler_count = count,
            "Workflow completed with unfinished update handlers"
        );
        if let Some(recorder) = metrics {
            recorder.record_workflow_unfinished_handlers(workflow_name, "update", count as u64);
        }
    }
    Ok(())
}

/// Executions checked per [`check_and_report_unfinished_handlers_batch`]
/// round trip.
///
/// Review findings on PR #1739, in two passes.
///
/// The first pass flagged an unchunked [`store::load_histories_undecoded_batch`]
/// call. It materializes every requested history into one map before this
/// function reads any of them. A parent-close cascade is bounded only by
/// its own fan-out width. An unbounded `checks` list therefore makes peak
/// memory proportional to the sum of every history in the cascade.
///
/// Chunking the *loader's own* `exec_ids` fixed that call's shape. The second
/// pass found the regression survived one layer up. This function's own
/// accumulator still held every chunk's decoded histories for the life of
/// the whole call, so peak memory was unchanged.
///
/// The fix lives here, not in the loader. This function chunks `checks`
/// itself, calls the loader once per chunk, and finishes reporting that
/// chunk before moving to the next. The loader's own returned map, and
/// every history inside it, is dropped at the end of each loop iteration.
/// Peak memory is therefore bounded by one chunk's histories at a time,
/// not by the whole batch.
const UNFINISHED_HANDLER_CHECK_CHUNK: usize = 100;

/// Batched form of [`check_and_report_unfinished_handlers`] for many
/// executions closed in the same operation.
///
/// Covers a parent-close cascade, a superseded-run cancellation, or any
/// other post-commit cleanup that collects more than one `(exec_id,
/// workflow_name)` pair before reporting.
///
/// Every call site this replaces looped over its own collected pairs. Each
/// issued one `check_and_report_unfinished_handlers` call, one
/// `harvest_events` query per pair, and discarded each call's error
/// independently (`let _ = ...`). This does the same job with one
/// `harvest_events` query per [`UNFINISHED_HANDLER_CHECK_CHUNK`]-sized
/// chunk of `checks` ([`store::load_histories_undecoded_batch`]). It
/// reports each chunk from its own in-memory result before moving on.
///
/// # Error-isolation trade-off
///
/// The old per-pair loop kept one pair's failure from affecting any other:
/// each ran its own independent query. Chunked, a single query failure is
/// reported for its own chunk and every later chunk too. The error
/// propagates out of this function entirely, so no later chunk is ever
/// attempted. That failure is a connection error, or one row's
/// `event_data` failing to deserialize. Every caller already discards this
/// error (`let _ = ...`) exactly as it did before chunking.
///
/// A connection failure would already have failed every pair's own query
/// too, in the old loop. Only an undecodable `event_data` value is a real
/// behavior change. Previously it dropped just that one pair's report; now
/// it drops its whole chunk's and every later chunk's. This function
/// reports on already-committed workflow history, which never disagreed
/// with this shape before commit. The fixture and integration suite that
/// exercise this path would already fail if it ever did.
pub async fn check_and_report_unfinished_handlers_batch(
    conn: &mut AsyncPgConnection,
    checks: &[(ExecutionId, String)],
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) -> HarvestResult<()> {
    for chunk in checks.chunks(UNFINISHED_HANDLER_CHECK_CHUNK) {
        let exec_ids: Vec<ExecutionId> = chunk.iter().map(|(id, _)| *id).collect();
        let mut histories = store::load_histories_undecoded_batch(conn, &exec_ids).await?;

        for (exec_id, workflow_name) in chunk {
            // `remove`, not `get` + `.clone()` (review finding on PR #1739).
            // Each `exec_id` is looked up at most once per
            // chunk. Taking ownership here avoids a full deep copy of the
            // decoded event vector, and its JSON payloads, per execution.
            // `HistoryMatcher::new` only needs that vector by value.
            let Some(history) = histories.remove(exec_id) else {
                continue;
            };
            let matcher = crate::replay::HistoryMatcher::new(history.events);
            let count = matcher.unfinished_update_handler_count_at_end();
            if count > 0 {
                tracing::warn!(
                    workflow_name = workflow_name.as_str(),
                    execution_id = %exec_id,
                    unfinished_update_handler_count = count,
                    "Workflow completed with unfinished update handlers"
                );
                if let Some(recorder) = metrics {
                    recorder.record_workflow_unfinished_handlers(
                        workflow_name,
                        "update",
                        count as u64,
                    );
                }
            }
        }
        // `histories`, and every decoded `EventHistory` inside it, drops
        // here -- before the next chunk's query loads the next batch.
    }
    Ok(())
}

#[cfg(test)]
mod non_terminal_sql_tests {
    use super::{
        NON_TERMINAL_COUNTS_SQL_TEMPLATE, REACHABILITY_SAMPLE_CAP, non_terminal_counts_sql,
    };
    use crate::erase::{TERMINAL_STATES_WITHOUT_MIGRATED, is_terminal_state};

    /// Diesel `sql_query` cannot interpolate a Rust const into the SQL string,
    /// so the per-shard sample slice is a hardcoded `[1:5]` literal. This guard
    /// binds that literal to `REACHABILITY_SAMPLE_CAP`: if either the SQL slice
    /// or the const changes without the other, this test fails.
    #[test]
    fn sql_sample_slice_matches_reachability_sample_cap() {
        assert!(
            non_terminal_counts_sql().contains(&format!("[1:{REACHABILITY_SAMPLE_CAP}]")),
            "SQL sample-slice cap drifted from REACHABILITY_SAMPLE_CAP \
             ({REACHABILITY_SAMPLE_CAP}); the hardcoded [1:N] literal in \
             non_terminal_counts_sql must equal it"
        );
    }

    /// The `NOT IN (...)` list in `non_terminal_counts_sql` renders the terminal states
    /// except the `MIGRATED` seal, which counts as active here.
    ///
    /// This test guards the rendering. A new terminal state fails
    /// `erase::tests::states_without_migrated_equal_terminal_states_minus_migrated`.
    #[test]
    fn non_terminal_sql_excludes_exactly_terminal_states() {
        assert!(!NON_TERMINAL_COUNTS_SQL_TEMPLATE.contains("'COMPLETED'"));
        for state in TERMINAL_STATES_WITHOUT_MIGRATED {
            assert!(
                is_terminal_state(state),
                "'{state}' is listed but is_terminal_state returns false"
            );
            assert!(
                non_terminal_counts_sql().contains(&format!("'{state}'")),
                "is_terminal_state returns true for '{state}' but the query omits it"
            );
        }
        assert!(
            !non_terminal_counts_sql().contains("'MIGRATED'"),
            "a seal counts as active in the reachability query"
        );
        let candidate_non_terminal = ["RUNNING", "SUSPENDED", "PAUSED"];
        for state in &candidate_non_terminal {
            assert!(
                !is_terminal_state(state),
                "State '{state}' appears in the non-terminal candidate list \
                 but is_terminal_state returned true — remove it from this test"
            );
            assert!(
                !non_terminal_counts_sql().contains(&format!("'{state}'")),
                "State '{state}' appears in the NOT IN clause of non_terminal_counts_sql \
                 but should be non-terminal — remove it from the exclusion list"
            );
        }
    }
}

#[cfg(test)]
mod pause_helper_tests {
    use super::{
        MAX_PAUSE_SHIFT_MICROS, auto_resume_cutoff, clamped_pause_shift_micros,
        pause_timeout_exceeded, resume_deadline_shifts,
        shift_external_schedule_to_close_on_resume_query, shift_schedule_to_close_on_resume_query,
        shift_sla_for_pause,
    };
    use jiff::{SignedDuration, Timestamp};
    use std::time::Duration;

    #[test]
    fn pause_shift_micros_clamps_unrepresentable_span_to_finite_bound() {
        // An i64::MAX fallback bound into the `* INTERVAL '1 microsecond'`
        // shift SQL would raise a PostgreSQL "timestamp/interval out of range"
        // error and roll back the resume transaction. So a span too long for
        // `num_microseconds` must clamp to the finite cap.
        assert_eq!(
            clamped_pause_shift_micros(SignedDuration::MAX),
            MAX_PAUSE_SHIFT_MICROS
        );
        // A representable-but-absurd span beyond the cap clamps too.
        assert_eq!(
            clamped_pause_shift_micros(crate::time::days(200 * 365)),
            MAX_PAUSE_SHIFT_MICROS
        );
    }

    #[test]
    fn pause_shift_micros_passes_normal_spans_through_untouched() {
        assert_eq!(
            clamped_pause_shift_micros(SignedDuration::from_mins(30)),
            30 * 60 * 1_000_000
        );
        assert_eq!(clamped_pause_shift_micros(SignedDuration::ZERO), 0);
        // Non-positive spans pass through; the caller skips the shift for
        // them (`pause_span_micros > 0` guard).
        assert_eq!(
            clamped_pause_shift_micros(SignedDuration::from_secs(-5)),
            -5_000_000
        );
    }

    /// A clamped chrono-era deadline reads as `Timestamp::MAX`. A resume then
    /// keeps it at `MAX` and does not panic.
    #[test]
    fn resume_shift_saturates_a_deadline_at_the_end_of_the_range() {
        let mut execution = crate::reset::tests::execution_in_state("PAUSED");
        let resumed_at = jiff::Timestamp::constant(1_700_000_000, 0);
        execution.paused_at = Some(resumed_at - SignedDuration::from_hours(1));
        execution.deadline_at = Some(jiff::Timestamp::MAX);
        execution.sla_deadline_at = Some(jiff::Timestamp::MAX);
        let shifts = resume_deadline_shifts(&execution, resumed_at);
        assert_eq!(shifts.pause_span, SignedDuration::from_hours(1));
        assert_eq!(shifts.new_deadline_at, Some(jiff::Timestamp::MAX));
        assert_eq!(shifts.new_sla_deadline_at, Some(jiff::Timestamp::MAX));
    }

    /// Cancel and terminate of a paused run shift a saturated SLA deadline.
    /// The shift keeps it at `MAX` and does not panic.
    #[test]
    fn pause_shift_saturates_a_saturated_sla_deadline() {
        let at = Timestamp::constant(1_700_000_000, 0);
        let paused_at = Some(at - SignedDuration::from_hours(1));
        // Postgres keeps microseconds, so a stored `MAX` reads back 999 ns early.
        let stored_max = Timestamp::MAX - SignedDuration::from_nanos(999);
        assert_eq!(
            shift_sla_for_pause(stored_max, paused_at, at),
            Timestamp::MAX
        );
        assert_eq!(
            shift_sla_for_pause(Timestamp::MAX, paused_at, at),
            Timestamp::MAX
        );
        let ahead = at + SignedDuration::from_hours(2);
        assert_eq!(
            shift_sla_for_pause(ahead, paused_at, at),
            ahead + SignedDuration::from_hours(1)
        );
        let elapsed = at - SignedDuration::from_hours(2);
        assert_eq!(shift_sla_for_pause(elapsed, paused_at, at), elapsed);
        assert_eq!(shift_sla_for_pause(ahead, None, at), ahead);
    }

    /// A ceiling that `chrono` held, or refused, resumes nothing and does
    /// not panic.
    #[test]
    fn auto_resume_cutoff_is_none_for_a_ceiling_past_the_jiff_range() {
        let now = Timestamp::constant(1_700_000_000, 0);
        let hour = Duration::from_secs(3_600);
        assert_eq!(
            auto_resume_cutoff(now, hour),
            Some(now - SignedDuration::from_hours(1))
        );
        let far = Duration::from_secs(1_000_000_000_000);
        assert_eq!(auto_resume_cutoff(now, far), None);
        assert_eq!(auto_resume_cutoff(now, Duration::MAX), None);
    }

    #[test]
    fn resume_shift_query_targets_open_deadline_bearing_tasks_only() {
        // AC5 (issue #609) × #378: on resume, still-open task rows carrying a
        // cross-retry deadline are shifted forward by the pause span.
        let sql = shift_schedule_to_close_on_resume_query();
        assert!(sql.contains("UPDATE harvest_task_queue"));
        assert!(
            sql.contains("schedule_to_close_at = schedule_to_close_at +"),
            "must shift the existing deadline, not overwrite it"
        );
        assert!(
            sql.contains("'PENDING'") && sql.contains("'RUNNING'"),
            "only open tasks are shifted; terminal rows stay untouched"
        );
        assert!(
            sql.contains("schedule_to_close_at IS NOT NULL"),
            "tasks without a deadline must not be touched"
        );
        assert!(
            sql.contains("workflow_exec_id = $2"),
            "the shift is scoped to the resumed execution"
        );
    }

    #[test]
    fn resume_shift_query_restores_scheduled_at_for_frozen_rows_only() {
        // Finding 3 (issue #609 post-review hardening), option (b). The
        // pre-shift schedule_to_close_at of a pause-frozen PENDING row
        // already elapsed, so it was unclaimable for the rest of the pause.
        // Its scheduled_at also shifts forward. That restores its
        // schedule_to_start budget and retry-backoff position. Unfrozen
        // PENDING rows (still claimable during the pause) and RUNNING rows
        // must keep scheduled_at untouched.
        let sql = shift_schedule_to_close_on_resume_query();
        assert!(
            sql.contains("scheduled_at = CASE"),
            "scheduled_at must be shifted conditionally, never unconditionally"
        );
        assert!(
            sql.contains("WHEN state = 'PENDING' AND schedule_to_close_at <= NOW()"),
            "the frozen predicate is PENDING + pre-shift deadline already elapsed"
        );
        assert!(
            sql.contains("THEN scheduled_at + ($1::bigint * INTERVAL '1 microsecond')"),
            "frozen rows shift scheduled_at by exactly the pause span"
        );
        assert!(
            sql.contains("ELSE scheduled_at END"),
            "non-frozen rows must keep their scheduled_at"
        );
    }

    #[test]
    fn external_resume_shift_query_targets_open_external_tasks_only() {
        // Finding 2 (issue #609 post-review hardening): resume also shifts
        // the execution's still-open external tasks' wall-clock deadline by
        // the pause span, mirroring the task-queue treatment.
        let sql = shift_external_schedule_to_close_on_resume_query();
        assert!(sql.contains("UPDATE harvest_external_tasks"));
        assert!(
            sql.contains("schedule_to_close_at = schedule_to_close_at +"),
            "must shift the existing deadline, not overwrite it"
        );
        assert!(
            sql.contains("state = 'PENDING'"),
            "only PENDING external tasks are open; terminal rows stay untouched"
        );
        assert!(
            sql.contains("workflow_exec_id = $2"),
            "the shift is scoped to the resumed execution"
        );
        assert!(
            sql.contains("updated_at = NOW()"),
            "external-task mutations stamp updated_at"
        );
    }

    #[test]
    fn external_resume_shift_query_never_waits_on_a_locked_task_row() {
        // Issue #609 post-review hardening: the harvest_external_tasks lock
        // convention is task row → execution row (completion paths, timeout
        // scanner). But this shift runs with the execution row lock already
        // held, which is the inverted order. So it must never *wait* on a
        // task row (SKIP LOCKED). Otherwise a concurrent completion/scanner
        // that holds the task row and waits on this execution lock would
        // ABBA-deadlock. Skipped rows are safe by construction (see the doc
        // comment of the query).
        let sql = shift_external_schedule_to_close_on_resume_query();
        assert!(
            sql.contains("FOR UPDATE SKIP LOCKED"),
            "the shift must skip, not wait on, concurrently locked task rows"
        );
        assert!(
            sql.contains("WHERE id IN ("),
            "locking happens in the subselect so the outer UPDATE only \
             touches rows this transaction actually holds"
        );
    }

    #[test]
    fn pause_not_expired_within_ceiling() {
        let now = Timestamp::now();
        let paused_at = now - SignedDuration::from_mins(30);
        assert!(
            !pause_timeout_exceeded(paused_at, now, Duration::from_secs(3600)),
            "a 30-minute pause must not exceed a 1-hour ceiling"
        );
    }

    #[test]
    fn pause_expired_past_ceiling() {
        let now = Timestamp::now();
        let paused_at = now - SignedDuration::from_hours(25);
        assert!(
            pause_timeout_exceeded(paused_at, now, Duration::from_hours(24)),
            "a 25-hour pause must exceed the 24-hour ceiling"
        );
    }

    #[test]
    fn pause_expired_exactly_at_ceiling() {
        let now = Timestamp::now();
        let paused_at = now - SignedDuration::from_hours(24);
        assert!(
            pause_timeout_exceeded(paused_at, now, Duration::from_hours(24)),
            "a pause exactly at the ceiling is expired (>=)"
        );
    }

    #[test]
    fn zero_ceiling_expires_immediately() {
        let now = Timestamp::now();
        assert!(
            pause_timeout_exceeded(now, now, Duration::ZERO),
            "a zero ceiling must not strand a paused execution"
        );
    }
}

#[cfg(test)]
mod triage_tests {
    use super::{TriageFieldChange, TriagePatch, resolve_triage_field};

    #[test]
    fn absent_field_leaves_current_unchanged_and_reports_no_change() {
        let (resolved, change) = resolve_triage_field("owner", None, Some("alice".to_string()));
        assert_eq!(resolved, Some("alice".to_string()));
        assert!(
            change.is_none(),
            "an omitted field must not be reported as changed"
        );
    }

    #[test]
    fn setting_a_new_value_resolves_and_reports_the_change() {
        let (resolved, change) = resolve_triage_field(
            "owner",
            Some(Some("bob".to_string())),
            Some("alice".to_string()),
        );
        assert_eq!(resolved, Some("bob".to_string()));
        assert_eq!(
            change,
            Some(TriageFieldChange {
                field: "owner",
                old: Some("alice".to_string()),
                new: Some("bob".to_string()),
            })
        );
    }

    #[test]
    fn explicit_null_clears_and_reports_the_change() {
        let (resolved, change) =
            resolve_triage_field("note", Some(None), Some("investigating".to_string()));
        assert_eq!(resolved, None);
        assert_eq!(
            change,
            Some(TriageFieldChange {
                field: "note",
                old: Some("investigating".to_string()),
                new: None,
            })
        );
    }

    #[test]
    fn setting_the_same_value_is_idempotent_with_no_reported_change() {
        let (resolved, change) = resolve_triage_field(
            "severity",
            Some(Some("P1".to_string())),
            Some("P1".to_string()),
        );
        assert_eq!(resolved, Some("P1".to_string()));
        assert!(
            change.is_none(),
            "re-setting the identical value must not be reported as a change \
             -- proves idempotency at the pure-logic level (issue #759 AC4)"
        );
    }

    #[test]
    fn clearing_an_already_null_field_is_idempotent_with_no_reported_change() {
        let (resolved, change) = resolve_triage_field("severity", Some(None), None);
        assert_eq!(resolved, None);
        assert!(change.is_none());
    }

    #[test]
    fn setting_a_value_when_current_is_none_reports_old_as_none() {
        let (resolved, change) =
            resolve_triage_field("owner", Some(Some("alice".to_string())), None);
        assert_eq!(resolved, Some("alice".to_string()));
        assert_eq!(
            change,
            Some(TriageFieldChange {
                field: "owner",
                old: None,
                new: Some("alice".to_string()),
            })
        );
    }

    #[test]
    fn default_patch_touches_no_fields() {
        let patch = TriagePatch::default();
        assert_eq!(patch.owner, None);
        assert_eq!(patch.severity, None);
        assert_eq!(patch.note, None);
    }
}

#[cfg(test)]
mod rerun_tests {
    use super::RERUNNABLE_SOURCE_STATES;

    /// Issue #777 AC2: the re-runnable source-state set must EXCLUDE
    /// `CONTINUED_AS_NEW`. It is deliberately NOT `erase::TERMINAL_STATES`,
    /// which includes it. A re-run of a chain predecessor would duplicate the
    /// work its successor does or did.
    #[test]
    fn rerunnable_source_states_exclude_continued_as_new() {
        assert!(
            !RERUNNABLE_SOURCE_STATES.contains(&"CONTINUED_AS_NEW"),
            "a continued-as-new source must not be re-runnable (issue #777)"
        );
        assert_eq!(
            RERUNNABLE_SOURCE_STATES.len(),
            5,
            "exactly the five genuinely-finished terminal states are re-runnable"
        );
        for state in [
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
            "TERMINATED",
        ] {
            assert!(
                RERUNNABLE_SOURCE_STATES.contains(&state),
                "{state} must be re-runnable"
            );
        }
        // Non-terminal states are never re-runnable.
        for state in ["RUNNING", "PAUSED"] {
            assert!(
                !RERUNNABLE_SOURCE_STATES.contains(&state),
                "{state} is not terminal and must not be re-runnable"
            );
        }
    }
}

#[cfg(test)]
mod retry_chain_routing_tests {
    use super::{RETRY_CHAIN_MAX_DEPTH, RETRY_CHAIN_MAX_REDRIVES, redrive_target};
    use crate::types::ExecutionId;

    /// Issue #843: the pure re-drive decision. A `false` for an unchanged
    /// target ends the loop of every routed operation. It also stops the
    /// endless retry of a genuine error: an unknown id, or an exhausted chain
    /// whose final outcome really is `FAILED`.
    #[test]
    fn redrive_only_when_the_target_actually_changed() {
        let a = ExecutionId::new();
        let b = ExecutionId::new();
        assert_ne!(a, b, "two fresh ids must differ");

        assert!(
            !redrive_target(a, a),
            "an unchanged target must NOT re-drive — this is the loop's termination condition"
        );
        assert!(
            redrive_target(a, b),
            "a target that advanced down the chain must re-drive"
        );
        // Direction-independent: the helper answers "did it change?", not
        // "did it advance?" — the walk itself guarantees the descent.
        assert!(redrive_target(b, a));
    }

    /// The re-drive bound must be at least the walk bound. A re-drive fires at
    /// most once per chain advance. So a lower cap would give up on a chain
    /// that the resolver still walks.
    #[test]
    fn redrive_bound_is_not_below_the_walk_bound() {
        const {
            assert!(RETRY_CHAIN_MAX_REDRIVES >= RETRY_CHAIN_MAX_DEPTH);
        }
        const {
            assert!(
                RETRY_CHAIN_MAX_DEPTH >= 64,
                "the bound must sit far above any realistic max_attempts"
            );
        }
    }
}

#[cfg(test)]
mod replaced_run_outcome_tests {
    use super::replaced_run_outcome;
    use crate::event::WorkflowEvent;

    fn continued_as_new() -> WorkflowEvent {
        serde_json::from_value(serde_json::json!({
            "type": "WorkflowContinuedAsNew",
            "data": {
                "new_exec_id": "00000000-0000-0000-0000-000000000001",
                "input": null
            }
        }))
        .expect("a WorkflowContinuedAsNew event")
    }

    fn completed() -> WorkflowEvent {
        WorkflowEvent::WorkflowCompleted {
            output: serde_json::json!(7),
        }
    }

    #[test]
    fn a_real_continue_as_new_has_no_replaced_outcome() {
        assert_eq!(
            replaced_run_outcome(&[completed(), continued_as_new()]),
            None
        );
    }

    #[test]
    fn a_replaced_run_reports_its_last_lifecycle_event() {
        assert_eq!(replaced_run_outcome(&[completed()]), Some("COMPLETED"));
        assert_eq!(
            replaced_run_outcome(&[WorkflowEvent::workflow_failed("boom")]),
            Some("FAILED")
        );
        assert_eq!(
            replaced_run_outcome(&[WorkflowEvent::WorkflowCancelled {
                reason: "stop".into()
            }]),
            Some("CANCELLED")
        );
    }

    #[test]
    fn a_workflow_task_timeout_reads_back_as_timed_out() {
        let timed_out = WorkflowEvent::WorkflowFailed {
            error: "timeout: StartToClose for wf".into(),
            error_type: Some(crate::failure::ERROR_TYPE_WORKFLOW_TASK_TIMED_OUT.into()),
            details: None,
            non_retryable: None,
        };
        assert_eq!(replaced_run_outcome(&[timed_out]), Some("TIMED_OUT"));
    }

    #[test]
    fn a_workflow_that_fails_with_timeout_text_still_reads_as_failed() {
        // An activity timeout that the workflow returns writes the same text.
        assert_eq!(
            replaced_run_outcome(&[WorkflowEvent::workflow_failed(
                "timeout: StartToClose for send_email"
            )]),
            Some("FAILED")
        );
    }

    #[test]
    fn the_last_lifecycle_event_wins() {
        // A redriven run failed once, then completed.
        assert_eq!(
            replaced_run_outcome(&[WorkflowEvent::workflow_failed("boom"), completed()]),
            Some("COMPLETED")
        );
    }

    #[test]
    fn a_history_without_an_outcome_names_none() {
        assert_eq!(replaced_run_outcome(&[]), None);
    }
}

#[cfg(test)]
mod with_start_shared_unit_tests {
    use super::{
        SWS_LIVE_STATES, StartCancelledRun, StartEffects, StartWorkflowParams, UWS_LIVE_STATES,
        UpdateWithStartParams, is_live_state, should_escalate_terminal_prior,
    };
    use crate::types::{ExecutionId, StartSource, UpdateId, WorkflowIdReusePolicy as R};

    #[test]
    fn live_states_differ_only_by_suspended() {
        for state in ["RUNNING", "PAUSED"] {
            assert!(is_live_state(state, SWS_LIVE_STATES));
            assert!(is_live_state(state, UWS_LIVE_STATES));
        }
        assert!(!is_live_state("SUSPENDED", SWS_LIVE_STATES));
        assert!(is_live_state("SUSPENDED", UWS_LIVE_STATES));
        for state in ["COMPLETED", "FAILED", "CANCELLED", "TERMINATED"] {
            assert!(!is_live_state(state, SWS_LIVE_STATES));
            assert!(!is_live_state(state, UWS_LIVE_STATES));
        }
    }

    #[test]
    fn escalation_needs_a_terminal_prior_and_an_allow_policy_and_no_debounce() {
        let go = |state, debounced, policy| {
            should_escalate_terminal_prior(state, SWS_LIVE_STATES, debounced, policy)
        };
        assert!(go("COMPLETED", false, R::AllowDuplicate));
        assert!(go("FAILED", false, R::AllowDuplicateFailedOnly));
        assert!(!go("RUNNING", false, R::AllowDuplicate));
        assert!(!go("PAUSED", false, R::AllowDuplicate));
        assert!(!go("COMPLETED", true, R::AllowDuplicate));
        assert!(!go("COMPLETED", false, R::RejectDuplicate));
        assert!(!go("COMPLETED", false, R::TerminateIfRunning));
        // SUSPENDED is live only for update-with-start.
        let suspended =
            |live| should_escalate_terminal_prior("SUSPENDED", live, false, R::AllowDuplicate);
        assert!(suspended(SWS_LIVE_STATES));
        assert!(!suspended(UWS_LIVE_STATES));
    }

    fn update_request() -> UpdateWithStartParams<'static> {
        UpdateWithStartParams {
            workflow_name: "wf",
            workflow_id: "id-1",
            exec_id: ExecutionId::new(),
            input: serde_json::json!({"in": 1}),
            parent_id: Some(uuid::Uuid::nil()),
            queue_name: "q",
            execution_timeout: Some(jiff::SignedDuration::from_secs(10)),
            memo: Some(serde_json::json!({"m": 1})),
            search_attrs: Some(serde_json::json!({"s": 1})),
            reuse_policy: R::AllowDuplicate,
            trace_context: None,
            max_execution_timeout_ceiling: Some(jiff::SignedDuration::from_secs(20)),
            chain_execution_timeout: Some(jiff::SignedDuration::from_secs(30)),
            max_workflow_chain_timeout_ceiling: Some(jiff::SignedDuration::from_secs(40)),
            concurrency_key: Some("ck".to_string()),
            concurrency_limit: Some(3),
            concurrency_on_conflict: crate::concurrency::ConcurrencyOnConflict::CancelRunning,
            update_id: UpdateId::new(),
            update_name: "u".to_string(),
            update_args: serde_json::json!({}),
            idempotency_key: None,
            max_workflow_input_bytes: 99,
            owner: Some("o"),
            runbook_url: Some("r"),
            severity: Some("s"),
            context_headers: Some([("h".to_string(), "v".to_string())].into()),
            sla: Some(jiff::SignedDuration::from_secs(5)),
            workflow_retry_policy: Some(serde_json::json!({"max_attempts": 3})),
            max_workflow_attempts_ceiling: Some(4),
            reject_fresh_if_debounced: false,
            tenant: None,
        }
    }

    #[test]
    fn builder_forwards_common_fields_and_takes_provenance_as_data() {
        let request = update_request();
        let exec_id = ExecutionId::new();
        let p: StartWorkflowParams<'_> = with_start_params!(
            request,
            exec_id,
            R::TerminateIfRunning,
            StartSource::Webhook,
            Some("ref-x")
        );
        assert_eq!(p.exec_id, exec_id);
        assert_eq!(p.reuse_policy, R::TerminateIfRunning);
        assert_eq!(p.start_source, StartSource::Webhook);
        assert_eq!(p.start_source_ref, Some("ref-x"));
        assert_eq!(p.workflow_id, "id-1");
        assert_eq!(p.queue_name, "q");
        assert_eq!(p.input, request.input);
        assert_eq!(p.parent_id, request.parent_id);
        assert_eq!(p.memo, request.memo);
        assert_eq!(p.search_attrs, request.search_attrs);
        assert_eq!(p.execution_timeout, request.execution_timeout);
        assert_eq!(p.chain_execution_timeout, request.chain_execution_timeout);
        assert_eq!(
            p.max_workflow_chain_timeout_ceiling,
            request.max_workflow_chain_timeout_ceiling
        );
        assert_eq!(p.inherited_chain_deadline_at, None);
        assert_eq!(p.concurrency_key.as_deref(), Some("ck"));
        assert_eq!(p.concurrency_limit, Some(3));
        assert_eq!(
            p.concurrency_on_conflict,
            crate::concurrency::ConcurrencyOnConflict::CancelRunning
        );
        assert_eq!(
            p.max_execution_timeout_ceiling,
            request.max_execution_timeout_ceiling
        );
        assert_eq!(p.context_headers, request.context_headers);
        assert_eq!(p.owner, Some("o"));
        assert_eq!(p.runbook_url, Some("r"));
        assert_eq!(p.severity, Some("s"));
        assert_eq!(p.sla, request.sla);
        assert_eq!(p.max_workflow_attempts_ceiling, Some(4));
        assert_eq!(p.workflow_attempt, 1);
        // The start step enforces the input cap; the builder never sets it.
        assert_eq!(p.max_workflow_input_bytes, 0);
    }

    #[test]
    fn absorb_appends_every_deferred_list() {
        let check = || (ExecutionId::new(), "wf".to_string());
        let cancel = || StartCancelledRun::terminated("wf".to_string(), "q".to_string());
        let mut effects = StartEffects::default();
        effects.absorb((Vec::new(), vec![check()], vec![cancel(), cancel()]));
        effects.absorb((
            Vec::new(),
            vec![check()],
            vec![cancel(), cancel(), cancel()],
        ));
        assert_eq!(effects.starts.len(), 0);
        assert_eq!(effects.checks.len(), 2);
        assert_eq!(effects.cancels.len(), 5);
    }
}
