//! Start parameters and the outcomes of a start or a cancel.

use diesel_async::AsyncPgConnection;
use uuid::Uuid;

use super::lookup::load_execution;
use crate::concurrency::ConcurrencyOnConflict;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::event::WorkflowEvent;
use crate::models::WorkflowExecution;
use crate::schema::harvest_workflow_executions;
use crate::shared_json::SharedJson;
use crate::telemetry::TraceContextCarrier;
use crate::types::ExecutionId;
use crate::types::Priority;
use crate::types::StartSource;
use crate::types::WorkflowIdConflictPolicy;
use crate::types::WorkflowIdReusePolicy;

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
pub(super) fn refuse_other_tenant(
    request: &StartWorkflowParams<'_>,
    existing: &WorkflowExecution,
) -> HarvestResult<()> {
    refuse_tenant_crossing(
        request.tenant,
        existing.tenant.as_deref(),
        request.workflow_name,
        request.workflow_id,
    )
}

/// Refuse a caller with tenant `caller` that would get a run with tenant
/// `run` of the key `(workflow_name, workflow_id)` (issue #1977).
///
/// [`crate::tenant::crosses_tenant`] holds the rule. A start, an attach and a
/// keyed with-start replay each call this before they return a run.
pub(super) fn refuse_tenant_crossing(
    caller: Option<&str>,
    run: Option<&str>,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<()> {
    if crate::tenant::crosses_tenant(caller, run) {
        return Err(HarvestError::TenantConflict {
            workflow_name: workflow_name.to_string(),
            workflow_id: workflow_id.to_string(),
        });
    }
    Ok(())
}

/// Refuse a tenant-bound start whose idempotency claim names a run of another
/// tenant (issue #1977).
///
/// Idempotency keys are shared across tenants. A duplicate must not hand one
/// tenant the run of another.
pub async fn refuse_other_tenant_claim(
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
pub(super) const SEAL_RACE_MAX_LOAD_RETRIES: u32 = 64;

/// Small fixed backoff (milliseconds) between seal-race load retries.
///
/// In the contended case the re-issued `FOR UPDATE` already blocks on the
/// current lock holder, so the winner is committed and this sleep is
/// negligible. The backoff only prevents a tight busy-loop in the "sealed
/// without a replacement" case. There the re-issued load returns `None` at
/// once, with no lock holder to block on.
pub(super) const SEAL_RACE_LOAD_BACKOFF_MS: u64 = 1;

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

/// The columns that the result of a start needs from its insert.
///
/// Each one is named, so a connection can cache an insert that returns them
/// (issue #2651).
pub(super) const RUN_HEAD: (
    harvest_workflow_executions::id,
    harvest_workflow_executions::workflow_name,
    harvest_workflow_executions::workflow_id,
    harvest_workflow_executions::state,
) = (
    harvest_workflow_executions::id,
    harvest_workflow_executions::workflow_name,
    harvest_workflow_executions::workflow_id,
    harvest_workflow_executions::state,
);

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
    /// The result of a start that attached to `execution`.
    pub(super) fn attached(execution: WorkflowExecution) -> Self {
        Self {
            exec_id: ExecutionId::from_uuid(execution.id),
            workflow_name: execution.workflow_name,
            workflow_id: execution.workflow_id,
            state: execution.state,
            created: false,
        }
    }

    /// The result of a start that inserted a run, from its [`RUN_HEAD`].
    pub(super) fn created(
        (id, workflow_name, workflow_id, state): (uuid::Uuid, String, String, String),
    ) -> Self {
        Self {
            exec_id: ExecutionId::from_uuid(id),
            workflow_name,
            workflow_id,
            state,
            created: true,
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
    pub(super) fn idempotent(exec_id: ExecutionId, execution: WorkflowExecution) -> Self {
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
    pub(super) fn deferred(
        exec_id: ExecutionId,
        execution: WorkflowExecution,
        reason: String,
    ) -> Self {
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
    /// same reason (the cancel arm in `execution/cancel.rs`, `signal.rs`). The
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

    pub(super) fn newly_cancelled(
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
pub struct DeferredCancelState {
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
