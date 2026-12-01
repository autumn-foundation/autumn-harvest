//! Request and response bodies of the workflow lifecycle and DAG routes.

use super::backfill::parse_schedule_expr_with_tz;
use super::schedule_bodies::deserialize_tristate;
use crate::shard_health::ShardHealthReport;
use autumn_harvest::reset::ResetResult;
use autumn_harvest::schedule_override::ScheduleOverridePatch;
use autumn_harvest::scheduler::SchedulerSnapshot;
use autumn_harvest::{SignalWithStartOutcome, UpdateWithStartOutcome};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Serialize)]
pub struct StartWorkflowResponse {
    pub(super) execution_id: String,
    pub(super) workflow_name: String,
    pub(super) workflow_id: String,
    pub(super) state: String,
    /// `true` when this request created the execution, `false` when it
    /// deduplicated onto an earlier same-`idempotency_key` start (issue #808).
    /// Populated only on the idempotency-key path; omitted (byte-identical to a
    /// pre-#808 response) otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) started_fresh: Option<bool>,
    /// `true` when this request was a no-op that returned an existing execution
    /// via a matching `idempotency_key` (issue #808). Omitted on the no-key path.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) deduplicated: Option<bool>,
    /// The shard this execution was placed on (issue #697).
    ///
    /// Populated only when the request supplied an explicit `shard_id` or
    /// `residency_key`. An operator then sees where a pinned start landed,
    /// without decoding the `execution_id` UUID. Omitted for unpinned starts,
    /// so their response stays byte-identical to a pre-#697 build. The
    /// execution row's `shard_id` column and `GET /workflows/{id}` also show it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) shard_id: Option<i32>,
}

#[derive(Debug, Serialize)]
pub(super) struct BasicAck {
    pub(super) ok: bool,
}

/// Query parameters for the standalone signal route.
///
/// `idempotency_key` is the lower-precedence way to supply the exactly-once
/// delivery key — the `Idempotency-Key` HTTP header wins when both are present.
#[derive(Debug, Default, Deserialize)]
pub struct SignalQuery {
    #[serde(default)]
    pub(super) idempotency_key: Option<String>,
}

impl SignalQuery {
    /// A query that carries `key`, for the MCP Tasks route (issue #2005).
    #[cfg_attr(not(feature = "mcp"), allow(dead_code))]
    pub(crate) fn with_key(key: impl Into<String>) -> Self {
        Self {
            idempotency_key: Some(key.into()),
        }
    }
}

/// Response for the standalone signal route.
///
/// `signal_delivered` is `true` when a signal row was freshly queued and
/// `false` when an idempotency-key collision deduplicated the delivery. Unkeyed
/// deliveries always report `true`, matching the legacy at-least-once behavior.
#[derive(Debug, Serialize)]
pub struct SignalAck {
    pub(super) ok: bool,
    pub(super) signal_delivered: bool,
    /// The execution that received the signal, when it differs from the
    /// requested id (issue #843). That happens when the workflow-level retry
    /// chain (#523) has advanced and the request goes to the live attempt.
    ///
    /// Omitted entirely when no routing occurred, so an unretried workflow's
    /// response stays byte-identical to a pre-#843 build.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) routed_execution_id: Option<String>,
}

/// The routed live attempt, reported only when routing actually moved the
/// target (issue #843). `None` keeps a non-routed response byte-identical to
/// its pre-#843 shape.
pub(super) fn routed_execution_id(
    requested: autumn_harvest::ExecutionId,
    routed: autumn_harvest::ExecutionId,
) -> Option<String> {
    (requested != routed).then(|| routed.to_string())
}

#[derive(Debug, Serialize)]
pub(super) struct DagSummary {
    pub(super) name: String,
    pub(super) schedule_expr: Option<String>,
    pub(super) is_paused: bool,
    pub(super) next_run_at: Option<jiff::Timestamp>,
    pub(super) max_active_runs: i32,
    pub(super) catchup: bool,
    pub(super) task_count: usize,
}

#[derive(Debug, Serialize)]
pub(super) struct HarvestHealth {
    pub(super) runtime_ready: bool,
    pub(super) worker_id: Option<String>,
    pub(super) queues: Vec<String>,
    pub(super) dag_count: usize,
    pub(super) scheduler: SchedulerSnapshot,
    pub(super) shard_readiness_enforced: bool,
    pub(super) shard_readiness: Option<ShardHealthReport>,
}

#[derive(Debug, Deserialize)]
pub(super) struct ShardHealthQuery {
    pub(super) candidate_shard: Option<i32>,
}

#[derive(Debug, Serialize)]
pub(super) struct ReplayDeadLetterResponse {
    pub(super) ok: bool,
    pub(super) dead_letter_id: String,
    pub(super) task_id: String,
}

#[derive(Debug, Serialize)]
pub struct CancelWorkflowResponse {
    pub(super) ok: bool,
    pub(super) execution_id: String,
    pub(super) state: String,
    pub(super) reason: String,
    pub(super) newly_cancelled: bool,
    pub(super) failed_task_count: usize,
    /// An open non-cancellable block deferred the cancel (issue #1984).
    pub(super) deferred: bool,
}

#[derive(Debug, Serialize)]
pub(super) struct TerminateWorkflowResponse {
    pub(super) ok: bool,
    pub(super) execution_id: String,
    pub(super) state: String,
    pub(super) reason: String,
    pub(super) newly_terminated: bool,
    pub(super) failed_task_count: usize,
}

/// Response for `POST /workflows/{id}/rerun` (issue #777).
///
/// Deliberately carries NO `input` field: the payload may be sensitive, and a
/// re-run response has no reason to echo it back.
#[derive(Debug, Serialize)]
pub(super) struct RerunWorkflowResponse {
    pub(super) ok: bool,
    pub(super) execution_id: String,
    pub(super) workflow_name: String,
    pub(super) workflow_id: String,
    pub(super) state: String,
    /// The source execution this run was re-run from.
    pub(super) reran_from: String,
    /// The source's terminal state observed BEFORE any sealing — the only
    /// surviving record once the source is sealed to `CONTINUED_AS_NEW`.
    pub(super) source_prior_state: String,
}

#[derive(Debug, Serialize)]
pub(super) struct PauseWorkflowResponse {
    pub(super) ok: bool,
    pub(super) execution_id: String,
    pub(super) state: String,
    pub(super) reason: Option<String>,
    pub(super) actor: String,
    pub(super) newly_paused: bool,
    /// When the pause took effect (issue #609): this request's timestamp for a
    /// fresh pause, the original pause instant for an idempotent repeat.
    pub(super) paused_at: Option<jiff::Timestamp>,
}

#[derive(Debug, Serialize)]
pub(super) struct ResumeWorkflowResponse {
    pub(super) ok: bool,
    pub(super) execution_id: String,
    pub(super) state: String,
    pub(super) actor: String,
    pub(super) pause_duration_secs: f64,
    /// `false` when the execution was not paused and nothing was mutated —
    /// resume is an idempotent success no-op for non-paused runs (issue #609).
    pub(super) newly_resumed: bool,
}

#[derive(Debug, Serialize)]
pub(super) struct RetryActivityNowResponse {
    pub(super) ok: bool,
    pub(super) execution_id: String,
    pub(super) activity_exec_id: String,
    pub(super) queue: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) next_retry_at: Option<jiff::Timestamp>,
    pub(super) advanced: bool,
    /// Only meaningful when `advanced` is `false`. `true` = task was already
    /// claimable (idempotent no-op). `false` = a concurrent worker claimed the
    /// task between the eligibility check and the UPDATE (task is now RUNNING).
    pub(super) already_eligible: bool,
}

#[derive(Debug, Serialize)]
pub(super) struct FailActivityNowResponse {
    pub(super) ok: bool,
    pub(super) execution_id: String,
    pub(super) activity_exec_id: String,
    pub(super) activity_name: String,
    pub(super) queue: String,
    /// `true` when this call performed the force-fail.
    pub(super) forced: bool,
    /// `true` when a prior force-fail was detected — idempotent no-op success.
    pub(super) already_forced: bool,
    /// The distinct failure cause recorded on the forced `ActivityFailed`
    /// event (always `"OperatorForceFailed"`), so operators and scripts can
    /// key on it without hardcoding the constant.
    pub(super) error_type: &'static str,
}

/// Response row for `GET /workflows/{id}/completion-deliveries` (issue #605).
#[derive(Debug, Serialize)]
pub(super) struct CompletionDeliveryResponse {
    delivery_id: uuid::Uuid,
    callback_index: i32,
    target_url: String,
    terminal_state: String,
    /// `PENDING` | `INFLIGHT` | `DELIVERED` | `FAILED`.
    state: String,
    attempt: i32,
    max_attempts: i32,
    next_attempt_at: jiff::Timestamp,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_status: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
    created_at: jiff::Timestamp,
    #[serde(skip_serializing_if = "Option::is_none")]
    delivered_at: Option<jiff::Timestamp>,
}

impl From<autumn_harvest::models::CompletionDelivery> for CompletionDeliveryResponse {
    fn from(d: autumn_harvest::models::CompletionDelivery) -> Self {
        Self {
            delivery_id: d.id,
            callback_index: d.callback_index,
            target_url: d.target_url,
            terminal_state: d.terminal_state,
            state: d.state,
            attempt: d.attempt,
            max_attempts: d.max_attempts,
            next_attempt_at: d.next_attempt_at,
            last_status: d.last_status,
            last_error: d.last_error,
            created_at: d.created_at,
            delivered_at: d.delivered_at,
        }
    }
}

#[derive(Debug, Serialize)]
pub(super) struct RedriveCompletionDeliveryResponse {
    pub(super) ok: bool,
    pub(super) execution_id: String,
    pub(super) delivery_id: String,
    /// `redriven` | `not_found` | `not_failed`.
    pub(super) outcome: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) current_state: Option<String>,
}

#[derive(Debug, Serialize)]
pub(super) struct ResetWorkflowResponse {
    new_exec_id: String,
    reset_from_exec_id: String,
    reset_to_event_id: i64,
    events_carried_over: usize,
    source_tasks_cancelled: usize,
    source_timers_removed: usize,
    source_signals_dropped: usize,
    source_signals_buffered: usize,
}

impl From<ResetResult> for ResetWorkflowResponse {
    fn from(result: ResetResult) -> Self {
        Self {
            new_exec_id: result.new_exec_id.to_string(),
            reset_from_exec_id: result.reset_from_exec_id.to_string(),
            reset_to_event_id: result.reset_to_event_id,
            events_carried_over: result.events_carried_over,
            source_tasks_cancelled: result.source_tasks_cancelled,
            source_timers_removed: result.source_timers_removed,
            source_signals_dropped: result.source_signals_dropped,
            source_signals_buffered: result.source_signals_buffered,
        }
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct ResetWorkflowQuery {
    #[serde(default)]
    pub(super) dry_run: bool,
}

#[derive(Debug, Serialize)]
pub(super) struct ResetErrorResponse {
    pub(super) message: String,
}

/// Request body for `POST /dags/{dag_name}/runs/{run_exec_id}/retry` (issue #366).
#[derive(Debug, Deserialize)]
pub(super) struct DagRetryRequest {
    /// Non-empty list of declared DAG node names to retry from.
    #[serde(default)]
    pub(super) from_nodes: Vec<String>,
    /// Operator-supplied recovery reason (recorded in the audit trail and the
    /// `WorkflowResetFork` event payload).
    #[serde(default)]
    pub(super) reason: String,
    /// Operator identity for audit.
    #[serde(default)]
    pub(super) operator_id: String,
    /// When `true`, compute and return the plan without performing any write.
    #[serde(default)]
    pub(super) dry_run: bool,
}

/// Response body for a committed or dry-run DAG retry.
///
/// `pub(crate)`, so the Vantage UI retry flow (`crate::ui`) consumes the value
/// that `retry_dag_run_inner` returns. It shows `nodes_to_re_execute` in the
/// confirmation dialog and `new_run_exec_id` in the success flash.
#[derive(Debug, Serialize)]
pub struct DagRetryResponse {
    /// `true` when this was a dry run (no write performed).
    pub(crate) dry_run: bool,
    /// The DAG name.
    pub(crate) dag_name: String,
    /// The source DAG run execution id.
    pub(crate) source_run_exec_id: String,
    /// The resolved 0-based reset event id passed to the #148 reset primitive.
    pub(crate) reset_to_event_id: i64,
    /// Nodes that will (re-)execute on the new run, sorted.
    pub(crate) nodes_to_re_execute: Vec<String>,
    /// Nodes whose recorded results are carried over, sorted.
    pub(crate) nodes_carried_over: Vec<String>,
    /// The new (forked) DAG run execution id. `None` for a dry run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) new_run_exec_id: Option<String>,
    /// Number of carried-over events on the new run. `None` for a dry run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) events_carried_over: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub struct StartWorkflowRequest {
    pub(super) workflow_id: Option<String>,
    pub(super) input: Option<Value>,
    pub(super) queue: Option<String>,
    pub(super) memo: Option<Value>,
    pub(super) search_attrs: Option<Value>,
    pub(super) execution_timeout_secs: Option<i64>,
    /// Soft SLA in seconds. Emits `harvest.workflow.sla_breached` once when exceeded;
    /// never terminates the run. Falls back to `WorkflowInfo::sla` when omitted.
    pub(super) sla_secs: Option<i64>,
    /// How to handle a duplicate `(workflow_name, workflow_id)` collision.
    /// Omitted or `null` → `AllowDuplicate` (preserves existing wire behaviour).
    /// An unknown string value returns `400 Bad Request` with the offending value
    /// echoed in the response body.
    pub(super) reuse_policy: Option<String>,
    /// How to handle a collision with a currently-active (RUNNING/PAUSED) prior
    /// (issue #685). Orthogonal to `reuse_policy` (which governs *terminal*
    /// priors). Omitted or `null` → `unspecified` (each reuse policy's native
    /// active behavior, byte-for-byte identical to today). One of:
    /// `unspecified`, `fail`, `use_existing`, `terminate_existing`. An unknown
    /// value returns `400 Bad Request`. A throttle, debounce or batch policy
    /// with it also returns `400`. Such a start is deferred, so it has no
    /// active prior to resolve at request time.
    pub(super) conflict_policy: Option<String>,
    #[serde(
        default,
        deserialize_with = "autumn_harvest::time::parse::de::optional"
    )]
    pub(super) start_at: Option<jiff::Timestamp>,
    #[serde(default)]
    pub(super) delay: Option<String>,
    pub(super) batch_key: Option<String>,
    pub(super) batch_max_size: Option<usize>,
    pub(super) batch_max_wait: Option<String>,
    /// Per-execution completion-callback targets (issue #605): a JSON array
    /// of `{url, filter}` objects (see
    /// `autumn_harvest::completion_callback::CallbackTarget`). The operator's
    /// SSRF host allowlist validates each URL before admission. A target off
    /// the allowlist rejects the start with `422` and a machine-readable reason.
    pub(super) completion_callbacks: Option<Value>,
    /// Caller-supplied trace/correlation headers threaded onto the execution row.
    pub(super) context_headers: Option<std::collections::HashMap<String, String>>,
    /// Dispatch priority for this execution's tasks. Omitted defaults to `Normal`.
    pub(super) priority: Option<autumn_harvest::types::Priority>,
    /// The fairness key of the run (issue #1976). Omitted takes the quota key.
    pub(super) fairness_key: Option<String>,
    /// Request-scoped idempotency key (issue #808). Two starts with the same
    /// key within the retention window (default 24h) converge on one
    /// execution. The second returns the same `execution_id` as a no-op
    /// (`200`), with no second `WorkflowStarted` event. Dedup scope is
    /// `(workflow_name, idempotency_key)`, independent of `workflow_id`. The
    /// `Idempotency-Key` request header takes precedence over this field.
    /// Mutually exclusive with a throttle / debounce / batch policy.
    #[serde(default)]
    pub(super) idempotency_key: Option<String>,
    /// Pin this workflow to a concrete shard (issue #697).
    ///
    /// Mutually exclusive with [`Self::residency_key`]. Omitting both keeps
    /// today's rendezvous routing byte-for-byte. Each of these returns `400`:
    /// a shard outside the deployment's `readable_shards`, one drained out of
    /// `writable_shards`, a negative value, or the reserved routing sentinel.
    /// None of them silently falls back to the default shard.
    #[serde(default)]
    pub(super) shard_id: Option<i32>,
    /// Pin this workflow via an operator-declared residency key (issue #697),
    /// e.g. `"eu"`.
    ///
    /// Mutually exclusive with [`Self::shard_id`]. Resolved through the
    /// router's declared residency map; an undeclared key returns `400` rather
    /// than falling back to the hash. The key→shard mapping is stable across
    /// process restarts and across any widening of the shard set.
    #[serde(default)]
    pub(super) residency_key: Option<String>,
    /// Internal opt-in marking `idempotency_key` as **engine-derived**, so the
    /// reserved-namespace guard admits it (issue #944).
    ///
    /// A broker connector derives its dedupe key from stable broker
    /// coordinates and delegates through this handler. The guard that stops a
    /// *caller* from squatting that key would otherwise refuse the connector.
    /// `#[serde(skip)]` keeps it out of the public JSON body, so a caller
    /// cannot claim the exemption. Mirrors
    /// `WorkflowResetRequest::allow_terminal_source`.
    #[serde(default, skip)]
    pub(super) engine_derived_idempotency_key: bool,
    /// Internal workflow-start provenance override (issue #740). Set by
    /// [`Self::from_webhook`] so a webhook-delegated start records `webhook`
    /// provenance instead of the default `api`. `#[serde(skip)]` so it is
    /// never part of the public JSON request body.
    #[serde(default, skip)]
    pub(super) start_source_override: Option<autumn_harvest::StartSource>,
    /// Internal provenance correlation ref override (issue #740), paired with
    /// [`Self::start_source_override`]. Never part of the public JSON body.
    #[serde(default, skip)]
    pub(super) start_source_ref_override: Option<String>,
}

impl StartWorkflowRequest {
    /// Minimal request carrying only the workflow input — used by the MCP
    /// start tool (issue #597), which exposes no other start options.
    ///
    /// Only `mcp_tools.rs` calls this, and the `mcp` cargo feature gates that
    /// file. A default build then has no caller. Without this `allow`, clippy
    /// `-D warnings` rejects that.
    #[cfg_attr(not(feature = "mcp"), allow(dead_code))]
    pub(crate) const fn from_input(input: Value) -> Self {
        Self {
            workflow_id: None,
            input: Some(input),
            queue: None,
            memo: None,
            search_attrs: None,
            execution_timeout_secs: None,
            sla_secs: None,
            reuse_policy: None,
            conflict_policy: None,
            start_at: None,
            delay: None,
            batch_key: None,
            batch_max_size: None,
            batch_max_wait: None,
            completion_callbacks: None,
            context_headers: None,
            priority: None,
            idempotency_key: None,
            shard_id: None,
            residency_key: None,
            engine_derived_idempotency_key: false,
            start_source_override: None,
            start_source_ref_override: None,
            fairness_key: None,
        }
    }

    /// Request carrying the `workflow_id` a `#[webhook]` mapping returned.
    ///
    /// [`Self::from_input`] lets `start_workflow` mint a random UUID, which
    /// suits the always-fresh MCP `start_{wf}` tool. A webhook `Starts` target
    /// needs the caller-chosen id (issue #344). A redelivered event then
    /// resolves to the same execution under the default `AllowDuplicate`
    /// reuse policy.
    ///
    /// Only `webhook_receiver.rs` calls this, and the `webhooks` cargo feature
    /// gates that file. A default build then has no caller. Without this
    /// `allow`, clippy `-D warnings` rejects that.
    #[cfg_attr(not(feature = "webhooks"), allow(dead_code))]
    pub(crate) const fn from_webhook(
        workflow_id: String,
        input: Value,
        queue: Option<String>,
    ) -> Self {
        Self {
            workflow_id: Some(workflow_id),
            input: Some(input),
            queue,
            memo: None,
            search_attrs: None,
            execution_timeout_secs: None,
            sla_secs: None,
            reuse_policy: None,
            conflict_policy: None,
            start_at: None,
            delay: None,
            batch_key: None,
            batch_max_size: None,
            batch_max_wait: None,
            completion_callbacks: None,
            context_headers: None,
            priority: None,
            idempotency_key: None,
            shard_id: None,
            residency_key: None,
            // Webhook-delegated starts record `webhook` provenance (#740/#344).
            engine_derived_idempotency_key: false,
            start_source_override: Some(autumn_harvest::StartSource::Webhook),
            start_source_ref_override: None,
            fairness_key: None,
        }
    }

    /// Request carrying the deterministic `workflow_id` a broker connector's
    /// mapping function returned (issue #944).
    ///
    /// Differs from [`Self::from_webhook`] in one way. The connector may also
    /// supply a start `idempotency_key` (issue #808) from the message's broker
    /// coordinates. A redelivery then converges on one execution, even when
    /// the mapper's `workflow_id` is not a stable event identity. The key is
    /// `None` when the binding resolved to `IdempotencyMode::WorkflowId`. A
    /// keyed start with a throttle, debounce or batch policy returns `400`. So
    /// a target with deferred admission dedupes on the mapper's `workflow_id`.
    ///
    /// `start_source_ref_override` carries the rendered broker coordinates
    /// (`orders:3:91`), so an operator can trace an execution back to the exact
    /// message that produced it.
    ///
    /// Only `connector/dispatch.rs` calls this, and the `connectors` cargo
    /// feature gates that file. A default build then has no caller. Without
    /// this `allow`, clippy `-D warnings` rejects that.
    #[cfg_attr(not(feature = "connectors"), allow(dead_code))]
    pub(crate) const fn from_broker(
        workflow_id: String,
        input: Value,
        queue: Option<String>,
        idempotency_key: Option<String>,
        coordinates: Option<String>,
    ) -> Self {
        Self {
            workflow_id: Some(workflow_id),
            input: Some(input),
            queue,
            memo: None,
            search_attrs: None,
            execution_timeout_secs: None,
            sla_secs: None,
            reuse_policy: None,
            conflict_policy: None,
            start_at: None,
            delay: None,
            batch_key: None,
            batch_max_size: None,
            batch_max_wait: None,
            completion_callbacks: None,
            context_headers: None,
            priority: None,
            idempotency_key,
            shard_id: None,
            residency_key: None,
            // Broker-delegated starts record `broker` provenance (#740/#944).
            engine_derived_idempotency_key: true,
            start_source_override: Some(autumn_harvest::StartSource::Broker),
            start_source_ref_override: coordinates,
            fairness_key: None,
        }
    }
}

/// Response body for a 409 Conflict returned by `RejectDuplicate` policy.
#[derive(Debug, Serialize)]
pub(super) struct AlreadyExistsResponse {
    pub(super) existing_execution_id: String,
    pub(super) existing_state: String,
}

/// Request body for `POST /workflows/{workflow_name}/signal-with-start` (issue #244).
#[derive(Debug, Deserialize)]
pub struct SignalWithStartRequest {
    pub(super) workflow_id: String,
    #[serde(default)]
    pub(super) start_input: Option<Value>,
    pub(super) signal_name: String,
    #[serde(default)]
    pub(super) signal_payload: Option<Value>,
    #[serde(default)]
    pub(super) queue: Option<String>,
    #[serde(default)]
    pub(super) memo: Option<Value>,
    #[serde(default)]
    pub(super) search_attrs: Option<Value>,
    #[serde(default)]
    pub(super) execution_timeout_secs: Option<i64>,
    /// Same wire values as `POST /workflows/.../start` (`allow_duplicate`,
    /// `reject_duplicate`, `allow_duplicate_failed_only`, `terminate_if_running`).
    #[serde(default)]
    pub(super) id_reuse_policy: Option<String>,
    /// Optional dedup key applied to the signal row. Repeated requests with
    /// the same `(execution_id, idempotency_key)` deliver the signal exactly
    /// once. Typically a stable upstream event id (Stripe `Stripe-Idempotency-Key`,
    /// GitHub `X-GitHub-Delivery`, etc.).
    #[serde(default)]
    pub(super) idempotency_key: Option<String>,
    /// Internal opt-in marking `idempotency_key` as **engine-derived**, so the
    /// reserved-namespace guard admits it (issue #944).
    ///
    /// A broker connector derives its dedupe key from stable broker
    /// coordinates and delegates through this handler. The guard that stops a
    /// *caller* from squatting that key would otherwise refuse the connector.
    /// `#[serde(skip)]` keeps it out of the public JSON body, so a caller
    /// cannot claim the exemption. Mirrors
    /// `WorkflowResetRequest::allow_terminal_source`.
    #[serde(default, skip)]
    pub(super) engine_derived_idempotency_key: bool,
    /// Internal workflow-start provenance override (issue #740). Set by
    /// [`Self::from_webhook`] so a webhook-delegated `SignalsWithStart` fresh
    /// run records `webhook` instead of the default `signal_with_start`.
    /// `#[serde(skip)]` so it is never part of the public JSON body.
    #[serde(default, skip)]
    pub(super) start_source_override: Option<autumn_harvest::StartSource>,
    /// Internal workflow-start provenance *reference* override (issue #740).
    /// [`Self::from_broker`] sets it to the rendered broker coordinates. So a
    /// broker-triggered fresh run records the same `start_source_ref` shape
    /// for each binding kind (issue #944). Without it, the signal-with-start
    /// path uses the connector's derived, bounded idempotency key.
    /// `#[serde(skip)]` so it is never part of the public JSON body.
    #[serde(default, skip)]
    pub(super) start_source_ref_override: Option<String>,
}

impl SignalWithStartRequest {
    /// Request for the `SignalsWithStart` target of the webhook receiver.
    ///
    /// It carries the deterministic `workflow_id`, the signal name and
    /// payload, and an optional queue override (issue #344). The idempotency
    /// key is the verified webhook delivery ID.
    ///
    /// Only `webhook_receiver.rs` calls this, and the `webhooks` cargo feature
    /// gates that file. A default build then has no caller. Without this
    /// `allow`, clippy `-D warnings` rejects that.
    #[cfg_attr(not(feature = "webhooks"), allow(dead_code))]
    pub(crate) fn from_webhook(
        workflow_id: String,
        signal_input: Value,
        signal_name: String,
        idempotency_key: Option<String>,
        queue: Option<String>,
    ) -> Self {
        Self {
            workflow_id,
            start_input: Some(signal_input.clone()),
            signal_name,
            signal_payload: Some(signal_input),
            queue,
            memo: None,
            search_attrs: None,
            execution_timeout_secs: None,
            id_reuse_policy: None,
            idempotency_key,
            // Webhook-delegated signal-with-start records `webhook` provenance
            // on a fresh run (#740/#344).
            engine_derived_idempotency_key: false,
            start_source_override: Some(autumn_harvest::StartSource::Webhook),
            // Unchanged for webhooks: the core's default (the idempotency key,
            // i.e. the verified delivery id) is already the right reference.
            start_source_ref_override: None,
        }
    }

    /// Request built by a broker connector's `SignalsWithStart` binding
    /// (issue #944).
    ///
    /// The `idempotency_key` is the connector's derived key. The binding and
    /// signal name namespace it, as the webhook receiver namespaces
    /// `{path}:{signal_name}:{delivery_id}`. So a redelivered broker message
    /// delivers the signal exactly once. Two bindings that target the same
    /// `(workflow_name, workflow_id)` never collide.
    ///
    /// Only called from `connector/dispatch.rs`, which is entirely excluded
    /// from the build without the `connectors` cargo feature.
    #[cfg_attr(not(feature = "connectors"), allow(dead_code))]
    pub(crate) fn from_broker(
        workflow_id: String,
        signal_input: Value,
        signal_name: String,
        idempotency_key: Option<String>,
        queue: Option<String>,
        coordinates: Option<String>,
    ) -> Self {
        Self {
            workflow_id,
            start_input: Some(signal_input.clone()),
            signal_name,
            signal_payload: Some(signal_input),
            queue,
            memo: None,
            search_attrs: None,
            execution_timeout_secs: None,
            id_reuse_policy: None,
            idempotency_key,
            // Broker-delegated signal-with-start records `broker` provenance on
            // a fresh run (#740/#944).
            engine_derived_idempotency_key: true,
            start_source_override: Some(autumn_harvest::StartSource::Broker),
            // ...and the rendered coordinates, so the documented provenance
            // query returns the same shape for BOTH binding kinds. Without
            // this the core defaults to the connector's derived, bounded
            // idempotency key, which reads nothing like `topic:partition:offset`.
            start_source_ref_override: coordinates,
        }
    }
}

#[derive(Debug, Serialize)]
pub(super) struct SignalWithStartResponse {
    execution_id: String,
    workflow_name: String,
    workflow_id: String,
    state: String,
    started_fresh: bool,
    signal_delivered: bool,
}

impl SignalWithStartResponse {
    pub(super) fn from_outcome(outcome: SignalWithStartOutcome) -> Self {
        Self {
            execution_id: outcome.exec_id.to_string(),
            workflow_name: outcome.workflow_name,
            workflow_id: outcome.workflow_id,
            state: outcome.state,
            started_fresh: outcome.started_fresh,
            signal_delivered: outcome.signal_delivered,
        }
    }
}

/// Request body for `POST /workflows/{workflow_name}/update-with-start` (issue #479).
#[derive(Debug, Deserialize)]
pub(super) struct UpdateWithStartRequest {
    pub(super) workflow_id: String,
    #[serde(default)]
    pub(super) start_input: Option<Value>,
    pub(super) update_name: String,
    #[serde(default)]
    pub(super) update_args: Option<Value>,
    #[serde(default)]
    pub(super) queue: Option<String>,
    #[serde(default)]
    pub(super) memo: Option<Value>,
    #[serde(default)]
    pub(super) search_attrs: Option<Value>,
    #[serde(default)]
    pub(super) execution_timeout_secs: Option<i64>,
    /// Same wire values as `POST /workflows/.../start`.
    #[serde(default)]
    pub(super) id_reuse_policy: Option<String>,
    /// Optional dedup key. Repeated calls with the same key scoped to
    /// `(workflow_name, workflow_id)` are idempotent: exactly one update is
    /// admitted, no duplicate starts are created.
    #[serde(default)]
    pub(super) idempotency_key: Option<String>,
    /// `"admitted"` → return 202 with `update_id` immediately after admission.
    /// `"completed"` (default) → poll until the update handler resolves.
    #[serde(default)]
    pub(super) wait_for_stage: Option<String>,
    /// Seconds to wait for the update result (default 30, `wait_for_stage = "completed"` only).
    #[serde(default)]
    pub(super) timeout_secs: Option<u64>,
}

#[derive(Debug, Serialize)]
pub(super) struct UpdateWithStartResponse {
    execution_id: String,
    workflow_name: String,
    workflow_id: String,
    state: String,
    started_fresh: bool,
    update_id: String,
    /// Present when `wait_for_stage = "completed"` and the update succeeded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) result: Option<Value>,
}

impl UpdateWithStartResponse {
    pub(super) fn from_outcome(outcome: &UpdateWithStartOutcome) -> Self {
        Self {
            execution_id: outcome.exec_id.to_string(),
            workflow_name: outcome.workflow_name.clone(),
            workflow_id: outcome.workflow_id.clone(),
            state: outcome.state.clone(),
            started_fresh: outcome.started_fresh,
            update_id: outcome.update_id.to_string(),
            result: None,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct DagTriggerRequest {
    pub(super) conf: Option<Value>,
}

impl DagTriggerRequest {
    /// Build a request carrying the given `conf` payload directly, bypassing
    /// JSON deserialization. Used by the MCP `start_{dag}` tool handler
    /// (`mcp_tools::start_dag_tool`), which receives the conf as an
    /// already-parsed `serde_json::Value`.
    ///
    /// Only `mcp_tools.rs` calls this, and the `mcp` cargo feature gates that
    /// file. A default build then has no caller. Without this `allow`, clippy
    /// `-D warnings` rejects that.
    #[cfg_attr(not(feature = "mcp"), allow(dead_code))]
    pub(crate) const fn from_conf(conf: Option<Value>) -> Self {
        Self { conf }
    }
}

#[derive(Debug, Deserialize)]
pub struct CancelWorkflowRequest {
    pub(super) reason: Option<String>,
}

impl CancelWorkflowRequest {
    /// A cancel request with `reason`, for the MCP Tasks route (issue #2005).
    #[cfg_attr(not(feature = "mcp"), allow(dead_code))]
    pub(crate) fn with_reason(reason: impl Into<String>) -> Self {
        Self {
            reason: Some(reason.into()),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct TerminateWorkflowRequest {
    pub(super) reason: Option<String>,
}

/// Optional body for `POST /workflows/{id}/rerun` (issue #777).
///
/// `input` is a serde TRI-STATE (`Option<Option<Value>>` via
/// [`deserialize_tristate`]). A plain `Option<Value>` cannot express the three
/// distinct cases. An ABSENT field means "clone the source's stored input".
/// An explicit JSON `null` is a real override that replaces the clone with
/// `null`. Stock serde reads `null` as `None`, the same as absent. That would
/// silently clone instead of overriding.
#[derive(Debug, Default, Deserialize)]
pub(super) struct RerunWorkflowRequest {
    #[allow(clippy::option_option)] // deliberate serde tri-state: absent vs null vs value
    #[serde(default, deserialize_with = "deserialize_tristate")]
    input: Option<Option<serde_json::Value>>,
    #[serde(default)]
    pub(super) workflow_id: Option<String>,
}

impl RerunWorkflowRequest {
    /// Collapse the tri-state `input` into the core primitive's override:
    /// absent → `None` (clone the source), explicit `null` → `Some(Null)`,
    /// a value → `Some(value)`.
    pub(super) fn input_override(&self) -> Option<serde_json::Value> {
        self.input
            .as_ref()
            .map(|inner| inner.clone().unwrap_or(serde_json::Value::Null))
    }
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct PauseWorkflowRequest {
    #[serde(default)]
    pub(super) reason: Option<String>,
}

/// Optional body for `POST /workflows/{id}/activities/{activity_exec_id}/fail-now`
/// (issue #765).
#[derive(Debug, Default, Deserialize)]
pub(super) struct FailActivityNowRequest {
    #[serde(default)]
    pub(super) reason: Option<String>,
}

/// Request body for `PATCH /dags/{dag_name}`.
///
/// `paused` pauses or resumes the DAG schedule. The other fields set an
/// operator override (issue #2385). An override wins over the code value
/// and survives a restart.
///
/// Each override field is tri-state. An absent field keeps the stored
/// override. A JSON `null` returns the field to its code value. A value
/// sets the override. `clear_override: true` returns every field to code.
///
/// `deny_unknown_fields`: every field is optional, so a misspelt field would
/// otherwise be a silent no-op with a SUCCEEDED audit row.
#[expect(
    clippy::option_option,
    reason = "serde tri-state: absent keeps, null returns to code, a value sets"
)]
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DagPatchRequest {
    pub(super) paused: Option<bool>,
    /// The cadence, in the create vocabulary: bare cron, `cron:<expr>`,
    /// `cron_tz:<tz>:<expr>`, `interval:<secs>` or `manual`.
    #[serde(default, deserialize_with = "deserialize_tristate")]
    schedule_expr: Option<Option<String>>,
    /// The IANA timezone of a cron `schedule_expr`. Valid only with one.
    timezone: Option<String>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    catchup: Option<Option<bool>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    max_active_runs: Option<Option<u32>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    jitter_secs: Option<Option<u64>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    overlap_policy: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    buffer_all_max: Option<Option<u32>>,
    #[serde(default)]
    pub(super) clear_override: bool,
    /// The operator's reason, stored with the override.
    pub(super) reason: Option<String>,
}

impl DagPatchRequest {
    /// The override patch that this request carries (issue #2385).
    ///
    /// # Errors
    ///
    /// Returns a message for a 400 when a value does not parse, or when the
    /// request combines `clear_override` with an override field.
    pub(super) fn override_patch(&self) -> Result<ScheduleOverridePatch, String> {
        let schedule = match (&self.schedule_expr, &self.timezone) {
            (Some(Some(expr)), tz) => Some(Some(
                parse_schedule_expr_with_tz(expr, tz.as_deref().unwrap_or("UTC"))
                    .map_err(|error| format!("invalid schedule_expr: {error}"))?,
            )),
            (_, Some(_)) => {
                return Err("timezone is valid only with a schedule_expr value".to_string());
            }
            (Some(None), None) => Some(None),
            (None, None) => None,
        };
        let overlap_policy = match &self.overlap_policy {
            Some(Some(raw)) => Some(Some(
                autumn_harvest::OverlapPolicy::from_user_input(raw).map_err(|value| {
                    format!(
                        "invalid overlap_policy '{value}'; valid values: {}",
                        autumn_harvest::OverlapPolicy::VALID_VALUES
                    )
                })?,
            )),
            Some(None) => Some(None),
            None => None,
        };
        let patch = ScheduleOverridePatch {
            schedule,
            catchup: self.catchup,
            max_active_runs: self.max_active_runs,
            jitter: self
                .jitter_secs
                .map(|inner| inner.map(std::time::Duration::from_secs)),
            overlap_policy,
            buffer_all_max: self.buffer_all_max,
        };
        if self.clear_override && !patch.is_empty() {
            return Err("clear_override cannot be combined with override fields".to_string());
        }
        Ok(patch)
    }
}
