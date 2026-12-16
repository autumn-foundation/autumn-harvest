//! Signal-with-start (issue #244).

use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use uuid::Uuid;

use super::cancel::cancel_workflow_execution_collect_now;
use super::lookup::try_load_by_key;
use super::params::StartCancelledRun;
use super::params::refuse_tenant_crossing;
use super::with_start::SWS_LIVE_STATES;
use super::with_start::StartEffects;
use super::with_start::WithStartStep;
use super::with_start::is_live_state;
use super::with_start::lock_execution_admission;
use super::with_start::lookup_idempotent_signal_dedupe;
use super::with_start::stage_signal_with_idempotency;
use super::with_start::start_or_attach;
use super::with_start::with_start_params;
use crate::build_routing;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::info::WorkflowInfo;
use crate::store;
use crate::telemetry::TraceContextCarrier;
use crate::types::ExecutionId;
use crate::types::StartSource;
use crate::types::WorkflowIdReusePolicy;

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
pub(super) fn check_sws_payload_cap(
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
pub(super) fn check_sws_input_schema(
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
/// - [`HarvestError::TenantConflict`] when a call with a tenant meets a run of
///   another tenant. A keyed retry checks the run that it replays too.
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
                // A keyed replay must not hand a tenant the run of another
                // tenant (issue #1977).
                refuse_tenant_crossing(
                    request.tenant,
                    prior.tenant.as_deref(),
                    request.workflow_name,
                    request.workflow_id,
                )?;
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
