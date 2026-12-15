//! Update-with-start (issue #479).

use crate::schema::harvest_workflow_executions_ext;
use diesel::OptionalExtension;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

use super::params::refuse_tenant_crossing;
use super::with_start::StartEffects;
use super::with_start::UWS_LIVE_STATES;
use super::with_start::WithStartStep;
use super::with_start::lock_execution_admission;
use super::with_start::start_or_attach;
use super::with_start::with_start_params;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::queue;
use crate::schema::harvest_workflow_executions;
use crate::store;
use crate::telemetry::TraceContextCarrier;
use crate::types::ExecutionId;
use crate::types::WorkflowIdReusePolicy;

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
/// re-starting or re-admitting. A call with a tenant gets
/// [`HarvestError::TenantConflict`] when that run has another tenant.
///
/// # Errors
///
/// - [`HarvestError::AlreadyExists`] when `RejectDuplicate` rejects.
/// - [`HarvestError::TenantConflict`] when a call with a tenant meets a run of
///   another tenant. A keyed retry checks the run that it replays too.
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
                // A keyed replay must not hand a tenant the run of another
                // tenant (issue #1977).
                refuse_tenant_crossing(
                    request.tenant,
                    prior.tenant.as_deref(),
                    request.workflow_name,
                    request.workflow_id,
                )?;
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
                // A keyed replay must not hand a tenant the run of another
                // tenant (issue #1977).
                refuse_tenant_crossing(
                    request.tenant,
                    prior.tenant.as_deref(),
                    request.workflow_name,
                    request.workflow_id,
                )?;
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
    /// The verified tenant of the execution (issue #1977). `None` means no
    /// tenant. A tenant-bound replay checks it before it returns the run.
    pub tenant: Option<String>,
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
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        tenant: Option<String>,
    }

    let row: Option<Row> = sql_query(
        "SELECT wf.id, wf.workflow_name, wf.workflow_id, wf.state, wf.tenant \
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
        tenant: r.tenant,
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
pub(super) async fn resolve_carryover(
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
