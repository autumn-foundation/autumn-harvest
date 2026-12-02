//! The DAG run retry route.

use super::audit_list::audit_context;
use super::db_access::{db_conn_for_execution, load_execution};
use super::decode::inflate_and_decode_events;
use super::errors::map_error;
use super::parsing::parse_execution_id;
use super::reset_fork::reset_error_response;
use super::state::HarvestApiState;
use super::workflow_bodies::{DagRetryRequest, DagRetryResponse, ResetErrorResponse};
use autumn_harvest::audit::{self, OP_DAG_RETRY, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_DAG};
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::reset::{
    ResetInvalidPoint, WorkflowResetError, WorkflowResetRequest, preview_workflow_reset,
    reset_workflow_execution,
};
use autumn_harvest::{erase, store};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};
use serde::Serialize;

// ── DAG retry-from-failed-node (issue #366) ─────────────────────────────────

/// Body returned when a DAG-retry node request fails validation (`400`).
#[derive(Debug, Serialize)]
struct DagRetryNodeErrorResponse {
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    unknown_nodes: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    declared_nodes: Option<Vec<String>>,
}

/// Body returned when the resolved reset boundary is mid-side-effect (`409`).
#[derive(Debug, Serialize)]
struct DagRetryConflictResponse {
    message: String,
    reset_to_event_id: i64,
    nearest_valid_before: Option<i64>,
    nearest_valid_after: Option<i64>,
    remediation: String,
}

/// Operator-facing message for a retry of a run that already compensated
/// (issue #780). Shared by the HTTP `409` body and the Vantage UI flash so the
/// two surfaces cannot drift.
const DAG_RETRY_COMPENSATED_RUN_MESSAGE: &str = "this run already executed its compensation unwind, so its succeeded nodes' side effects \
     were rolled back; retrying would resume on rolled-back state — start a fresh DAG run instead";

fn dag_retry_resolve_error_response(
    error: crate::dag_retry::DagRetryResolveError,
) -> axum::response::Response {
    use crate::dag_retry::DagRetryResolveError as E;
    use axum::response::IntoResponse as _;

    // Issue #780: a run that already unwound its compensations is a state
    // conflict, not a malformed node request. Its carried-over side effects
    // were rolled back. So it is the one resolver rejection that maps to
    // `409`, like the COMPLETED/RUNNING state conflicts.
    if matches!(error, E::CompensatedRun) {
        return (
            axum::http::StatusCode::CONFLICT,
            Json(ResetErrorResponse {
                message: DAG_RETRY_COMPENSATED_RUN_MESSAGE.to_string(),
            }),
        )
            .into_response();
    }

    let body = match error {
        E::EmptyFromNodes => DagRetryNodeErrorResponse {
            message: "from_nodes must be a non-empty array of declared DAG node names".to_string(),
            unknown_nodes: None,
            declared_nodes: None,
        },
        E::UnknownNodes { unknown, declared } => DagRetryNodeErrorResponse {
            message: format!("unknown node(s) {unknown:?}; the DAG declares: {declared:?}"),
            unknown_nodes: Some(unknown),
            declared_nodes: Some(declared),
        },
        E::AmbiguousNodes { nodes } => DagRetryNodeErrorResponse {
            message: format!(
                "node name(s) {nodes:?} map to more than one task (the DAG reuses the activity); \
                 retry-from-node cannot disambiguate them in v1"
            ),
            unknown_nodes: None,
            declared_nodes: None,
        },
        E::NotAttempted { nodes } => DagRetryNodeErrorResponse {
            message: format!(
                "node(s) {nodes:?} were never attempted on this run; nothing to retry"
            ),
            unknown_nodes: None,
            declared_nodes: None,
        },
        E::AlreadySucceeded { nodes } => DagRetryNodeErrorResponse {
            message: format!(
                "node(s) {nodes:?} already succeeded; use DAG re-run for fresh execution"
            ),
            unknown_nodes: None,
            declared_nodes: None,
        },
        E::NoSchedulePoint => DagRetryNodeErrorResponse {
            message: "could not resolve a reset point for the requested nodes".to_string(),
            unknown_nodes: None,
            declared_nodes: None,
        },
        // Handled above as a `409`; unreachable here.
        E::CompensatedRun => DagRetryNodeErrorResponse {
            message: DAG_RETRY_COMPENSATED_RUN_MESSAGE.to_string(),
            unknown_nodes: None,
            declared_nodes: None,
        },
    };
    (axum::http::StatusCode::BAD_REQUEST, Json(body)).into_response()
}

/// Map a #148 reset-validity rejection to the DAG-retry `409 Conflict` with a
/// remediation hint (issue #366's reset-validity boundary check).
fn dag_retry_invalid_point_response(invalid: &ResetInvalidPoint) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    (
        axum::http::StatusCode::CONFLICT,
        Json(DagRetryConflictResponse {
            message: format!(
                "reset boundary at event {} falls inside an unresolved side effect ({} open)",
                invalid.reset_to_event_id,
                invalid.unresolved_side_effects.len()
            ),
            reset_to_event_id: invalid.reset_to_event_id,
            nearest_valid_before: invalid.nearest_valid_before,
            nearest_valid_after: invalid.nearest_valid_after,
            remediation:
                "an upstream side effect (activity, timer, or child workflow) is still unresolved \
                 at the fork point; wait for it to settle or cancel the run first, then retry"
                    .to_string(),
        }),
    )
        .into_response()
}

/// Map a `WorkflowResetError` raised during DAG retry onto the DAG-retry HTTP
/// contract.
///
/// The invalid-boundary case is a `409`, not the `400` of the standalone
/// reset. Every other case mirrors the standalone reset mapping.
pub(super) fn dag_retry_reset_error_response(
    error: WorkflowResetError,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    match error {
        WorkflowResetError::InvalidPoint(invalid) => dag_retry_invalid_point_response(&invalid),
        // Same `409` and the same operator instruction as the DAG-retry
        // pre-flight guard. A caller cannot tell whether the erasure committed
        // before the pre-flight check or in the race window. It only learns
        // that the source is unusable and that a fresh run is the answer.
        WorkflowResetError::ErasedSource { exec_id } => (
            axum::http::StatusCode::CONFLICT,
            Json(ResetErrorResponse {
                message: format!(
                    "workflow execution {exec_id} had its payloads erased (issue #495), so its \
                     carried-over node outputs are tombstones and whether it already compensated \
                     cannot be determined; retrying would resume on unreadable state — start a \
                     fresh DAG run instead"
                ),
            }),
        )
            .into_response(),
        other => reset_error_response(other),
    }
}

/// A DAG-retry failure, shared by the HTTP handler and the Vantage UI.
///
/// The handler maps it back to the exact #366 response bodies through
/// [`into_http_response`]. The UI renders [`human_message`] as an operator
/// flash. The mutation flow lives once in [`retry_dag_run_inner`], and both
/// surfaces call it.
///
/// [`into_http_response`]: DagRetryFailure::into_http_response
/// [`human_message`]: DagRetryFailure::human_message
#[derive(Debug)]
pub enum DagRetryFailure {
    /// A `400` with a plain `{message}` body (empty `reason`/`operator_id`; classic DAG).
    BadRequest(String),
    /// A `404` (unknown DAG; run not a run of this DAG).
    NotFound(String),
    /// A `409` with a plain `{message}` body (COMPLETED/RUNNING/SUSPENDED/other).
    StateConflict(String),
    /// The resolver rejected the node request (rich `400`).
    Resolve(crate::dag_retry::DagRetryResolveError),
    /// The reset primitive rejected the fork (rich `409`/`400`).
    Reset(WorkflowResetError),
    /// The fork **committed** (a new run exists) but the audit insert failed
    /// (`503`). This is a partial success. `new_exec_id` names the run that
    /// started, so the Vantage UI can point at it and not report a hard
    /// failure. The HTTP wire contract shows only `message`.
    AuditFailed {
        message: String,
        new_exec_id: String,
    },
    /// A pass-through `AutumnError` (runtime not started, malformed id, DB conn,
    /// load failure) — already mapped to its HTTP form by the inner fn.
    Other(AutumnError),
}

impl DagRetryFailure {
    /// A human-readable, non-empty message for operator surfaces (the Vantage UI
    /// flash). Never raw JSON.
    pub(crate) fn human_message(&self) -> String {
        use crate::dag_retry::DagRetryResolveError as R;
        match self {
            Self::BadRequest(m) | Self::NotFound(m) | Self::StateConflict(m) => m.clone(),
            Self::AuditFailed { message, .. } => message.clone(),
            Self::Resolve(e) => match e {
                R::EmptyFromNodes => {
                    "from_nodes must be a non-empty array of declared DAG node names".to_string()
                }
                R::UnknownNodes { unknown, declared } => {
                    format!("unknown node(s) {unknown:?}; the DAG declares: {declared:?}")
                }
                R::AmbiguousNodes { nodes } => format!(
                    "node name(s) {nodes:?} map to more than one task (the DAG reuses the \
                     activity); retry-from-node cannot disambiguate them in v1"
                ),
                R::NotAttempted { nodes } => {
                    format!("node(s) {nodes:?} were never attempted on this run; nothing to retry")
                }
                R::AlreadySucceeded { nodes } => {
                    format!("node(s) {nodes:?} already succeeded; use DAG re-run for a fresh run")
                }
                R::NoSchedulePoint => {
                    "could not resolve a reset point for the requested nodes".to_string()
                }
                R::CompensatedRun => DAG_RETRY_COMPENSATED_RUN_MESSAGE.to_string(),
            },
            Self::Reset(e) => match e {
                WorkflowResetError::InvalidPoint(invalid) => format!(
                    "reset boundary at event {} falls inside an unresolved side effect \
                     ({} open); wait for it to settle or cancel the run first, then retry",
                    invalid.reset_to_event_id,
                    invalid.unresolved_side_effects.len()
                ),
                other => other.to_string(),
            },
            Self::Other(e) => e.to_string(),
        }
    }

    /// Map back to the exact #366 HTTP response bodies (preserving the shipped
    /// wire contract byte-for-byte).
    fn into_http_response(self) -> axum::response::Response {
        use axum::response::IntoResponse as _;
        match self {
            Self::BadRequest(message) => (
                axum::http::StatusCode::BAD_REQUEST,
                Json(ResetErrorResponse { message }),
            )
                .into_response(),
            Self::NotFound(message) => AutumnError::not_found_msg(message).into_response(),
            Self::StateConflict(message) => (
                axum::http::StatusCode::CONFLICT,
                Json(ResetErrorResponse { message }),
            )
                .into_response(),
            Self::Resolve(e) => dag_retry_resolve_error_response(e),
            Self::Reset(e) => dag_retry_reset_error_response(e),
            Self::AuditFailed { message, .. } => {
                AutumnError::service_unavailable_msg(message).into_response()
            }
            Self::Other(e) => e.into_response(),
        }
    }
}

pub(super) async fn retry_dag_run(
    Extension(api_state): Extension<HarvestApiState>,
    Path((dag_name, run_exec_id)): Path<(String, String)>,
    headers: axum::http::HeaderMap,
    Json(request): Json<DagRetryRequest>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    let route = "POST /dags/{dag_name}/runs/{run_exec_id}/retry";
    match retry_dag_run_inner(
        &api_state,
        &dag_name,
        &run_exec_id,
        &headers,
        request.from_nodes,
        request.reason,
        request.operator_id,
        request.dry_run,
        route,
        None,
    )
    .await
    {
        Ok(resp) => {
            let status = if resp.dry_run {
                axum::http::StatusCode::OK
            } else {
                axum::http::StatusCode::CREATED
            };
            (status, Json(resp)).into_response()
        }
        Err(failure) => failure.into_http_response(),
    }
}

/// Shared implementation of the HTTP retry route and the Vantage UI retry flow.
///
/// `retry_dag_run` passes `source_override = None`, so the audit `source`
/// comes from the headers. `crate::ui` passes `Some(SOURCE_UI)` and its own
/// `route` label. The whole mutation flow lives here, so the two surfaces
/// cannot drift. `trigger_dag_run_inner` follows the same pattern.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub async fn retry_dag_run_inner(
    api_state: &HarvestApiState,
    dag_name: &str,
    run_exec_id: &str,
    headers: &axum::http::HeaderMap,
    from_nodes: Vec<String>,
    reason: String,
    operator_id: String,
    dry_run: bool,
    route: &'static str,
    source_override: Option<&str>,
) -> Result<DagRetryResponse, DagRetryFailure> {
    let (actor, header_source, request_id) = audit_context(headers, api_state);
    let source = source_override.map_or(header_source, ToString::to_string);

    // Required audit fields.
    if reason.trim().is_empty() || operator_id.trim().is_empty() {
        return Err(DagRetryFailure::BadRequest(
            "`reason` and `operator_id` are required".to_string(),
        ));
    }

    // `operator_id` is the mandatory "who" for this endpoint. It is the audit
    // actor unless the caller sent an explicit `X-Harvest-Actor`. So a retry
    // from the runbook curl or CLI does not record `anonymous`.
    let actor = if actor == "anonymous" {
        operator_id.trim().to_string()
    } else {
        actor
    };

    let runtime = api_state
        .runtime()
        .map_err(|e| DagRetryFailure::Other(map_error(e)))?;

    // Resolve the DAG by name; reject classic (non-unified) DAGs.
    let Some(dag) = runtime.dags().get(dag_name).cloned() else {
        return Err(DagRetryFailure::NotFound(format!(
            "DAG '{dag_name}' is not registered"
        )));
    };
    if !dag.is_unified {
        return Err(DagRetryFailure::BadRequest(format!(
            "DAG '{dag_name}' is a classic (non-unified) DAG; retry-from-node is only \
             supported for unified DAGs (see issue #256 step 5). Classic DAGs are being retired."
        )));
    }

    let exec_id = parse_execution_id(run_exec_id).map_err(DagRetryFailure::Other)?;
    let mut conn = db_conn_for_execution(api_state, exec_id)
        .await
        .map_err(DagRetryFailure::Other)?;

    // Load the source run and verify it belongs to this DAG.
    let execution = load_execution(&mut conn, exec_id)
        .await
        .map_err(|e| DagRetryFailure::Other(map_error(e)))?;
    if execution.workflow_name != dag_name {
        return Err(DagRetryFailure::NotFound(format!(
            "execution {exec_id} is not a run of DAG '{dag_name}'"
        )));
    }

    // Source-state gating (issue #366):
    //  - Succeeded (COMPLETED) -> 409, use a fresh run.
    //  - Running / Suspended   -> 409, cancel first (matches #148 contract).
    //  - Terminated            -> 409, already superseded by a prior reset.
    //  - Failed/Cancelled/TimedOut -> accepted.
    match execution.state.as_str() {
        "FAILED" | "CANCELLED" | "TIMED_OUT" => {}
        "COMPLETED" => {
            return Err(DagRetryFailure::StateConflict(
                "DAG run succeeded; use the schedule trigger-now / start endpoint for a fresh run"
                    .to_string(),
            ));
        }
        "RUNNING" | "SUSPENDED" => {
            return Err(DagRetryFailure::StateConflict(
                "DAG run is still running; cancel it first, then retry".to_string(),
            ));
        }
        other => {
            return Err(DagRetryFailure::StateConflict(format!(
                "DAG run is in state {other}; cannot retry"
            )));
        }
    }

    // Refuse a source run whose payloads were PII-erased (issue #495).
    //
    // Two independent reasons, either sufficient:
    //
    //  1. The issue #780 compensated-run guard goes BLIND. Erasure tombstones
    //     every payload field, so `ActivityScheduled.input` is
    //     `{"_harvest_erased": true}` and the compensation envelope is gone
    //     (signal 2). Signal 1 normally still holds. The marker's *name* is not
    //     a payload field, and the positional "dispatch after the marker" check
    //     needs no payload. But a DAG that unwound at a drained signal frontier
    //     (issue #801) recorded no marker at all. There BOTH signals are blind,
    //     and an already-rolled-back run looks retryable. Nothing downstream
    //     can recover this, because erasure is irreversible.
    //  2. Independent of compensation, the retry itself would produce garbage.
    //     The #148 fork carries over the upstream events, and their `output`
    //     fields are now tombstones. A re-executing node with an `input_from`
    //     binding (issue #702) gets `{"_harvest_erased": true}` as its input.
    //
    // O(1) row check, matching the issue #612 terminal-query precedent: erasure
    // always tombstones the execution row's own `input` column first.
    if erase::execution_input_is_erased(&execution.input) {
        return Err(DagRetryFailure::StateConflict(
            "DAG run's payloads were erased (issue #495), so whether it already compensated \
             cannot be determined and its carried-over node outputs are tombstones; retrying \
             would resume on unreadable state — start a fresh DAG run instead"
                .to_string(),
        ));
    }

    // Walk the recorded history and resolve the node request to a reset point.
    //
    // NOTE (v1 limitation, issue #366): this resolves the cut and node sets from
    // the *currently registered* `dag.definition`. The #148 fork keeps the
    // source run's pinned `assigned_build_id` (reset.rs). Worker build-id
    // routing (Phase 3.7) is opt-in. With it on and a topology change across
    // an incompatible deploy, the fork can replay a different definition than
    // the one that picked the cut. v1 does not gate on build compatibility;
    // see docs/runbooks/dag-retry-from-failed-node.md.
    // Load INFLATED + codec-decoded history: `resolve_retry_plan`'s
    // compensated-run guard (issue #780) reads `ActivityScheduled.input` to
    // recognise a compensation envelope, and `input` is a payload-bearing field.
    // Plain `store::load_history` hands the resolver an
    // `_harvest_offload_envelope` reference (issue #524) or a codec envelope
    // (issue #608), not the real value. That hides the envelope signal. It
    // fails open: an already-rolled-back run can be retried onto rolled-back
    // state. The resolver cannot compensate for this itself: an
    // offloaded input is indistinguishable from a large ordinary forward input
    // (see `dag_retry::tests::
    // an_offloaded_compensation_envelope_is_invisible_and_must_be_inflated_by_the_caller`).
    //
    // With no `PayloadStore` registered the inflate pass is a pure in-memory
    // codec decode, so the default deployment costs no blob fetch. Only
    // oversized payloads do, and this is a low-frequency operator endpoint.
    // The runtime's real codecs, not the identity default of `load_history`,
    // let the guard see envelopes on a codec-encrypting deployment. There the
    // endpoint once failed closed with `UnknownPayloadCodec`. No payload
    // reaches the caller, because the plan carries only node names and an
    // event id.
    //
    // This is not `store::load_history_inflated`. That fetches every blob in
    // sequence while it holds the connection that loaded the rows. A slow
    // payload store, or a few concurrent retries over large histories, then
    // pins pool slots and stalls unrelated API and worker work. So this loads
    // raw rows, releases the pool slot and inflates in memory. It reacquires
    // for the preview and reset below, as the awaitables endpoint does.
    let codecs = api_state.payload_codecs();
    let offloader = runtime.registry.payload_offloader();
    let raw = store::load_history_undecoded(&mut conn, exec_id)
        .await
        .map_err(|e| DagRetryFailure::Other(map_error(e)))?;
    drop(conn);

    // Fails closed on any inflate or decode error. The issue #780
    // compensated-run guard reads `ActivityScheduled.input`. Raw history hides
    // a compensation envelope, so an already-rolled-back run could be retried.
    let events = inflate_and_decode_events(&raw.events, &codecs, offloader)
        .await
        .map_err(|e| DagRetryFailure::Other(map_error(e)))?;
    let plan = crate::dag_retry::resolve_retry_plan(&dag.definition, &events, &from_nodes)
        .map_err(DagRetryFailure::Resolve)?;

    // Reacquire for the preview/reset writes below.
    let mut conn = db_conn_for_execution(api_state, exec_id)
        .await
        .map_err(DagRetryFailure::Other)?;

    // Compose the reset request: the reason carries the DAG-retry annotation so
    // the audit trail (#158) and the WorkflowResetFork event read cleanly.
    //
    // The pre-flight erasure guard above ran on an unlocked read. The
    // connection was then dropped for blob inflation, so `erase-payloads` can
    // commit before this transaction opens. The fork rechecks erasure under its
    // own row lock (issue #1999). So the fork never acts on an issue #780
    // guard decision whose evidence an erasure destroyed.
    let augmented_reason = format!(
        "{} | dag_retry: nodes=[{}]",
        reason.trim(),
        from_nodes.join(",")
    );
    let reset_request = WorkflowResetRequest {
        reset_to_event_id: Some(plan.reset_to_event_id),
        reset_point: None,
        reason: augmented_reason,
        operator_id: operator_id.trim().to_string(),
        signal_reapply: autumn_harvest::reset::ResetSignalReapplyPolicy::default(),
        allow_terminal_source: true,
    };

    // Dry-run: validate the boundary and return the plan without writing.
    if dry_run {
        return match preview_workflow_reset(&mut conn, exec_id, reset_request).await {
            Ok(_reset_plan) => Ok(DagRetryResponse {
                dry_run: true,
                dag_name: dag_name.to_string(),
                source_run_exec_id: exec_id.to_string(),
                reset_to_event_id: plan.reset_to_event_id,
                nodes_to_re_execute: plan.nodes_to_re_execute,
                nodes_carried_over: plan.nodes_carried_over,
                new_run_exec_id: None,
                events_carried_over: None,
            }),
            Err(error) => Err(DagRetryFailure::Reset(error)),
        };
    }

    // Commit the fork via the existing #148 reset internals.
    let registry = Some(runtime.registry().as_ref());
    let exec_id_str = exec_id.to_string();
    match reset_workflow_execution(&mut conn, exec_id, reset_request, registry).await {
        Ok(result) => {
            let new_exec_id_str = result.new_exec_id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_DAG_RETRY,
                target_type: TARGET_DAG,
                target_id: Some(dag_name),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: Some(exec_id.shard().as_i32()),
                source: &source,
            };
            if let Err(audit_err) = audit::insert_audit(&mut conn, &ar).await {
                tracing::error!(error = %audit_err, new_exec_id = %new_exec_id_str, "audit insert failed for dag.retry");
                return Err(DagRetryFailure::AuditFailed {
                    message: format!("audit insert failed: {audit_err}"),
                    new_exec_id: new_exec_id_str,
                });
            }
            Ok(DagRetryResponse {
                dry_run: false,
                dag_name: dag_name.to_string(),
                source_run_exec_id: exec_id_str,
                reset_to_event_id: result.reset_to_event_id,
                nodes_to_re_execute: plan.nodes_to_re_execute,
                nodes_carried_over: plan.nodes_carried_over,
                new_run_exec_id: Some(new_exec_id_str),
                events_carried_over: Some(result.events_carried_over),
            })
        }
        Err(error) => {
            let err_str = format!("{error:?}");
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_DAG_RETRY,
                target_type: TARGET_DAG,
                target_id: Some(dag_name),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: Some(exec_id.shard().as_i32()),
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            Err(DagRetryFailure::Reset(error))
        }
    }
}
