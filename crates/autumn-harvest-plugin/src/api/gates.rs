//! Admission gate routes.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::state::HarvestApiState;
use autumn_harvest::admission_gate::{AdmissionGateView, GateScope, db as admission_gate_db};
use autumn_harvest::audit::{
    self, OP_GATE_CREATE, OP_GATE_LIFT, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_GATE,
};
use autumn_harvest::models::NewAuditRecord;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde::Deserialize;

// ── Admission gate handlers (issue #377) ──────────────────────────────────────

/// Request body for `POST /admin/gates`.
#[derive(Debug, Deserialize)]
pub(super) struct CreateGateRequest {
    /// Scope kind: `"fleet"` | `"workflow_name"` | `"queue"` | `"shard_id"` | `"owner"`
    scope_kind: String,
    /// Scope value: omit for fleet; required for all other kinds.
    scope_value: Option<String>,
    /// Required human-readable reason; included in blocked-caller errors.
    reason: String,
    /// Optional extended message for the Vantage UI.
    message: Option<String>,
    /// ISO 8601 timestamp after which the gate self-clears.
    #[serde(
        default,
        deserialize_with = "autumn_harvest::time::parse::de::optional"
    )]
    expires_at: Option<jiff::Timestamp>,
}

/// `GET /admin/gates` — list all active (non-lifted) gates.
pub(super) async fn list_gates_handler(
    Extension(api_state): Extension<HarvestApiState>,
) -> axum::response::Response {
    let pool = match api_state.storage_pool() {
        Ok(p) => p,
        Err(e) => return AutumnError::internal_server_error(e).into_response(),
    };
    let mut conn = match acquire_conn(pool.default_pool()).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };

    match admission_gate_db::list_gates(&mut conn).await {
        Ok(rows) => {
            let views: Vec<AdmissionGateView> = rows.iter().map(AdmissionGateView::from).collect();
            // Issue #618 (AC5): show the start-producer contract with the gates.
            // An operator then sees which in-process producers honour a gate
            // and which are exempt by design, with a rationale.
            let producers = autumn_harvest::admission_gate::producer_contract();
            (
                StatusCode::OK,
                Json(serde_json::json!({ "gates": views, "producers": producers })),
            )
                .into_response()
        }
        Err(e) => AutumnError::internal_server_error(e).into_response(),
    }
}

#[allow(clippy::too_many_lines)]
/// Reconcile the admission-gate cache after a persisted create or lift.
///
/// The change is already in the DB and written through to the snapshot
/// (`apply_created`/`apply_lifted`). `reload` is the follow-up full reload.
///
/// On a successful reload, `refresh()` replaces the snapshot with the
/// authoritative active-gate list. That reconciles concurrent changes of other
/// replicas. It sets `initialized = true`, which RECOVERS from a prior
/// fail-closed. Returns the reloaded active-gate count for the
/// `admission_gates_active` metric.
///
/// On a reload FAILURE, arm fail-closed (issue #618) and return `None`. While
/// the gate table is unreadable, `check()` must return the synthetic block.
/// `check()` is the API and fresh-admission path, which CAN retry. It blocks
/// until a successful refresh reconciles ALL active gates. The snapshot holds
/// only this replica's write-through delta. It can be MISSING the gate of
/// another replica. Example: replica B creates a Fleet gate. This replica then
/// creates a narrower gate and fails its reload. A non-matching start would
/// then slip past the gate of B uncounted. On the lift path, this briefly
/// re-blocks the just-lifted work. For a safety control in a gate-table
/// outage, that OVER-BLOCK is correct: over-block briefly rather than leak.
/// The background refresh bounds it to 1s or less.
///
/// The already-applied write-through delta is retained and load-bearing.
/// `check_cached` is the completion-trigger / in-flight-continuation path, which
/// CANNOT retry. It ignores the fail-closed flag and reads the snapshot. So the
/// just-created gate is still matched there, and the just-lifted gate no longer
/// matches. No in-flight work is permanently dropped. Fail-closed is therefore
/// transient: the next successful reload re-arms `initialized = true`.
pub(super) fn reconcile_gate_cache_after_mutation<E: std::fmt::Display>(
    cache: &autumn_harvest::AdmissionGateCache,
    op: &'static str,
    reload: Result<Vec<autumn_harvest::AdmissionGate>, E>,
) -> Option<i64> {
    match reload {
        Ok(fresh) => {
            let count = i64::try_from(fresh.len()).unwrap_or(0);
            cache.refresh(fresh);
            Some(count)
        }
        Err(e) => {
            cache.set_fail_closed();
            tracing::warn!(
                error = %e,
                op,
                "admission gate cache full refresh failed after gate mutation; arming \
                 fail-closed so check() blocks fresh admissions until the gate table is \
                 readable again; the write-through delta keeps check_cached accurate for \
                 the mutated gate (completion triggers unaffected); background refresh recovers"
            );
            None
        }
    }
}

/// `POST /admin/gates` — create an admission gate.
pub(super) async fn create_gate_handler(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Json(body): Json<CreateGateRequest>,
) -> axum::response::Response {
    let (actor, source, request_id) = audit_context(&headers, &api_state);

    // Fleet scope must not carry a scope_value. A caller who sends both likely
    // wants a narrower scope, and would otherwise get a fleet-wide gate.
    if body.scope_kind == "fleet" && body.scope_value.is_some() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "scope_kind 'fleet' must not include a scope_value"
            })),
        )
            .into_response();
    }

    let Some(scope) = GateScope::from_db(&body.scope_kind, body.scope_value.as_deref()) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": format!("unknown scope_kind '{}'", body.scope_kind)
            })),
        )
            .into_response();
    };

    let pool = match api_state.storage_pool() {
        Ok(p) => p,
        Err(e) => return AutumnError::internal_server_error(e).into_response(),
    };
    let mut conn = match acquire_conn(pool.default_pool()).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };

    let result = admission_gate_db::create_gate(
        &mut conn,
        &scope,
        &body.reason,
        body.message.as_deref(),
        &actor,
        body.expires_at,
    )
    .await;

    match result {
        Ok(gate) => {
            // Write-through the just-persisted gate into the in-memory snapshot
            // (issue #618) BEFORE the full refresh. This replica then honours
            // the new gate even if the follow-up load fails. The gate was
            // persisted to the DB first (create_gate above), so the snapshot is now
            // accurate for this change regardless of the refresh outcome. This
            // matters most for the completion-trigger path (`check_cached`). It
            // does NOT retry after a synthetic fail-closed block. A stale-open
            // snapshot here would durably MISS the new gate.
            api_state.gate_cache().apply_created(gate.clone());
            // Reconcile any OTHER concurrent changes with a full refresh. On a
            // reload failure, arm fail-closed so check() blocks fresh admissions
            // until the gate table is readable (issue #618; see
            // reconcile_gate_cache_after_mutation for the full rationale). The
            // write-through above is retained: check_cached ignores the
            // fail-closed flag and keeps honouring the just-created gate, so
            // completion triggers / in-flight continuation are unaffected.
            if let Some(count) = reconcile_gate_cache_after_mutation(
                api_state.gate_cache().as_ref(),
                "create",
                admission_gate_db::load_active_gates(&mut conn).await,
            ) && let Ok(rt) = api_state.runtime()
            {
                rt.registry()
                    .telemetry()
                    .metrics
                    .record_admission_gates_active(count);
            }

            let gate_id_str = gate.id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_GATE_CREATE,
                target_type: TARGET_GATE,
                target_id: Some(gate_id_str.as_str()),
                route_or_command: "POST /admin/gates",
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;

            (StatusCode::CREATED, Json(AdmissionGateView::from(gate))).into_response()
        }
        Err(e) => {
            let err_str = e.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_GATE_CREATE,
                target_type: TARGET_GATE,
                target_id: None,
                route_or_command: "POST /admin/gates",
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            match e {
                autumn_harvest::error::HarvestError::Config(msg) => {
                    // Active gate cap exceeded → 429; other config errors → 400.
                    let status = if msg.contains("active gate limit") {
                        StatusCode::TOO_MANY_REQUESTS
                    } else {
                        StatusCode::BAD_REQUEST
                    };
                    (status, Json(serde_json::json!({ "error": msg }))).into_response()
                }
                other => AutumnError::internal_server_error(other).into_response(),
            }
        }
    }
}

/// `DELETE /admin/gates/{id}` — lift (soft-delete) an admission gate.
pub(super) async fn lift_gate_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<uuid::Uuid>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    let (actor, source, request_id) = audit_context(&headers, &api_state);

    let pool = match api_state.storage_pool() {
        Ok(p) => p,
        Err(e) => return AutumnError::internal_server_error(e).into_response(),
    };
    let mut conn = match acquire_conn(pool.default_pool()).await {
        Ok(c) => c,
        Err(e) => return e.into_response(),
    };

    let id_str = id.to_string();
    match admission_gate_db::lift_gate(&mut conn, id, &actor).await {
        Ok(Some(_gate)) => {
            // Write-through the lift into the in-memory snapshot (issue #618)
            // BEFORE the full refresh. The just-lifted gate then stops matching
            // on this replica, even if the follow-up load fails. The lift
            // was persisted to the DB first (lift_gate above). This makes a lift
            // durable for the completion-trigger path (`check_cached`). A
            // stale-open snapshot here would keep dropping targets as
            // admission_blocked against a gate the operator already lifted.
            api_state.gate_cache().apply_lifted(id);
            // Reconcile any OTHER concurrent changes with a full refresh. On a
            // reload failure, arm fail-closed so check() blocks fresh admissions
            // until the gate table is readable (issue #618; see
            // reconcile_gate_cache_after_mutation for the full rationale). This
            // briefly OVER-BLOCKS, including the just-lifted work. That is the
            // correct conservative behaviour for a safety control during a
            // gate-table outage. It is better to over-block briefly than to leak a
            // start past the still-active gate of another replica. The <=1s
            // refresh bounds the over-block. The write-through above is retained:
            // check_cached ignores the fail-closed flag and the lifted gate no
            // longer matches there, so in-flight continuation is unaffected.
            if let Some(count) = reconcile_gate_cache_after_mutation(
                api_state.gate_cache().as_ref(),
                "lift",
                admission_gate_db::load_active_gates(&mut conn).await,
            ) && let Ok(rt) = api_state.runtime()
            {
                rt.registry()
                    .telemetry()
                    .metrics
                    .record_admission_gates_active(count);
            }

            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_GATE_LIFT,
                target_type: TARGET_GATE,
                target_id: Some(id_str.as_str()),
                route_or_command: "DELETE /admin/gates/{id}",
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;

            (StatusCode::OK, Json(serde_json::json!({ "lifted": true }))).into_response()
        }
        // Gate not found or already lifted — return lifted:false for idempotent
        // cleanup; callers do not need to pre-check existence before lifting.
        Ok(None) => (StatusCode::OK, Json(serde_json::json!({ "lifted": false }))).into_response(),
        Err(e) => AutumnError::internal_server_error(e).into_response(),
    }
}
