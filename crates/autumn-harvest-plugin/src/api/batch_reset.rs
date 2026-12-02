//! The batch reset route, and the batch start failure audit.

use super::audit_list::audit_context;
use super::auth::has_harvest_admin_access;
use super::db_access::{PoolConn, acquire_conn};
use super::errors::map_error;
use super::state::HarvestApiState;
use crate::shard_fanout::UnavailableShard;
use autumn_harvest::audit::{
    self, OP_BATCH_RESET, OP_BATCH_START, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_BATCH,
};
use autumn_harvest::batch::BatchFilter;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::reset::{
    BatchResetItem, BatchResetOutcome, ResetPoint, ResetSignalReapplyPolicy, ResetSkipReason,
    WorkflowResetRequest, batch_skip_reason, reset_workflow_execution, resolve_batch_reset_one,
};
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::http::StatusCode;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, QueryDsl};
use diesel_async::RunQueryDsl;
use serde::{Deserialize, Serialize};

// ── batch_reset ────────────────────────────────────────────────────────────────

/// Hard cohort cap for `POST /workflows/batch_reset` (issue #538).
/// Requests selecting more than this many executions are rejected with 400.
const DEFAULT_BATCH_RESET_MAX_COHORT: usize = 1000;

/// Request body for `POST /workflows/batch_reset`.
#[derive(Debug, Deserialize)]
pub(super) struct BatchResetRequest {
    /// Filter identifying the cohort to reset.
    filter: BatchFilter,
    /// Logical anchor to reset to — resolved per execution at reset time.
    reset_point: ResetPoint,
    /// Human-readable reason stamped on every forked execution and in the
    /// audit log.
    reason: String,
    /// Operator identity (e.g. "oncall-jane").
    operator_id: String,
    /// Signal re-apply policy for forked executions.
    #[serde(default)]
    signal_reapply: ResetSignalReapplyPolicy,
    /// `true` = dry-run: resolve points but do not fork executions.
    #[serde(default)]
    preview: bool,
}

/// Response for `POST /workflows/batch_reset`.
#[derive(Debug, Serialize)]
struct BatchResetResponse {
    /// `"complete"` when all shards were reachable, `"partial"` otherwise.
    status: &'static str,
    preview: bool,
    total: usize,
    reset_count: usize,
    skipped_count: usize,
    items: Vec<BatchResetItem>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    unavailable_shards: Vec<UnavailableShard>,
}

#[allow(clippy::too_many_lines)]
pub(super) async fn batch_reset_workflows(
    Extension(api_state): Extension<HarvestApiState>,
    maybe_session: Option<Extension<Session>>,
    headers: axum::http::HeaderMap,
    Json(request): Json<BatchResetRequest>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    if !has_harvest_admin_access(&api_state, maybe_session.map(|Extension(s)| s)).await {
        return AutumnError::unauthorized_msg("authentication required").into_response();
    }

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/batch_reset";

    // Reject an empty filter — the caller must explicitly scope the cohort.
    if request.filter.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "filter must not be empty — specify at least one of states, workflow_name, or search_attrs"})),
        )
            .into_response();
    }

    let pool = match api_state.storage_pool() {
        Ok(p) => p,
        Err(e) => return map_error(e).into_response(),
    };

    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => return map_error(e).into_response(),
    };

    // ── Collect candidate exec_ids across all shards ───────────────────────
    // Collect (exec_id, shard_id) pairs for the per-exec resolve+reset phase.
    let mut shard_items: Vec<(uuid::Uuid, ShardId)> = Vec::new();
    let mut unavailable_shards: Vec<UnavailableShard> = Vec::new();

    for (shard_id, shard_pool) in pool.iter_shards() {
        // Break early once we already know the cohort is too large — no point
        // querying additional shards when the request will be rejected anyway.
        if shard_items.len() > DEFAULT_BATCH_RESET_MAX_COHORT {
            break;
        }

        let mut conn = match acquire_conn(shard_pool).await {
            Ok(c) => c,
            Err(e) => {
                unavailable_shards.push(UnavailableShard {
                    shard_id: shard_id.as_i32(),
                    reason: format!("connection unavailable: {e}"),
                });
                continue;
            }
        };

        // Build a shard-local query using the BatchFilter (mirror batch.rs pattern).
        let mut query = harvest_workflow_executions::table
            .select(harvest_workflow_executions::id)
            .into_boxed();

        // Default to admissible reset states when the filter has none.
        let reset_admissible = ["RUNNING", "PAUSED", "FAILED", "CANCELLED", "TIMED_OUT"];
        if request.filter.states.is_empty() {
            query = query.filter(harvest_workflow_executions::state.eq_any(reset_admissible));
        } else {
            query = query.filter(
                harvest_workflow_executions::state.eq_any(
                    request
                        .filter
                        .states
                        .iter()
                        .map(String::as_str)
                        .collect::<Vec<_>>(),
                ),
            );
        }

        if let Some(ref name) = request.filter.workflow_name {
            query = query.filter(harvest_workflow_executions::workflow_name.eq(name));
        }

        // Apply search_attrs JSONB containment predicates.
        {
            use diesel::dsl::sql;
            use diesel::sql_types::{Bool, Jsonb};
            for predicate in &request.filter.search_attrs {
                query = query
                    .filter(sql::<Bool>("search_attrs @> ").bind::<Jsonb, _>(predicate.clone()));
            }
        }

        // Adjust per-shard limit so we never fetch more than one over the cap
        // across all shards combined, saving a round-trip on subsequent shards.
        let remaining_cap = DEFAULT_BATCH_RESET_MAX_COHORT + 1 - shard_items.len();
        let ids: Vec<uuid::Uuid> = match query
            .limit(i64::try_from(remaining_cap).unwrap_or(i64::MAX))
            .load::<uuid::Uuid>(&mut conn)
            .await
        {
            Ok(ids) => ids,
            Err(e) => {
                unavailable_shards.push(UnavailableShard {
                    shard_id: shard_id.as_i32(),
                    reason: format!("query failed: {e}"),
                });
                continue;
            }
        };

        for id in ids {
            shard_items.push((id, shard_id));
        }
    }

    // ── Cohort cap guard ──────────────────────────────────────────────────
    if shard_items.len() > DEFAULT_BATCH_RESET_MAX_COHORT {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": format!(
                    "cohort size ({}) exceeds DEFAULT_BATCH_RESET_MAX_COHORT ({}); \
                     narrow the filter or use a streaming API",
                    shard_items.len(),
                    DEFAULT_BATCH_RESET_MAX_COHORT
                )
            })),
        )
            .into_response();
    }

    // ── Per-execution resolve + optional reset ─────────────────────────────
    let mut items: Vec<BatchResetItem> = Vec::with_capacity(shard_items.len());
    let mut reset_count = 0usize;
    let mut skipped_count = 0usize;

    // Reuse connections across contiguous same-shard items — shard_items is
    // already shard-ordered from the collection phase above, so this reduces
    // pool acquisitions from O(items) to O(shards).
    let mut active_conn: Option<PoolConn> = None;
    let mut active_shard_id: Option<ShardId> = None;

    for (exec_uuid, shard_id) in &shard_items {
        let exec_id_str = exec_uuid.to_string();
        let exec_id = match exec_id_str.parse::<ExecutionId>() {
            Ok(id) => id,
            Err(e) => {
                items.push(BatchResetItem {
                    exec_id: exec_id_str,
                    outcome: BatchResetOutcome::Skipped,
                    resolved_event_id: None,
                    new_exec_id: None,
                    skip_reason: Some(ResetSkipReason::InfrastructureError {
                        message: format!("invalid execution UUID: {e}"),
                    }),
                });
                skipped_count += 1;
                continue;
            }
        };

        // Acquire a new connection only when the shard changes.
        if active_shard_id != Some(*shard_id) {
            active_shard_id = Some(*shard_id);
            match acquire_conn(pool.pool_for(*shard_id)).await {
                Ok(c) => {
                    active_conn = Some(c);
                }
                Err(e) => {
                    active_conn = None;
                    // Record the shard as unavailable so the response status
                    // is "partial" rather than "complete".
                    unavailable_shards.push(UnavailableShard {
                        shard_id: shard_id.as_i32(),
                        reason: format!("DB connection unavailable during reset phase: {e}"),
                    });
                    items.push(BatchResetItem {
                        exec_id: exec_id_str,
                        outcome: BatchResetOutcome::Skipped,
                        resolved_event_id: None,
                        new_exec_id: None,
                        skip_reason: Some(ResetSkipReason::InfrastructureError {
                            message: format!("DB connection unavailable: {e}"),
                        }),
                    });
                    skipped_count += 1;
                    continue;
                }
            }
        }

        // If the shard's connection failed on a prior item, skip remaining
        // items on that shard without re-attempting acquisition.
        let Some(conn) = active_conn.as_mut() else {
            items.push(BatchResetItem {
                exec_id: exec_id_str,
                outcome: BatchResetOutcome::Skipped,
                resolved_event_id: None,
                new_exec_id: None,
                skip_reason: Some(ResetSkipReason::InfrastructureError {
                    message: "DB connection unavailable".to_string(),
                }),
            });
            skipped_count += 1;
            continue;
        };

        match resolve_batch_reset_one(conn, exec_id, &request.reset_point, request.signal_reapply)
            .await
        {
            Err(db_err) => {
                // DB errors are propagated as skips in batch context to
                // keep the 100% account-for invariant.
                items.push(BatchResetItem {
                    exec_id: exec_id_str,
                    outcome: BatchResetOutcome::Skipped,
                    resolved_event_id: None,
                    new_exec_id: None,
                    skip_reason: Some(ResetSkipReason::InfrastructureError {
                        message: format!("resolve failed: {db_err}"),
                    }),
                });
                skipped_count += 1;
            }
            Ok(Err(skip_reason)) => {
                items.push(BatchResetItem {
                    exec_id: exec_id_str,
                    outcome: BatchResetOutcome::Skipped,
                    resolved_event_id: None,
                    new_exec_id: None,
                    skip_reason: Some(skip_reason),
                });
                skipped_count += 1;
            }
            Ok(Ok((resolved_event_id, _plan))) => {
                if request.preview {
                    items.push(BatchResetItem {
                        exec_id: exec_id_str,
                        outcome: BatchResetOutcome::Previewed,
                        resolved_event_id: Some(resolved_event_id),
                        new_exec_id: None,
                        skip_reason: None,
                    });
                } else {
                    // Perform the actual reset. Pass the original `reset_point`, so
                    // `reset_workflow_execution` re-resolves it to a concrete event id
                    // under its `FOR UPDATE` row lock. That eliminates the TOCTOU window
                    // between `resolve_batch_reset_one` and the actual fork transaction.
                    let reset_req = WorkflowResetRequest {
                        reset_to_event_id: None,
                        reset_point: Some(request.reset_point.clone()),
                        reason: request.reason.clone(),
                        operator_id: request.operator_id.clone(),
                        signal_reapply: request.signal_reapply,
                        allow_terminal_source: true,
                    };
                    match reset_workflow_execution(
                        conn,
                        exec_id,
                        reset_req,
                        Some(&runtime.registry),
                    )
                    .await
                    {
                        Ok(result) => {
                            items.push(BatchResetItem {
                                exec_id: exec_id_str,
                                outcome: BatchResetOutcome::Reset,
                                // Use the engine's authoritatively-resolved event id (under lock),
                                // not the speculative value from resolve_batch_reset_one.
                                resolved_event_id: Some(result.reset_to_event_id),
                                new_exec_id: Some(result.new_exec_id.to_string()),
                                skip_reason: None,
                            });
                            reset_count += 1;
                        }
                        // The fork refuses an erased source under its row lock
                        // (issue #1999). `batch_skip_reason` keeps that skip typed.
                        Err(reset_err) => {
                            items.push(BatchResetItem {
                                exec_id: exec_id_str,
                                outcome: BatchResetOutcome::Skipped,
                                resolved_event_id: Some(resolved_event_id),
                                new_exec_id: None,
                                skip_reason: Some(batch_skip_reason(&reset_err)),
                            });
                            skipped_count += 1;
                        }
                    }
                }
            }
        }
    }

    // ── Audit ─────────────────────────────────────────────────────────────
    let total = items.len();
    let audit_status = if request.preview || skipped_count == 0 {
        STATUS_SUCCEEDED
    } else if reset_count == 0 {
        STATUS_FAILED
    } else {
        STATUS_SUCCEEDED
    };
    let error_summary = if skipped_count > 0 && reset_count == 0 {
        Some(format!("all {skipped_count} executions skipped"))
    } else {
        None
    };
    if let Ok(mut conn) = acquire_conn(pool.default_pool()).await {
        let ar = NewAuditRecord {
            actor: &actor,
            operation: OP_BATCH_RESET,
            target_type: TARGET_BATCH,
            target_id: None,
            route_or_command: route,
            request_id: request_id.as_deref(),
            idempotency_key: None,
            status: audit_status,
            error_summary: error_summary.as_deref(),
            shard_id: None,
            source: &source,
        };
        let _ = audit::insert_audit(&mut conn, &ar).await;
    }

    let status = if unavailable_shards.is_empty() {
        "complete"
    } else {
        "partial"
    };
    (
        StatusCode::OK,
        Json(BatchResetResponse {
            status,
            preview: request.preview,
            total,
            reset_count,
            skipped_count,
            items,
            unavailable_shards,
        }),
    )
        .into_response()
}

/// Helper: write a failed audit record for an atomic batch-start rejection.
pub(super) async fn audit_batch_start_failure(
    api_state: &HarvestApiState,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    route: &str,
    error_summary: &str,
) {
    if let Ok(pool) = api_state.storage_pool()
        && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
    {
        let ar = NewAuditRecord {
            actor,
            operation: OP_BATCH_START,
            target_type: TARGET_BATCH,
            target_id: None,
            route_or_command: route,
            request_id,
            idempotency_key: None,
            status: STATUS_FAILED,
            error_summary: Some(error_summary),
            shard_id: None,
            source,
        };
        let _ = audit::insert_audit(&mut conn, &ar).await;
    }
}
