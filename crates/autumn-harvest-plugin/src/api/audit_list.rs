//! The audit list route, and the one-shot batch executor.

use super::errors::map_error;
use super::state::HarvestApiState;
use crate::state::HarvestDbPool;
use autumn_harvest::audit::{AuditFilters, HEADER_REQUEST_ID, HEADER_SOURCE, SOURCE_API};
use autumn_harvest::batch::{self, BatchExecutorConfig};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::AuditRecord;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Query;
use axum::{Extension, Json};

// ── Audit trail read endpoint (issue #158) ────────────────────────────────────

#[derive(Debug, serde::Deserialize)]
pub(super) struct AuditListQuery {
    actor: Option<String>,
    operation: Option<String>,
    target_type: Option<String>,
    target_id: Option<String>,
    status: Option<String>,
    /// ISO 8601 timestamp lower bound (inclusive).
    since: Option<String>,
    /// ISO 8601 timestamp upper bound (exclusive).
    before: Option<String>,
    /// Row id tiebreaker for `before` (issue #1408). Pass the prior page's
    /// last row id to page past rows tied on `before`.
    before_id: Option<uuid::Uuid>,
    limit: Option<i64>,
}

pub(super) async fn list_audit_records(
    Extension(api_state): Extension<HarvestApiState>,
    Query(query): Query<AuditListQuery>,
) -> Result<Json<Vec<AuditRecord>>, AutumnError> {
    let limit = query
        .limit
        .unwrap_or(AuditFilters::default_limit())
        .clamp(1, 500);

    let since = query
        .since
        .as_deref()
        .map(parse_audit_datetime)
        .transpose()?;
    let before = query
        .before
        .as_deref()
        .map(parse_audit_datetime)
        .transpose()?;

    let filters = AuditFilters {
        actor: query.actor,
        operation: query.operation,
        target_type: query.target_type,
        target_id: query.target_id,
        status: query.status,
        since,
        before,
        before_id: query.before_id,
        limit,
    };

    let store = api_state.auth_store().ok_or_else(|| {
        // The answer of the Postgres path before issue #2469.
        map_error(HarvestError::Config(
            "harvest storage pool is not configured".to_string(),
        ))
    })?;
    // Issue #2469: the store merges the shards, newest first.
    let records = store.list_audit(&filters).await.map_err(|e| match e {
        crate::auth_store::StoreError::Unavailable(e) => e,
        crate::auth_store::StoreError::Failed(e) => map_error(e),
    })?;
    Ok(Json(records))
}

pub(super) fn parse_audit_datetime(raw: &str) -> Result<jiff::Timestamp, AutumnError> {
    autumn_harvest::time::parse::rfc3339(raw).map_err(|_| {
        AutumnError::bad_request_msg(format!(
            "invalid datetime '{raw}'; expected RFC 3339 format, e.g. 2026-05-06T00:00:00Z"
        ))
    })
}

// ── Audit emission helpers ─────────────────────────────────────────────────────

/// Extract audit context (`actor`, `source`, `request_id`) from request headers.
pub fn audit_context(
    headers: &axum::http::HeaderMap,
    api_state: &HarvestApiState,
) -> (String, String, Option<String>) {
    let actor = api_state.extract_actor(headers);

    let source = headers
        .get(HEADER_SOURCE)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| match s {
            "api" | "cli" | "ui" => Some(s.to_string()),
            _ => None,
        })
        .unwrap_or_else(|| SOURCE_API.to_string());

    let request_id = headers
        .get(HEADER_REQUEST_ID)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    (actor, source, request_id)
}

/// Run one tick of the batch executor across every configured shard.
///
/// Exposed for the plugin's lifecycle wiring; tests construct a
/// [`HarvestDbPool`] and call into `autumn_harvest::batch::run_executor_once`
/// directly with the underlying [`autumn_harvest::shard::ShardedDbPool`].
///
/// # Errors
///
/// Returns [`AutumnError`] when the executor cannot reach a shard or a
/// per-shard SQL operation fails. Per-target failures are recorded on the
/// job row and do not propagate as errors.
pub async fn run_batch_executor_once(
    pool: &HarvestDbPool,
    config: &BatchExecutorConfig,
) -> Result<(), AutumnError> {
    batch::run_executor_once(pool.sharded_pool(), config)
        .await
        .map_err(map_error)
}
