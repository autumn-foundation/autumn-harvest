//! Mapping of engine errors to responses.

use autumn_harvest::error::HarvestError;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;

/// Flat JSON body for a `HarvestError::QuotaExceeded` 429 response (issue #946, AC4).
///
/// The bespoke route arms (`start_workflow`, `signal_with_start_workflow`,
/// `update_with_start_workflow`) build their own `(StatusCode, Json<..>)`
/// response. Each must also insert a route-specific audit record and refund a
/// throttle token, which the shared [`map_error`] fallback cannot do. One
/// builder keeps their three wire shapes from drifting apart.
pub(super) fn quota_exceeded_body(
    workflow_name: &str,
    key: &str,
    resource: autumn_harvest::quota::QuotaResource,
    limit: u64,
    current: u64,
) -> serde_json::Value {
    serde_json::json!({
        "error": "quota exceeded",
        "workflow_name": workflow_name,
        "key": key,
        "resource": resource.as_str(),
        "limit": limit,
        "current": current,
    })
}

pub fn map_error(error: HarvestError) -> AutumnError {
    match error {
        HarvestError::NotFound(message)
        | HarvestError::UpdateHandlerNotFound(message)
        | HarvestError::QueryHandlerNotFound(message) => AutumnError::not_found_msg(message),
        HarvestError::WorkflowNotRunning(exec_id) => {
            AutumnError::bad_request_msg(format!("workflow not running: {exec_id}"))
                .with_status(axum::http::StatusCode::CONFLICT)
        }
        // Intentional handler errors (returned Err, not panicked) → 400.
        HarvestError::QueryHandlerFailed(msg) => AutumnError::bad_request_msg(msg),
        // Actual panics are an engine fault → 503.
        HarvestError::QueryHandlerPanicked(msg) => {
            AutumnError::service_unavailable_msg(format!("query handler panicked: {msg}"))
        }
        HarvestError::QueryTimedOut {
            query_name,
            timeout_ms,
        } => AutumnError::bad_request_msg(format!(
            "query '{query_name}' timed out after {timeout_ms}ms"
        ))
        .with_status(axum::http::StatusCode::REQUEST_TIMEOUT),
        // The execution row exists, but retention, reset or erasure made its
        // history unqueryable. A fully deleted row is a 404 instead. Issue #612.
        HarvestError::HistoryUnavailable { reason, .. } => {
            AutumnError::bad_request_msg(format!("history unavailable: {reason}"))
                .with_status(axum::http::StatusCode::GONE)
        }
        HarvestError::Config(message)
        | HarvestError::NonDeterministic {
            reason: message, ..
        }
        | HarvestError::Cancelled(message)
        | HarvestError::WorkflowFailed {
            reason: message, ..
        } => AutumnError::bad_request_msg(message),
        // Preserves each variant's pre-#1445 status: both used to be a plain
        // `Config`, which this same arm maps to 400.
        error @ (HarvestError::RetryChainMaxDepthExceeded { .. }
        | HarvestError::InvalidParentClosePolicy { .. }) => {
            AutumnError::bad_request_msg(error.to_string())
        }
        HarvestError::UpdateRejected { reason } => {
            AutumnError::bad_request_msg(reason).with_status(axum::http::StatusCode::CONFLICT)
        }
        // An update (or other mutation) was submitted against a paused
        // execution (issue #383): reject with 409 Conflict.
        HarvestError::WorkflowPaused(exec_id) => {
            AutumnError::bad_request_msg(format!("workflow paused: {exec_id}"))
                .with_status(axum::http::StatusCode::CONFLICT)
        }
        HarvestError::PayloadTooLarge {
            kind,
            observed_bytes,
            cap_bytes,
            workflow_type,
            ..
        } => AutumnError::bad_request_msg(format!(
            "payload too large: {kind} for workflow '{workflow_type}' exceeded cap of \
             {cap_bytes} bytes (observed {observed_bytes} bytes)"
        ))
        .with_status(axum::http::StatusCode::PAYLOAD_TOO_LARGE),
        HarvestError::AlreadyExists {
            existing_exec_id,
            existing_state,
        } => AutumnError::bad_request_msg(format!(
            "workflow execution already exists: {existing_exec_id} (state: {existing_state})"
        )),
        // Issue #1977: the message names the key the caller sent, never a run.
        e @ HarvestError::TenantConflict { .. } => AutumnError::bad_request_msg(e.to_string())
            .with_status(axum::http::StatusCode::CONFLICT),
        // Fallback for a per-tenant quota rejection (issue #946) from a route
        // with no bespoke 429 arm, such as the manual schedule-trigger route.
        // AC4 requires a typed 429 that names the exhausted resource in
        // structured fields, never the generic `other => 503` catch-all.
        // `AutumnError` always serializes as an RFC 7807 Problem Details
        // envelope, so the flat `quota_exceeded_body` shape is not available
        // here. Emitting it would widen the `map_error` signature across about
        // 100 call sites. So this uses the framework idiom for field-keyed error
        // data: the `errors: [{field, messages}]` extension of
        // `AutumnError::validation`, with the status changed from 422 to 429.
        HarvestError::QuotaExceeded {
            workflow_name,
            key,
            resource,
            limit,
            current,
        } => {
            let mut details = std::collections::HashMap::new();
            details.insert("workflow_name".to_string(), vec![workflow_name]);
            details.insert("key".to_string(), vec![key]);
            details.insert("resource".to_string(), vec![resource.as_str().to_string()]);
            details.insert("limit".to_string(), vec![limit.to_string()]);
            details.insert("current".to_string(), vec![current.to_string()]);
            AutumnError::validation(details).with_status(axum::http::StatusCode::TOO_MANY_REQUESTS)
        }
        // A route with no `start_error_response` arm still answers 429 for a
        // shed start (issue #1794). It has no `Retry-After` header.
        error @ HarvestError::LoadShed { .. } => AutumnError::bad_request_msg(error.to_string())
            .with_status(axum::http::StatusCode::TOO_MANY_REQUESTS),
        HarvestError::Database(message) => AutumnError::service_unavailable_msg(message),
        // `OutsideShardFence`: the run moved after the authorizer hook
        // checked it (issue #1803). Nothing was read or written on the new
        // shard. The body is the retry hint only. The policy's reason never
        // reaches the caller, and a `403` here would leak that a shard is
        // denied.
        //
        // `ShardFenced`: this node lost write authority to another region
        // (issue #1823). Nothing was written. A retry on this node fails the
        // same way until the node restarts against the authoritative region.
        error @ (HarvestError::OutsideShardFence { .. } | HarvestError::ShardFenced { .. }) => {
            AutumnError::service_unavailable_msg(error.to_string())
        }
        other => AutumnError::service_unavailable_msg(other.to_string()),
    }
}
