//! Workflow detail, history and result routes.

use super::db_access::{
    db_conn_for_execution, db_conn_for_execution_with_shard, load_execution,
    resolve_shard_best_effort,
};
use super::decode::{
    audit_decoded_read, decode_error_field, decode_workflow_execution_fields, extension_session,
    read_path_decoder,
};
use super::errors::map_error;
use super::list_filters::MAX_EXTERNAL_HANDOFF_LIMIT;
use super::parsing::{parse_execution_id, parse_workflow_result_wait_query};
use super::state::HarvestApiState;
use super::workflow_detail::{ExternalHandoffResponse, WorkflowDetailsResponse};
use autumn_harvest::audit::TARGET_WORKFLOW;
use autumn_harvest::error::{HarvestError, HarvestResult};
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::{WorkflowEvent, WorkflowResult, external_task, store};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde::Serialize;
use serde_json::Value;
use std::time::Duration;

pub(super) async fn get_workflow(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> Result<Json<WorkflowDetailsResponse>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    // Read-path payload decoding (issue #608): decode-only-when-admin.
    let decoder = read_path_decoder(&api_state, extension_session(maybe_session)).await;
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;
    let execution = load_execution(&mut conn, exec_id)
        .await
        .map_err(map_error)?;

    // Use paged loading bounded to DEFAULT_HISTORY_PAGE events (issue #529).
    // Totals are not needed for the details view — skip the extra aggregate query.
    let history_page = autumn_harvest::store::load_history_page(
        &mut conn,
        exec_id,
        None,
        DEFAULT_HISTORY_PAGE,
        &[],
        false,
    )
    .await
    .map_err(map_error)?;

    let history_truncated = history_page.next_cursor.is_some();
    let history_endpoint = format!("/workflows/{exec_id}/history");

    // Extract carryover and scheduled_time from the first (WorkflowStarted) event.
    // event_id 0 is always in the first page so this is safe after bounding.
    let (last_completion_result, last_error, scheduled_time) =
        if let Some(autumn_harvest::event::WorkflowEvent::WorkflowStarted {
            last_completion_result,
            last_error,
            scheduled_time,
            ..
        }) = history_page.events.as_slice().first().map(|e| &e.event)
        {
            (
                last_completion_result.clone(),
                last_error.clone(),
                *scheduled_time,
            )
        } else {
            (None, None, None)
        };

    // Serialize via WorkflowEvent (not raw_event) to fill serde-default fields on legacy events.
    let events = history_page
        .events
        .into_iter()
        .map(|paged| serde_json::to_value(paged.event).map_err(HarvestError::from))
        .collect::<HarvestResult<Vec<_>>>()
        .map_err(map_error)?;

    let handoff_filters = external_task::ExternalHandoffFilters {
        states: vec!["PENDING".to_string()],
        execution_id: Some(exec_id),
        limit: MAX_EXTERNAL_HANDOFF_LIMIT,
        ..external_task::ExternalHandoffFilters::default()
    };
    let external_handoffs = external_task::list_external_handoffs(&mut conn, &handoff_filters)
        .await
        .map_err(map_error)?
        .into_iter()
        .map(ExternalHandoffResponse::from)
        .collect();

    let mut execution = execution;
    let mut events = events;
    let mut last_completion_result = last_completion_result;
    let mut last_error = last_error;
    if let Some(codecs) = decoder.as_ref() {
        // Decode the response copies only — stored rows are never touched
        // (issue #608). One audit row per request that touched ≥1 envelope.
        let mut outcome = decode_workflow_execution_fields(&mut execution, codecs);
        for event in &mut events {
            outcome = outcome.merged(codecs.decode_value_lossy(event));
        }
        if let Some(carryover) = last_completion_result.as_mut() {
            outcome = outcome.merged(codecs.decode_value_lossy(carryover));
        }
        if let Some(error) = last_error.as_mut() {
            outcome = outcome.merged(decode_error_field(codecs, error));
        }
        let target = exec_id.to_string();
        // Reuse the handler's own (execution-shard) connection (PR #936 review).
        audit_decoded_read(
            &api_state,
            Some(&mut conn),
            &headers,
            TARGET_WORKFLOW,
            Some(&target),
            "GET /workflows/{id}",
            // The row's own residence, not the id's origin (issue #1317).
            Some(ShardId::new(execution.shard_id)),
            outcome,
            None,
        )
        .await;
    }

    let legal_hold = autumn_harvest::legal_hold_active(
        execution.legal_hold_set_at,
        execution.legal_hold_until,
        jiff::Timestamp::now(),
    );

    Ok(Json(WorkflowDetailsResponse {
        parent_id: execution.parent_id,
        execution,
        history: events,
        external_handoffs,
        last_completion_result,
        last_error,
        scheduled_time,
        history_truncated,
        history_endpoint,
        legal_hold,
    }))
}

/// Default and maximum page sizes for `GET /workflows/{id}/history`.
pub const DEFAULT_HISTORY_PAGE: i64 = 100;
pub const MAX_HISTORY_PAGE: i64 = 1000;

/// Per-event entry returned by `GET /workflows/{id}/history`.
#[derive(Debug, Serialize)]
struct WorkflowHistoryEntry {
    /// `harvest_events.id` — the BIGSERIAL cursor anchor.
    id: i64,
    /// Sequential event index within this execution.
    event_id: i32,
    /// RFC 3339 timestamp recorded when the event was appended.
    timestamp: jiff::Timestamp,
    /// Adjacently-tagged event type name.
    #[serde(rename = "type")]
    event_type: String,
    /// Event payload (the `data` object from the stored JSON).
    data: Value,
}

/// Response envelope for `GET /workflows/{id}/history`.
#[derive(Debug, Serialize)]
pub(super) struct WorkflowHistoryPage {
    events: Vec<WorkflowHistoryEntry>,
    /// Opaque cursor; pass as `?after=` on the next request. `null` = last page.
    next_cursor: Option<String>,
    /// Total event count for this execution, unaffected by `event_type` filter.
    total_events: i64,
    /// Highest `harvest_events.id` for this execution (unfiltered).
    last_event_id: i64,
}

/// Parse query parameters for `GET /workflows/{id}/history`.
///
/// Returns `(limit, after_id, event_types)` or a 400 error.
pub fn parse_workflow_history_query(
    pairs: &[(String, String)],
) -> Result<(i64, Option<i64>, Vec<String>), AutumnError> {
    let mut limit = DEFAULT_HISTORY_PAGE;
    let mut after_id: Option<i64> = None;
    let mut event_types: Vec<String> = Vec::new();

    for (k, v) in pairs {
        match k.as_str() {
            "limit" => {
                limit = v.parse::<i64>().map_err(|_| {
                    AutumnError::bad_request_msg(format!(
                        "invalid limit {v:?}: must be a positive integer"
                    ))
                })?;
                if limit <= 0 {
                    return Err(AutumnError::bad_request_msg(format!(
                        "invalid limit {limit}: must be a positive integer"
                    )));
                }
                limit = limit.clamp(1, MAX_HISTORY_PAGE);
            }
            "after" => {
                let parsed = v.parse::<i64>().map_err(|_| {
                    AutumnError::bad_request_msg(format!(
                        "invalid cursor {v:?}: must be a positive integer"
                    ))
                })?;
                if parsed < 0 {
                    return Err(AutumnError::bad_request_msg(format!(
                        "invalid cursor {parsed}: must be non-negative"
                    )));
                }
                after_id = Some(parsed);
            }
            "event_type" => {
                event_types.push(v.clone());
            }
            _ => {}
        }
    }

    Ok((limit, after_id, event_types))
}

/// `GET /workflows/{id}/history` — paginated, filterable event history.
pub(super) async fn get_workflow_history(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> Result<Json<WorkflowHistoryPage>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let exec_id = parse_execution_id(&id)?;
    let (limit, after_id, event_types) = parse_workflow_history_query(&pairs)?;
    // Read-path payload decoding (issue #608): decode-only-when-admin.
    let decoder = read_path_decoder(&api_state, extension_session(maybe_session)).await;

    let (mut conn, exec_shard) = db_conn_for_execution_with_shard(&api_state, exec_id).await?;

    // 404 when the execution does not exist — cheaper than a full-row load.
    if !autumn_harvest::store::check_execution_exists(&mut conn, exec_id)
        .await
        .map_err(map_error)?
    {
        return Err(AutumnError::not_found_msg(format!(
            "workflow execution {exec_id}"
        )));
    }

    let page = autumn_harvest::store::load_history_page(
        &mut conn,
        exec_id,
        after_id,
        limit,
        &event_types,
        true,
    )
    .await
    .map_err(map_error)?;

    let mut entries = Vec::with_capacity(page.events.len());
    for paged in page.events {
        // Serialize via WorkflowEvent (not raw_event) to fill serde-default fields on legacy
        // events, keeping the shape consistent with the embedded history in get_workflow.
        let mut normalized = serde_json::to_value(paged.event)
            .map_err(HarvestError::from)
            .map_err(map_error)?;
        let (type_name, data) = match &mut normalized {
            Value::Object(map) => {
                let type_name = map
                    .remove("type")
                    .and_then(|v| match v {
                        Value::String(s) => Some(s),
                        _ => None,
                    })
                    .unwrap_or_default();
                let data = map
                    .remove("data")
                    .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
                (type_name, data)
            }
            _ => (String::new(), Value::Object(serde_json::Map::new())),
        };
        entries.push(WorkflowHistoryEntry {
            id: paged.id,
            event_id: paged.event_id,
            timestamp: paged.timestamp,
            event_type: type_name,
            data,
        });
    }

    if let Some(codecs) = decoder.as_ref() {
        // Decode the page's event payload copies (issue #608); one bad
        // envelope degrades to a marker and the page still returns 200.
        let mut outcome = LossyDecodeOutcome::default();
        for entry in &mut entries {
            outcome = outcome.merged(codecs.decode_value_lossy(&mut entry.data));
        }
        let target = exec_id.to_string();
        // Reuse the handler's own (execution-shard) connection (PR #936 review).
        audit_decoded_read(
            &api_state,
            Some(&mut conn),
            &headers,
            TARGET_WORKFLOW,
            Some(&target),
            "GET /workflows/{id}/history",
            // The row's own residence, not the id's origin (issue #1317
            // review). `exec_shard` above already resolved it, so `conn`
            // stays the only checkout this handler ever makes. A second
            // resolution here would deadlock a pool-size-one shard against
            // the connection this call still holds.
            Some(exec_shard),
            outcome,
            None,
        )
        .await;
    }

    Ok(Json(WorkflowHistoryPage {
        events: entries,
        next_cursor: page.next_cursor.map(|c| c.to_string()),
        total_events: page.total_events,
        last_event_id: page.last_event_id,
    }))
}

/// Read the archived history of `exec_id` from the runtime's archiver.
///
/// Issue #1983. The API route and the Vantage page share this. Payload
/// fields decode only when `decoder` is `Some`, under the same gate as live
/// history. A decoded read is audited. `source` overrides the audit source,
/// for example `SOURCE_UI` for the Vantage page.
///
/// # Errors
///
/// - 503 when no archiver is set, the archiver cannot read back, the store
///   fails, or the read times out.
/// - 404 when the archive has no document for the run.
pub async fn fetch_archived_history(
    api_state: &HarvestApiState,
    headers: &axum::http::HeaderMap,
    exec_id: ExecutionId,
    decoder: Option<PayloadCodecs>,
    route: &'static str,
    source: Option<&'static str>,
) -> Result<autumn_harvest::history_export::HistoryExportDocument, AutumnError> {
    let runtime = api_state.runtime().map_err(map_error)?;
    let Some(archiver) = runtime.history_archiver().cloned() else {
        return Err(AutumnError::service_unavailable_msg(
            "no history archiver is configured",
        ));
    };
    let timeout = runtime.retention.config.archival_timeout();
    let fetched = tokio::time::timeout(timeout, archiver.fetch(&exec_id))
        .await
        .map_err(|_| {
            AutumnError::service_unavailable_msg(format!(
                "archived history read timed out after {}s",
                timeout.as_secs()
            ))
        })?;
    let mut doc = match fetched {
        Ok(Some(doc)) => doc,
        Ok(None) => {
            return Err(AutumnError::not_found_msg(format!(
                "archived history for workflow execution {exec_id}"
            )));
        }
        Err(err) => return Err(AutumnError::service_unavailable_msg(err.to_string())),
    };
    if let Some(codecs) = decoder.as_ref() {
        let mut outcome = LossyDecodeOutcome::default();
        for event in &mut doc.events {
            outcome = outcome.merged(codecs.decode_value_lossy(event));
        }
        // The decode changes the byte count. State the size of what the
        // caller gets, as `export_history_decoded` does.
        if let Err(err) = doc.remeasure() {
            tracing::warn!(execution_id = %exec_id, error = %err, "archived history size not recomputed");
        }
        let target = exec_id.to_string();
        audit_decoded_read(
            api_state,
            None,
            headers,
            TARGET_WORKFLOW,
            Some(&target),
            route,
            // The audit row lives on the shard that held the run.
            Some(ShardId::new(doc.shard_id)),
            outcome,
            source,
        )
        .await;
    }
    Ok(doc)
}

/// `GET /workflows/{id}/archived-history` (issue #1983).
///
/// Returns the `HistoryExportDocument` that retention archived for a run.
/// The route reads the archiver only. It does not need the run in Postgres.
pub(super) async fn get_archived_workflow_history(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> Result<Json<autumn_harvest::history_export::HistoryExportDocument>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    let decoder = read_path_decoder(&api_state, extension_session(maybe_session)).await;
    let doc = fetch_archived_history(
        &api_state,
        &headers,
        exec_id,
        decoder,
        "GET /workflows/{id}/archived-history",
        None,
    )
    .await?;
    Ok(Json(doc))
}

pub(super) async fn get_workflow_result(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> axum::response::Response {
    let pairs = match crate::strict_query::decode_or_autumn_error_response(raw_query.as_deref()) {
        Ok(pairs) => pairs,
        Err(response) => return response,
    };
    let exec_id = match parse_execution_id(&id) {
        Ok(id) => id,
        Err(error) => return error.into_response(),
    };
    let wait = match parse_workflow_result_wait_query(&pairs, api_state.workflow_result_max_wait())
    {
        Ok(wait) => wait,
        Err(error) => return error.into_response(),
    };
    // Read-path payload decoding (issue #608): decode-only-when-admin.
    let decoder = read_path_decoder(&api_state, extension_session(maybe_session)).await;
    if wait.is_zero() {
        // Storage-only path: no listener/LISTEN-NOTIFY required.
        return match workflow_result_snapshot_following_can(&api_state, exec_id).await {
            Ok(snapshot) => {
                respond_with_workflow_result(
                    &api_state,
                    &headers,
                    exec_id,
                    snapshot,
                    decoder.as_ref(),
                )
                .await
            }
            Err(error) => error.into_response(),
        };
    }

    // Long-poll path requires a running listener runtime.
    let client = match api_state.workflow_handle_client() {
        Ok(client) => client,
        Err(error) => return map_error(error).into_response(),
    };

    // Loop until terminal (following ContinuedAsNew) or deadline.
    // Hop count matches the zero-wait bound to prevent runaway chains.
    let deadline = std::time::Instant::now() + wait;
    let mut current_id = exec_id;
    // Mirrors the zero-wait fallback: if a mid-chain successor row is missing
    // (retained/deleted), return the last seen ContinuedAsNew sentinel rather
    // than a confusing 404.
    let mut last_can_snapshot: Option<WorkflowResult> = None;
    for _ in 0..128u32 {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return workflow_result_pending_response();
        }
        let handle = client.handle(current_id);
        match handle.result_snapshot_with_wait(remaining).await {
            Ok(None) => return workflow_result_pending_response(),
            Err(error) => {
                return match (error, last_can_snapshot) {
                    // Successor row gone mid-chain — return the last CAN sentinel.
                    (HarvestError::NotFound(_), Some(snapshot)) => {
                        respond_with_workflow_result(
                            &api_state,
                            &headers,
                            exec_id,
                            snapshot,
                            decoder.as_ref(),
                        )
                        .await
                    }
                    (error, _) => map_error(error).into_response(),
                };
            }
            Ok(Some(snapshot)) => {
                use autumn_harvest::WorkflowResultState;
                if snapshot.state != WorkflowResultState::ContinuedAsNew {
                    return respond_with_workflow_result(
                        &api_state,
                        &headers,
                        exec_id,
                        snapshot,
                        decoder.as_ref(),
                    )
                    .await;
                }
                // result_snapshot_with_wait follows retry_of_exec_id internally, so
                // the ContinuedAsNew event may live on the retried execution rather
                // than current_id.  Resolve the effective id via a DB walk before
                // reading history for the CAN successor.
                let effective_id =
                    match load_execution_following_retries(&api_state, current_id).await {
                        Ok(e) => ExecutionId::from_uuid(e.id),
                        Err(e) => return map_error(e).into_response(),
                    };
                last_can_snapshot = Some(snapshot.clone());
                match load_continue_as_new_successor(&api_state, effective_id).await {
                    Ok(Some(next_id)) => current_id = next_id,
                    // Successor not locatable — return the sentinel as-is.
                    Ok(None) => {
                        return respond_with_workflow_result(
                            &api_state,
                            &headers,
                            exec_id,
                            snapshot,
                            decoder.as_ref(),
                        )
                        .await;
                    }
                    Err(error) => return error.into_response(),
                }
            }
        }
    }
    // Exceeded chain depth — return pending so the caller retries.
    workflow_result_pending_response()
}

/// Resolve `exec_id` to the effective execution row by transparently
/// following:
/// 1. the workflow-level retry chain (issue #523) so a transient `FAILED` +
///    retry successor is not surfaced as the final answer;
/// 2. `ContinuedAsNew` → successor chains (issue #527) so callers get the
///    row that actually carries the final logical output/error.
///
/// Only a `NotFound` on a mid-chain successor row is swallowed. It returns the
/// last-seen `CONTINUED_AS_NEW` row rather than a confusing 404. All other
/// errors propagate, so callers see the 5xx. The `/result` HTTP endpoint (issue
/// #527) and the MCP `{wf}_status`/`{wf}_watch` tools (issue #597) share it.
/// So both surfaces resolve a continued-as-new chain identically.
pub async fn resolve_terminal_workflow_execution(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> Result<WorkflowExecution, AutumnError> {
    let mut current_id = exec_id;
    let mut last_continued_as_new: Option<WorkflowExecution> = None;
    // Bound the chain walk so a pathological cycle cannot loop forever.
    for _ in 0..128 {
        let execution = match load_execution_following_retries(api_state, current_id).await {
            Ok(e) => e,
            // Only swallow NotFound mid-chain (missing successor row).
            Err(e) => return last_known_on_not_found(e, last_continued_as_new),
        };
        if execution.state != "CONTINUED_AS_NEW" {
            return Ok(execution);
        }
        // `load_execution_following_retries` may have advanced past `current_id`
        // along the retry chain. The `ContinuedAsNew` event lives on the
        // effective (retried) execution, so read history from its id.
        let effective_id = ExecutionId::from_uuid(execution.id);
        match load_continue_as_new_successor(api_state, effective_id).await? {
            Some(next_id) => {
                current_id = next_id;
                last_continued_as_new = Some(execution);
            }
            None => return Ok(execution),
        }
    }
    // Exceeded chain depth — return whatever state the current execution has.
    load_execution_following_retries(api_state, current_id)
        .await
        .or_else(|e| last_known_on_not_found(e, last_continued_as_new))
}

/// Returns `last` for a `NotFound` error when `last` is `Some`. Maps every other error.
pub(super) fn last_known_on_not_found(
    error: HarvestError,
    last: Option<WorkflowExecution>,
) -> Result<WorkflowExecution, AutumnError> {
    match (error, last) {
        (HarvestError::NotFound(_), Some(last)) => Ok(last),
        (error, _) => Err(map_error(error)),
    }
}

/// Snapshot the result of `exec_id` using only DB reads (no LISTEN/NOTIFY),
/// transparently following the retry and `ContinuedAsNew` chains via
/// [`resolve_terminal_workflow_execution`].
async fn workflow_result_snapshot_following_can(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> Result<WorkflowResult, AutumnError> {
    let execution = resolve_terminal_workflow_execution(api_state, exec_id).await?;
    Ok(WorkflowResult::from_execution(&execution))
}

/// Load the effective execution for `exec_id` along the retry chain (issue #523).
///
/// While the current row is `FAILED` and a successor with
/// `retry_of_exec_id = id` exists, it advances to that successor. Returns the
/// deepest (most recent) execution. Uses only DB reads — no listener required.
///
/// Delegates to the single canonical walker
/// [`autumn_harvest::execution::resolve_live_attempt`] so the management API and
/// the core `WorkflowHandle` cannot drift on what "the live attempt" means
/// (issue #843).
///
/// Resolves `exec_id`'s residence WITH its shard (issue #1596 review), not
/// just a connection. A retry successor found mid-walk can itself have been
/// rebalanced away from that shard. The walker must follow it there, rather
/// than trust the origin-side `MIGRATED` stub it would otherwise read.
async fn load_execution_following_retries(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> HarvestResult<WorkflowExecution> {
    let pool = api_state.storage_pool()?;
    let (mut conn, shard) = db_conn_for_execution_with_shard(api_state, exec_id)
        .await
        .map_err(|e| HarvestError::Database(e.to_string()))?;
    // Only the row is needed here (issue #1596 follow-up review, comment
    // 4052389744). Every caller reads fields off it directly. A caller that
    // must follow up against the resolved execution's own id resolves its
    // own fresh connection for that id, instead of reusing this one. That
    // fresh resolve already follows the id's own forwarding pointer
    // correctly.
    autumn_harvest::execution::resolve_live_attempt(&mut conn, pool.sharded_pool(), shard, exec_id)
        .await
        .map(|(execution, _shard)| execution)
}

/// Load the successor execution ID from a `WorkflowContinuedAsNew` event in
/// the predecessor's history. Returns `None` when no such event exists.
async fn load_continue_as_new_successor(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
) -> Result<Option<ExecutionId>, AutumnError> {
    let mut conn = db_conn_for_execution(api_state, exec_id).await?;
    // Raw (codec-untransformed) load: only the typed `new_exec_id` field is
    // read, never a payload field. Codec envelopes ride along as opaque
    // `Value`s, so an encrypted history cannot fail the `/result` / MCP status
    // chain walk with `UnknownPayloadCodec` (PR #936).
    let history = store::load_history_undecoded(&mut conn, exec_id)
        .await
        .map_err(map_error)?;
    let successor = history.events.into_iter().find_map(|event| {
        if let WorkflowEvent::WorkflowContinuedAsNew { new_exec_id, .. } = event {
            Some(new_exec_id)
        } else {
            None
        }
    });
    Ok(successor)
}

/// Decode and audit a compact result, then build its HTTP response (issue #608).
///
/// With read-path decoding active, it decodes the `output` (JSONB) and `error`
/// (TEXT) fields. It writes the best-effort `payload.decode_read` audit row
/// when ≥1 envelope was touched. A `None` decoder is byte-identical to calling
/// [`workflow_result_response`] directly.
pub(super) async fn respond_with_workflow_result(
    api_state: &HarvestApiState,
    headers: &axum::http::HeaderMap,
    exec_id: ExecutionId,
    mut result: WorkflowResult,
    decoder: Option<&PayloadCodecs>,
) -> axum::response::Response {
    if let Some(codecs) = decoder {
        let mut outcome = LossyDecodeOutcome::default();
        if let Some(output) = result.output.as_mut() {
            outcome = outcome.merged(codecs.decode_column_lossy(output));
        }
        if let Some(error) = result.error.as_mut() {
            outcome = outcome.merged(decode_error_field(codecs, error));
        }
        // The audit target is deliberately the *requested* exec id, the
        // durable handle the operator asked about. It stays so even when the
        // snapshot belongs to a ContinuedAsNew/retry successor that the chain
        // walk resolved (same logical run, same shard). Documented in the audit-contract
        // section of docs/operations/read-path-decode.md.
        let target = exec_id.to_string();
        // No caller of this helper holds a live pooled connection here. The
        // chain-walk helpers scope theirs internally, so the pool-acquiring
        // branch is safe (PR #936).
        audit_decoded_read(
            api_state,
            None,
            headers,
            TARGET_WORKFLOW,
            Some(&target),
            "GET /workflows/{id}/result",
            // The row's own residence, not the id's origin (issue #1317).
            // With `conn: None` just above, a stale origin would make the
            // pool-acquiring branch below write the audit row to the WRONG
            // database entirely. Not merely mislabel it.
            resolve_shard_best_effort(api_state, exec_id).await,
            outcome,
            None,
        )
        .await;
    }
    workflow_result_response(result)
}

pub(super) fn workflow_result_response(result: WorkflowResult) -> axum::response::Response {
    if result.is_terminal() {
        (StatusCode::OK, Json(result)).into_response()
    } else {
        workflow_result_pending_response()
    }
}

/// The `429` response for a start that load shedding refused (issue #1794).
///
/// `Retry-After` carries the policy delay in whole seconds. The body names the
/// shed queue. The `429` status tells a caller that overload refused the
/// start, not a manual gate.
pub(super) fn load_shed_response(
    queue: &str,
    oldest_pending_age_secs: u64,
    retry_after_secs: u64,
) -> axum::response::Response {
    let mut response = (
        StatusCode::TOO_MANY_REQUESTS,
        Json(serde_json::json!({
            "error": "load shed",
            "queue": queue,
            "oldest_pending_age_secs": oldest_pending_age_secs,
            "retry_after_secs": retry_after_secs,
        })),
    )
        .into_response();
    response.headers_mut().insert(
        axum::http::header::RETRY_AFTER,
        axum::http::HeaderValue::from(retry_after_secs),
    );
    response
}

/// Returns `secs` seconds, or `None` past `i64::MAX` milliseconds.
///
/// That bound is the range of `chrono::Duration::try_seconds`, which the start
/// routes used before jiff. A jiff duration holds more. The bound stays, so a
/// start route accepts exactly the request values that it accepted before.
pub(super) fn try_seconds(secs: i64) -> Option<jiff::SignedDuration> {
    const MAX_SECS: i64 = i64::MAX / 1_000;
    (-MAX_SECS..=MAX_SECS)
        .contains(&secs)
        .then(|| jiff::SignedDuration::from_secs(secs))
}

/// Converts `duration`, or returns `None` past `i64::MAX` milliseconds.
///
/// That bound is the range of `chrono::Duration::from_std`. The start routes
/// keep it, so a delay or a delay cap converts exactly as it did before jiff.
pub(super) fn std_to_bounded_duration(duration: Duration) -> Option<jiff::SignedDuration> {
    if duration > autumn_harvest::builder::MAX_WORKFLOW_DURATION {
        return None;
    }
    jiff::SignedDuration::try_from(duration).ok()
}

/// Map a failed start to a response.
///
/// A shed start gets [`load_shed_response`]. `map_error` cannot set a header,
/// so it would drop `Retry-After`. Every other error goes to `map_error`.
pub(super) fn start_error_response(error: HarvestError) -> axum::response::Response {
    match error {
        HarvestError::LoadShed {
            queue,
            oldest_pending_age_secs,
            retry_after_secs,
        } => load_shed_response(&queue, oldest_pending_age_secs, retry_after_secs),
        other => map_error(other).into_response(),
    }
}

pub fn workflow_result_pending_response() -> axum::response::Response {
    let mut response = StatusCode::NO_CONTENT.into_response();
    response.headers_mut().insert(
        axum::http::header::RETRY_AFTER,
        axum::http::HeaderValue::from_static("1"),
    );
    response
}
