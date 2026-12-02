//! History export routes and their query parsers.

use super::db_access::{db_conn_for_execution, load_execution};
use super::decode::{audit_decoded_read, extension_session, read_path_decoder};
use super::errors::map_error;
use super::history_export_load::{
    export_history_for_execution, history_export_error_response, load_history_exports_from_shards,
    load_history_sample_from_shards,
};
use super::list_filters::{
    DEFAULT_HISTORY_BATCH_EXPORT_LIMIT, HistoryBatchExportQuery, HistoryExportQuery,
    HistorySampleExportQuery, KNOWN_WORKFLOW_STATES, MAX_HISTORY_BATCH_EXPORT_LIMIT,
};
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use super::workflow_detail::is_terminal_state;
use autumn_harvest::audit::TARGET_WORKFLOW;
use autumn_harvest::history_export::{DEFAULT_HISTORY_EXPORT_MAX_BYTES, HistoryPayloadPolicy};
use autumn_harvest::payload_codec::LossyDecodeOutcome;
use autumn_harvest::store;
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::Path;
use axum::response::IntoResponse;
use axum::{Extension, Json};

pub fn parse_history_export_query(
    pairs: &[(String, String)],
) -> Result<HistoryExportQuery, AutumnError> {
    let mut payload_policy = HistoryPayloadPolicy::Redacted;
    let mut max_bytes = DEFAULT_HISTORY_EXPORT_MAX_BYTES;

    for (key, value) in pairs {
        match key.as_str() {
            "payload_policy" | "payload-policy" => {
                payload_policy = value.parse().map_err(AutumnError::bad_request_msg)?;
            }
            "max_bytes" | "max-bytes" => {
                max_bytes = parse_history_max_bytes(value)?;
            }
            _ => {}
        }
    }

    Ok(HistoryExportQuery {
        payload_policy,
        max_bytes,
    })
}

pub(super) fn parse_history_batch_export_query(
    pairs: &[(String, String)],
) -> Result<HistoryBatchExportQuery, AutumnError> {
    let mut query = HistoryBatchExportQuery {
        payload_policy: HistoryPayloadPolicy::Redacted,
        max_bytes: DEFAULT_HISTORY_EXPORT_MAX_BYTES,
        workflow_name: None,
        states: Vec::new(),
        updated_after: None,
        updated_before: None,
        shard_id: None,
        limit: DEFAULT_HISTORY_BATCH_EXPORT_LIMIT,
    };

    for (key, value) in pairs {
        match key.as_str() {
            "payload_policy" | "payload-policy" => {
                query.payload_policy = value.parse().map_err(AutumnError::bad_request_msg)?;
            }
            "max_bytes" | "max-bytes" => {
                query.max_bytes = parse_history_max_bytes(value)?;
            }
            "workflow_name" | "workflow-name" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    query.workflow_name = Some(trimmed.to_string());
                }
            }
            "state_group" | "state-group" => {
                query.states = states_for_history_state_group(value)?;
            }
            "state" => {
                for raw in value.split(',') {
                    let trimmed = raw.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    if !KNOWN_WORKFLOW_STATES.contains(&trimmed) {
                        return Err(AutumnError::bad_request_msg(format!(
                            "unknown workflow state '{trimmed}'; expected one of {KNOWN_WORKFLOW_STATES:?}"
                        )));
                    }
                    let owned = trimmed.to_string();
                    if !query.states.contains(&owned) {
                        query.states.push(owned);
                    }
                }
            }
            "updated_after" | "updated-after" => {
                query.updated_after = Some(parse_history_datetime(value)?);
            }
            "updated_before" | "updated-before" => {
                query.updated_before = Some(parse_history_datetime(value)?);
            }
            "shard_id" | "shard-id" | "shard" => {
                query.shard_id = Some(value.parse::<i32>().map_err(|_| {
                    AutumnError::bad_request_msg(format!("invalid shard_id '{value}'"))
                })?);
            }
            "limit" => {
                let parsed = value.parse::<usize>().map_err(|_| {
                    AutumnError::bad_request_msg(format!("invalid limit '{value}'"))
                })?;
                query.limit = parsed.clamp(1, MAX_HISTORY_BATCH_EXPORT_LIMIT);
            }
            _ => {}
        }
    }

    Ok(query)
}

/// Parse `GET /admin/history/export-sample` (issue #798).
///
/// Every rejection is a `400` with a reason — never a silently-dropped filter
/// that would produce a smaller-than-requested sample and a falsely-green gate.
pub(super) fn parse_history_sample_export_query(
    pairs: &[(String, String)],
) -> Result<HistorySampleExportQuery, AutumnError> {
    use autumn_harvest::replay_sample::{SampleOrder, clamp_per_workflow, normalize_sample_states};

    let mut payload_policy = HistoryPayloadPolicy::Redacted;
    let mut max_bytes = DEFAULT_HISTORY_EXPORT_MAX_BYTES;
    let mut workflow_name = None;
    let mut raw_states: Vec<String> = Vec::new();
    let mut per_workflow = autumn_harvest::replay_sample::DEFAULT_PER_WORKFLOW_SAMPLE;
    let mut order = SampleOrder::default();
    let mut shard_id = None;

    for (key, value) in pairs {
        match key.as_str() {
            "payload_policy" | "payload-policy" => {
                payload_policy = value.parse().map_err(AutumnError::bad_request_msg)?;
            }
            "max_bytes" | "max-bytes" => {
                max_bytes = parse_sample_max_bytes(value)?;
            }
            "workflow_name" | "workflow-name" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    workflow_name = Some(trimmed.to_string());
                }
            }
            "state" | "states" => {
                for raw in value.split(',') {
                    let trimmed = raw.trim();
                    if !trimmed.is_empty() {
                        raw_states.push(trimmed.to_string());
                    }
                }
            }
            "per_workflow" | "per-workflow" => {
                let parsed = value.parse::<usize>().map_err(|_| {
                    AutumnError::bad_request_msg(format!("invalid per_workflow '{value}'"))
                })?;
                per_workflow = clamp_per_workflow(parsed);
            }
            "order" => {
                order = SampleOrder::parse(value).map_err(AutumnError::bad_request_msg)?;
            }
            "shard_id" | "shard-id" | "shard" => {
                shard_id = Some(value.parse::<i32>().map_err(|_| {
                    AutumnError::bad_request_msg(format!("invalid shard_id '{value}'"))
                })?);
            }
            _ => {}
        }
    }

    // Reject a terminal or unknown state, do not drop it silently. The gate
    // replays *in-flight* histories, so a request for `COMPLETED` is a caller
    // error, not an empty result set.
    let states = normalize_sample_states(&raw_states).map_err(AutumnError::bad_request_msg)?;

    Ok(HistorySampleExportQuery {
        payload_policy,
        max_bytes,
        workflow_name,
        states,
        per_workflow,
        order,
        shard_id,
    })
}

/// Parse `max_bytes` for the **sample** route, bounded by the aggregate budget.
///
/// The sample export checks
/// [`MAX_SAMPLE_RESPONSE_BYTES`](autumn_harvest::replay_sample::MAX_SAMPLE_RESPONSE_BYTES)
/// *before* each fetch. A document's size is not knowable until it is loaded.
/// So peak retained bytes are the budget plus at most one document.
/// That is a bound only if one document is itself bounded, and `max_bytes` is
/// caller-supplied. With no ceiling the budget starts at zero, so the first
/// candidate is always fetched and retained, however large it is. A single
/// multi-gigabyte history then exhausts the management API despite the
/// aggregate cap.
///
/// Rejected rather than silently clamped. One document larger than the whole
/// response budget can never be returned within that budget. A quietly shrunk
/// limit would surface later as a mystifying per-candidate size failure. That
/// failure names a number the caller never set.
///
/// Scoped to this route deliberately. The single-execution and batch export
/// routes predate #798 and return a different shape. They carry no aggregate
/// budget for a per-document limit to be coherent against. Changing their
/// contract is out of scope here.
fn parse_sample_max_bytes(value: &str) -> Result<usize, AutumnError> {
    let parsed = parse_history_max_bytes(value)?;
    let ceiling = autumn_harvest::replay_sample::MAX_SAMPLE_RESPONSE_BYTES;
    if parsed > ceiling {
        return Err(AutumnError::bad_request_msg(format!(
            "max_bytes {parsed} exceeds the sample response budget of {ceiling} bytes; \
             a single history larger than the whole response cannot be sampled — \
             export it individually with GET /admin/history/export instead"
        )));
    }
    Ok(parsed)
}

fn parse_history_max_bytes(value: &str) -> Result<usize, AutumnError> {
    let parsed = value
        .parse::<usize>()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid max_bytes '{value}'")))?;
    if parsed == 0 {
        return Err(AutumnError::bad_request_msg(
            "max_bytes must be greater than 0",
        ));
    }
    Ok(parsed)
}

fn parse_history_datetime(value: &str) -> Result<jiff::Timestamp, AutumnError> {
    autumn_harvest::time::parse::rfc3339(value).map_err(|_| {
        AutumnError::bad_request_msg(format!(
            "invalid datetime '{value}'; expected RFC 3339 format, e.g. 2026-05-06T00:00:00Z"
        ))
    })
}

fn states_for_history_state_group(value: &str) -> Result<Vec<String>, AutumnError> {
    match value {
        // PAUSED is a non-terminal active state (issue #383). The `active`
        // group includes it alongside RUNNING, so paused executions are not
        // silently omitted.
        "active" => Ok(vec!["RUNNING".to_string(), "PAUSED".to_string()]),
        "terminal" => Ok(terminal_workflow_states()),
        "all" => Ok(Vec::new()),
        other => Err(AutumnError::bad_request_msg(format!(
            "unknown state_group '{other}'; expected active, terminal, or all"
        ))),
    }
}

pub(super) fn terminal_workflow_states() -> Vec<String> {
    KNOWN_WORKFLOW_STATES
        .iter()
        .copied()
        .filter(|state| is_terminal_state(state))
        .map(ToOwned::to_owned)
        .collect()
}

pub(super) async fn export_workflow_history(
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
    let query = match parse_history_export_query(&pairs) {
        Ok(query) => query,
        Err(error) => return error.into_response(),
    };
    let mut conn = match db_conn_for_execution(&api_state, exec_id).await {
        Ok(conn) => conn,
        Err(error) => return error.into_response(),
    };
    let execution = match load_execution(&mut conn, exec_id).await {
        Ok(execution) => execution,
        Err(error) => return map_error(error).into_response(),
    };
    // Load raw (codec-untransformed) history: the export policy applies
    // downstream. Redacted replaces payload fields wholesale, envelope
    // included. Full with a read-path decoder decodes tolerantly. So the
    // strict identity-only `load_history` must not pre-empt either with an
    // `UnknownPayloadCodec` error on an encrypted deployment (PR #936).
    // Identity deployments store no envelopes, so this is byte-identical to
    // the strict loader for them.
    let history = match store::load_history_undecoded(&mut conn, exec_id).await {
        Ok(history) => history,
        Err(error) => return map_error(error).into_response(),
    };

    // Read-path payload decoding (issue #608) is for the Full policy only.
    // Decoding only to redact would expose plaintext for nothing, so Redacted
    // exports skip the decoder and the audit. The decoder is resolved *before*
    // the export and threaded into it (PR #936). So decoding happens before
    // the `max_bytes` check, and `size_limit.actual_bytes` reflects the
    // decoded document.
    let decoder = if query.payload_policy == HistoryPayloadPolicy::Full {
        read_path_decoder(&api_state, extension_session(maybe_session)).await
    } else {
        None
    };
    let mut outcome = LossyDecodeOutcome::default();
    let result = export_history_for_execution(
        &execution,
        history.events,
        &query,
        decoder.as_ref(),
        &mut outcome,
    );
    if decoder.is_some() {
        let target = exec_id.to_string();
        // Reuse the handler's own (execution-shard) connection — a second
        // pool acquire while it is live can stall a size-1 pool (PR #936
        // review). Audited even when the export is rejected for size below:
        // the decode has already happened by then.
        audit_decoded_read(
            &api_state,
            Some(&mut conn),
            &headers,
            TARGET_WORKFLOW,
            Some(&target),
            "GET /workflows/{id}/history/export",
            // The row's own residence, not the id's origin (issue #1317).
            // `conn` above is already resolved there, so a rebalanced
            // execution's audit row must say so too.
            Some(ShardId::new(execution.shard_id)),
            outcome,
            None,
        )
        .await;
    }
    match result {
        Ok(document) => Json(document).into_response(),
        Err(error) => history_export_error_response(error),
    }
}

pub(super) async fn export_workflow_histories(
    Extension(api_state): Extension<HarvestApiState>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> axum::response::Response {
    let pairs = match crate::strict_query::decode_or_autumn_error_response(raw_query.as_deref()) {
        Ok(pairs) => pairs,
        Err(response) => return response,
    };
    let query = match parse_history_batch_export_query(&pairs) {
        Ok(query) => query,
        Err(error) => return error.into_response(),
    };
    // Read-path payload decoding (issue #608): Full policy only; one audit
    // row per request, accumulated across every export entry. Each
    // per-candidate export gets the decoder (PR #936), so decoding happens
    // before that entry's `max_bytes` check. Size enforcement and
    // `size_limit.actual_bytes` reflect the decoded bytes.
    let decoder = if query.payload_policy == HistoryPayloadPolicy::Full {
        read_path_decoder(&api_state, extension_session(maybe_session)).await
    } else {
        None
    };
    let mut outcome = LossyDecodeOutcome::default();
    match load_history_exports_from_shards(&api_state, &query, decoder.as_ref(), &mut outcome).await
    {
        Ok(response) => {
            if decoder.is_some() {
                // No live connection here: the per-shard export loads are
                // scoped inside `load_history_exports_from_shards`, so the
                // pool-acquiring branch is safe (PR #936 review). The
                // outcome also counts entries that were decoded and then
                // rejected for size — the decode already happened for them.
                audit_decoded_read(
                    &api_state,
                    None,
                    &headers,
                    TARGET_WORKFLOW,
                    None,
                    "GET /admin/history/exports",
                    None,
                    outcome,
                    None,
                )
                .await;
            }
            Json(response).into_response()
        }
        Err(error) => error.into_response(),
    }
}

/// `GET /admin/history/export-sample` — stratified in-flight sample export for
/// the replay-drift gate (issue #798).
///
/// Read-only: SELECT-only over `harvest_workflow_executions` / `harvest_events`,
/// no state transition, no event appended, no task claimed.
pub(super) async fn export_workflow_history_sample(
    Extension(api_state): Extension<HarvestApiState>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> axum::response::Response {
    let pairs = match crate::strict_query::decode_or_autumn_error_response(raw_query.as_deref()) {
        Ok(pairs) => pairs,
        Err(response) => return response,
    };
    let query = match parse_history_sample_export_query(&pairs) {
        Ok(query) => query,
        Err(error) => return error.into_response(),
    };
    // Read-path payload decoding (issue #608): Full policy only, one audit row
    // per request — identical treatment to the batch export (AC3).
    let decoder = if query.payload_policy == HistoryPayloadPolicy::Full {
        read_path_decoder(&api_state, extension_session(maybe_session)).await
    } else {
        None
    };
    let mut outcome = LossyDecodeOutcome::default();
    match load_history_sample_from_shards(&api_state, &query, decoder.as_ref(), &mut outcome).await
    {
        Ok(response) => {
            if decoder.is_some() {
                // No live connection is held here: the per-shard loads are
                // scoped inside `load_history_sample_from_shards`, so the
                // pool-acquiring audit branch is safe (PR #936 review).
                audit_decoded_read(
                    &api_state,
                    None,
                    &headers,
                    TARGET_WORKFLOW,
                    None,
                    "GET /admin/history/export-sample",
                    None,
                    outcome,
                    None,
                )
                .await;
            }
            Json(response).into_response()
        }
        Err(error) => error.into_response(),
    }
}
