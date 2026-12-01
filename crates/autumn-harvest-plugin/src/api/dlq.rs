//! Dead-letter list, replay and bulk request parsing.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::decode::{audit_decoded_read, decode_error_field, extension_session, read_path_decoder};
use super::errors::map_error;
use super::list_filters::DeadLetterListQuery;
use super::list_query::{fanout_list_json, observe_shards};
use super::parsing::parse_uuid;
use super::shard_loads::{load_dead_letters_from_shards, replay_dead_letter_from_shards};
use super::state::HarvestApiState;
use super::workflow_bodies::ReplayDeadLetterResponse;
use crate::shard_fanout::{FanoutRows, collect_fanout_rows};
use autumn_harvest::audit::{
    self, OP_DLQ_REPLAY, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_DEAD_LETTER,
};
use autumn_harvest::dlq;
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::{DeadLetter, NewAuditRecord};
use autumn_harvest::payload_codec::LossyDecodeOutcome;
use autumn_harvest::schema::harvest_workflow_executions_ext;
use autumn_harvest::types::ExecutionId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::{Path, Query};
use axum::{Extension, Json};
use diesel::{ExpressionMethods, QueryDsl};
use diesel_async::RunQueryDsl;
use serde::Deserialize;
use serde_json::Value;
use std::fmt::Write as _;

#[derive(Debug, serde::Serialize)]
struct DeadLetterResponse {
    #[serde(flatten)]
    dead_letter: DeadLetter,
    runbook_url: Option<String>,
}

pub(super) async fn list_dead_letters(
    Extension(api_state): Extension<HarvestApiState>,
    Query(query): Query<DeadLetterListQuery>,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> Result<Json<Value>, AutumnError> {
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    // Read-path payload decoding (issue #608): the route is admin-gated, so
    // an arriving request passes the same predicate the decoder re-checks.
    let decoder = read_path_decoder(&api_state, extension_session(maybe_session)).await;
    // Issue #756: partial availability — an unreachable shard degrades to a
    // `200 partial` envelope naming `unavailable_shards` rather than a `500`.
    let FanoutRows {
        rows: mut dead_letters,
        status,
        unavailable_shards,
    } = load_dead_letters_from_shards(&api_state, limit, query.owner.as_deref()).await?;
    if let Some(codecs) = decoder.as_ref() {
        // Decode each row's JSONB input and TEXT error on the response copy
        // only; one audit row per request that touched ≥1 envelope.
        let mut outcome = LossyDecodeOutcome::default();
        for dl in &mut dead_letters {
            outcome = outcome.merged(codecs.decode_column_lossy(&mut dl.input));
            outcome = outcome.merged(decode_error_field(codecs, &mut dl.error));
        }
        // No live connection here: the per-shard DLQ loads are scoped inside
        // `load_dead_letters_from_shards`, so the pool-acquiring branch is
        // safe (PR #936 review).
        audit_decoded_read(
            &api_state,
            None,
            &headers,
            TARGET_DEAD_LETTER,
            None,
            "GET /dead-letters",
            None,
            outcome,
            None,
        )
        .await;
    }
    let dead_letters = dead_letters;

    let mut runbooks = std::collections::HashMap::new();
    let exec_ids: Vec<uuid::Uuid> = dead_letters
        .iter()
        .filter_map(|dl| dl.workflow_exec_id)
        .collect();

    if !exec_ids.is_empty() {
        let pool = api_state.storage_pool().map_err(map_error)?;
        let mut by_shard: std::collections::HashMap<_, Vec<uuid::Uuid>> =
            std::collections::HashMap::new();
        for id in exec_ids {
            let exec_id = ExecutionId::from_uuid(id);
            let shard = exec_id.shard();
            by_shard.entry(shard).or_default().push(id);
        }

        for (shard, ids) in by_shard {
            use autumn_harvest::schema::harvest_workflow_executions::dsl as wf_dsl;
            let shard_pool = pool.pool_for(shard);
            // Best-effort runbook enrichment (issue #756). A shard that becomes
            // unreachable after the DLQ load must not `500` the whole request.
            // Skip it. The dead-letter rows still return, without runbook links.
            let Ok(mut conn) = acquire_conn(shard_pool).await else {
                continue;
            };
            let rows: Vec<(uuid::Uuid, Option<String>)> = match wf_dsl::harvest_workflow_executions
                .filter(wf_dsl::id.eq_any(&ids))
                .select((wf_dsl::id, harvest_workflow_executions_ext::runbook_url))
                .load::<(uuid::Uuid, Option<String>)>(&mut conn)
                .await
            {
                Ok(rows) => rows,
                Err(_) => continue,
            };
            for (id, url) in rows {
                if let Some(u) = url {
                    runbooks.insert(id, u);
                }
            }
        }
    }

    let responses: Vec<DeadLetterResponse> = dead_letters
        .into_iter()
        .map(|dl| {
            let runbook_url = dl
                .workflow_exec_id
                .and_then(|id| runbooks.get(&id).cloned());
            DeadLetterResponse {
                dead_letter: dl,
                runbook_url,
            }
        })
        .collect();

    fanout_list_json("dead_letters", responses, status, &unavailable_shards)
}

/// `GET /dead-letters/aggregate` — root-cause aggregation for DLQ triage
/// (issue #385).
///
/// Groups dead-letter rows by a named set of dimensions (`workflow_name`,
/// `activity_name`, `queue_name`, `task_type`, `time_bucket`, `failure_signature`).
/// Returns per-group counts and a few representative `dead_letter_id`s. Fans out
/// across shards and merges the partials.
///
/// Partial availability (issue #756): an unreachable shard does not turn the
/// request into a `500`. The merge runs over the partials of reachable shards.
/// The response carries additive `status` and `unavailable_shards` fields
/// (empty and `complete` on the happy path).
pub(super) async fn aggregate_dead_letters(
    Extension(api_state): Extension<HarvestApiState>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Result<Json<Value>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let params = dlq::DlqAggregateParams::from_query_pairs(&pairs, jiff::Timestamp::now())
        .map_err(AutumnError::bad_request_msg)?;

    let observations = observe_shards(&api_state, |_shard_id, mut conn| {
        let params = params.clone();
        async move {
            dlq::aggregate_dead_letters(&mut conn, &params)
                .await
                .map(|partial| vec![partial])
                .map_err(|e| e.to_string())
        }
    })
    .await?;

    let FanoutRows {
        rows: partials,
        status,
        unavailable_shards,
    } = collect_fanout_rows(observations);

    let merged = dlq::merge_dlq_aggregates(&params, partials);
    let mut value = serde_json::to_value(merged).map_err(|e| map_error(HarvestError::from(e)))?;
    if let Value::Object(map) = &mut value {
        map.insert(
            "status".to_string(),
            serde_json::to_value(status).map_err(|e| map_error(HarvestError::from(e)))?,
        );
        map.insert(
            "unavailable_shards".to_string(),
            serde_json::to_value(unavailable_shards)
                .map_err(|e| map_error(HarvestError::from(e)))?,
        );
    }
    Ok(Json(value))
}

pub(super) async fn replay_dead_letter(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
) -> Result<(axum::http::StatusCode, Json<ReplayDeadLetterResponse>), AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /dead-letters/{id}/replay";

    let dead_letter_id = match parse_uuid(&id, "dead-letter id") {
        Ok(u) => u,
        Err(e) => {
            if let Ok(pool) = api_state.storage_pool()
                && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
            {
                let ar = NewAuditRecord {
                    actor: &actor,
                    operation: OP_DLQ_REPLAY,
                    target_type: TARGET_DEAD_LETTER,
                    target_id: Some(id.as_str()),
                    route_or_command: route,
                    request_id: request_id.as_deref(),
                    idempotency_key: None,
                    status: STATUS_FAILED,
                    error_summary: Some("malformed dead-letter id"),
                    shard_id: None,
                    source: &source,
                };
                let _ = audit::insert_audit(&mut conn, &ar).await;
            }
            return Err(e);
        }
    };
    let dl_id_str = dead_letter_id.to_string();

    let replay_result = replay_dead_letter_from_shards(&api_state, dead_letter_id).await;

    // The single-replay path inserts the audit record on the default pool. The
    // DLQ entry may live on any shard, and the route does not track which one.
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut audit_conn = acquire_conn(pool.default_pool()).await?;

    match replay_result {
        Err(e) => {
            let err_str = e.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_DLQ_REPLAY,
                target_type: TARGET_DEAD_LETTER,
                target_id: Some(dl_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut audit_conn, &ar).await;
            Err(e)
        }
        Ok(task_id) => {
            let task_id_str = task_id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_DLQ_REPLAY,
                target_type: TARGET_DEAD_LETTER,
                target_id: Some(dl_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: None,
                source: &source,
            };
            audit::insert_audit(&mut audit_conn, &ar)
                .await
                .map_err(map_error)?;
            Ok((
                axum::http::StatusCode::ACCEPTED,
                Json(ReplayDeadLetterResponse {
                    ok: true,
                    dead_letter_id: dl_id_str,
                    task_id: task_id_str,
                }),
            ))
        }
    }
}

pub(super) struct ParsedBulkDlqRequest {
    pub(super) selector: DlqBulkSelector,
    pub(super) return_to: Option<String>,
    pub(super) wants_redirect: bool,
}

#[derive(Debug, Clone, Default)]
pub(super) struct DlqBulkSelector {
    pub(super) filter: dlq::BulkDlqFilter,
    pub(super) dead_letter_id: Option<uuid::Uuid>,
    pub(super) task_type: Option<String>,
    pub(super) shard_id: Option<i32>,
}

impl DlqBulkSelector {
    pub(super) const fn is_empty(&self) -> bool {
        self.filter.is_empty()
            && self.dead_letter_id.is_none()
            && self.task_type.is_none()
            && self.shard_id.is_none()
    }

    pub(super) const fn dry_run(&self) -> bool {
        self.filter.dry_run
    }
}

#[derive(Debug, Deserialize)]
struct BulkDlqApiBody {
    #[serde(default)]
    dead_letter_id: Option<uuid::Uuid>,
    #[serde(default)]
    activity_name: Option<String>,
    #[serde(default)]
    workflow_name: Option<String>,
    #[serde(default)]
    queue_name: Option<String>,
    #[serde(default)]
    min_attempts: Option<i32>,
    #[serde(default, alias = "task_kind")]
    task_type: Option<String>,
    #[serde(
        default,
        deserialize_with = "autumn_harvest::time::parse::de::optional"
    )]
    failed_after: Option<jiff::Timestamp>,
    #[serde(
        default,
        deserialize_with = "autumn_harvest::time::parse::de::optional"
    )]
    failed_before: Option<jiff::Timestamp>,
    #[serde(default)]
    error_class: Option<String>,
    #[serde(default)]
    dlq_reason: Option<String>,
    #[serde(default)]
    failure_signature: Option<String>,
    #[serde(default)]
    shard_id: Option<i32>,
    #[serde(default)]
    limit: Option<u32>,
    #[serde(default)]
    dry_run: bool,
}

/// The replay-only fields of a `POST /dead-letters/replay` JSON body.
///
/// Discard shares [`BulkDlqApiBody`] and has no use for `spread_secs`
/// (issue #1832). So the replay route reads this second view of its body.
#[derive(Debug, Deserialize)]
struct ReplayOnlyApiBody {
    #[serde(default)]
    spread_secs: Option<u64>,
}

/// Read `spread_secs` from a bulk-replay JSON body (issue #1832).
fn replay_spread_secs(body: &[u8]) -> Result<Option<u64>, AutumnError> {
    serde_json::from_slice::<ReplayOnlyApiBody>(body)
        .map(|replay| replay.spread_secs)
        .map_err(|e| AutumnError::bad_request_msg(format!("invalid JSON body: {e}")))
}

/// [`parse_bulk_dlq_request`] plus the replay-only `spread_secs` field.
///
/// A form body sets `spread_secs` in `parse_bulk_dlq_form` already.
pub(super) fn parse_bulk_replay_request(
    headers: &axum::http::HeaderMap,
    body: &[u8],
) -> Result<ParsedBulkDlqRequest, AutumnError> {
    let mut request = parse_bulk_dlq_request(headers, body)?;
    if !is_form_urlencoded(headers) {
        request.selector.filter.spread_secs = replay_spread_secs(body)?;
    }
    Ok(request)
}

impl BulkDlqApiBody {
    fn into_selector(self) -> Result<DlqBulkSelector, AutumnError> {
        let task_type = self
            .task_type
            .as_deref()
            .map(parse_dlq_task_type_filter)
            .transpose()?;
        Ok(DlqBulkSelector {
            filter: dlq::BulkDlqFilter {
                activity_name: self.activity_name,
                workflow_name: self.workflow_name,
                // `queue_name` is a plain positive-equality filter. Treat empty
                // like `activity_name`/`workflow_name`, as a harmless
                // matches-nothing predicate. The strict-reject cause dimensions
                // differ: their empty value would skip the filter and widen the
                // cohort.
                queue_name: self.queue_name,
                min_attempts: self
                    .min_attempts
                    .map(validate_bulk_min_attempts)
                    .transpose()?,
                failed_after: self.failed_after,
                failed_before: self.failed_before,
                error_class: normalize_cause_filter(self.error_class)?,
                dlq_reason: normalize_cause_filter(self.dlq_reason)?,
                failure_signature: normalize_cause_filter(self.failure_signature)?,
                limit: self.limit,
                dry_run: self.dry_run,
                spread_secs: None,
            },
            dead_letter_id: self.dead_letter_id,
            task_type,
            shard_id: self.shard_id,
        })
    }
}

/// Normalize a compute-on-read cause filter value (issue #613).
///
/// An absent value stays absent. A present value is trimmed. An empty trimmed
/// value gets `400` and is never silently downgraded to "no filter". "No
/// filter" would replay or discard a far larger cohort than intended.
fn normalize_cause_filter(value: Option<String>) -> Result<Option<String>, AutumnError> {
    value.map_or_else(
        || Ok(None),
        |raw| {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                Err(AutumnError::bad_request_msg(
                    "cause filter (error_class/dlq_reason/failure_signature) must not be empty",
                ))
            } else {
                Ok(Some(trimmed.to_string()))
            }
        },
    )
}

/// Validate a bulk-DLQ `min_attempts` filter (issue #613).
///
/// The aggregate read parser (`DlqAggregateParams::from_query_pairs`) rejects
/// only negatives. The bulk replay and discard paths are destructive, so they
/// are stricter. Attempt counts are 1-based, so a `min_attempts` below `1`
/// matches every DLQ row. That is no real narrowing criterion. It must not
/// satisfy the substantive-filter safety guard (AC8). Otherwise a malformed
/// request slips past `BulkDlqFilter::is_empty()` and acts on the whole DLQ.
/// Reject it at the request boundary, like `normalize_cause_filter`, and leave
/// the SQL predicate alone. Require `>= 1`.
pub(super) fn validate_bulk_min_attempts(value: i32) -> Result<i32, AutumnError> {
    if value < 1 {
        Err(AutumnError::bad_request_msg(format!(
            "invalid min_attempts '{value}'; expected a positive integer (>= 1)"
        )))
    } else {
        Ok(value)
    }
}

/// Parsed `POST /dlq/redrive` request (issue #510): the core filter plus the
/// API-only shard target and reason (which are not part of the shard-local
/// `RedriveFilter`).
pub(super) struct RedriveRequest {
    pub(super) filter: dlq::RedriveFilter,
    pub(super) shard_id: Option<i32>,
    pub(super) reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct RedriveApiBody {
    #[serde(default)]
    queue: Option<String>,
    #[serde(default)]
    workflow_name: Option<String>,
    #[serde(
        default,
        deserialize_with = "autumn_harvest::time::parse::de::optional"
    )]
    dead_lettered_after: Option<jiff::Timestamp>,
    #[serde(
        default,
        deserialize_with = "autumn_harvest::time::parse::de::optional"
    )]
    dead_lettered_before: Option<jiff::Timestamp>,
    #[serde(default)]
    error_contains: Option<String>,
    #[serde(default)]
    dead_letter_ids: Option<Vec<uuid::Uuid>>,
    #[serde(default)]
    max: Option<u32>,
    #[serde(default)]
    dry_run: bool,
    #[serde(default)]
    shard_id: Option<i32>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    spread_secs: Option<u64>,
}

impl RedriveApiBody {
    pub(super) fn into_request(self) -> RedriveRequest {
        RedriveRequest {
            filter: dlq::RedriveFilter {
                queue: self.queue,
                workflow_name: self.workflow_name,
                dead_lettered_after: self.dead_lettered_after,
                dead_lettered_before: self.dead_lettered_before,
                error_contains: self.error_contains,
                dead_letter_ids: self.dead_letter_ids,
                max: self.max,
                dry_run: self.dry_run,
                spread_secs: self.spread_secs,
            },
            shard_id: self.shard_id,
            reason: self.reason,
        }
    }
}

pub(super) fn parse_bulk_dlq_request(
    headers: &axum::http::HeaderMap,
    body: &[u8],
) -> Result<ParsedBulkDlqRequest, AutumnError> {
    if is_form_urlencoded(headers) {
        parse_bulk_dlq_form(body)
    } else {
        let body = serde_json::from_slice::<BulkDlqApiBody>(body)
            .map_err(|e| AutumnError::bad_request_msg(format!("invalid JSON body: {e}")))?;
        Ok(ParsedBulkDlqRequest {
            selector: body.into_selector()?,
            return_to: None,
            wants_redirect: false,
        })
    }
}

pub fn is_form_urlencoded(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|mime| {
            mime.trim()
                .eq_ignore_ascii_case("application/x-www-form-urlencoded")
        })
}

fn parse_bulk_dlq_form(body: &[u8]) -> Result<ParsedBulkDlqRequest, AutumnError> {
    let raw = std::str::from_utf8(body)
        .map_err(|_| AutumnError::bad_request_msg("form body must be valid UTF-8"))?;
    let mut selector = DlqBulkSelector::default();
    let mut return_to = None;

    for (key, value) in parse_urlencoded_form(raw)? {
        let field = key.trim();
        let value = value.trim();
        // Cause filters (issue #613) must be rejected, not silently skipped,
        // when empty. An accidental empty form value then cannot widen the
        // cohort. The generic empty-value skip below would otherwise drop them.
        if matches!(field, "error_class" | "dlq_reason" | "failure_signature") {
            let normalized = normalize_cause_filter(Some(value.to_string()))?;
            match field {
                "error_class" => selector.filter.error_class = normalized,
                "dlq_reason" => selector.filter.dlq_reason = normalized,
                "failure_signature" => selector.filter.failure_signature = normalized,
                _ => unreachable!(),
            }
            continue;
        }
        if value.is_empty() {
            continue;
        }
        match field {
            "dead_letter_id" => {
                selector.dead_letter_id = Some(parse_uuid(value, "dead_letter_id")?);
            }
            "activity_name" => selector.filter.activity_name = Some(value.to_string()),
            "workflow_name" => selector.filter.workflow_name = Some(value.to_string()),
            "queue_name" => selector.filter.queue_name = Some(value.to_string()),
            "min_attempts" => {
                selector.filter.min_attempts = Some(validate_bulk_min_attempts(parse_i32_field(
                    value,
                    "min_attempts",
                )?)?);
            }
            "task_kind" | "task_type" => {
                selector.task_type = Some(parse_dlq_task_type_filter(value)?);
            }
            "failed_after" => {
                selector.filter.failed_after = Some(parse_utc_datetime(value, "failed_after")?);
            }
            "failed_before" => {
                selector.filter.failed_before = Some(parse_utc_datetime(value, "failed_before")?);
            }
            "limit" => selector.filter.limit = Some(parse_u32_field(value, "limit")?),
            "spread_secs" => {
                selector.filter.spread_secs =
                    Some(u64::from(parse_u32_field(value, "spread_secs")?));
            }
            "dry_run" => selector.filter.dry_run = parse_bool_field(value, "dry_run")?,
            "shard_id" => selector.shard_id = Some(parse_i32_field(value, "shard_id")?),
            "return_to" => return_to = Some(value.to_string()),
            _ => {}
        }
    }

    Ok(ParsedBulkDlqRequest {
        selector,
        return_to,
        wants_redirect: true,
    })
}

fn parse_urlencoded_form(raw: &str) -> Result<Vec<(String, String)>, AutumnError> {
    raw.split('&')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let (key, value) = part.split_once('=').unwrap_or((part, ""));
            Ok((decode_form_component(key)?, decode_form_component(value)?))
        })
        .collect()
}

fn decode_form_component(input: &str) -> Result<String, AutumnError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                out.push(b' ');
                index += 1;
            }
            b'%' => {
                if index + 2 >= bytes.len() {
                    return Err(AutumnError::bad_request_msg(
                        "invalid percent-encoded form component",
                    ));
                }
                let high = hex_value(bytes[index + 1]).ok_or_else(|| {
                    AutumnError::bad_request_msg("invalid percent-encoded form component")
                })?;
                let low = hex_value(bytes[index + 2]).ok_or_else(|| {
                    AutumnError::bad_request_msg("invalid percent-encoded form component")
                })?;
                out.push((high << 4) | low);
                index += 3;
            }
            byte => {
                out.push(byte);
                index += 1;
            }
        }
    }

    String::from_utf8(out)
        .map_err(|_| AutumnError::bad_request_msg("form component must be valid UTF-8"))
}

const fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn parse_dlq_task_type_filter(value: &str) -> Result<String, AutumnError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "activity" => Ok("ACTIVITY".to_string()),
        "workflow" => Ok("WORKFLOW".to_string()),
        other => Err(AutumnError::bad_request_msg(format!(
            "unknown task_type '{other}'; expected Activity or Workflow"
        ))),
    }
}

fn parse_utc_datetime(value: &str, field: &str) -> Result<jiff::Timestamp, AutumnError> {
    autumn_harvest::time::parse::rfc3339(value).map_err(|_| {
        AutumnError::bad_request_msg(format!("invalid {field}; expected RFC 3339 timestamp"))
    })
}

fn parse_u32_field(value: &str, field: &str) -> Result<u32, AutumnError> {
    value.parse::<u32>().map_err(|_| {
        AutumnError::bad_request_msg(format!("invalid {field}; expected unsigned integer"))
    })
}

fn parse_i32_field(value: &str, field: &str) -> Result<i32, AutumnError> {
    value
        .parse::<i32>()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid {field}; expected integer")))
}

fn parse_bool_field(value: &str, field: &str) -> Result<bool, AutumnError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(AutumnError::bad_request_msg(format!(
            "invalid {field}; expected boolean"
        ))),
    }
}

pub(super) fn dlq_bulk_empty_filter_response(
    request: &ParsedBulkDlqRequest,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    const MESSAGE: &str = "bulk filter must specify at least one criterion: dead_letter_id, \
                           activity_name, workflow_name, task_type, failed_after, failed_before, \
                           error_class, dlq_reason, failure_signature, or shard_id";

    if request.wants_redirect {
        return dlq_form_redirect(request.return_to.as_deref(), MESSAGE);
    }

    (
        axum::http::StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "error": MESSAGE })),
    )
        .into_response()
}

pub(super) fn dlq_bulk_flash(result: &dlq::BulkDlqResult, verb: &str) -> String {
    if result.failures.is_empty() {
        format!(
            "{} dead-letter entr{} {verb}",
            result.acted_on,
            if result.acted_on == 1 { "y" } else { "ies" }
        )
    } else {
        format!(
            "{} dead-letter entries {verb}; {} failures",
            result.acted_on,
            result.failures.len()
        )
    }
}

pub(super) struct DlqBulkAuditContext<'a> {
    pub(super) actor: &'a str,
    pub(super) source: &'a str,
    pub(super) request_id: Option<&'a str>,
    pub(super) operation: &'static str,
    pub(super) route: &'static str,
    pub(super) target_id: Option<&'a str>,
    pub(super) shard_id: Option<i32>,
}

pub(super) async fn insert_dlq_bulk_audit(
    api_state: &HarvestApiState,
    context: &DlqBulkAuditContext<'_>,
    status: &str,
    error_summary: Option<&str>,
) -> Result<(), AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut conn = acquire_conn(pool.default_pool()).await?;
    let ar = NewAuditRecord {
        actor: context.actor,
        operation: context.operation,
        target_type: TARGET_DEAD_LETTER,
        target_id: context.target_id,
        route_or_command: context.route,
        request_id: context.request_id,
        idempotency_key: None,
        status,
        error_summary,
        shard_id: context.shard_id,
        source: context.source,
    };
    audit::insert_audit(&mut conn, &ar)
        .await
        .map(|_| ())
        .map_err(map_error)
}

pub(super) fn dlq_form_redirect(return_to: Option<&str>, flash: &str) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    axum::response::Redirect::to(&dlq_redirect_location(return_to, flash)).into_response()
}

fn dlq_redirect_location(return_to: Option<&str>, flash: &str) -> String {
    let base = return_to
        .map(str::trim)
        .and_then(safe_dlq_redirect_base)
        .unwrap_or_else(|| "../ui/dead-letters".to_string());
    let separator = if base.contains('?') { '&' } else { '?' };
    format!("{base}{separator}flash={}", url_encode_for_redirect(flash))
}

fn safe_dlq_redirect_base(value: &str) -> Option<String> {
    if is_dead_letter_ui_return_path(value, "../ui/dead-letters")
        || is_dead_letter_ui_return_path(value, "/api/harvest/ui/dead-letters")
    {
        Some(value.to_string())
    } else if is_dead_letter_ui_return_path(value, "ui/dead-letters") {
        Some(format!("../{value}"))
    } else {
        None
    }
}

fn is_dead_letter_ui_return_path(value: &str, prefix: &str) -> bool {
    match value.strip_prefix(prefix) {
        Some("") => true,
        Some(rest) => rest.starts_with('?'),
        None => false,
    }
}

fn url_encode_for_redirect(input: &str) -> String {
    let mut out = String::new();
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

#[cfg(test)]
mod dlq_spread_body_tests {
    use super::*;

    #[test]
    fn redrive_body_carries_spread_secs() {
        let body: RedriveApiBody =
            serde_json::from_str(r#"{"queue":"q","spread_secs":90}"#).expect("valid body");
        assert_eq!(body.into_request().filter.spread_secs, Some(90));
    }

    #[test]
    fn bulk_replay_body_carries_spread_secs() {
        let body = br#"{"queue_name":"q","spread_secs":90}"#;
        assert_eq!(replay_spread_secs(body).expect("valid body"), Some(90));
        assert_eq!(
            replay_spread_secs(br#"{"queue_name":"q"}"#).expect("valid"),
            None
        );
        assert!(replay_spread_secs(br#"{"spread_secs":"soon"}"#).is_err());
    }

    #[test]
    fn the_shared_bulk_body_leaves_spread_secs_to_replay() {
        // Discard shares this body, so it never sets `spread_secs`.
        let body: BulkDlqApiBody =
            serde_json::from_str(r#"{"queue_name":"q","spread_secs":90}"#).expect("valid body");
        let selector = body.into_selector().expect("valid selector");
        assert_eq!(selector.filter.spread_secs, None);
    }

    #[test]
    fn bulk_replay_form_carries_spread_secs() {
        let parsed = parse_bulk_dlq_form(b"queue_name=q&spread_secs=90").expect("valid form");
        assert_eq!(parsed.selector.filter.spread_secs, Some(90));
    }

    #[test]
    fn spread_secs_is_absent_by_default() {
        let body: RedriveApiBody = serde_json::from_str(r#"{"queue":"q"}"#).expect("valid body");
        assert_eq!(body.into_request().filter.spread_secs, None);
    }
}
