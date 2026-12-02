//! Workflow list, summary, count and registered-workflow routes.

use super::children::{encode_workflow_list_cursor_raw, parse_workflow_cursor};
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::list_filters::{
    CmpOp, DEFAULT_WORKFLOW_LIMIT, KNOWN_WORKFLOW_STATES, MAX_WORKFLOW_LIMIT, SearchAttrPredicate,
    WorkflowFilters, WorkflowListPage, WorkflowSortOrder,
};
use super::list_query::{fanout_list_json, load_workflows_from_shards};
use super::stalled_bloat::{
    load_history_bloat_workflows_from_shards, load_stalled_workflows_from_shards,
};
use super::state::HarvestApiState;
use super::workflow_detail::StalledWorkflowRow;
use crate::usage::{self, UsageParams, UsageResponse};
use crate::visibility_query::{JsonText, number_json};
use crate::workflow_count::{self, WorkflowCountParams, WorkflowCountResponse};
use autumn_harvest::models::ExecutionSummary;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::Serialize;
use serde_json::Value;

pub(super) async fn list_workflows(
    Extension(api_state): Extension<HarvestApiState>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Result<axum::response::Response, AutumnError> {
    use axum::response::IntoResponse as _;
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let filters = parse_workflow_filters(&pairs)?;
    // PR #1139: `no_progress_minutes` (stalled-workflow discovery, issue #486)
    // and `history_bloat_min_events` (history-bloat discovery, issue #704) are
    // mutually exclusive discovery paths. Each sorts by a different value
    // (staleness vs. current history size) that the other loader ignores.
    // Letting one win would silently drop the other filter. Reject the
    // combination with a clear `400`, as the pagination combo below does
    // (AC7: never a silent, mis-filtered page).
    if filters.no_progress_minutes.is_some() && filters.history_bloat_min_events.is_some() {
        return Err(AutumnError::bad_request_msg(
            "no_progress_minutes and history_bloat_min_events are two separate discovery paths \
             (stalled-workflow vs. history-bloat) and cannot be combined in one request",
        ));
    }
    if filters.no_progress_minutes.is_some() {
        // Stalled-workflow discovery (issue #486). The happy path returns a
        // bare array, with no cursor pagination. An unreachable shard (issue
        // #756) degrades it to the `{ workflows, status, unavailable_shards }`
        // envelope instead of a `500`.
        let page = load_stalled_workflows_from_shards(&api_state, &filters).await?;
        return Ok(fanout_list_json(
            "workflows",
            page.rows,
            page.status,
            &page.unavailable_shards,
        )?
        .into_response());
    }
    if filters.history_bloat_min_events.is_some() {
        // Early-warning discovery for history bloat (issue #704, AC1). A
        // dedicated non-terminal-only path, sorted by size; see
        // `load_history_bloat_workflows`. It is a separate param from
        // `min_history_events` (issue #493), so that filter still composes with
        // `state=`/pagination; see `WorkflowFilters::min_history_events`.
        // The sort value is computed, with no keyset column. So cursor
        // pagination fails up front with a clear `400`, never a silent,
        // wrongly-ordered page (AC7).
        if filters.paginated {
            return Err(AutumnError::bad_request_msg(
                "history_bloat_min_events is not supported together with cursor/page_size/order \
                 pagination; results are sorted by current history size, which has no keyset \
                 cursor",
            ));
        }
        let page = load_history_bloat_workflows_from_shards(&api_state, &filters).await?;
        return Ok(fanout_list_json(
            "workflows",
            page.rows,
            page.status,
            &page.unavailable_shards,
        )?
        .into_response());
    }
    let page = load_workflows_from_shards(&api_state, &filters).await?;
    let rows: Vec<StalledWorkflowRow> = page
        .executions
        .into_iter()
        .map(StalledWorkflowRow::from)
        .collect();
    if filters.paginated {
        // Opt-in envelope: callers that passed cursor/page_size/order get the
        // paginated response shape { workflows, next_cursor }. The partial-
        // availability fields (issue #756) are additive here — the object
        // already exists — so they are always present (empty on the happy path).
        Ok(Json(WorkflowListPage {
            workflows: rows,
            next_cursor: page.next_cursor,
            status: page.status,
            unavailable_shards: page.unavailable_shards,
        })
        .into_response())
    } else {
        // Legacy default: bare array on the happy path (byte-for-byte unchanged,
        // AC3); the `{ workflows, status, unavailable_shards }` envelope only on
        // shard degradation (issue #756, AC1/AC2).
        Ok(
            fanout_list_json("workflows", rows, page.status, &page.unavailable_shards)?
                .into_response(),
        )
    }
}

// ── Issue #752: tiered/summary retention list route ──────────────────────────

const DEFAULT_SUMMARY_LIMIT: i64 = 50;
const MAX_SUMMARY_LIMIT: i64 = 500;

/// Parsed query params for `GET /workflows/summaries` (issue #752).
///
/// Mirrors the `GET /workflows` filter vocabulary against the summary tier:
/// `workflow_name`, `workflow_id`, `state`, a completed-time range and
/// `search_attr` containment. It uses the same keyset-cursor pagination
/// (issue #498), keyed on `(completed_at, execution_id)`.
#[derive(Debug, Default, Clone)]
pub struct SummaryListFilters {
    pub(crate) limit: i64,
    pub(crate) states: Vec<String>,
    pub(crate) workflow_name: Option<String>,
    pub(crate) workflow_id: Option<String>,
    pub(crate) search_attrs: Vec<Value>,
    pub(crate) completed_after: Option<jiff::Timestamp>,
    pub(crate) completed_before: Option<jiff::Timestamp>,
    pub(crate) cursor: Option<(jiff::Timestamp, uuid::Uuid)>,
    /// Sort direction (issue #752, AC4 — parity with `GET /workflows`). Defaults
    /// to `Desc` (newest-first).
    pub(crate) order: WorkflowSortOrder,
}

/// Parse `GET /workflows/summaries` query params (issue #752).
///
/// Malformed params return `400` with a JSON error body (never `500`, never a
/// silent empty match). `limit` clamps to `[1, MAX_SUMMARY_LIMIT]` (default
/// [`DEFAULT_SUMMARY_LIMIT`]); unknown params are ignored so future additions
/// stay non-breaking.
pub fn parse_summary_filters(
    pairs: &[(String, String)],
) -> Result<SummaryListFilters, AutumnError> {
    let mut limit_raw: Option<i64> = None;
    let mut filters = SummaryListFilters::default();

    for (key, value) in pairs {
        match key.as_str() {
            "limit" | "page_size" => {
                let parsed = value.trim().parse::<i64>().map_err(|_| {
                    AutumnError::bad_request_msg(format!("invalid {key} '{value}'"))
                })?;
                limit_raw = Some(parsed);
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
                    if !filters.states.contains(&owned) {
                        filters.states.push(owned);
                    }
                }
            }
            "workflow_name" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.workflow_name = Some(trimmed.to_string());
                }
            }
            "workflow_id" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.workflow_id = Some(trimmed.to_string());
                }
            }
            "search_attr" => {
                let (raw_key, raw_val) = value.split_once(':').ok_or_else(|| {
                    AutumnError::bad_request_msg(format!(
                        "invalid search_attr '{value}'; expected 'key:value'"
                    ))
                })?;
                let attr_key = raw_key.trim();
                if attr_key.is_empty() {
                    return Err(AutumnError::bad_request_msg(format!(
                        "search_attr '{value}' is missing a key"
                    )));
                }
                let mut object = serde_json::Map::with_capacity(1);
                object.insert(attr_key.to_string(), Value::String(raw_val.to_string()));
                filters.search_attrs.push(Value::Object(object));
            }
            "completed_after" => {
                let dt = autumn_harvest::time::parse::rfc3339(value.trim())
                    .map_err(|_| {
                        AutumnError::bad_request_msg(format!(
                            "invalid completed_after '{value}'; expected RFC 3339 (e.g. 2026-01-01T00:00:00Z)"
                        ))
                    })?;
                filters.completed_after = Some(dt);
            }
            "completed_before" => {
                let dt = autumn_harvest::time::parse::rfc3339(value.trim())
                    .map_err(|_| {
                        AutumnError::bad_request_msg(format!(
                            "invalid completed_before '{value}'; expected RFC 3339 (e.g. 2026-01-01T00:00:00Z)"
                        ))
                    })?;
                filters.completed_before = Some(dt);
            }
            "cursor" => {
                // Reuse the `<rfc3339>|<uuid>` opaque cursor format (issue #498);
                // here the timestamp is `completed_at` rather than `created_at`.
                let decoded = parse_workflow_cursor(value.trim())?;
                filters.cursor = Some((decoded.created_at, decoded.exec_id));
            }
            "order" => {
                // AC4 parity with `GET /workflows`: accept only `asc`/`desc`,
                // 400 on anything else (never a silent fallback to desc).
                filters.order = match value.trim().to_ascii_lowercase().as_str() {
                    "asc" => WorkflowSortOrder::Asc,
                    "desc" => WorkflowSortOrder::Desc,
                    other => {
                        return Err(AutumnError::bad_request_msg(format!(
                            "invalid order '{other}'; expected 'asc' or 'desc'"
                        )));
                    }
                };
            }
            _ => {
                // Ignore unknown query parameters so future additions stay non-breaking.
            }
        }
    }

    let limit = limit_raw
        .unwrap_or(DEFAULT_SUMMARY_LIMIT)
        .clamp(1, MAX_SUMMARY_LIMIT);
    filters.limit = limit;
    Ok(filters)
}

/// One row of `GET /workflows/summaries` (issue #752).
///
/// Flattens the [`ExecutionSummary`] columns and adds `summarized: true` +
/// `history_available: false` so a summary is unambiguously distinguishable
/// from a live execution returned by `GET /workflows` (AC4).
#[derive(Debug, Serialize)]
pub struct SummaryListItem {
    #[serde(flatten)]
    pub(crate) summary: ExecutionSummary,
    /// Always `true` — this row is a retention-demoted summary, not a live run.
    pub(crate) summarized: bool,
    /// Always `false` — the full event history was deleted; only the summary
    /// remains.
    pub(crate) history_available: bool,
}

/// Response envelope for `GET /workflows/summaries` (issue #752), mirroring the
/// paginated `GET /workflows` shape `{ ..., next_cursor }`.
#[derive(Debug, Serialize)]
pub struct SummaryListPage {
    pub(crate) summaries: Vec<SummaryListItem>,
    pub(crate) next_cursor: Option<String>,
}

/// `GET /workflows/summaries` — list retention-demoted execution summaries
/// (issue #752). Admin-guarded (summaries can carry retained/redacted
/// payloads).
///
/// Cross-shard fan-out + merge with the same `(completed_at DESC,
/// execution_id DESC)` keyset ordering and opaque cursor as `GET /workflows`
/// (issue #498). Each item carries `summarized: true` / `history_available:
/// false` so a summary is never mistaken for a live execution.
pub(super) async fn list_workflow_summaries(
    Extension(api_state): Extension<HarvestApiState>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Result<Json<SummaryListPage>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let filters = parse_summary_filters(&pairs)?;
    let (summaries, next_cursor) = load_summaries_from_shards(&api_state, &filters).await?;
    let items: Vec<SummaryListItem> = summaries
        .into_iter()
        .map(|summary| SummaryListItem {
            summary,
            summarized: true,
            history_available: false,
        })
        .collect();
    Ok(Json(SummaryListPage {
        summaries: items,
        next_cursor,
    }))
}

/// Load execution summaries from every shard with keyset pagination (issue
/// #752), mirroring `load_workflows_from_shards`.
///
/// Each shard is over-fetched by one probe row; after the cross-shard merge and
/// truncation a `next_cursor` is derived from the last kept row. An unreachable
/// shard hard-fails the call (matching `GET /workflows`).
async fn load_summaries_from_shards(
    api_state: &HarvestApiState,
    filters: &SummaryListFilters,
) -> Result<(Vec<ExecutionSummary>, Option<String>), AutumnError> {
    use autumn_harvest::retention::{SummaryQuery, list_execution_summaries};

    let pool = api_state.storage_pool().map_err(map_error)?;
    let ascending = filters.order == WorkflowSortOrder::Asc;
    let query = SummaryQuery {
        workflow_name: filters.workflow_name.clone(),
        workflow_id: filters.workflow_id.clone(),
        states: filters.states.clone(),
        completed_after: filters.completed_after,
        completed_before: filters.completed_before,
        search_attrs: filters.search_attrs.clone(),
        cursor: filters.cursor,
        ascending,
    };
    // Over-fetch one extra row per shard so the merge can detect a next page.
    let probe_limit = filters.limit.saturating_add(1);

    let mut rows: Vec<ExecutionSummary> = Vec::new();
    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let mut shard_rows = list_execution_summaries(&mut conn, &query, probe_limit)
            .await
            .map_err(map_error)?;
        rows.append(&mut shard_rows);
    }

    // Total order in the requested direction; tie-break on execution_id for
    // stability across the cross-shard merge.
    if ascending {
        rows.sort_by(|left, right| {
            left.completed_at
                .cmp(&right.completed_at)
                .then_with(|| left.execution_id.cmp(&right.execution_id))
        });
    } else {
        rows.sort_by(|left, right| {
            right
                .completed_at
                .cmp(&left.completed_at)
                .then_with(|| right.execution_id.cmp(&left.execution_id))
        });
    }

    let limit = usize::try_from(filters.limit).unwrap_or(usize::MAX);
    let next_cursor = if limit > 0 && rows.len() > limit {
        let last_kept = &rows[limit - 1];
        let cursor =
            encode_workflow_list_cursor_raw(&last_kept.completed_at, &last_kept.execution_id);
        rows.truncate(limit);
        Some(cursor)
    } else {
        None
    };

    Ok((rows, next_cursor))
}

/// `GET /workflows/count` — grouped execution-count fleet snapshot (issue #544).
///
/// Groups `harvest_workflow_executions` rows by `state` and/or `workflow_name`
/// (default: `state`) with a real per-shard SQL `GROUP BY … COUNT(*)`, summed
/// across shards in-process. Optional filters (`workflow_name`, `state`,
/// `started_after`, `started_before`) mirror `GET /workflows` where cheap.
///
/// This is an eventually-consistent point-in-time snapshot: it reflects
/// committed `harvest_workflow_executions.state` at query time and carries no
/// replay or ordering guarantee under concurrent writes. An unreachable shard
/// is named in `unavailable_shards` rather than failing the call wholesale.
pub(super) async fn count_workflows(
    Extension(api_state): Extension<HarvestApiState>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Result<Json<WorkflowCountResponse>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let params = WorkflowCountParams::from_query_pairs(&pairs, KNOWN_WORKFLOW_STATES)
        .map_err(AutumnError::bad_request_msg)?;
    Ok(Json(
        workflow_count::build_workflow_count_report(&api_state, params).await,
    ))
}

/// `GET /admin/usage` — historical per-tenant/per-workflow usage report (issue #596).
///
/// The historical companion to the point-in-time `GET /admin/concurrency`
/// endpoint. It aggregates durable data (`harvest_workflow_executions` and
/// `harvest_events`) over a required `[from, to]` window, fanned out across
/// every shard. It groups by `workflow_name` (default) or by a
/// `search_attr:<key>` tenant key. An unreachable shard is named in
/// `unavailable_shards` rather than failing the call wholesale.
pub(super) async fn usage_report(
    Extension(api_state): Extension<HarvestApiState>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Result<Json<UsageResponse>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let ceiling = api_state.usage_window_ceiling();
    let params = UsageParams::from_query_pairs(&pairs, jiff::Timestamp::now(), ceiling)
        .map_err(AutumnError::bad_request_msg)?;
    let response = usage::build_usage_report(&api_state, params)
        .await
        .map_err(|e| {
            AutumnError::bad_request_msg(e.to_string()).with_status(StatusCode::PAYLOAD_TOO_LARGE)
        })?;
    Ok(Json(response))
}

/// `GET /workflows/registered` — list all registered workflow types with
/// their optional JSON Schema, description, and type information (issue #373).
///
/// Returns an array of [`RegisteredWorkflowRecord`] objects sorted by name.
/// Workflows that have not opted into schema publishing return `null` for
/// `input_schema`, `output_schema`, and `error_schema`.
pub(super) async fn list_registered_workflows(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Vec<autumn_harvest::info::RegisteredWorkflowRecord>>, AutumnError> {
    let runtime = api_state.runtime()?;
    let mut records: Vec<_> = runtime
        .registry
        .workflows
        .values()
        .map(autumn_harvest::info::RegisteredWorkflowRecord::from_info)
        .collect();
    records.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(Json(records))
}

/// `GET /workflows/registered/{name}/schema` — return the schema record for a
/// single registered workflow type (issue #373).
///
/// Returns `200` with the [`RegisteredWorkflowRecord`] when the workflow is
/// known, or `404` when the name is not registered.
pub(super) async fn get_registered_workflow_schema(
    Extension(api_state): Extension<HarvestApiState>,
    Path(name): Path<String>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => return map_error(e).into_response(),
    };
    runtime.registry.workflows.get(&name).map_or_else(
        || {
            AutumnError::not_found_msg(format!("workflow '{name}' is not registered"))
                .into_response()
        },
        |info| {
            Json(autumn_harvest::info::RegisteredWorkflowRecord::from_info(
                info,
            ))
            .into_response()
        },
    )
}

/// `GET /workflows/registered/{name}/interface`: a registered workflow type's
/// signal, query and update handlers (issue #610).
///
/// Each handler carries an optional argument/response JSON Schema and
/// description. Returns `200` with a [`WorkflowInterfaceRecord`], or `404`
/// when the workflow name is not registered. The `signals`/`queries`/`updates`
/// arrays are each sorted by handler name, so the response is deterministic.
/// A handler without a published schema omits `arg_schema`/`response_schema`/
/// `description`.
///
/// [`WorkflowInterfaceRecord`]: autumn_harvest::WorkflowInterfaceRecord
pub(super) async fn get_registered_workflow_interface(
    Extension(api_state): Extension<HarvestApiState>,
    Path(name): Path<String>,
) -> axum::response::Response {
    use autumn_harvest::InterfaceHandlerRecord;
    use axum::response::IntoResponse as _;

    let runtime = match api_state.runtime() {
        Ok(r) => r,
        Err(e) => return map_error(e).into_response(),
    };

    if !runtime.registry.workflows.contains_key(&name) {
        return AutumnError::not_found_msg(format!("workflow '{name}' is not registered"))
            .into_response();
    }

    let mut signals: Vec<InterfaceHandlerRecord> = runtime
        .registry
        .signal_handlers
        .iter()
        .filter(|h| h.workflow == name)
        .map(InterfaceHandlerRecord::from_signal)
        .collect();
    signals.sort_by(|a, b| a.name.cmp(&b.name));

    let mut queries: Vec<InterfaceHandlerRecord> = runtime
        .registry
        .query_handlers
        .iter()
        .filter(|h| h.workflow == name)
        .map(InterfaceHandlerRecord::from_query)
        .collect();
    queries.sort_by(|a, b| a.name.cmp(&b.name));

    let mut updates: Vec<InterfaceHandlerRecord> = runtime
        .registry
        .update_handlers
        .iter()
        .filter(|h| h.workflow == name)
        .map(InterfaceHandlerRecord::from_update)
        .collect();
    updates.sort_by(|a, b| a.name.cmp(&b.name));

    Json(autumn_harvest::WorkflowInterfaceRecord {
        signals,
        queries,
        updates,
    })
    .into_response()
}

/// Build a `400 Bad Request` response for an interaction payload that failed
/// its published `arg_schema` (issue #610).
///
/// Mirrors the `POST /workflows/{name}/start` input-validation response shape
/// (issue #373): `{ "error": "...", "violations": [{ "message", "field_path" }] }`
/// where each `field_path` is a JSON Pointer (RFC 6901). Used by the signal,
/// signal-with-start, and update HTTP entry points to reject a structurally
/// invalid payload *before* it is durably enqueued.
pub(super) fn schema_validation_response(
    error: &'static str,
    violations: Vec<autumn_harvest::info::SchemaViolation>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    #[derive(serde::Serialize)]
    struct Body {
        error: &'static str,
        violations: Vec<autumn_harvest::info::SchemaViolation>,
    }
    (
        axum::http::StatusCode::BAD_REQUEST,
        Json(Body { error, violations }),
    )
        .into_response()
}

/// Coerce a raw predicate token to a typed JSON scalar (issue #506).
///
/// A token that parses as a number becomes a number with all its digits. The
/// exact literals `true`/`false` become a `Bool`. Everything else stays a
/// `String`. This typed-coercion rule lets `eq`/`ne`/`in` compare against the
/// stored JSONB value by type. So `amount:eq:100` matches numeric `100`, not
/// the string `"100"`.
pub fn coerce_scalar(raw: &str) -> JsonText {
    // A number keeps every digit. One leading `+`, as in `+5`, is allowed.
    // A second sign, as in `+-5`, makes the token a string.
    let digits = match raw.strip_prefix('+') {
        Some(rest) if rest.starts_with(['+', '-']) => None,
        Some(rest) => Some(rest),
        None => Some(raw),
    };
    if let Some(number) = digits.and_then(number_json) {
        return number;
    }
    match raw {
        "true" => Value::Bool(true),
        "false" => Value::Bool(false),
        other => Value::String(other.to_string()),
    }
    .into()
}

/// Parse a single `search_attr_filter=key:op:value` query value into a typed
/// predicate (issue #506).
///
/// Format: `key:op[:value]`. The value is the `splitn(3, ':')` remainder so it
/// may itself contain `:` (RFC 3339 timestamps) and `,` (set members). Only
/// top-level keys are supported — a `.`-path is rejected. All error paths return
/// a `400` that names the offending input.
pub fn parse_search_attr_filter(raw: &str) -> Result<SearchAttrPredicate, AutumnError> {
    let mut parts = raw.splitn(3, ':');
    let key = parts.next().unwrap_or("").trim();
    let op = parts.next().map(str::trim);
    let value = parts.next();

    if key.is_empty() {
        return Err(AutumnError::bad_request_msg(format!(
            "search_attr_filter '{raw}' is missing a key"
        )));
    }
    if key.contains('.') {
        return Err(AutumnError::bad_request_msg(format!(
            "search_attr_filter '{raw}': nested path expressions are not supported; \
             only top-level search-attribute keys may be filtered"
        )));
    }
    let Some(op) = op else {
        return Err(AutumnError::bad_request_msg(format!(
            "search_attr_filter '{raw}'; expected 'key:op:value' \
             (op ∈ eq, ne, gt, gte, lt, lte, in, exists)"
        )));
    };

    // Helper: a value is required for every op except `exists`.
    let require_value = |raw: &str, op: &str| -> Result<String, AutumnError> {
        value.map_or_else(
            || {
                Err(AutumnError::bad_request_msg(format!(
                    "search_attr_filter '{raw}': operator '{op}' requires a value"
                )))
            },
            |v| Ok(v.to_string()),
        )
    };

    let cmp = |op_name: &str, op: CmpOp| -> Result<SearchAttrPredicate, AutumnError> {
        let v = require_value(raw, op_name)?;
        let trimmed = v.trim();
        // Validate a finite number, so a bad value fails fast with 400 and not
        // as a runtime `::numeric` cast error. Keep the original trimmed text:
        // SQL casts it `::numeric`, which keeps full precision for integers
        // beyond the 2^53 mantissa of f64.
        let parsed = trimmed.parse::<f64>().map_err(|_| {
            AutumnError::bad_request_msg(format!(
                "search_attr_filter '{raw}': operator '{op_name}' requires a numeric value, got '{v}'"
            ))
        })?;
        if !parsed.is_finite() {
            return Err(AutumnError::bad_request_msg(format!(
                "search_attr_filter '{raw}': operator '{op_name}' requires a finite numeric value, got '{v}'"
            )));
        }
        Ok(SearchAttrPredicate::Cmp {
            key: key.to_string(),
            op,
            value: trimmed.to_string(),
        })
    };

    match op {
        // Trim the value before coercion so whitespace cannot silently flip the
        // inferred type (matches the `in`/comparison ops, issue #506 review).
        "eq" => Ok(SearchAttrPredicate::Eq {
            key: key.to_string(),
            value: coerce_scalar(require_value(raw, "eq")?.trim()),
        }),
        "ne" => Ok(SearchAttrPredicate::Ne {
            key: key.to_string(),
            value: coerce_scalar(require_value(raw, "ne")?.trim()),
        }),
        "gt" => cmp("gt", CmpOp::Gt),
        "gte" => cmp("gte", CmpOp::Gte),
        "lt" => cmp("lt", CmpOp::Lt),
        "lte" => cmp("lte", CmpOp::Lte),
        "in" => {
            let v = require_value(raw, "in")?;
            let values: Vec<JsonText> = v
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(coerce_scalar)
                .collect();
            if values.is_empty() {
                return Err(AutumnError::bad_request_msg(format!(
                    "search_attr_filter '{raw}': operator 'in' requires a non-empty comma-separated list"
                )));
            }
            Ok(SearchAttrPredicate::In {
                key: key.to_string(),
                values,
            })
        }
        "exists" => {
            if value.is_some() {
                return Err(AutumnError::bad_request_msg(format!(
                    "search_attr_filter '{raw}': operator 'exists' takes no value"
                )));
            }
            Ok(SearchAttrPredicate::Exists {
                key: key.to_string(),
            })
        }
        other => Err(AutumnError::bad_request_msg(format!(
            "search_attr_filter '{raw}': unknown operator '{other}'; \
             expected one of eq, ne, gt, gte, lt, lte, in, exists"
        ))),
    }
}

/// Parse the management-API query string into a `WorkflowFilters`.
///
/// State values are comma-separated (or repeated `state=`) and validated
/// against `KNOWN_WORKFLOW_STATES`. `search_attr=` values must be `key:value`
/// and are repeatable; each entry contributes a separate JSONB containment
/// predicate so repeats narrow rather than widen. `search_attr_filter=` values
/// are typed comparison/set predicates (issue #506), also repeatable and
/// combined with `AND`.
#[allow(clippy::too_many_lines)]
pub fn parse_workflow_filters(pairs: &[(String, String)]) -> Result<WorkflowFilters, AutumnError> {
    let mut limit_raw: Option<i64> = None;
    let mut page_size_raw: Option<i64> = None;
    let mut filters = WorkflowFilters::default();

    for (key, value) in pairs {
        match key.as_str() {
            "limit" => {
                let parsed = value.parse::<i64>().map_err(|_| {
                    AutumnError::bad_request_msg(format!("invalid limit '{value}'"))
                })?;
                limit_raw = Some(parsed);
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
                    if !filters.states.contains(&owned) {
                        filters.states.push(owned);
                    }
                }
            }
            "workflow_name" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.workflow_name = Some(trimmed.to_string());
                }
            }
            "owner" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.owner = Some(trimmed.to_string());
                }
            }
            "severity" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.severity = Some(trimmed.to_string());
                }
            }
            "search_attr" => {
                let (raw_key, raw_val) = value.split_once(':').ok_or_else(|| {
                    AutumnError::bad_request_msg(format!(
                        "invalid search_attr '{value}'; expected 'key:value'"
                    ))
                })?;
                let attr_key = raw_key.trim();
                if attr_key.is_empty() {
                    return Err(AutumnError::bad_request_msg(format!(
                        "search_attr '{value}' is missing a key"
                    )));
                }
                let mut object = serde_json::Map::with_capacity(1);
                object.insert(attr_key.to_string(), Value::String(raw_val.to_string()));
                filters.search_attrs.push(Value::Object(object));
            }
            // Issue #506: typed comparison/set predicates. Repeatable; ANDed.
            "search_attr_filter" => {
                let predicate = parse_search_attr_filter(value)?;
                filters.search_attr_predicates.push(predicate);
            }
            "filter" => {
                // An empty value is absent, the same as `state=` or `owner=`.
                if value.trim().is_empty() {
                    continue;
                }
                // The index rule reads all values together, after the loop.
                let expr = crate::visibility_query::parse_unanchored(value).map_err(|message| {
                    AutumnError::bad_request_msg(format!("invalid filter: {message}"))
                })?;
                // The predicate limit applies to the request, not to each value.
                let total = filters
                    .filter
                    .iter()
                    .chain(std::iter::once(&expr))
                    .map(crate::visibility_query::predicate_count)
                    .sum::<usize>();
                if total > crate::visibility_query::MAX_PREDICATES {
                    return Err(AutumnError::bad_request_msg(format!(
                        "invalid filter: the filter values hold more than {} predicates",
                        crate::visibility_query::MAX_PREDICATES
                    )));
                }
                filters.filter.push(expr);
            }
            "failure_cause" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.failure_cause = Some(trimmed.to_string());
                }
            }
            "no_progress_minutes" => {
                let parsed = value.parse::<i64>().map_err(|_| {
                    AutumnError::bad_request_msg(format!(
                        "invalid no_progress_minutes '{value}'; expected a positive integer"
                    ))
                })?;
                if parsed < 1 {
                    return Err(AutumnError::bad_request_msg(
                        "no_progress_minutes must be >= 1".to_string(),
                    ));
                }
                filters.no_progress_minutes = Some(parsed);
            }
            "include_sleeping" => {
                filters.include_sleeping = value.trim().eq_ignore_ascii_case("true");
            }
            "sla_breached" => {
                filters.sla_breached = value.trim().eq_ignore_ascii_case("true");
            }
            "nd_blocked" => {
                filters.nd_blocked = value.trim().eq_ignore_ascii_case("true");
            }
            "legal_hold" => {
                filters.legal_hold = value.trim().eq_ignore_ascii_case("true");
            }
            "start_source" => {
                // Issue #740: bounded provenance filter. Accept any known
                // `StartSource` variant or the literal "unknown" (matches
                // NULL / pre-upgrade rows). A blank/whitespace-only value is
                // treated as absent (no filter), matching the state/workflow_name/
                // owner siblings. A non-empty *invalid* value is rejected with a
                // 400 (never a silent empty match, never a 500). `from_str` maps
                // unrecognized input to `Unknown`, so a non-"unknown" value
                // that parses to `Unknown` is an invalid source string.
                let trimmed = value.trim().to_ascii_lowercase();
                if !trimmed.is_empty() {
                    let parsed = autumn_harvest::StartSource::from_str(&trimmed);
                    if parsed == autumn_harvest::StartSource::Unknown && trimmed != "unknown" {
                        return Err(AutumnError::bad_request_msg(format!(
                            "invalid start_source '{trimmed}'; expected a known source or 'unknown'"
                        )));
                    }
                    filters.start_source = Some(trimmed);
                }
            }
            "min_history_events" => {
                let parsed = value.trim().parse::<u64>().map_err(|_| {
                    AutumnError::bad_request_msg(format!(
                        "invalid min_history_events '{value}'; expected a non-negative integer"
                    ))
                })?;
                filters.min_history_events = Some(parsed);
            }
            "history_bloat_min_events" => {
                // Issue #704, AC1/AC7: deliberately a distinct query param from
                // `min_history_events` above (issue #493) — see the field doc
                // comment on `WorkflowFilters::history_bloat_min_events`.
                let parsed = value.trim().parse::<u64>().map_err(|_| {
                    AutumnError::bad_request_msg(format!(
                        "invalid history_bloat_min_events '{value}'; expected a non-negative integer"
                    ))
                })?;
                filters.history_bloat_min_events = Some(parsed);
            }
            // ── Issue #498: time-range, prefix, and pagination params ────────
            "started_after" => {
                let dt = autumn_harvest::time::parse::rfc3339(value.trim())
                    .map_err(|_| {
                        AutumnError::bad_request_msg(format!(
                            "invalid started_after '{value}'; expected RFC 3339 (e.g. 2026-01-01T00:00:00Z)"
                        ))
                    })?;
                filters.started_after = Some(dt);
            }
            "started_before" => {
                let dt = autumn_harvest::time::parse::rfc3339(value.trim())
                    .map_err(|_| {
                        AutumnError::bad_request_msg(format!(
                            "invalid started_before '{value}'; expected RFC 3339 (e.g. 2026-01-01T00:00:00Z)"
                        ))
                    })?;
                filters.started_before = Some(dt);
            }
            "exec_id_prefix" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    filters.exec_id_prefix = Some(trimmed.to_string());
                }
            }
            "order" => {
                filters.order = match value.trim().to_ascii_lowercase().as_str() {
                    "asc" => WorkflowSortOrder::Asc,
                    "desc" => WorkflowSortOrder::Desc,
                    other => {
                        return Err(AutumnError::bad_request_msg(format!(
                            "invalid order '{other}'; expected 'asc' or 'desc'"
                        )));
                    }
                };
                filters.paginated = true;
            }
            "page_size" => {
                let parsed = value.trim().parse::<i64>().map_err(|_| {
                    AutumnError::bad_request_msg(format!(
                        "invalid page_size '{value}'; expected a positive integer"
                    ))
                })?;
                // Tracked separately from `limit` so `page_size` always wins
                // regardless of query-parameter order (issue #498 review).
                page_size_raw = Some(parsed);
                filters.paginated = true;
            }
            "cursor" => {
                let decoded = parse_workflow_cursor(value.trim())?;
                filters.cursor = Some(decoded);
                filters.paginated = true;
            }
            _ => {
                // Ignore unknown query parameters so future additions stay non-breaking.
            }
        }
    }

    crate::visibility_query::check_anchor(&filters.filter)
        .map_err(|message| AutumnError::bad_request_msg(format!("invalid filter: {message}")))?;

    // `page_size` overrides `limit` whenever it is present, whatever the
    // order of the two parameters in the query string.
    let limit = page_size_raw
        .or(limit_raw)
        .unwrap_or(DEFAULT_WORKFLOW_LIMIT)
        .clamp(1, MAX_WORKFLOW_LIMIT);
    Ok(filters.with_limit(limit))
}
