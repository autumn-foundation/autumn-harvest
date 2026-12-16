//! The workflow list handler and the query field parsers.

use super::DEFAULT_PAGE_SIZE;
use super::MAX_PAGE_SIZE;
use super::forms::WorkflowListParams;
use super::workflow_list_render::render_workflow_list;
use crate::api::HarvestApiState;
use crate::api::WorkflowFilters;
use crate::api::load_workflows_from_shards;
use autumn_web::error::AutumnError;
use autumn_web::extract::Query;
use autumn_web::reexports::axum;
use axum::Extension;
use axum::response::IntoResponse as _;
use jiff::Timestamp;
use maud::Markup;
use serde_json::Value;

#[allow(clippy::too_many_lines)]
pub(super) async fn list_workflows_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Query(params): Query<WorkflowListParams>,
) -> Result<Markup, AutumnError> {
    // Issue: `page`/`limit` were still typed `Option<i64>` directly on this
    // struct — the two fields left over after #1333 fixed every other
    // filter here. A non-numeric value on either aborted the whole page
    // with a bare, unstyled 400. That 400 landed before the filter form or
    // any workflow row rendered. It discarded every filter the operator
    // had entered. `parse_page_query_field`/`parse_limit_query_field`
    // degrade to a default and report the bad value inline instead, the
    // same "one field costs, not the page" contract as
    // `parse_started_bound`.
    let (limit, limit_raw, limit_error) =
        parse_limit_query_field(params.limit.as_deref(), DEFAULT_PAGE_SIZE);
    let (page, _page_raw, page_error) = parse_page_query_field(params.page.as_deref());
    let offset = page.saturating_mul(limit);

    let state_filter = params
        .state
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);

    let workflow_name_filter = params
        .workflow_name
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);

    let search_attr_key = params
        .search_attr_key
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let search_attr_value = params
        .search_attr_value
        .as_deref()
        .map(str::to_string)
        .unwrap_or_default();
    // Only enforce the search_attr predicate when the user supplied a key.
    // The value may legitimately be the empty string.
    let search_attr_pair = search_attr_key
        .as_ref()
        .map(|key| (key.clone(), search_attr_value.clone()));

    // PR #1333: a malformed started_after/started_before used to `?`-abort
    // the whole page (bare 400, no HTML) before the filter form rendered.
    // That discarded every other filter the operator had entered.
    // `parse_started_bound` instead degrades to "filter not applied". It hands
    // back the raw text plus an error to redisplay inline. So a typo costs one
    // field, not the page.
    let (started_after, started_after_raw, started_after_error) =
        parse_started_bound(params.started_after.as_deref(), "started_after");
    let (started_before, started_before_raw, started_before_error) =
        parse_started_bound(params.started_before.as_deref(), "started_before");
    let exec_id_search = params
        .exec_id_search
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_lowercase);

    // Issue #1982: a bad filter is not applied, and its error shows inline.
    // This is the same contract as `parse_started_bound`.
    let filter_raw = params.filter.as_deref().map_or("", str::trim).to_string();
    let (filter_expr, filter_error) = if filter_raw.is_empty() {
        (None, None)
    } else {
        match crate::visibility_query::parse(&filter_raw) {
            Ok(expr) => (Some(expr), None),
            Err(message) => (None, Some(format!("invalid filter: {message}"))),
        }
    };

    let fetch_limit = offset.saturating_add(limit).saturating_add(1);
    let mut filters = WorkflowFilters::default().with_limit(fetch_limit);
    filters.filter.extend(filter_expr);
    if let Some(state) = state_filter.as_deref() {
        filters.states.push(state.to_string());
    }
    filters.workflow_name.clone_from(&workflow_name_filter);
    if let Some((key, value)) = search_attr_pair.clone() {
        let mut object = serde_json::Map::with_capacity(1);
        object.insert(key, Value::String(value));
        filters.search_attrs.push(Value::Object(object));
    }
    filters.started_after = started_after;
    filters.started_before = started_before;
    filters.exec_id_prefix = exec_id_search.clone();

    // Issue #756: an unreachable shard degrades to a partial page rather than
    // failing the whole render. The UI shows the reachable-shard rows and a
    // banner naming the unreachable shard(s). So nobody mistakes a partial
    // list for the authoritative fleet state.
    let fanout_page = load_workflows_from_shards(&api_state, &filters).await?;
    let unavailable_shards = fanout_page.unavailable_shards;
    let workflows = fanout_page.executions;

    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    let offset_usize = usize::try_from(offset).unwrap_or(usize::MAX);
    let has_next = workflows.len() > offset_usize.saturating_add(limit_usize);
    let workflows = workflows
        .into_iter()
        .skip(offset_usize)
        .take(limit_usize)
        .collect::<Vec<_>>();

    // issue #377: check active gate count for the UI banner (no DB call — uses in-process cache).
    let active_gate_count = api_state.gate_cache().active_count();

    Ok(render_workflow_list(
        &workflows,
        page,
        limit,
        has_next,
        state_filter.as_deref(),
        workflow_name_filter.as_deref(),
        search_attr_pair.as_ref(),
        &started_after_raw,
        started_after_error.as_deref(),
        &started_before_raw,
        started_before_error.as_deref(),
        exec_id_search.as_deref(),
        active_gate_count,
        &unavailable_shards,
        &limit_raw,
        limit_error.as_deref(),
        page_error.as_deref(),
        &ListFilterField {
            raw: &filter_raw,
            error: filter_error.as_deref(),
        },
    ))
}

/// The `filter` field of the workflow list page (issue #1982).
#[derive(Debug, Default, Clone, Copy)]
pub struct ListFilterField<'a> {
    /// The text as the operator typed it.
    pub(crate) raw: &'a str,
    /// The parse error, if the text is not a valid filter.
    pub(crate) error: Option<&'a str>,
}

/// The live-refresh settings of a page (issue #1982).
///
/// `layout_live` writes them as `data-live-*` attributes. `assets/live.js`
/// reads them.
pub(super) struct LiveView {
    /// The script URL, relative to the page.
    pub(super) script_src: &'static str,
    /// The SSE stream URL, relative to the page.
    pub(super) stream: String,
    /// The URL that the script fetches again. `None` means the page URL.
    pub(super) self_url: Option<String>,
    /// The last event that the page shows. The script resumes after it.
    pub(super) last_event_id: Option<i32>,
    /// The shortest gap between two fetches, in milliseconds.
    pub(super) gap_ms: u32,
    /// The gap between two timed fetches, in milliseconds.
    pub(super) poll_ms: u32,
}

/// The live-refresh script of the workflow list and detail pages.
const LIVE_SCRIPT: &str = include_str!("ui_live.js");

/// `GET /ui/assets/live.js` (issue #1982).
pub(super) async fn live_script() -> axum::response::Response {
    use axum::http::header;
    (
        [
            (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        LIVE_SCRIPT,
    )
        .into_response()
}

/// Parses the workflow list page's `page` query parameter (zero-based).
///
/// A non-numeric value falls back to page 0 and reports the bad value
/// inline, instead of aborting the whole page render. Returns
/// `(page, raw_display, error)`, the same contract as
/// [`parse_shard_id_filter`].
pub(super) fn parse_page_query_field(raw: Option<&str>) -> (i64, String, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (0, String::new(), None);
    };
    trimmed.parse::<i64>().map_or_else(
        |_| {
            (
                0,
                trimmed.to_string(),
                Some(format!(
                    "Invalid page '{trimmed}'; expected a whole number. Showing page 1."
                )),
            )
        },
        // A well-formed but negative page number is clamped, not rejected.
        // The raw text is left empty so a caller displays the clamped
        // value, not the pre-clamp text. This matches the pre-fix
        // `.unwrap_or(0).max(0)` display.
        |parsed| (parsed.max(0), String::new(), None),
    )
}

/// Parses a list page's `limit` ("Per page") query parameter.
///
/// Same contract as [`parse_page_query_field`], falling back to `default`
/// instead of aborting the page. `default` lets callers keep their own
/// per-page default on a parse failure. The DLQ page's default is 50, not
/// the Workflows/Workers pages' 25, and this shared helper must not
/// silently override that.
pub(super) fn parse_limit_query_field(
    raw: Option<&str>,
    default: i64,
) -> (i64, String, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (default, String::new(), None);
    };
    trimmed.parse::<i64>().map_or_else(
        |_| {
            (
                default,
                trimmed.to_string(),
                Some(format!(
                    "Invalid limit '{trimmed}'; expected a whole number. Showing {default} per page."
                )),
            )
        },
        // Same as `parse_page_query_field`: a well-formed but out-of-range
        // limit is clamped silently, the pre-fix behavior. The raw text is
        // left empty rather than displayed alongside a different effective
        // value.
        |parsed| (parsed.clamp(1, MAX_PAGE_SIZE), String::new(), None),
    )
}

/// Parses the DAG detail page's `node` query parameter — a 0-based index
/// into the rendered run graph.
///
/// A non-numeric value falls back to no node selected and reports the bad
/// value inline, instead of aborting the whole page (see
/// `parse_page_query_field`). An out-of-range but well-formed index is left
/// as-is: `render_dag_run_graph_section` already looks it up with
/// `nodes.get(idx)` and renders no panel when it misses.
pub(super) fn parse_dag_node_query_field(raw: Option<&str>) -> (Option<usize>, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (None, None);
    };
    trimmed.parse::<usize>().map_or_else(
        |_| {
            (
                None,
                Some(format!(
                    "Invalid node '{trimmed}'; expected a whole number. No node selected."
                )),
            )
        },
        |parsed| (Some(parsed), None),
    )
}

/// Parses a page's `refresh` (auto-refresh interval, in seconds) query
/// parameter. Same contract as [`parse_dag_node_query_field`]: a
/// non-numeric value falls back to auto-refresh disabled and reports the
/// bad value inline, instead of aborting the whole page.
pub(super) fn parse_refresh_query_field(raw: Option<&str>) -> (Option<u64>, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (None, None);
    };
    trimmed.parse::<u64>().map_or_else(
        |_| {
            (
                None,
                Some(format!(
                    "Invalid refresh '{trimmed}'; expected a whole number of seconds. Auto-refresh disabled."
                )),
            )
        },
        |parsed| (Some(parsed), None),
    )
}

/// Parses an optional RFC 3339 `started_after`/`started_before` filter bound
/// from a raw query-string value.
///
/// Returns `(parsed, raw_display, error)`. On success `raw_display` echoes the
/// canonical value and `error` is `None`. On a parse failure `parsed` is
/// `None`, so the bound is not applied to the query. `raw_display` then echoes
/// exactly what the operator typed, and `error` carries a message to render
/// next to the field. So a typo drops one filter instead of the whole page
/// (see `list_workflows_ui`).
pub(super) fn parse_started_bound(
    raw: Option<&str>,
    field: &str,
) -> (Option<Timestamp>, String, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (None, String::new(), None);
    };
    autumn_harvest::time::parse::rfc3339(trimmed).map_or_else(
        |_| {
            (
                None,
                trimmed.to_string(),
                Some(format!(
                    "Invalid {field} — expected RFC 3339, e.g. 2026-01-01T00:00:00Z. Filter not applied."
                )),
            )
        },
        |dt| (Some(dt), trimmed.to_string(), None),
    )
}

/// Parses the workflow detail page's `jump_event` query parameter (a
/// 1-based event number to jump to).
///
/// Same contract as [`parse_dag_node_query_field`]. A non-numeric value
/// falls back to no jump; `event_page` applies instead. It reports the bad
/// value inline, instead of aborting the whole page (issue #1627).
pub(super) fn parse_jump_event_query_field(raw: Option<&str>) -> (Option<i64>, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (None, None);
    };
    trimmed.parse::<i64>().map_or_else(
        |_| {
            (
                None,
                Some(format!(
                    "Invalid jump_event '{trimmed}'; expected a whole number. Jump ignored."
                )),
            )
        },
        |parsed| (Some(parsed), None),
    )
}

/// Resolves the workflow detail page's event-timeline page index from the
/// raw `event_page`/`jump_event` query values.
///
/// A valid `jump_event` wins over `event_page`. A non-numeric `event_page`
/// or `jump_event` does not abort the page (issue #1627). Each degrades on
/// its own and reports the bad value. A typo in one field never costs the
/// operator the other field, or the rest of the page.
///
/// A valid `jump_event` also suppresses a bad `event_page`'s error.
/// `jump_event` alone decides the shown page in that case. Naming the
/// `event_page` fallback would claim a page other than the one on screen
/// (PR #1652). `dag_detail_ui` applies the same suppression
/// to `refresh` alongside a bad `node`.
///
/// Returns `(event_page, event_page_error, jump_event_error)`.
pub(super) fn resolve_workflow_detail_event_page(
    event_page_raw: Option<&str>,
    jump_event_raw: Option<&str>,
    page_size: i64,
) -> (i64, Option<String>, Option<String>) {
    let (event_page_from_query, _event_page_raw, event_page_error) =
        parse_page_query_field(event_page_raw);
    let (jump_event, jump_event_error) = parse_jump_event_query_field(jump_event_raw);
    let event_page = jump_event.map_or(event_page_from_query, |jump| {
        // `saturating_sub`, not `-`: `jump` is unclamped user input, and
        // `i64::MIN - 1` overflows. Saturating leaves `i64::MIN` itself,
        // which `.max(0)` still clamps to 0 like any other very-negative
        // jump_event (Snag repro, boundary tour on `jump_event`).
        let jump_zero = jump.saturating_sub(1).max(0);
        jump_zero / page_size
    });
    let event_page_error = if jump_event.is_some() {
        None
    } else {
        event_page_error
    };
    (event_page, event_page_error, jump_event_error)
}
