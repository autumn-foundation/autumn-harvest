//! Rendering of the workflow list page.

use super::DEFAULT_PAGE_SIZE;
use super::KNOWN_STATES;
use super::common::format_timestamp;
use super::common::layout_live;
use super::common::short_id;
use super::common::state_badge;
use super::common::url_encode;
use super::workflow_list::ListFilterField;
use super::workflow_list::LiveView;
use crate::shard_fanout::UnavailableShard;
use autumn_harvest::models::WorkflowExecution;
use maud::Markup;
use maud::PreEscaped;
use maud::html;
use std::fmt::Write as _;

/// The banner of a run list that a shard did not answer, or nothing.
///
/// It names each unreachable shard, so nobody reads a partial list as the
/// whole fleet state (issue #756). The SQLite run page shows it too.
pub fn partial_list_banner(unavailable_shards: &[UnavailableShard]) -> Markup {
    let summary = unavailable_shards
        .iter()
        .map(|s| s.shard_id.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    html! {
        @if !unavailable_shards.is_empty() {
            div class="banner Warning" {
                strong { "⚠ Partial results" }
                " — "
                (unavailable_shards.len())
                @if unavailable_shards.len() == 1 { " shard is" } @else { " shards are" }
                " unreachable; this list may be incomplete. Unavailable shard(s): "
                (summary)
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_workflow_list(
    workflows: &[WorkflowExecution],
    page: i64,
    limit: i64,
    has_next: bool,
    state_filter: Option<&str>,
    workflow_name_filter: Option<&str>,
    search_attr_filter: Option<&(String, String)>,
    started_after_raw: &str,
    started_after_error: Option<&str>,
    started_before_raw: &str,
    started_before_error: Option<&str>,
    exec_id_search: Option<&str>,
    active_gate_count: usize,
    unavailable_shards: &[UnavailableShard],
    limit_raw: &str,
    limit_error: Option<&str>,
    page_error: Option<&str>,
    filter: &ListFilterField<'_>,
) -> Markup {
    let body = html! {
        h2 { "Workflows" }

        // Issue #1982: `assets/live.js` swaps each region. The filter form
        // stays outside, so a swap never removes typed text.
        div #live-banners data-live-region {
            (partial_list_banner(unavailable_shards))

            // issue #377: admission gate banner — shown when any gate is active.
            @if active_gate_count > 0 {
                div class="banner Unhealthy" {
                    strong { "⚠ Admission gate active" }
                    " — "
                    (active_gate_count)
                    @if active_gate_count == 1 { " gate is" } @else { " gates are" }
                    " blocking new workflow starts. "
                    a href="../admin/gates" { "Manage gates →" }
                }
            }
        }

        (render_filters(state_filter, workflow_name_filter, search_attr_filter, started_after_raw, started_after_error, started_before_raw, started_before_error, exec_id_search, limit, limit_raw, limit_error, filter))

        div #live-results data-live-region {
            @if workflows.is_empty() {
                div.card.empty { "No workflows match this filter." }
            } @else {
                table {
                    thead {
                        tr {
                            th { "ID" }
                            th { "Workflow" }
                            th { "State" }
                            th { "Queue" }
                            th { "Started" }
                            th { "Completed" }
                        }
                    }
                    tbody {
                        @for execution in workflows {
                            @let id = execution.id.to_string();
                            tr {
                                td {
                                    a href={ "workflows/" (id) } { code { (short_id(&id)) } }
                                }
                                td { (execution.workflow_name) }
                                td { (state_badge(&execution.state)) }
                                td { code { (execution.queue_name) } }
                                td { (format_timestamp(Some(execution.started_at))) }
                                td { (format_timestamp(execution.completed_at)) }
                            }
                        }
                    }
                }
            }

            (render_pagination(page, limit, limit_raw, has_next, state_filter, workflow_name_filter, search_attr_filter, started_after_raw, started_before_raw, exec_id_search, page_error, filter))
        }
    };

    let live = LiveView {
        script_src: "assets/live.js",
        stream: "../workflows/changes/stream".to_string(),
        self_url: None,
        last_event_id: None,
        gap_ms: 2000,
        poll_ms: 10_000,
    };
    layout_live("Workflows · Vantage", &body, "", None, Some(&live))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_filters(
    state_filter: Option<&str>,
    workflow_name_filter: Option<&str>,
    search_attr_filter: Option<&(String, String)>,
    started_after_raw: &str,
    started_after_error: Option<&str>,
    started_before_raw: &str,
    started_before_error: Option<&str>,
    exec_id_search: Option<&str>,
    limit: i64,
    limit_raw: &str,
    limit_error: Option<&str>,
    filter: &ListFilterField<'_>,
) -> Markup {
    let (attr_key, attr_value) =
        search_attr_filter.map_or(("", ""), |(k, v)| (k.as_str(), v.as_str()));
    let workflow_name_value = workflow_name_filter.unwrap_or("");
    let exec_id_search_value = exec_id_search.unwrap_or("");
    // Echo exactly what the operator typed on a parse failure, matching
    // `started_after`/`started_before`. Fall back to the resolved value
    // when the field was absent or already valid.
    let limit_value = if limit_raw.is_empty() {
        limit.to_string()
    } else {
        limit_raw.to_string()
    };

    html! {
        form.filters method="get" action="workflows" {
            label {
                "State"
                select name="state" {
                    option value="" { "All" }
                    @for state in KNOWN_STATES {
                        @let selected = state_filter.is_some_and(|filter| filter == *state);
                        @if selected {
                            option value=(*state) selected { (*state) }
                        } @else {
                            option value=(*state) { (*state) }
                        }
                    }
                }
            }
            label {
                "Workflow name"
                input type="text" name="workflow_name" value=(workflow_name_value) placeholder="e.g. onboarding";
            }
            label {
                "Started after"
                input type="text" name="started_after" value=(started_after_raw) placeholder="2026-01-01T00:00:00Z";
                @if let Some(error) = started_after_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Started before"
                input type="text" name="started_before" value=(started_before_raw) placeholder="2026-12-31T23:59:59Z";
                @if let Some(error) = started_before_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Exec ID search"
                input type="text" name="exec_id_search" value=(exec_id_search_value) placeholder="UUID prefix…";
            }
            label {
                "Search attr key"
                input type="text" name="search_attr_key" value=(attr_key) placeholder="e.g. tenant";
            }
            label {
                "Search attr value"
                input type="text" name="search_attr_value" value=(attr_value) placeholder="e.g. acme";
            }
            // Issue #1982: AND, OR and groups over attributes and fields.
            label {
                "Filter"
                input type="text" name="filter" value=(filter.raw) size="48"
                    placeholder="attrs.phase = 'blocked' OR attrs.amount > 1000";
                @if let Some(error) = filter.error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Per page"
                // `type="text"`, not `type="number"`. A number input
                // sanitizes an invalid value (e.g. "not-a-number") to
                // blank at render time. The operator could then never see
                // or correct their own bad input. This matches the Workers
                // page's `shard` filter, the other redisplayable numeric
                // field in this file.
                input type="text" inputmode="numeric" pattern="[0-9]*" name="limit" value=(limit_value);
                @if let Some(error) = limit_error {
                    span.field-error role="alert" { (error) }
                }
            }
            button type="submit" { "Apply" }
            a.reset href="workflows" { "Reset" }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn render_pagination(
    page: i64,
    limit: i64,
    limit_raw: &str,
    has_next: bool,
    state_filter: Option<&str>,
    workflow_name_filter: Option<&str>,
    search_attr_filter: Option<&(String, String)>,
    started_after_raw: &str,
    started_before_raw: &str,
    exec_id_search: Option<&str>,
    page_error: Option<&str>,
    filter: &ListFilterField<'_>,
) -> Markup {
    let mut base_query = build_query_string(
        limit,
        limit_raw,
        state_filter,
        workflow_name_filter,
        search_attr_filter,
        started_after_raw,
        started_before_raw,
        exec_id_search,
    );
    // Keep the raw text, valid or not, the same as `started_after`.
    if !filter.raw.is_empty() {
        let _ = write!(base_query, "&filter={}", url_encode(filter.raw));
    }

    html! {
        @if let Some(error) = page_error {
            span.field-error role="alert" { (error) }
        }
        div.pagination {
            @if page > 0 {
                a href={ "workflows?page=" (page - 1) (PreEscaped(&base_query)) } {
                    (PreEscaped("&larr;")) " Previous"
                }
            } @else {
                span.disabled { (PreEscaped("&larr;")) " Previous" }
            }

            span { "Page " (page + 1) }

            @if has_next {
                a href={ "workflows?page=" (page + 1) (PreEscaped(&base_query)) } {
                    "Next " (PreEscaped("&rarr;"))
                }
            } @else {
                span.disabled { "Next " (PreEscaped("&rarr;")) }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_query_string(
    limit: i64,
    limit_raw: &str,
    state_filter: Option<&str>,
    workflow_name_filter: Option<&str>,
    search_attr_filter: Option<&(String, String)>,
    started_after_raw: &str,
    started_before_raw: &str,
    exec_id_search: Option<&str>,
) -> String {
    let mut out = String::new();
    // `limit_raw` is non-empty only on a genuine parse failure (see
    // `parse_limit_query_field`), never for a valid-but-clamped value. An
    // invalid limit the operator has not yet corrected must not silently
    // vanish from a Next/Previous link, the same carry-through as
    // `started_after`/`started_before` below.
    if !limit_raw.is_empty() {
        let _ = write!(out, "&limit={}", url_encode(limit_raw));
    } else if limit != DEFAULT_PAGE_SIZE {
        let _ = write!(out, "&limit={limit}");
    }
    if let Some(state) = state_filter {
        let _ = write!(out, "&state={}", url_encode(state));
    }
    if let Some(name) = workflow_name_filter {
        let _ = write!(out, "&workflow_name={}", url_encode(name));
    }
    if let Some((key, value)) = search_attr_filter {
        let _ = write!(out, "&search_attr_key={}", url_encode(key));
        let _ = write!(out, "&search_attr_value={}", url_encode(value));
    }
    // Carries the raw text through, valid or not. A bound the operator is
    // still correcting must not silently vanish from a Next/Previous link
    // before they have resolved it. Such a bound is an invalid value with its
    // inline error (see `parse_started_bound`).
    if !started_after_raw.is_empty() {
        let _ = write!(out, "&started_after={}", url_encode(started_after_raw));
    }
    if !started_before_raw.is_empty() {
        let _ = write!(out, "&started_before={}", url_encode(started_before_raw));
    }
    if let Some(search) = exec_id_search {
        let _ = write!(out, "&exec_id_search={}", url_encode(search));
    }
    out
}
