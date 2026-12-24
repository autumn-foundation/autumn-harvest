//! Rendering of the dead letter pages.

use super::DEFAULT_DLQ_PAGE_SIZE;
use super::DEFAULT_DLQ_SUMMARY_GROUP_BY;
use super::DLQ_BULK_ACTION_LIMIT;
use super::DLQ_SUMMARY_GROUP_LIMIT;
use super::DLQ_SUMMARY_SAMPLES_PER_GROUP;
use super::common::format_timestamp;
use super::common::pretty_json;
use super::common::url_encode;
use super::dead_letters::DeadLetterPageQuery;
use super::dead_letters::DeadLetterUiFilterRaw;
use super::forms::DeadLetterTaskKind;
use super::forms::DeadLetterUiFilters;
use super::forms::DeadLetterUiRow;
use super::style::STYLE;
use crate::api::acquire_conn;
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use maud::Markup;
use maud::PreEscaped;
use maud::html;
use std::fmt::Write as _;

#[allow(clippy::too_many_arguments)]
pub(super) fn render_dead_letters_page(
    filters: &DeadLetterUiFilters,
    filter_raw: &DeadLetterUiFilterRaw,
    rows: &[DeadLetterUiRow],
    shard_errors: &[(ShardId, &str)],
    is_multi_shard: bool,
    page: i64,
    limit: i64,
    limit_raw: &str,
    has_next: bool,
    total_matching: usize,
    refresh: Option<u64>,
    refresh_error: Option<&str>,
    flash: Option<&str>,
    limit_error: Option<&str>,
    page_error: Option<&str>,
) -> Markup {
    let body = html! {
        h2 { "Dead Letters" }
        @if let Some(message) = flash {
            div.flash role="status" tabindex="-1" autofocus { (message) }
        }
        @if let Some(error) = refresh_error {
            span.field-error role="alert" { (error) }
        }
        (render_dead_letter_view_toggle(filters, filter_raw, limit, limit_raw, refresh, None, false))
        (render_dead_letter_filters(filters, filter_raw, limit, limit_raw, limit_error, refresh))
        (render_dead_letter_bulk_actions(filters, filter_raw, limit, limit_raw, refresh, total_matching))

        @if rows.is_empty() && shard_errors.is_empty() {
            div.card.empty {
                @if filters.is_empty() {
                    "No dead-lettered tasks. Healthy."
                } @else {
                    "No entries match this filter."
                }
            }
        } @else {
            @for (shard_id, error) in shard_errors {
                div.shard-error {
                    @if is_multi_shard {
                        strong { "Shard " (shard_id.as_i32()) " unavailable: " }
                    } @else {
                        strong { "Shard unavailable: " }
                    }
                    (error)
                }
            }

            (render_dead_letter_table(rows, filters, filter_raw, limit, limit_raw, refresh))
        }

        (render_dead_letter_pagination(page, limit, limit_raw, has_next, filters, filter_raw, refresh, page_error))
    };

    // `dead_letter_return_to_path` deliberately excludes `page`. It names
    // the one-time redirect target after an action, and landing back on
    // page 0 there is fine.
    //
    // Auto-refresh is different: it must keep the operator on the page
    // they were reading. So it builds its own target here, matching
    // `render_dead_letter_pagination`'s own link construction, instead of
    // reusing that path (found in review, PR #1396).
    let refresh_target = format!(
        "../ui/dead-letters?page={page}{}",
        build_dead_letter_query_string(limit, limit_raw, filters, filter_raw, refresh)
    );
    layout_dead_letters("Dead Letters · Vantage", &body, refresh, &refresh_target)
}

// ---------------------------------------------------------------------------
// DLQ root-cause summary view (issue #385)
// ---------------------------------------------------------------------------

/// The aggregation parameters of the DLQ summary view, and its grouping.
///
/// An unknown `group_by` dimension is a `400`, as on the aggregation
/// endpoint. Each backend runs the aggregation with these parameters.
pub fn dead_letter_summary_params(
    filters: &DeadLetterUiFilters,
    group_by_raw: Option<&str>,
) -> Result<
    (
        autumn_harvest::dlq::DlqAggregateParams,
        Vec<autumn_harvest::dlq::DlqGroupDimension>,
    ),
    AutumnError,
> {
    let group_by = parse_dlq_summary_group_by(group_by_raw)?;
    let params = autumn_harvest::dlq::DlqAggregateParams {
        group_by: group_by.clone(),
        time_bucket: autumn_harvest::dlq::TimeBucketGranularity::Hour,
        workflow_name: filters.workflow_name.clone(),
        activity_name: None,
        queue_name: None,
        task_type: filters.task_kind.map(|k| k.as_db_value().to_string()),
        since: filters.failed_after,
        until: filters.failed_before,
        min_attempts: None,
        limit_groups: DLQ_SUMMARY_GROUP_LIMIT,
        samples_per_group: DLQ_SUMMARY_SAMPLES_PER_GROUP,
    };
    Ok((params, group_by))
}

/// Render the DLQ summary view: in-process root-cause aggregation, the same
/// computation behind `GET /dead-letters/aggregate`, surfaced as a UI toggle.
///
/// `response` is the merged aggregate of each shard. `shard_errors` names
/// each shard that could not be read.
pub fn render_dead_letters_summary_view(
    query: &DeadLetterPageQuery,
    group_by: &[autumn_harvest::dlq::DlqGroupDimension],
    response: &autumn_harvest::dlq::DlqAggregateResponse,
    shard_errors: &[(ShardId, String)],
) -> Markup {
    let filters = &query.filters;
    let filter_raw = &query.filter_raw;
    let limit = query.limit;
    let limit_raw = query.limit_raw.as_str();
    let refresh = query.refresh;
    let group_by_value = group_by
        .iter()
        .map(|dim| dim.as_wire())
        .collect::<Vec<_>>()
        .join(",");

    let body = html! {
        h2 { "Dead Letters" }
        @if let Some(message) = query.flash.as_deref() {
            div.flash role="status" tabindex="-1" autofocus { (message) }
        }
        @if let Some(error) = query.refresh_error.as_deref() {
            span.field-error role="alert" { (error) }
        }
        (render_dead_letter_view_toggle(filters, filter_raw, limit, limit_raw, refresh, Some(&group_by_value), true))
        (render_dead_letter_filters(filters, filter_raw, limit, limit_raw, query.limit_error.as_deref(), refresh))
        (render_dlq_summary_group_by_form(filters, filter_raw, limit, limit_raw, refresh, group_by))

        @for (shard_id, error) in shard_errors {
            div.shard-error {
                strong { "Shard " (shard_id.as_i32()) " unavailable: " }
                (error)
            }
        }

        (render_dlq_summary_stats(response))

        @if response.groups.is_empty() {
            div.card.empty {
                @if filters.is_empty() {
                    "No dead-lettered tasks. Healthy."
                } @else {
                    "No entries match this filter."
                }
            }
        } @else {
            (render_dlq_summary_table(response, group_by, filters, filter_raw, limit, limit_raw, refresh))
        }
    };

    let group_by_query = if group_by_value.is_empty() {
        String::new()
    } else {
        format!("&group_by={}", url_encode(&group_by_value))
    };
    let refresh_target = format!(
        "../ui/dead-letters?view=summary{}{group_by_query}",
        build_dead_letter_query_string(limit, limit_raw, filters, filter_raw, refresh)
    );
    layout_dead_letters(
        "Dead Letters · Summary · Vantage",
        &body,
        refresh,
        &refresh_target,
    )
}

/// Parse the comma-separated `group_by` query value into validated dimensions,
/// falling back to [`DEFAULT_DLQ_SUMMARY_GROUP_BY`] when empty. Mirrors the
/// `400`-on-unknown-dimension contract of the aggregation endpoint.
fn parse_dlq_summary_group_by(
    raw: Option<&str>,
) -> Result<Vec<autumn_harvest::dlq::DlqGroupDimension>, AutumnError> {
    let raw = raw
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(DEFAULT_DLQ_SUMMARY_GROUP_BY);

    let mut dims: Vec<autumn_harvest::dlq::DlqGroupDimension> = Vec::new();
    for part in raw.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let dim = autumn_harvest::dlq::DlqGroupDimension::from_wire(part).ok_or_else(|| {
            AutumnError::bad_request_msg(format!(
                "unknown group_by dimension '{part}'; expected one of: workflow_name, \
                 activity_name, queue_name, task_type, time_bucket, failure_signature"
            ))
        })?;
        if !dims.contains(&dim) {
            dims.push(dim);
        }
    }

    if dims.is_empty() {
        return Err(AutumnError::bad_request_msg(
            "at least one group_by dimension is required",
        ));
    }
    Ok(dims)
}

/// Fan out the per-shard aggregation and merge into a single response, mirroring
/// the management endpoint's `iter_shards()` merge. Per-shard errors are
/// surfaced rather than failing the whole view.
pub(super) async fn aggregate_dead_letters_for_ui(
    pool: &crate::HarvestDbPool,
    params: &autumn_harvest::dlq::DlqAggregateParams,
    shard_filter: Option<i32>,
) -> (
    autumn_harvest::dlq::DlqAggregateResponse,
    Vec<(ShardId, String)>,
) {
    let futs: Vec<_> = pool
        .iter_shards()
        .map(|(shard_id, shard_pool)| async move {
            if shard_filter.is_some_and(|wanted| wanted != shard_id.as_i32()) {
                return (shard_id, Ok(None));
            }
            let result = async {
                let mut conn = acquire_conn(shard_pool).await.map_err(|e| e.to_string())?;
                autumn_harvest::dlq::aggregate_dead_letters(&mut conn, params)
                    .await
                    .map_err(|e| e.to_string())
            }
            .await;
            (shard_id, result.map(Some))
        })
        .collect();

    let results = futures::future::join_all(futs).await;
    let mut partials = Vec::new();
    let mut errors = Vec::new();
    for (shard_id, result) in results {
        match result {
            Ok(Some(partial)) => partials.push(partial),
            Ok(None) => {}
            Err(error) => errors.push((shard_id, error)),
        }
    }

    (
        autumn_harvest::dlq::merge_dlq_aggregates(params, partials),
        errors,
    )
}

fn render_dead_letter_view_toggle(
    filters: &DeadLetterUiFilters,
    filter_raw: &DeadLetterUiFilterRaw,
    limit: i64,
    limit_raw: &str,
    refresh: Option<u64>,
    group_by_value: Option<&str>,
    summary_active: bool,
) -> Markup {
    let base = build_dead_letter_query_string(limit, limit_raw, filters, filter_raw, refresh);
    let list_href = if base.is_empty() {
        "dead-letters".to_string()
    } else {
        format!("dead-letters?{}", &base[1..])
    };
    let group_by_query = group_by_value
        .filter(|value| !value.is_empty())
        .map(|value| format!("&group_by={}", url_encode(value)))
        .unwrap_or_default();
    let summary_href = format!("dead-letters?view=summary{base}{group_by_query}");

    html! {
        div."view-toggle" {
            @if summary_active {
                a href=(list_href) { "List" }
                span.active { "Summary" }
            } @else {
                span.active { "List" }
                a href=(summary_href) { "Summary" }
            }
        }
    }
}

fn render_dlq_summary_group_by_form(
    filters: &DeadLetterUiFilters,
    filter_raw: &DeadLetterUiFilterRaw,
    limit: i64,
    limit_raw: &str,
    refresh: Option<u64>,
    selected: &[autumn_harvest::dlq::DlqGroupDimension],
) -> Markup {
    // Presets cover the high-value triage cuts; the selected value is preserved
    // even if it is not one of the presets (custom query string).
    const PRESETS: &[(&str, &str)] = &[
        ("workflow_name,failure_signature", "Workflow × signature"),
        ("failure_signature", "Failure signature"),
        ("workflow_name", "Workflow"),
        ("activity_name", "Activity"),
        ("activity_name,failure_signature", "Activity × signature"),
        ("queue_name", "Queue"),
        ("task_type", "Task type"),
        ("time_bucket", "Time bucket (hour)"),
    ];
    let selected_value = selected
        .iter()
        .map(|dim| dim.as_wire())
        .collect::<Vec<_>>()
        .join(",");
    let selected_is_preset = PRESETS.iter().any(|(value, _)| *value == selected_value);

    html! {
        form.filters method="get" action="dead-letters" {
            input type="hidden" name="view" value="summary";
            (render_dead_letter_hidden_filters_raw(filters, filter_raw))
            // Prefer `limit_raw` (non-empty only on a genuine parse
            // failure). An unresolved invalid limit then survives this
            // resubmission instead of silently reverting. Same reasoning
            // as `build_dead_letter_query_string`.
            @if !limit_raw.is_empty() {
                input type="hidden" name="limit" value=(limit_raw);
            } @else if limit != DEFAULT_DLQ_PAGE_SIZE {
                input type="hidden" name="limit" value=(limit);
            }
            @if let Some(refresh) = refresh {
                input type="hidden" name="refresh" value=(refresh);
            }
            label {
                "Group by"
                select name="group_by" {
                    @for (value, label) in PRESETS {
                        option value=(value) selected[*value == selected_value] { (label) }
                    }
                    @if !selected_is_preset {
                        option value=(selected_value) selected { (selected_value) }
                    }
                }
            }
            button type="submit" { "Group" }
        }
    }
}

fn render_dlq_summary_stats(response: &autumn_harvest::dlq::DlqAggregateResponse) -> Markup {
    html! {
        div."summary-stats" {
            span { strong { (response.filtered_total) } " matching" }
            span { strong { (response.total) } " total in DLQ" }
            span { strong { (response.groups.len()) } " groups" }
            @if response.truncated {
                span.note { "long tail rolled into “other”" }
            }
        }
    }
}

fn render_dlq_summary_table(
    response: &autumn_harvest::dlq::DlqAggregateResponse,
    group_by: &[autumn_harvest::dlq::DlqGroupDimension],
    filters: &DeadLetterUiFilters,
    filter_raw: &DeadLetterUiFilterRaw,
    limit: i64,
    limit_raw: &str,
    refresh: Option<u64>,
) -> Markup {
    html! {
        table {
            thead {
                tr {
                    @for dim in group_by {
                        th { (dim.as_wire()) }
                    }
                    th { "count" }
                    th { "first_seen" }
                    th { "last_seen" }
                    th { "samples" }
                    th { "actions" }
                }
            }
            tbody {
                @for group in &response.groups {
                    @let is_other = group
                        .key
                        .get("_other")
                        .and_then(serde_json::Value::as_bool)
                        .unwrap_or(false);
                    tr {
                        @if is_other {
                            td colspan=(group_by.len()) { em { "other (long tail)" } }
                        } @else {
                            @for dim in group_by {
                                td { (dlq_summary_key_cell(&group.key, dim.as_wire())) }
                            }
                        }
                        td { (group.count) }
                        td { (format_timestamp(group.first_seen)) }
                        td { (format_timestamp(group.last_seen)) }
                        td {
                            @if group.sample_dead_letter_ids.is_empty() {
                                "—"
                            } @else {
                                @for sample in &group.sample_dead_letter_ids {
                                    code.sample { (sample) }
                                }
                            }
                        }
                        td {
                            @if is_other {
                                "—"
                            } @else {
                                @let (href, partial) = dlq_summary_drilldown_href(&group.key, group_by, filters, filter_raw, limit, limit_raw, refresh);
                                a href=(href) title=[partial.then_some("Some dimensions have no list-view filter — results may include extra rows from other groups")] {
                                    @if partial {
                                        "View entries (partial filter) →"
                                    } @else {
                                        "View entries →"
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn dlq_summary_key_cell(key: &serde_json::Value, dim: &str) -> String {
    match key.get(dim) {
        Some(serde_json::Value::String(s)) => s.clone(),
        Some(serde_json::Value::Null) | None => "—".to_string(),
        Some(other) => other.to_string(),
    }
}

/// Build a click-through link into the list view with whatever filters the list
/// view can express pre-applied from this group's key.
///
/// Returns `(href, is_partial)`. `is_partial` is `true` when a group dimension
/// (`activity_name`, `queue_name`, `time_bucket`, `failure_signature`) has no
/// equivalent list-view filter. The link then shows a superset of the
/// selected group.
pub(super) fn dlq_summary_drilldown_href(
    key: &serde_json::Value,
    group_by: &[autumn_harvest::dlq::DlqGroupDimension],
    filters: &DeadLetterUiFilters,
    filter_raw: &DeadLetterUiFilterRaw,
    limit: i64,
    limit_raw: &str,
    refresh: Option<u64>,
) -> (String, bool) {
    use autumn_harvest::dlq::DlqGroupDimension;

    // Start from the filters already applied to the summary so drill-down
    // narrows rather than widens. `drill_raw` starts as a clone of the
    // summary's own raw state, not a derivation from `drill`. PR #1420
    // fixed a bug in a derived-only `drill_raw`: it silently
    // dropped an invalid failed_after/failed_before, and its error, on
    // every "View entries" link. This function never touches those two
    // fields. The view toggle, refresh, and group-by form all preserve
    // that same invalid value. The drilldown link must not be the one
    // exception.
    let mut drill = filters.clone();
    let mut drill_raw = filter_raw.clone();
    let mut partial = false;
    for dim in group_by {
        match dim {
            DlqGroupDimension::WorkflowName => {
                if let Some(serde_json::Value::String(name)) = key.get("workflow_name") {
                    drill.workflow_name = Some(name.clone());
                }
            }
            DlqGroupDimension::TaskType => {
                if let Some(serde_json::Value::String(task_type)) = key.get("task_type") {
                    // This field IS synthesized fresh from the group's own
                    // key, unlike failed_after/failed_before above. It is
                    // always valid (or absent), so its raw text and error
                    // are overwritten to match, not merely inherited.
                    drill.task_kind = DeadLetterTaskKind::parse(task_type).ok();
                    drill_raw.task_kind = drill
                        .task_kind
                        .map(DeadLetterTaskKind::as_label)
                        .unwrap_or_default()
                        .to_string();
                    drill_raw.task_kind_error = None;
                }
            }
            // No list-view filter exists for these dimensions; the link will
            // show more rows than belong to this exact group.
            DlqGroupDimension::ActivityName
            | DlqGroupDimension::QueueName
            | DlqGroupDimension::TimeBucket
            | DlqGroupDimension::FailureSignature
            | DlqGroupDimension::DlqReason
            | DlqGroupDimension::ErrorClass => {
                partial = true;
            }
        }
    }

    let query = build_dead_letter_query_string(limit, limit_raw, &drill, &drill_raw, refresh);
    let href = if query.is_empty() {
        "dead-letters".to_string()
    } else {
        format!("dead-letters?{}", &query[1..])
    };
    (href, partial)
}

pub(super) fn render_dead_letter_filters(
    filters: &DeadLetterUiFilters,
    filter_raw: &DeadLetterUiFilterRaw,
    limit: i64,
    limit_raw: &str,
    limit_error: Option<&str>,
    refresh: Option<u64>,
) -> Markup {
    let workflow_name = filters.workflow_name.as_deref().unwrap_or("");
    let task_kind = filters.task_kind.map(DeadLetterTaskKind::as_label);
    let refresh_value = refresh.map(|secs| secs.to_string()).unwrap_or_default();
    // Echo exactly what the operator typed on a parse failure, matching the
    // Workflows and Workers pages' `render_filters`/`render_worker_filters`.
    // Falls back to the resolved value when the field was absent or valid.
    let limit_value = if limit_raw.is_empty() {
        limit.to_string()
    } else {
        limit_raw.to_string()
    };

    html! {
        form.filters method="get" action="dead-letters" {
            label {
                "Workflow name"
                input type="text" name="workflow_name" value=(workflow_name) placeholder="e.g. invoice_workflow";
            }
            label {
                "Task kind"
                select name="task_kind" {
                    option value="" selected[task_kind.is_none() && filter_raw.task_kind_error.is_none()] { "All" }
                    option value="Activity" selected[task_kind == Some("Activity")] { "Activity" }
                    option value="Workflow" selected[task_kind == Some("Workflow")] { "Workflow" }
                    // An unrecognized value is rendered as its own option.
                    // This makes the select echo it back instead of silently
                    // reverting to "All" — same treatment as the Workers
                    // page's status filter (#1378).
                    @if filter_raw.task_kind_error.is_some() {
                        option value=(filter_raw.task_kind) selected { (filter_raw.task_kind) }
                    }
                }
                @if let Some(error) = &filter_raw.task_kind_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Failed after"
                input type="text" name="failed_after" value=(filter_raw.failed_after) placeholder="2026-05-10T00:00:00Z";
                @if let Some(error) = &filter_raw.failed_after_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Failed before"
                input type="text" name="failed_before" value=(filter_raw.failed_before) placeholder="2026-05-11T00:00:00Z";
                @if let Some(error) = &filter_raw.failed_before_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Shard"
                input type="text" inputmode="numeric" pattern="-?[0-9]*" name="shard_id" value=(filter_raw.shard_id) placeholder="e.g. 0";
                @if let Some(error) = &filter_raw.shard_id_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Per page"
                // `type="text"`, not `type="number"`. A number input
                // sanitizes an invalid value (e.g. "not-a-number") to blank
                // at render time. The operator could then never see or
                // correct their own bad input. Matches the Workflows and
                // Workers pages' "Per page" fields.
                input type="text" inputmode="numeric" pattern="[0-9]*" name="limit" value=(limit_value);
                @if let Some(error) = limit_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Refresh"
                select name="refresh" {
                    option value="" selected[refresh.is_none()] { "Off" }
                    option value="30" selected[refresh == Some(30)] { "30s" }
                    option value="60" selected[refresh == Some(60)] { "60s" }
                    @if refresh.is_some_and(|secs| secs != 30 && secs != 60) {
                        option value=(refresh_value) selected { (refresh_value) "s" }
                    }
                }
            }
            button type="submit" { "Apply" }
            a.reset href="dead-letters" { "Reset" }
        }
    }
}

pub(super) fn render_dead_letter_bulk_actions(
    filters: &DeadLetterUiFilters,
    filter_raw: &DeadLetterUiFilterRaw,
    limit: i64,
    limit_raw: &str,
    refresh: Option<u64>,
    total_matching: usize,
) -> Markup {
    let return_to = dead_letter_return_to_path(filters, filter_raw, limit, limit_raw, refresh);
    let action_limit = dead_letter_bulk_action_limit(total_matching);
    let replay_label = dead_letter_bulk_action_label("Replay", action_limit, total_matching);
    let discard_label = dead_letter_bulk_action_label("Discard", action_limit, total_matching);
    let replay_confirm = dead_letter_bulk_action_confirm("Replay", action_limit, total_matching);
    let discard_confirm = dead_letter_bulk_action_confirm("Discard", action_limit, total_matching);
    html! {
        div."bulk-actions" {
            form method="post" action="../dead-letters/replay" onsubmit={ "return confirm('" (replay_confirm) "')" } {
                (render_dead_letter_hidden_filters(filters))
                input type="hidden" name="limit" value=(action_limit);
                input type="hidden" name="return_to" value=(return_to);
                button type="submit" disabled[total_matching == 0 || filters.is_empty()] {
                    (replay_label)
                }
            }
            form method="post" action="../dead-letters/discard" onsubmit={ "return confirm('" (discard_confirm) "')" } {
                (render_dead_letter_hidden_filters(filters))
                input type="hidden" name="limit" value=(action_limit);
                input type="hidden" name="return_to" value=(return_to);
                button.danger type="submit" disabled[total_matching == 0 || filters.is_empty()] {
                    (discard_label)
                }
            }
        }
    }
}

fn dead_letter_bulk_action_limit(total_matching: usize) -> usize {
    total_matching.clamp(1, DLQ_BULK_ACTION_LIMIT)
}

fn dead_letter_bulk_action_label(verb: &str, action_limit: usize, total_matching: usize) -> String {
    if total_matching > action_limit {
        format!("{verb} first {action_limit} matching ({total_matching} total)")
    } else {
        format!("{verb} all matching ({total_matching})")
    }
}

fn dead_letter_bulk_action_confirm(
    verb: &str,
    action_limit: usize,
    total_matching: usize,
) -> String {
    if total_matching > action_limit {
        format!("{verb} first {action_limit} of {total_matching} matching dead-letter entries?")
    } else {
        format!("{verb} {total_matching} matching dead-letter entries?")
    }
}

fn render_dead_letter_table(
    rows: &[DeadLetterUiRow],
    filters: &DeadLetterUiFilters,
    filter_raw: &DeadLetterUiFilterRaw,
    limit: i64,
    limit_raw: &str,
    refresh: Option<u64>,
) -> Markup {
    let return_to = dead_letter_return_to_path(filters, filter_raw, limit, limit_raw, refresh);
    html! {
        table {
            thead {
                tr {
                    th { "dead_letter_id" }
                    th { "workflow_name" }
                    th { "workflow_exec_id" }
                    th { "task_kind" }
                    th { "attempt" }
                    th { "failed_at" }
                    th { "error_message" }
                    th { "shard_id" }
                    th { "actions" }
                }
            }
            tbody {
                @for row in rows {
                    @let id = row.dead_letter.id.to_string();
                    @let workflow_name = row.workflow_name.as_deref().unwrap_or("unknown");
                    @let task_kind = dead_letter_task_kind_label(&row.dead_letter.task_type);
                    tr {
                        td { code { (id) } }
                        td { (workflow_name) }
                        td {
                            @if let Some(exec_id) = row.dead_letter.workflow_exec_id {
                                @let exec = exec_id.to_string();
                                a href={ "workflows/" (exec) } { code { (exec) } }
                            } @else {
                                "—"
                            }
                        }
                        td { (task_kind) }
                        td { (row.dead_letter.attempts) }
                        td { (format_timestamp(Some(row.dead_letter.failed_at))) }
                        td {
                            (truncate_error(&row.dead_letter.error))
                            (render_dead_letter_detail(row))
                        }
                        td { (row.shard_id.as_i32()) }
                        td {
                            div.actions {
                                form method="post" action="../dead-letters/replay" onsubmit="return confirm('Replay this dead-letter entry?')" {
                                    input type="hidden" name="dead_letter_id" value=(id);
                                    input type="hidden" name="return_to" value=(return_to);
                                    button type="submit" { "Replay" }
                                }
                                form method="post" action="../dead-letters/discard" onsubmit="return confirm('Discard this dead-letter entry?')" {
                                    input type="hidden" name="dead_letter_id" value=(id);
                                    input type="hidden" name="return_to" value=(return_to);
                                    button.danger type="submit" { "Discard" }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn render_dead_letter_detail(row: &DeadLetterUiRow) -> Markup {
    html! {
        details {
            summary { "details" }
            div."detail-block" {
                div {
                    h3 { "Full error" }
                    pre { (row.dead_letter.error) }
                }
                div {
                    h3 { "Original payload" }
                    pre { (pretty_json(&row.dead_letter.input)) }
                }
                div {
                    h3 { "Last 10 events" }
                    @if row.events.is_empty() {
                        div.empty { "No workflow events found." }
                    } @else {
                        table {
                            thead {
                                tr {
                                    th { "#" }
                                    th { "Type" }
                                    th { "Timestamp" }
                                    th { "Data" }
                                }
                            }
                            tbody {
                                @for event in &row.events {
                                    tr {
                                        td { (event.event_id) }
                                        td { code { (event.event_type) } }
                                        td { (format_timestamp(Some(event.timestamp))) }
                                        td { pre { (pretty_json(&event.event_data)) } }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Hidden filter fields for the DLQ page's GET forms — the group-by
/// resubmit form. It routes back through `list_dead_letters_ui`, so it
/// handles an invalid value gracefully like every other GET on this page.
/// Carries the raw text, not the parsed value. This lets an invalid value's
/// inline error survive resubmission, instead of being silently dropped.
/// Same reasoning as the Workers page's `build_worker_query_string` (#1378).
///
/// Do NOT use this for the bulk-action POST forms — see
/// [`render_dead_letter_hidden_filters`], which those forms need instead.
fn render_dead_letter_hidden_filters_raw(
    filters: &DeadLetterUiFilters,
    filter_raw: &DeadLetterUiFilterRaw,
) -> Markup {
    html! {
        @if let Some(workflow_name) = filters.workflow_name.as_deref() {
            input type="hidden" name="workflow_name" value=(workflow_name);
        }
        @if !filter_raw.task_kind.is_empty() {
            input type="hidden" name="task_kind" value=(filter_raw.task_kind);
        }
        @if !filter_raw.failed_after.is_empty() {
            input type="hidden" name="failed_after" value=(filter_raw.failed_after);
        }
        @if !filter_raw.failed_before.is_empty() {
            input type="hidden" name="failed_before" value=(filter_raw.failed_before);
        }
        @if !filter_raw.shard_id.is_empty() {
            input type="hidden" name="shard_id" value=(filter_raw.shard_id);
        }
    }
}

/// Hidden filter fields for the DLQ page's bulk-action POST forms
/// (`../dead-letters/replay`, `../dead-letters/discard`). Carries only the
/// successfully parsed values, never raw text.
///
/// `parse_bulk_dlq_form` (crates/autumn-harvest-plugin/src/api/dlq.rs) re-validates
/// `task_kind`/`failed_after`/`failed_before` strictly and 400s on a bad
/// value. [`render_dead_letter_hidden_filters_raw`] submits an invalid raw
/// value on the GET group-by form, which is safe there. Doing the same
/// here would reintroduce the exact bug this PR fixes, one layer down. The
/// bulk action would abort instead of running, or redisplaying the inline
/// error (#1420). An invalid field is "filter not applied" on this
/// page, so it is simply omitted here. The operator's raw text and
/// the error still redisplay from `return_to`, which is built from the raw
/// query string.
fn render_dead_letter_hidden_filters(filters: &DeadLetterUiFilters) -> Markup {
    html! {
        @if let Some(workflow_name) = filters.workflow_name.as_deref() {
            input type="hidden" name="workflow_name" value=(workflow_name);
        }
        @if let Some(task_kind) = filters.task_kind.map(DeadLetterTaskKind::as_label) {
            input type="hidden" name="task_kind" value=(task_kind);
        }
        @if let Some(failed_after) = filters.failed_after.map(autumn_harvest::time::rfc3339) {
            input type="hidden" name="failed_after" value=(failed_after);
        }
        @if let Some(failed_before) = filters.failed_before.map(autumn_harvest::time::rfc3339) {
            input type="hidden" name="failed_before" value=(failed_before);
        }
        @if let Some(shard_id) = filters.shard_id {
            input type="hidden" name="shard_id" value=(shard_id);
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_dead_letter_pagination(
    page: i64,
    limit: i64,
    limit_raw: &str,
    has_next: bool,
    filters: &DeadLetterUiFilters,
    filter_raw: &DeadLetterUiFilterRaw,
    refresh: Option<u64>,
    page_error: Option<&str>,
) -> Markup {
    let base = build_dead_letter_query_string(limit, limit_raw, filters, filter_raw, refresh);
    html! {
        @if let Some(error) = page_error {
            span.field-error role="alert" { (error) }
        }
        div.pagination {
            @if page > 0 {
                a href={ "dead-letters?page=" (page - 1) (PreEscaped(&base)) } {
                    (PreEscaped("&larr;")) " Previous"
                }
            } @else {
                span.disabled { (PreEscaped("&larr;")) " Previous" }
            }

            span { "Page " (page + 1) }

            @if has_next {
                a href={ "dead-letters?page=" (page + 1) (PreEscaped(&base)) } {
                    "Next " (PreEscaped("&rarr;"))
                }
            } @else {
                span.disabled { "Next " (PreEscaped("&rarr;")) }
            }
        }
    }
}

pub(super) fn build_dead_letter_query_string(
    limit: i64,
    limit_raw: &str,
    filters: &DeadLetterUiFilters,
    filter_raw: &DeadLetterUiFilterRaw,
    refresh: Option<u64>,
) -> String {
    let mut out = String::new();
    // `limit_raw` is non-empty only on a genuine parse failure (see
    // `parse_limit_query_field`), never for a valid-but-clamped value. An
    // invalid limit the operator has not yet corrected must not silently
    // vanish from a Next/Previous link. Same as the Workflows/Workers
    // pages' own query-string builders.
    if !limit_raw.is_empty() {
        let _ = write!(out, "&limit={}", url_encode(limit_raw));
    } else if limit != DEFAULT_DLQ_PAGE_SIZE {
        let _ = write!(out, "&limit={limit}");
    }
    if let Some(workflow_name) = filters.workflow_name.as_deref() {
        let _ = write!(out, "&workflow_name={}", url_encode(workflow_name));
    }
    // Carry the raw text, not the parsed value. This lets an invalid
    // value's inline error persist across pagination, instead of being
    // silently dropped. Same reasoning as `build_query_string`'s
    // started_after/started_before handling on the Workflows page (#1378).
    if !filter_raw.task_kind.is_empty() {
        let _ = write!(out, "&task_kind={}", url_encode(&filter_raw.task_kind));
    }
    if !filter_raw.failed_after.is_empty() {
        let _ = write!(
            out,
            "&failed_after={}",
            url_encode(&filter_raw.failed_after)
        );
    }
    if !filter_raw.failed_before.is_empty() {
        let _ = write!(
            out,
            "&failed_before={}",
            url_encode(&filter_raw.failed_before)
        );
    }
    if !filter_raw.shard_id.is_empty() {
        let _ = write!(out, "&shard_id={}", url_encode(&filter_raw.shard_id));
    }
    if let Some(refresh) = refresh {
        let _ = write!(out, "&refresh={refresh}");
    }
    out
}

fn dead_letter_return_to_path(
    filters: &DeadLetterUiFilters,
    filter_raw: &DeadLetterUiFilterRaw,
    limit: i64,
    limit_raw: &str,
    refresh: Option<u64>,
) -> String {
    let query = build_dead_letter_query_string(limit, limit_raw, filters, filter_raw, refresh);
    if query.is_empty() {
        "../ui/dead-letters".to_string()
    } else {
        format!("../ui/dead-letters?{}", &query[1..])
    }
}

pub(super) const fn dead_letter_task_kind_label(task_type: &str) -> &'static str {
    if task_type.eq_ignore_ascii_case("activity") {
        "Activity"
    } else if task_type.eq_ignore_ascii_case("workflow") {
        "Workflow"
    } else if task_type.eq_ignore_ascii_case("callback") {
        // Issue #605 completion-callback exhaustion. The generic "Replay"
        // action still works for this row. `dlq::replay_dead_letter`
        // delegates it to the completion-delivery redrive primitive (issue
        // #921). So the only UI treatment needed is a clear label.
        "Callback"
    } else {
        "Unknown"
    }
}

pub(super) fn truncate_error(error: &str) -> String {
    const LIMIT: usize = 96;
    let mut chars = error.chars();
    let truncated = chars.by_ref().take(LIMIT).collect::<String>();
    if chars.next().is_some() {
        format!("{truncated}...")
    } else {
        truncated
    }
}

/// `refresh_target` is the current filtered view's URL with no `flash`
/// param. The caller builds it from the same filters, limit, and refresh
/// already in its own scope.
///
/// A dead-letter action redirects here with `flash` appended to
/// `return_to`. `return_to` itself preserves `refresh`. An operator with
/// auto-refresh on would otherwise see this page's targetless `meta
/// refresh` reload that same URL, flash included, on every interval. Each
/// reload would re-announce and re-focus a stale message.
///
/// An explicit `url=` on the tag breaks that loop. The flash still shows
/// and takes focus on the load right after the action. Every reload after
/// that lands on the flash-free URL instead (found in review, PR #1396).
pub(super) fn layout_dead_letters(
    title: &str,
    body: &Markup,
    refresh: Option<u64>,
    refresh_target: &str,
) -> Markup {
    html! {
        (PreEscaped("<!DOCTYPE html>"))
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width,initial-scale=1";
                @if let Some(secs) = refresh {
                    meta http-equiv="refresh" content={ (secs) "; url=" (refresh_target) };
                }
                title { (title) }
                style { (PreEscaped(STYLE)) }
            }
            body {
                header {
                    h1 {
                        a href="workflows" { "🔭 Vantage" }
                        span.subtitle { "Harvest dashboard" }
                    }
                    nav {
                        a href="workflows" { "Workflows" }
                        a href="workers" { "Workers" }
                        a href="schedules" { "Schedules" }
                        a.active href="dead-letters" { "Dead Letters" }
                        a href="build-routing" { "Build Routing" }
                    }
                }
                main { (body) }
                footer { "Operational dashboard — autumn-harvest" }
            }
        }
    }
}
