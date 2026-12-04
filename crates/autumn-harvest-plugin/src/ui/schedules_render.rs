//! Rendering of the schedule list page.

use super::common::format_timestamp;
use super::common::short_id;
use super::common::url_encode;
use super::schedule_actions::schedule_return_to_path;
use super::schedules::DEFAULT_SCHEDULE_PAGE_SIZE;
use super::schedules::ScheduleHealthFilter;
use super::schedules::ScheduleKindFilter;
use super::schedules::SchedulePausedFilter;
use super::schedules::ScheduleUiFilterRaw;
use super::schedules::ScheduleUiFilters;
use super::schedules::schedule_health;
use super::schedules::schedule_is_resumable;
use super::style::STYLE;
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::models::ScheduleDecision;
use autumn_harvest::types::ShardId;
use maud::Markup;
use maud::PreEscaped;
use maud::html;
use std::fmt::Write as _;

// ---------------------------------------------------------------------------
// Schedule rendering helpers
// ---------------------------------------------------------------------------

/// Returns a short distribution string like "3 Workflow, 2 Dag" for all matching rows.
pub(super) fn schedule_kind_distribution(rows: &[(ShardId, HarvestSchedule)]) -> String {
    let mut wf = 0usize;
    let mut dag = 0usize;
    for (_, row) in rows {
        if row.workflow_name.is_some() {
            wf += 1;
        } else {
            dag += 1;
        }
    }
    match (wf, dag) {
        (0, 0) => String::new(),
        (w, 0) => format!("{w} Workflow"),
        (0, d) => format!("{d} Dag"),
        (w, d) => format!("{w} Workflow, {d} Dag"),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_schedules_page(
    rows: &[(ShardId, HarvestSchedule)],
    shard_errors: &[(ShardId, String)],
    is_multi_shard: bool,
    filters: &ScheduleUiFilters,
    filter_raw: &ScheduleUiFilterRaw,
    decisions: &std::collections::HashMap<uuid::Uuid, Vec<ScheduleDecision>>,
    page: i64,
    limit: i64,
    limit_raw: &str,
    has_next: bool,
    total_filtered: usize,
    // Unhealthy counts over the whole *filtered* set, not just this page. The
    // strip is the first thing an operator reads, so a page-scoped count would
    // understate a fleet-wide problem.
    unhealthy_summary: &str,
    distribution: &str,
    refresh: Option<u64>,
    refresh_error: Option<&str>,
    flash: Option<&str>,
    limit_error: Option<&str>,
    page_error: Option<&str>,
) -> Markup {
    // The "show only unhealthy" link forces `health=Unhealthy`, so it clears
    // any stale health error the same way it clears the parsed override.
    let unhealthy_link_raw = ScheduleUiFilterRaw {
        health: String::new(),
        health_error: None,
        ..filter_raw.clone()
    };
    let body = html! {
        h2 { "Schedules" }

        @if let Some(message) = flash {
            div.flash role="status" tabindex="-1" autofocus { (message) }
        }
        @if let Some(error) = refresh_error {
            span.field-error role="alert" { (error) }
        }

        @if !unhealthy_summary.is_empty() {
            div.card.unhealthy-summary role="status" {
                strong { "Needs attention: " }
                (unhealthy_summary)
                " — "
                a href={ "schedules?health=Unhealthy" (PreEscaped(&build_schedule_query_string(limit, limit_raw, &ScheduleUiFilters { health: ScheduleHealthFilter::All, ..filters.clone() }, &unhealthy_link_raw, refresh))) } {
                    "show only unhealthy"
                }
            }
        }

        (render_schedule_filters(filters, filter_raw, limit, limit_raw, limit_error, refresh))
        (render_schedule_bulk_actions(filters, filter_raw, limit, limit_raw, refresh, total_filtered, distribution))

        @if rows.is_empty() && shard_errors.is_empty() {
            div.card.empty {
                @if filters.is_empty() {
                    "No schedules registered."
                } @else {
                    "No schedules match this filter."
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
            // 13 columns (14 multi-shard) overflow a narrow viewport; scroll the
            // table rather than the page.
            div."table-scroll" { (render_schedule_table(rows, is_multi_shard, decisions)) }
        }

        (render_schedule_pagination(page, limit, limit_raw, has_next, filters, filter_raw, refresh, page_error))
    };

    // Auto-refresh must keep the operator on the page they were reading,
    // with no `flash` carried forward — see `layout_schedules`'s own doc
    // comment. It keeps `page`, unlike `schedule_return_to_path`, which
    // deliberately excludes it (a one-time post-action redirect can land
    // back on page 0 without harm; a repeating reload cannot).
    let refresh_target = format!(
        "schedules?page={page}{}",
        build_schedule_query_string(limit, limit_raw, filters, filter_raw, refresh)
    );
    layout_schedules("Schedules · Vantage", &body, refresh, "", &refresh_target)
}

pub(super) fn render_schedule_filters(
    filters: &ScheduleUiFilters,
    filter_raw: &ScheduleUiFilterRaw,
    limit: i64,
    limit_raw: &str,
    limit_error: Option<&str>,
    refresh: Option<u64>,
) -> Markup {
    let target_val = filters.target.as_deref().unwrap_or("");
    let refresh_value = refresh.map(|s| s.to_string()).unwrap_or_default();
    // Echo exactly what the operator typed on a parse failure, matching the
    // Workflows/Workers/DLQ pages' own `render_filters`/
    // `render_worker_filters`/`render_dead_letter_filters`. Falls back to
    // the resolved value when the field was absent or valid.
    let limit_value = if limit_raw.is_empty() {
        limit.to_string()
    } else {
        limit_raw.to_string()
    };

    html! {
        form.filters method="get" action="schedules" {
            label {
                "Target"
                input type="text" name="target" value=(target_val) placeholder="e.g. payment_workflow";
            }
            label {
                "Kind"
                select name="kind" {
                    option value="" selected[filter_raw.kind.is_empty() && filter_raw.kind_error.is_none()] { "All" }
                    option value="Workflow" selected[filters.kind == ScheduleKindFilter::Workflow] { "Workflow" }
                    option value="Dag" selected[filters.kind == ScheduleKindFilter::Dag] { "Dag" }
                    @if filter_raw.kind_error.is_some() {
                        option value=(filter_raw.kind) selected { (filter_raw.kind) }
                    }
                }
                @if let Some(error) = &filter_raw.kind_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Paused"
                select name="paused" {
                    option value="" selected[filter_raw.paused.is_empty() && filter_raw.paused_error.is_none()] { "All" }
                    option value="Paused" selected[filters.paused == SchedulePausedFilter::Paused] { "Paused" }
                    option value="Active" selected[filters.paused == SchedulePausedFilter::Active] { "Active" }
                    @if filter_raw.paused_error.is_some() {
                        option value=(filter_raw.paused) selected { (filter_raw.paused) }
                    }
                }
                @if let Some(error) = &filter_raw.paused_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Health"
                select name="health" {
                    option value="" selected[filter_raw.health.is_empty() && filter_raw.health_error.is_none()] { "All" }
                    option value="Unhealthy" selected[filters.health == ScheduleHealthFilter::Unhealthy] { "Unhealthy" }
                    option value="Healthy" selected[filters.health == ScheduleHealthFilter::Healthy] { "Healthy" }
                    @if filter_raw.health_error.is_some() {
                        option value=(filter_raw.health) selected { (filter_raw.health) }
                    }
                }
                @if let Some(error) = &filter_raw.health_error {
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
                // correct their own bad input. Matches the Workflows,
                // Workers and DLQ pages' "Per page" fields.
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
            a.reset href="schedules" { "Reset" }
        }
    }
}

pub(super) fn render_schedule_bulk_actions(
    filters: &ScheduleUiFilters,
    filter_raw: &ScheduleUiFilterRaw,
    limit: i64,
    limit_raw: &str,
    refresh: Option<u64>,
    total_matching: usize,
    distribution: &str,
) -> Markup {
    let return_qs = build_schedule_query_string(limit, limit_raw, filters, filter_raw, refresh);
    let return_to = schedule_return_to_path(filters, filter_raw, limit, limit_raw, refresh);
    let dist_suffix = if distribution.is_empty() {
        String::new()
    } else {
        format!(" ({distribution})")
    };
    html! {
        div."bulk-actions" {
            form method="post" action="schedules/bulk-pause"
                onsubmit={ "return confirm('Pause " (total_matching) " matching schedule(s)" (&dist_suffix) "?')" } {
                (render_schedule_hidden_filters(filters))
                input type="hidden" name="return_to" value=(return_to);
                button type="submit" disabled[total_matching == 0] {
                    "Pause all matching (" (total_matching) ")"
                }
            }
            form method="post" action="schedules/bulk-resume"
                onsubmit={ "return confirm('Resume " (total_matching) " matching schedule(s)" (&dist_suffix) "?')" } {
                (render_schedule_hidden_filters(filters))
                input type="hidden" name="return_to" value=(return_to);
                button type="submit" disabled[total_matching == 0] {
                    "Resume all matching (" (total_matching) ")"
                }
            }
            @if !return_qs.is_empty() {
                span { "Filters active" }
            }
        }
    }
}

fn render_schedule_hidden_filters(filters: &ScheduleUiFilters) -> Markup {
    html! {
        @if let Some(ref target) = filters.target {
            input type="hidden" name="target" value=(target);
        }
        @if !matches!(filters.kind, ScheduleKindFilter::All) {
            input type="hidden" name="kind" value=(filters.kind.as_label());
        }
        @if !matches!(filters.paused, SchedulePausedFilter::All) {
            input type="hidden" name="paused" value=(filters.paused.as_label());
        }
        @if !matches!(filters.health, ScheduleHealthFilter::All) {
            input type="hidden" name="health" value=(filters.health.as_label());
        }
        @if let Some(shard_id) = filters.shard_id {
            input type="hidden" name="shard_id" value=(shard_id);
        }
    }
}

#[allow(clippy::too_many_lines)]
pub(super) fn render_schedule_table(
    rows: &[(ShardId, HarvestSchedule)],
    is_multi_shard: bool,
    decisions: &std::collections::HashMap<uuid::Uuid, Vec<ScheduleDecision>>,
) -> Markup {
    html! {
        table {
            thead {
                tr {
                    th { "Schedule ID" }
                    th { "Kind" }
                    th { "Target" }
                    th { "Expression" }
                    th { "Timezone" }
                    th { "Next Run" }
                    th { "Last Run" }
                    th { "Health" }
                    th { "Overlap" }
                    th { "Catchup" }
                    th { "Bounded runs" }
                    th { "Created" }
                    @if is_multi_shard { th { "Shard" } }
                    th { "Actions" }
                }
            }
            tbody {
                @for (shard_id, row) in rows {
                    @let id_str = row.id.to_string();
                    @let kind_label = if row.dag_name.is_some() { "Dag" } else { "Workflow" };
                    @let target_name = row.workflow_name.as_deref()
                        .or(row.dag_name.as_deref())
                        .unwrap_or("—");
                    @let expr = row.schedule_expr.as_deref().unwrap_or("—");
                    @let health = schedule_health(row);
                    tr class=[(!health.is_healthy()).then_some("schedule-unhealthy")] {
                        td { code { (short_id(&id_str)) } }
                        td { (kind_label) }
                        td {
                            code { (target_name) }
                            @if let Some(s_decisions) = decisions.get(&row.id) {
                                @if !s_decisions.is_empty() {
                                    div style="margin-top: 6px" {
                                        details {
                                            summary style="font-size: 11px; color: #93c5fd; cursor: pointer" { "Recent Decisions (" (s_decisions.len()) ")" }
                                            div style="display: flex; flex-direction: column; gap: 4px; padding: 6px; background: #0f172a; border-radius: 4px; margin-top: 4px; font-size: 11px; max-width: 400px" {
                                                @for dec in s_decisions {
                                                    @let dec_badge_class = match dec.decision.as_str() {
                                                        "fired" => "badge COMPLETED",
                                                        "skipped" => "badge Active",
                                                        "suppressed_paused" => "badge CANCELLED",
                                                        "backfilled" => "badge RUNNING",
                                                        _ => "badge UNKNOWN",
                                                    };
                                                    div style="display: flex; align-items: center; justify-content: space-between; gap: 8px" {
                                                        span class=(dec_badge_class) style="font-size: 10px; padding: 1px 6px" { (dec.decision) }
                                                        span style="color: #cbd5e1; font-family: monospace" { (dec.reason_code) }
                                                        span style="color: #94a3b8" { (format_timestamp(Some(dec.occurred_at))) }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        td { code { (expr) } }
                        td {
                            @if row.timezone == "UTC" {
                                span class="timezone-utc" { "UTC" }
                            } @else {
                                span.badge.timezone { (row.timezone) }
                            }
                        }
                        td { (schedule_next_fire_cell(row)) }
                        td { (format_timestamp(row.last_run_at)) }
                        td {
                            @if health.is_healthy() {
                                (schedule_state_badge(false))
                            } @else {
                                div.health-badges { (render_schedule_health_badges(row)) }
                            }
                        }
                        td { code { (schedule_overlap_label(row)) } }
                        td { code { (schedule_catchup_label(row)) } }
                        td { (schedule_bounded_runs_label(row)) }
                        td { (format_timestamp(Some(row.created_at))) }
                        @if is_multi_shard { td { (shard_id.as_i32()) } }
                        td {
                            div.actions {
                                a.drilldown href={ (schedule_leaf_path(&id_str, "preview")) } {
                                    "Preview"
                                }
                                a.drilldown href={ (schedule_leaf_path(&id_str, "runs")) } {
                                    "Runs"
                                }
                                a.drilldown href={ (schedule_leaf_path(&id_str, "backfill")) } {
                                    "Backfill"
                                }
                                @if schedule_is_resumable(row) {
                                    form method="post"
                                        action={ "schedules/" (id_str) "/resume" }
                                        onsubmit="return confirm('Resume this schedule?')" {
                                        button type="submit" { "Resume" }
                                    }
                                } @else {
                                    form method="post"
                                        action={ "schedules/" (id_str) "/pause" }
                                        onsubmit="return confirm('Pause this schedule?')" {
                                        button type="submit" { "Pause" }
                                    }
                                }
                                form method="post"
                                    action={ "schedules/" (id_str) "/trigger-now" }
                                    onsubmit={
                                        @if row.is_paused {
                                            "return confirm('This schedule is paused. Force a manual run anyway?')"
                                        } @else {
                                            "return confirm('Trigger a one-off run of this schedule now?')"
                                        }
                                    } {
                                    button.secondary type="submit" { "Run now" }
                                }
                                form method="post"
                                    action={ "schedules/" (id_str) "/delete" }
                                    onsubmit={ "return confirm('Delete schedule " (id_str) "? This cannot be undone.')" } {
                                    button.danger type="submit" { "Delete" }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

// ── issue #951: schedule health, policy cells and drill-down links ───────────

/// Badges for a row's unhealthy states (issue #951 AC3).
///
/// Renders **nothing** for a healthy schedule (the calm-row requirement). The
/// caller decides what a healthy row shows instead; the list shows the
/// existing "Active" state badge.
pub(super) fn render_schedule_health_badges(row: &HarvestSchedule) -> Markup {
    let health = schedule_health(row);
    html! {
        @if health.auto_paused {
            span.badge.FAILED role="status"
                aria-label="Health: auto-paused after consecutive failures" {
                "Auto-paused"
            }
        } @else if health.paused {
            span.badge.CANCELLED role="status" aria-label="Health: paused" { "Paused" }
        }
        @if health.exhausted {
            // No `aria-label`: it would *replace* the accessible name, and the
            // visible text already carries the reason. `state_badge`'s label is
            // a superset of its text; here it would be a subset.
            span.badge.TERMINATED role="status" {
                "Exhausted"
                @match row.exhausted_reason {
                    Some(ref reason) => { ": " (reason) }
                    // Bounded out on the live fields, before a tick stamped
                    // `exhausted_at`/`exhausted_reason` — say which bound.
                    None => {
                        @if row.max_runs.is_some_and(|max| max > 0 && row.runs_started >= max) {
                            ": run budget spent"
                        } @else if row.end_at.is_some() {
                            ": past end_at"
                        }
                    }
                }
            }
        }
        @if health.catchup_dropped {
            span.badge.FAILED role="status" {
                "Catchup dropped ×" (row.last_catchup_dropped)
            }
        }
    }
}

/// The effective catchup policy (#484) plus its window and most-recent drop
/// count, as one compact cell.
pub(super) fn schedule_catchup_label(row: &HarvestSchedule) -> String {
    let policy = autumn_harvest::policy::CatchupPolicy::from_db(
        row.catchup_policy.as_deref(),
        row.catchup_window_secs,
        row.catchup,
    );
    let mut out = policy.as_str().to_string();
    if matches!(policy, autumn_harvest::policy::CatchupPolicy::Window(_)) {
        let secs = row.catchup_window_secs.unwrap_or(0);
        let _ = write!(out, " ({secs}s)");
    }
    if row.last_catchup_dropped > 0 {
        let _ = write!(out, " · dropped {}", row.last_catchup_dropped);
    }
    out
}

/// The bounded-run state (#478): remaining budget, `end_at` cutoff, and the
/// machine-readable exhaustion reason once it has fired for the last time.
pub(super) fn schedule_bounded_runs_label(row: &HarvestSchedule) -> String {
    let mut parts: Vec<String> = Vec::new();
    // `max_runs = 0` is the engine's "unlimited", not a spent budget — every
    // bound check guards on `max > 0`. Rendering it as "0 of 0 left" would tell
    // an operator a schedule that fires forever has stopped.
    if let Some(max) = row.max_runs.filter(|max| *max > 0) {
        let remaining = crate::api::remaining_runs_budget(max, row.runs_started);
        parts.push(format!("{remaining} of {max} left"));
    }
    if let Some(end_at) = row.end_at {
        parts.push(format!("ends {}", format_timestamp(Some(end_at))));
    }
    if let Some(ref reason) = row.exhausted_reason {
        parts.push(format!("exhausted: {reason}"));
    }
    if parts.is_empty() {
        "—".to_string()
    } else {
        parts.join(" · ")
    }
}

/// The overlap policy (#241), with the buffered depth (and cap) when the policy
/// is one that buffers.
pub(super) fn schedule_overlap_label(row: &HarvestSchedule) -> String {
    let mut out = row.overlap_policy.clone();
    match row.overlap_policy.as_str() {
        "buffer_one" | "buffer_all" => {
            let depth =
                autumn_harvest::scheduler::parse_buffered_runs_pub(&row.buffered_runs).len();
            let _ = write!(out, " · buffered {depth}");
            if row.overlap_policy == "buffer_all" {
                let _ = write!(out, "/{}", row.buffer_all_max);
            }
        }
        _ => {}
    }
    out
}

/// The next-fire cell: `next_run_at`, plus the jitter-adjusted
/// `effective_fire_time` (#240) when — and only when — jitter is configured.
///
/// Delegates to `api::effective_fire_time` rather than recomputing the jitter
/// offset, so the page can never disagree with `GET /admin/schedules`.
pub(super) fn schedule_next_fire_cell(row: &HarvestSchedule) -> Markup {
    let effective = crate::api::effective_fire_time(row.id, row.next_run_at, row.jitter_secs);
    html! {
        (format_timestamp(row.next_run_at))
        @if let Some(effective_at) = effective {
            div.subtle {
                "effective " (format_timestamp(Some(effective_at)))
                " (jitter ≤ " (row.jitter_secs) "s)"
            }
        }
    }
}

/// One-line count of the unhealthy schedules in the current result set, or the
/// empty string when everything is healthy (AC3: nothing to shout about).
pub(super) fn schedule_health_summary(rows: &[(ShardId, HarvestSchedule)]) -> String {
    let (mut paused, mut exhausted, mut dropped) = (0usize, 0usize, 0usize);
    for (_, row) in rows {
        let health = schedule_health(row);
        if health.paused || health.auto_paused {
            paused += 1;
        }
        if health.exhausted {
            exhausted += 1;
        }
        if health.catchup_dropped {
            dropped += 1;
        }
    }
    let mut parts: Vec<String> = Vec::new();
    if paused > 0 {
        parts.push(format!("{paused} paused"));
    }
    if exhausted > 0 {
        parts.push(format!("{exhausted} exhausted"));
    }
    if dropped > 0 {
        parts.push(format!("{dropped} catchup-dropped"));
    }
    parts.join(" · ")
}

/// The schedule's display name (workflow or DAG target), or `—`.
pub(super) fn schedule_target_name(row: &HarvestSchedule) -> &str {
    row.workflow_name
        .as_deref()
        .or(row.dag_name.as_deref())
        .unwrap_or("—")
}

/// Relative prefix reaching the UI mount point from a `/schedules/{id}/{leaf}`
/// drill-down.
///
/// Vantage mounts under a caller-configured prefix, so every link is relative.
/// A drill-down is served at `<mount>/schedules/{id}/{leaf}`, whose RFC 3986
/// base directory is `<mount>/schedules/{id}/` — two segments below the mount
/// point. Every link *out* of a drill-down (nav chrome included) must carry
/// this prefix. A link without it silently resolves under the schedule id
/// and 404s.
pub(super) const SCHEDULE_DRILLDOWN_BASE: &str = "../../";

/// Href from a drill-down page to another `schedules/{id}/{leaf}` page.
pub(super) fn schedule_drilldown_href(id: &str, leaf: &str) -> String {
    format!("{SCHEDULE_DRILLDOWN_BASE}{}", schedule_leaf_path(id, leaf))
}

/// The `schedules/{id}/{leaf}` path fragment. Correct as-is from the list page
/// (base `<mount>/`); prefix it with [`SCHEDULE_DRILLDOWN_BASE`] from a
/// drill-down.
pub(super) fn schedule_leaf_path(id: &str, leaf: &str) -> String {
    format!("schedules/{id}/{leaf}")
}

pub(super) fn schedule_state_badge(is_paused: bool) -> Markup {
    if is_paused {
        html! { span.badge.CANCELLED { "Paused" } }
    } else {
        html! { span.badge.Active { "Active" } }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_schedule_pagination(
    page: i64,
    limit: i64,
    limit_raw: &str,
    has_next: bool,
    filters: &ScheduleUiFilters,
    filter_raw: &ScheduleUiFilterRaw,
    refresh: Option<u64>,
    page_error: Option<&str>,
) -> Markup {
    let base = build_schedule_query_string(limit, limit_raw, filters, filter_raw, refresh);
    html! {
        @if let Some(error) = page_error {
            span.field-error role="alert" { (error) }
        }
        div.pagination {
            @if page > 0 {
                a href={ "schedules?page=" (page - 1) (PreEscaped(&base)) } {
                    (PreEscaped("&larr;")) " Previous"
                }
            } @else {
                span.disabled { (PreEscaped("&larr;")) " Previous" }
            }
            span { "Page " (page + 1) }
            @if has_next {
                a href={ "schedules?page=" (page + 1) (PreEscaped(&base)) } {
                    "Next " (PreEscaped("&rarr;"))
                }
            } @else {
                span.disabled { "Next " (PreEscaped("&rarr;")) }
            }
        }
    }
}

pub(super) fn build_schedule_query_string(
    limit: i64,
    limit_raw: &str,
    filters: &ScheduleUiFilters,
    filter_raw: &ScheduleUiFilterRaw,
    refresh: Option<u64>,
) -> String {
    let mut out = String::new();
    // `limit_raw` is non-empty only on a genuine parse failure (see
    // `parse_limit_query_field`), never for a valid-but-clamped value. An
    // invalid limit the operator has not yet corrected must not silently
    // vanish from a Next/Previous link. Same as the Workflows/Workers/DLQ
    // pages' own query-string builders.
    if !limit_raw.is_empty() {
        let _ = write!(out, "&limit={}", url_encode(limit_raw));
    } else if limit != DEFAULT_SCHEDULE_PAGE_SIZE {
        let _ = write!(out, "&limit={limit}");
    }
    if let Some(ref target) = filters.target {
        let _ = write!(out, "&target={}", url_encode(target));
    }
    // Carry the raw text, not the parsed value. This lets an invalid
    // value's inline error persist across pagination, instead of being
    // silently dropped. Same reasoning as `build_dead_letter_query_string`'s
    // task_kind/failed_after/failed_before handling on the DLQ page
    // (#1378, #1420).
    if !filter_raw.kind.is_empty() {
        let _ = write!(out, "&kind={}", url_encode(&filter_raw.kind));
    }
    if !filter_raw.paused.is_empty() {
        let _ = write!(out, "&paused={}", url_encode(&filter_raw.paused));
    }
    if !filter_raw.health.is_empty() {
        let _ = write!(out, "&health={}", url_encode(&filter_raw.health));
    }
    if !filter_raw.shard_id.is_empty() {
        let _ = write!(out, "&shard_id={}", url_encode(&filter_raw.shard_id));
    }
    if let Some(secs) = refresh {
        let _ = write!(out, "&refresh={secs}");
    }
    out
}

/// Chrome for the schedules pages.
///
/// `base_href` is the relative prefix that reaches the UI mount point from the
/// page being rendered, exactly as [`layout`] takes one. The list at
/// `/schedules` passes `""`. The `/schedules/{id}/{leaf}` drill-downs pass
/// [`SCHEDULE_DRILLDOWN_BASE`] (`../../`). Without it every nav link on a
/// drill-down resolves relative to `/schedules/{id}/` and 404s.
/// `refresh_target` is the current filtered list view's URL, page
/// included, with no `flash` param. Only the list page passes a real
/// one. The drill-down pages never enable `refresh`, so an empty string
/// is fine there. The `@if let Some(secs)` guard below never renders the
/// tag in that case.
///
/// A bulk action redirects here with `flash` appended to `return_to`.
/// `return_to` itself preserves `refresh`. Without an explicit target,
/// an operator with auto-refresh on would see this page's meta refresh
/// reload that same flash-bearing URL on every interval. Each reload
/// would re-announce and re-focus a stale message. `layout_dead_letters`
/// already applies the same fix (PR #1396). The case became reachable once
/// the bulk actions preserved `refresh` through `return_to` (PR #1437).
pub(super) fn layout_schedules(
    title: &str,
    body: &Markup,
    refresh: Option<u64>,
    base_href: &str,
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
                        a href={ (base_href) "workflows" } { "🔭 Vantage" }
                        span.subtitle { "Harvest dashboard" }
                    }
                    nav {
                        a href={ (base_href) "workflows" } { "Workflows" }
                        a href={ (base_href) "workers" } { "Workers" }
                        a.active href={ (base_href) "schedules" } { "Schedules" }
                        a href={ (base_href) "dead-letters" } { "Dead Letters" }
                        a href={ (base_href) "build-routing" } { "Build Routing" }
                    }
                }
                main { (body) }
                footer { "Operational dashboard — autumn-harvest" }
            }
        }
    }
}
