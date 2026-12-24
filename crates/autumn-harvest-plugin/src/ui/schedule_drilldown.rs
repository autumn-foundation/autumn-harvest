//! Schedule preview and run history pages.

use super::KNOWN_STATES;
use super::common::format_timestamp;
use super::common::short_id;
use super::common::state_badge;
use super::common::url_encode;
use super::schedules::schedule_health;
use super::schedules_render::SCHEDULE_DRILLDOWN_BASE;
use super::schedules_render::layout_schedules;
use super::schedules_render::render_schedule_health_badges;
use super::schedules_render::schedule_drilldown_href;
use super::schedules_render::schedule_state_badge;
use super::schedules_render::schedule_target_name;
use crate::api::HarvestApiState;
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::extract::Path;
use autumn_web::extract::Query;
use autumn_web::reexports::axum;
use axum::Extension;
use maud::Markup;
use maud::PreEscaped;
use maud::html;
use serde::Deserialize;
use std::fmt::Write as _;

// ── issue #951: schedule drill-downs — preview, run history, backfill ────────
//
// Every one of these is a *presentation* slice over an already-shipped,
// already-audited API:
//
//   * preview      → `api::compute_schedule_preview_for` (`GET /admin/schedules/{id}/preview`, #348/#543)
//   * run history  → `api::load_schedule_runs`        (`GET /admin/schedules/{id}/runs`, #534/#762)
//   * backfill     → `api::schedule_backfill`         (`POST /admin/schedules/{id}/backfill`, #337)
//
// They call those functions directly rather than reimplementing them. So the
// page cannot drift from the API on bounded-run truncation, cross-shard
// partial results, or the audit trail. No new endpoint, no new event variant,
// no migration.

/// Query parameters for the preview drill-down.
#[derive(Debug, Deserialize)]
pub struct SchedulePreviewUiParams {
    // `count` is `String`, not `usize`. Same fix as `page`/`limit` on the
    // Workflows, Workers, DLQ and Schedules pages. Same fix as `node`/
    // `refresh` on the DAG detail page (#1333/#1378/#1420/#1437/#1540/
    // #1560/#1588/#1619/#1630). A numeric-typed field fails axum's query
    // deserialization on non-numeric text. It fails with a bare 400 before
    // this handler ever runs. That discards the whole preview page for a
    // bookmarked or hand-edited `?count=` value. Clamped to 1..=100 by the
    // API.
    #[serde(default)]
    pub count: Option<String>,
}

/// Query parameters for the run-history drill-down.
#[derive(Debug, Deserialize)]
pub struct ScheduleRunsUiParams {
    // `limit` is `String`, not `i64`. Same fix as `count` above and as
    // `page`/`limit` on the list pages (#1333/#1378/#1420/#1437/#1540/
    // #1560/#1588/#1619). A numeric-typed field fails axum's query
    // deserialization on non-numeric text. It fails with a bare 400 before
    // this handler ever runs. That discards the `origin`/`state` filters
    // already on the URL, along with everything else on the page.
    #[serde(default)]
    limit: Option<String>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    origin: Option<String>,
    #[serde(default)]
    state: Option<String>,
    /// Flash message carried over from a committed backfill's redirect.
    #[serde(default)]
    flash: Option<String>,
}

/// The run-history view's own filter state, which the page re-emits on its
/// "Next" link. A keyset cursor is only meaningful under the filters it was
/// computed with, so dropping them would silently page into different data.
#[derive(Debug, Clone, Default)]
pub(super) struct ScheduleRunsView {
    pub(super) limit: Option<i64>,
    /// The raw, unparsed `limit` text on a parse failure. Echoed back into
    /// the "Rows" field so the operator's own bad input stays visible,
    /// instead of silently reverting to blank. Empty when `limit` parsed
    /// cleanly or was omitted.
    pub(super) limit_raw: String,
    pub(super) origin: Option<String>,
    pub(super) state: Option<String>,
}

impl ScheduleRunsView {
    /// Query-string suffix (leading `&`) carrying the filters, for the next-page link.
    pub(super) fn query_suffix(&self) -> String {
        let mut out = String::new();
        // PR #1641: prefer `limit_raw` over `limit` when a parse failure
        // left it set. Otherwise the Next link would
        // drop the operator's bad text, and its `role="alert"` context,
        // on the very click meant to keep their place. It would silently
        // revert to the default instead of carrying the correction
        // forward.
        if !self.limit_raw.is_empty() {
            let _ = write!(out, "&limit={}", url_encode(&self.limit_raw));
        } else if let Some(limit) = self.limit {
            let _ = write!(out, "&limit={limit}");
        }
        if let Some(ref origin) = self.origin {
            let _ = write!(out, "&origin={}", url_encode(origin));
        }
        if let Some(ref state) = self.state {
            let _ = write!(out, "&state={}", url_encode(state));
        }
        out
    }
}

/// Resolve the schedule row for a drill-down page.
///
/// Delegates to the API's own `resolve_schedule_with_shard` rather than the
/// list page's `find_schedule_row`, so the three outcomes stay distinct and
/// match the endpoints these pages render:
///
/// * an unparseable id is a `400`;
/// * "checked every expected shard, no such row" is a `404`;
/// * "a shard could not be checked, so existence is indeterminate" is a `503`.
///
/// `find_schedule_row` collapses the last two into "not found". During a
/// shard outage that would tell an operator that a schedule they can see on
/// the list page has been deleted. The API's `503` exists to prevent that
/// false negative.
pub(super) async fn load_schedule_for_drilldown(
    api_state: &HarvestApiState,
    id_str: &str,
) -> Result<(HarvestSchedule, ShardId), AutumnError> {
    let id = uuid::Uuid::parse_str(id_str.trim()).map_err(|_| {
        AutumnError::bad_request_msg(format!("invalid schedule id '{id_str}'; expected a UUID"))
    })?;
    crate::api::resolve_schedule_with_shard(api_state, id).await
}

/// `GET /schedules/{id}/preview` — the next N fire times for one schedule
/// (issue #951 AC5, over the #348 preview endpoint).
///
/// Read-only and ungated, matching `GET /admin/schedules/{id}/preview`.
pub(super) async fn schedule_preview_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id_str): Path<String>,
    Query(params): Query<SchedulePreviewUiParams>,
) -> Result<Markup, AutumnError> {
    let (row, shard_id) = load_schedule_for_drilldown(&api_state, &id_str).await?;
    let (count, count_error) = parse_schedule_preview_count_query_field(params.count.as_deref());
    // Pass the row, not the id. `compute_schedule_preview`'s own lookup stops
    // at the first unreachable shard. It would fail a preview for a schedule
    // the resilient resolver above already found on a later shard.
    let preview = crate::api::compute_schedule_preview_for(
        &api_state,
        row.clone(),
        count,
        jiff::Timestamp::now(),
    )
    .await?;
    Ok(render_schedule_preview_page(
        &row,
        shard_id,
        &preview,
        count,
        count_error.as_deref(),
    ))
}

/// Default number of projected fire times on the preview drill-down.
pub(super) const SCHEDULE_PREVIEW_DEFAULT_COUNT: usize = 10;

/// Parses the preview page's `count` query parameter — how many fire times
/// to project.
///
/// A non-numeric value falls back to [`SCHEDULE_PREVIEW_DEFAULT_COUNT`] and
/// reports the bad value inline, instead of aborting the whole page. Same
/// contract as [`parse_dag_node_query_field`]. This page has no form field
/// backing `count` — it is link/URL-driven only. So the caller renders the
/// error as a page-level notice, rather than next to a control.
pub fn parse_schedule_preview_count_query_field(raw: Option<&str>) -> (usize, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (SCHEDULE_PREVIEW_DEFAULT_COUNT, None);
    };
    trimmed.parse::<usize>().map_or_else(
        |_| {
            (
                SCHEDULE_PREVIEW_DEFAULT_COUNT,
                Some(format!(
                    "Invalid count '{trimmed}'; expected a whole number. \
                     Showing {SCHEDULE_PREVIEW_DEFAULT_COUNT} entries."
                )),
            )
        },
        |parsed| (parsed.clamp(1, 100), None),
    )
}

#[allow(clippy::too_many_lines)]
pub fn render_schedule_preview_page(
    row: &HarvestSchedule,
    shard_id: ShardId,
    preview: &crate::api::SchedulePreview,
    count: usize,
    count_error: Option<&str>,
) -> Markup {
    let id_str = row.id.to_string();
    let body = html! {
        @if let Some(error) = count_error {
            span.field-error role="alert" { (error) }
        }
        h2 { "Fire-time preview — " code { (schedule_target_name(row)) } }
        (render_schedule_drilldown_header(row, shard_id, "preview"))

        @if preview.is_paused || row.auto_paused_at.is_some() {
            div.degraded-banner role="status" tabindex="-1" autofocus {
                @if row.auto_paused_at.is_some() && !preview.is_paused {
                    strong { "Schedule is auto-paused. " }
                    "The scheduler excludes auto-paused schedules from firing (#360), "
                    "so no fire times are projected until it is resumed."
                } @else {
                    strong { "Schedule is paused. " }
                    "No fire times are projected while a schedule is paused."
                }
                @if let Some(ref reason) = preview.pause_reason {
                    " Reason: " (reason)
                }
            }
        }
        @if let Some(ref reason) = preview.exhausted_reason {
            div.degraded-banner role="status" tabindex="-1" autofocus {
                strong { "Schedule is exhausted. " }
                "It will never fire again (" (reason) ")."
            }
        }
        @if preview.entries.is_empty() {
            div.card.empty {
                "No upcoming fire times."
                @if preview.remaining_runs == Some(0) {
                    " The run budget is spent."
                } @else if row.auto_paused_at.is_some() {
                    " The schedule is auto-paused."
                } @else if let Some(end_at) = preview.end_at {
                    " The window ends " (format_timestamp(Some(end_at))) "."
                } @else if !preview.is_paused && preview.exhausted_reason.is_none() {
                    " The schedule expression produces no future firings "
                    "(a manual-only or unparseable expression)."
                }
            }
        } @else {
            div.card {
                dl.kv {
                    dt { "Projected from" } dd { (format_timestamp(Some(preview.from))) }
                    dt { "Entries requested" } dd { (count) }
                    @if let Some(remaining) = preview.remaining_runs {
                        dt { "Remaining run budget" } dd { (remaining) }
                    }
                    @if let Some(end_at) = preview.end_at {
                        dt { "Ends at" } dd { (format_timestamp(Some(end_at))) }
                    }
                }
            }
            table {
                thead {
                    tr {
                        th { "#" }
                        th { "Scheduled (UTC)" }
                        th { "Local (" (row.timezone) ")" }
                        th { "Effective (UTC)" }
                        th { "Reason" }
                        th { "Jitter window" }
                        th { "Overlap risk" }
                    }
                }
                tbody {
                    @for (idx, entry) in preview.entries.iter().enumerate() {
                        tr {
                            td { (idx + 1) }
                            td { (format_timestamp(Some(entry.scheduled_at))) }
                            td { code { (entry.local_at) } }
                            td {
                                @match entry.effective_at {
                                    Some(effective_at) => {
                                        (format_timestamp(Some(effective_at)))
                                    }
                                    None => {
                                        span.badge.CANCELLED role="status"
                                            aria-label="Firing suppressed" { "suppressed" }
                                    }
                                }
                            }
                            td { code { (entry.reason) } }
                            td {
                                @match (entry.jitter_earliest_at, entry.jitter_latest_at) {
                                    (Some(earliest), Some(latest)) => {
                                        (format_timestamp(Some(earliest)))
                                        " → "
                                        (format_timestamp(Some(latest)))
                                    }
                                    _ => { "—" }
                                }
                            }
                            td {
                                @if entry.would_skip_if_active {
                                    span.badge.FAILED role="status"
                                        aria-label="May be skipped by the overlap policy" {
                                        "may be skipped"
                                    }
                                } @else {
                                    "—"
                                }
                            }
                        }
                    }
                }
            }
            p.note {
                "\"Overlap risk\" is advisory: the preview is stateless and cannot know how "
                "many runs will be active when the slot arrives."
            }
        }

        div.actions {
            a.drilldown href=(schedule_drilldown_href(&id_str, "runs")) { "Run history" }
            a.drilldown href=(schedule_drilldown_href(&id_str, "backfill")) { "Backfill" }
        }
    };
    layout_schedules(
        "Schedule preview · Vantage",
        &body,
        None,
        SCHEDULE_DRILLDOWN_BASE,
        "",
    )
}

/// `GET /schedules/{id}/runs` — per-schedule run history (issue #951 AC7, over
/// the #534/#762 runs endpoint).
///
/// Admin-gated to match `GET /admin/schedules/{id}/runs`, which is the only
/// schedule read route the API gates.
pub(super) async fn schedule_runs_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id_str): Path<String>,
    Query(params): Query<ScheduleRunsUiParams>,
) -> Result<Markup, AutumnError> {
    let (row, shard_id) = load_schedule_for_drilldown(&api_state, &id_str).await?;
    let schedule_id = row.id;
    schedule_runs_page(&row, shard_id, &params, |runs_params| {
        crate::api::load_schedule_runs(&api_state, schedule_id, runs_params)
    })
    .await
}

/// The run history page of `row`. Both backends render it.
///
/// `load` reads one page of runs with the parsed query. The query parser,
/// the limit fallback and the render are shared, so the page answers alike
/// on each backend.
pub async fn schedule_runs_page<F, Fut>(
    row: &HarvestSchedule,
    shard_id: ShardId,
    params: &ScheduleRunsUiParams,
    load: F,
) -> Result<Markup, AutumnError>
where
    F: FnOnce(crate::schedule_runs::ScheduleRunsParams) -> Fut,
    Fut: std::future::Future<
            Output = Result<crate::schedule_runs::ScheduleRunsResponse, AutumnError>,
        >,
{
    // `limit` is parsed here, ahead of the endpoint's own parser below. A
    // non-numeric value then degrades to the default, instead of ever
    // reaching `from_query_pairs` as bad input. This matches how the list
    // pages' `page`/`limit` fields are parsed before their own filters are
    // built.
    let (limit, limit_raw, limit_error) =
        parse_schedule_runs_limit_query_field(params.limit.as_deref());

    // Build the rest of the query through the endpoint's own parser. The UI
    // then applies the same clamping, vocabulary validation and cursor
    // format as the API.
    let mut pairs: Vec<(String, String)> = Vec::new();
    if let Some(limit) = limit {
        pairs.push(("limit".to_string(), limit.to_string()));
    }
    if let Some(ref cursor) = params.cursor {
        pairs.push(("cursor".to_string(), cursor.clone()));
    }
    if let Some(ref origin) = params.origin
        && !origin.trim().is_empty()
    {
        pairs.push(("origin".to_string(), origin.clone()));
    }
    if let Some(ref state) = params.state
        && !state.trim().is_empty()
    {
        pairs.push(("state".to_string(), state.clone()));
    }
    let runs_params =
        crate::schedule_runs::ScheduleRunsParams::from_query_pairs(&pairs, jiff::Timestamp::now())
            .map_err(AutumnError::bad_request_msg)?;

    let view = ScheduleRunsView {
        limit,
        limit_raw,
        origin: params
            .origin
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        state: params
            .state
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
    };

    let response = load(runs_params).await?;
    Ok(render_schedule_runs_page(
        row,
        shard_id,
        &response,
        &view,
        params.flash.as_deref(),
        limit_error.as_deref(),
    ))
}

/// Parses the run-history page's `limit` query parameter.
///
/// A non-numeric value falls back to no limit — the endpoint's own default,
/// [`crate::schedule_runs::DEFAULT_LIMIT`]. It reports the bad value
/// inline, next to the "Rows" field, instead of aborting the whole page.
/// Same contract as [`parse_limit_query_field`] on the list pages,
/// including echoing the raw text back for redisplay.
///
/// A numeric-but-out-of-range value (`limit=0`, `limit=100000`) is clamped
/// silently to `[1, MAX_LIMIT]`, matching [`parse_limit_query_field`]'s own
/// contract. It is not left for
/// [`crate::schedule_runs::ScheduleRunsParams::from_query_pairs`] to
/// reject.
///
/// PR #1641: the "Rows" field used to be `type="number" min="1"`, which a
/// browser refuses to submit below 1.
/// The fix below switched it to a text control, to keep bad text visible
/// (see `per_page_input_is_a_text_control_that_can_hold_invalid_text`).
/// That drops the browser-side floor. Without clamping here, a `0` typed
/// into the now-unconstrained field reaches `from_query_pairs`. It then
/// rejects the value and aborts the whole page — reintroducing the exact
/// defect class this PR exists to close.
pub(super) fn parse_schedule_runs_limit_query_field(
    raw: Option<&str>,
) -> (Option<i64>, String, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (None, String::new(), None);
    };
    trimmed.parse::<i64>().map_or_else(
        |_| {
            (
                None,
                trimmed.to_string(),
                Some(format!(
                    "Invalid limit '{trimmed}'; expected a whole number. \
                     Showing {} per page.",
                    crate::schedule_runs::DEFAULT_LIMIT
                )),
            )
        },
        |parsed| {
            (
                Some(parsed.clamp(1, crate::schedule_runs::MAX_LIMIT)),
                String::new(),
                None,
            )
        },
    )
}

#[allow(clippy::too_many_lines)]
pub(super) fn render_schedule_runs_page(
    row: &HarvestSchedule,
    shard_id: ShardId,
    response: &crate::schedule_runs::ScheduleRunsResponse,
    view: &ScheduleRunsView,
    flash: Option<&str>,
    limit_error: Option<&str>,
) -> Markup {
    use crate::shard_fanout::FanoutStatus;

    let id_str = row.id.to_string();
    let unavailable: Vec<&crate::schedule_runs::RunsShardInspection> = response
        .shards
        .iter()
        .filter(|s| s.status != "inspected")
        .collect();
    let any_shard_inspected = !matches!(response.status, FanoutStatus::Unavailable);

    let body = html! {
        h2 { "Run history — " code { (schedule_target_name(row)) } }

        // A committed backfill redirects here with its dispatch counts. The
        // "failed" count is the only place the operator learns of a partial
        // dispatch, so the message must not be dropped.
        @if let Some(message) = flash {
            div.flash role="status" tabindex="-1" autofocus { (message) }
        }

        (render_schedule_drilldown_header(row, shard_id, "runs"))
        (render_schedule_runs_filters(&id_str, view, limit_error))

        // AC7: a partial cross-shard answer is always visible, never silently
        // truncated data.
        @match response.status {
            FanoutStatus::Partial => {
                div.degraded-banner role="status" tabindex="-1" autofocus {
                    strong { "Some shards unreachable. " }
                    "This history and its summary cover only the shards that answered; "
                    "counts may be understated."
                    (render_unavailable_shard_list(&unavailable))
                }
            }
            FanoutStatus::Unavailable => {
                div.degraded-banner role="status" tabindex="-1" autofocus {
                    strong { "No shard could be reached. " }
                    "No run history could be read, so this page shows nothing rather "
                    "than an empty history — retry once shards recover."
                    (render_unavailable_shard_list(&unavailable))
                }
            }
            FanoutStatus::Complete => {}
        }

        div.card {
            h3 { "Scheduled-run summary" }
            p.note {
                "Counts " strong { "scheduled-origin" } " runs only, so a backfill storm "
                "or an ad-hoc trigger never inflates the failure ratio."
            }
            dl.kv {
                dt { "Succeeded" } dd { (response.summary.succeeded) }
                dt { "Failed" } dd { (response.summary.failed) }
                dt { "Timed out" } dd { (response.summary.timed_out) }
                dt { "Cancelled" } dd { (response.summary.cancelled) }
                dt { "Terminated" } dd { (response.summary.terminated) }
                dt { "Running" } dd { (response.summary.running) }
                dt { "Total" } dd { (response.summary.total) }
                dt { "Next run" } dd { (format_timestamp(response.next_run_at)) }
            }
            @if !response.summary.summary_complete {
                p.note { "Some shards were unavailable, so these counts may be understated." }
            }
        }

        @if response.runs.is_empty() {
            @if any_shard_inspected {
                div.card.empty {
                    "No runs yet. This schedule has not started an execution "
                    "in the queried window."
                }
            }
        } @else {
            table {
                thead {
                    tr {
                        th { "Nominal fire time" }
                        th { "Started" }
                        th { "Completed" }
                        th { "State" }
                        th { "Origin" }
                        th { "Error" }
                        th { "Execution" }
                    }
                }
                tbody {
                    @for run in &response.runs {
                        @let exec_id = run.execution_id.to_string();
                        tr {
                            td {
                                @match run.nominal_fire_time {
                                    Some(fire_time) => { (format_timestamp(Some(fire_time))) }
                                    // A manual trigger has no logical slot (#534).
                                    None => { span.subtle { "— (no slot)" } }
                                }
                            }
                            td { (format_timestamp(Some(run.started_at))) }
                            td { (format_timestamp(run.completed_at)) }
                            td { (state_badge(&run.state)) }
                            td { code { (run.origin.as_deref().unwrap_or("—")) } }
                            td {
                                @match run.error {
                                    Some(ref error) => { span.subtle { (error) } }
                                    None => { "—" }
                                }
                            }
                            td {
                                a href={ "../../workflows/" (exec_id) } {
                                    code { (short_id(&exec_id)) }
                                }
                            }
                        }
                    }
                }
            }
            div.pagination {
                span { "Showing " (response.runs.len()) " of at most " (response.limit) }
                @if let Some(ref cursor) = response.next_cursor {
                    // `schedule_drilldown_href`, not the bare leaf path: this
                    // page is itself a drill-down, so the link needs the
                    // `../../` prefix. The filters ride along because the
                    // cursor is only meaningful under them.
                    a href={ (schedule_drilldown_href(&id_str, "runs"))
                             "?cursor=" (url_encode(cursor))
                             (PreEscaped(&view.query_suffix())) } {
                        "Next " (PreEscaped("&rarr;"))
                    }
                } @else {
                    span.disabled { "Next " (PreEscaped("&rarr;")) }
                }
            }
        }

        div.actions {
            a.drilldown href=(schedule_drilldown_href(&id_str, "preview")) { "Fire-time preview" }
            a.drilldown href=(schedule_drilldown_href(&id_str, "backfill")) { "Backfill" }
        }
    };
    layout_schedules(
        "Schedule runs · Vantage",
        &body,
        None,
        SCHEDULE_DRILLDOWN_BASE,
        "",
    )
}

/// Filter/limit controls for the run history. The endpoint has always accepted
/// `limit`/`origin`/`state`; without a form they were reachable only by editing
/// the URL by hand.
fn render_schedule_runs_filters(
    id_str: &str,
    view: &ScheduleRunsView,
    limit_error: Option<&str>,
) -> Markup {
    // Echo exactly what the operator typed on a parse failure, matching the
    // Workers page's `render_worker_filters`. Fall back to the resolved
    // value when the field was absent or already valid.
    let limit_val = if view.limit_raw.is_empty() {
        view.limit.map(|l| l.to_string()).unwrap_or_default()
    } else {
        view.limit_raw.clone()
    };
    let origin_val = view.origin.as_deref().unwrap_or("");
    let state_val = view.state.as_deref().unwrap_or("");
    html! {
        form.filters method="get" action=(schedule_drilldown_href(id_str, "runs")) {
            label {
                "Rows"
                // `type="text"`, not `type="number"`. A number input
                // sanitizes an invalid value (e.g. "not-a-number") to
                // blank at render time. The operator could then never see
                // or correct their own bad input. Matches the Workers
                // page's "Per page" field.
                input type="text" inputmode="numeric" pattern="[0-9]*" name="limit"
                    value=(limit_val) placeholder=(crate::schedule_runs::DEFAULT_LIMIT);
                @if let Some(error) = limit_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Origin"
                select name="origin" {
                    option value="" selected[origin_val.is_empty()] { "All" }
                    @for origin in ["scheduled", "backfill", "manual_trigger"] {
                        option value=(origin) selected[origin_val == origin] { (origin) }
                    }
                }
            }
            label {
                "State"
                select name="state" {
                    option value="" selected[state_val.is_empty()] { "All" }
                    @for state in KNOWN_STATES {
                        option value=(state) selected[state_val == *state] { (state) }
                    }
                }
            }
            button type="submit" { "Apply" }
            a.reset href=(schedule_drilldown_href(id_str, "runs")) { "Reset" }
        }
    }
}

fn render_unavailable_shard_list(
    unavailable: &[&crate::schedule_runs::RunsShardInspection],
) -> Markup {
    html! {
        @if !unavailable.is_empty() {
            ul {
                @for shard in unavailable {
                    li {
                        "Shard " (shard.shard_id) ": "
                        (shard.error.as_deref().unwrap_or("unavailable"))
                    }
                }
            }
        }
    }
}

/// Identity strip shared by the three drill-down pages. It names the schedule
/// and links back to the list.
pub(super) fn render_schedule_drilldown_header(
    row: &HarvestSchedule,
    shard_id: ShardId,
    current: &str,
) -> Markup {
    let id_str = row.id.to_string();
    let health = schedule_health(row);
    html! {
        div.card {
            dl.kv {
                dt { "Schedule" } dd { code { (id_str) } }
                dt { "Kind" }
                dd { (if row.dag_name.is_some() { "Dag" } else { "Workflow" }) }
                dt { "Target" } dd { code { (schedule_target_name(row)) } }
                dt { "Expression" }
                dd { code { (row.schedule_expr.as_deref().unwrap_or("—")) } }
                dt { "Timezone" } dd { (row.timezone) }
                dt { "Shard" } dd { (shard_id.as_i32()) }
                dt { "Health" }
                dd {
                    @if health.is_healthy() {
                        (schedule_state_badge(false))
                    } @else {
                        div.health-badges { (render_schedule_health_badges(row)) }
                    }
                }
            }
            p.note {
                a href="../../schedules" { (PreEscaped("&larr;")) " All schedules" }
                " · viewing " (current)
            }
        }
    }
}
