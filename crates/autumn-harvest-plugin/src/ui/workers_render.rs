//! Rendering of the worker pages.

use super::DEFAULT_PAGE_SIZE;
use super::common::format_timestamp;
use super::common::short_id;
use super::common::url_encode;
use super::forms::BannerState;
use super::forms::WorkerFleetStats;
use super::style::STYLE;
use super::workers::PausedQueueScan;
use super::workers::render_paused_queues_banner;
use autumn_harvest::types::ShardId;
use autumn_harvest::workers::WorkerHealth;
use autumn_harvest::workers::WorkerRow;
use jiff::Timestamp;
use maud::Markup;
use maud::PreEscaped;
use maud::html;
use std::fmt::Write as _;

#[allow(clippy::too_many_arguments)]
pub(super) fn render_workers_page(
    stats: &WorkerFleetStats,
    banner_state: Option<BannerState>,
    paused_queues: &PausedQueueScan,
    grouped: &[(ShardId, Vec<WorkerRow>)],
    shard_errors: &[(ShardId, &str)],
    is_multi_shard: bool,
    page: i64,
    limit: i64,
    has_next: bool,
    status_filter: Option<&str>,
    status_raw: &str,
    status_error: Option<&str>,
    shard_raw: &str,
    shard_error: Option<&str>,
    stale_only: bool,
    stale_raw: &str,
    stale_error: Option<&str>,
    build_id_filter: Option<&str>,
    refresh: Option<u64>,
    refresh_error: Option<&str>,
    limit_raw: &str,
    limit_error: Option<&str>,
    page_error: Option<&str>,
) -> Markup {
    let total_workers: usize = grouped.iter().map(|(_, rows)| rows.len()).sum();

    let body = html! {
        h2 { "Workers" }

        @if let Some(error) = refresh_error {
            span.field-error role="alert" { (error) }
        }

        // Fleet health banner
        (render_fleet_banner(stats, banner_state))

        // Paused-queue banner (issue #619) -- empty when nothing is held.
        (render_paused_queues_banner(&paused_queues.rows, &paused_queues.unreadable_shards))

        // Filters
        (render_worker_filters(status_filter, status_raw, status_error, shard_raw, shard_error, stale_only, stale_raw, stale_error, build_id_filter, limit, limit_raw, limit_error))

        // Worker table (grouped by shard if multi-shard)
        @if total_workers == 0 && shard_errors.is_empty() {
            div.card.empty {
                @if stats.total == 0 {
                    "No workers registered. Start a worker to see it here."
                } @else {
                    "No workers match this filter."
                }
            }
        } @else {
            // Shard error stubs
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

            // Worker rows grouped by shard
            @for (shard_id, rows) in grouped {
                @if is_multi_shard {
                    div.shard-header { "Shard " (shard_id.as_i32()) }
                }
                (render_worker_table(rows, *shard_id))
            }
        }

        (render_worker_pagination(page, limit, limit_raw, has_next, status_raw, shard_raw, stale_raw, build_id_filter, page_error))
    };

    layout_workers("Workers · Vantage", &body, refresh)
}

fn render_fleet_banner(stats: &WorkerFleetStats, banner_state: Option<BannerState>) -> Markup {
    let Some(verdict) = banner_state else {
        return html! {
            div.banner.Healthy { "Healthy — 0 workers registered" }
        };
    };

    let label = verdict.as_str();
    let class = format!("banner {label}");
    html! {
        div class=(class) {
            strong { (label) }
            " — "
            (stats.total) " workers | "
            (stats.active) " active | "
            (stats.draining) " draining | "
            (stats.stopped) " stopped | "
            (stats.stale) " stale"
        }
    }
}

pub(super) fn render_worker_table(rows: &[WorkerRow], shard_id: ShardId) -> Markup {
    html! {
        table {
            thead {
                tr {
                    th { "Worker ID" }
                    th { "Status" }
                    th { "Build ID" }
                    th { "Deployment" }
                    th { "Last Heartbeat" }
                    th { "Shard" }
                    th { "In-Flight" }
                }
            }
            tbody {
                @for row in rows {
                    @let is_stale = row.health == WorkerHealth::Stale;
                    @let row_class = if is_stale { "stale-row" } else { "" };
                    tr class=(row_class) {
                        td { code { (short_id(&row.worker.worker_id)) } }
                        td { (worker_status_badge(&row.worker.status, is_stale)) }
                        td {
                            @if row.worker.build_id.is_empty() {
                                span style="color:#94a3b8" { "—" }
                            } @else {
                                a href={ "build-routing?build_id=" (url_encode(&row.worker.build_id)) }
                                  title="View in Build Routing" {
                                    code { (row.worker.build_id.chars().take(16).collect::<String>()) }
                                }
                            }
                        }
                        td {
                            @if let Some(ref dep) = row.worker.deployment_name {
                                code { (dep) }
                            } @else {
                                span style="color:#94a3b8" { "—" }
                            }
                        }
                        td {
                            @let rel = relative_time(row.worker.last_heartbeat_at);
                            @let abs = format_timestamp(Some(row.worker.last_heartbeat_at));
                            time datetime=(autumn_harvest::time::rfc3339(row.worker.last_heartbeat_at)) title=(abs) {
                                (rel)
                            }
                        }
                        td { (shard_id.as_i32()) }
                        td { (row.worker.in_flight_count) }
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_worker_filters(
    status_filter: Option<&str>,
    status_raw: &str,
    status_error: Option<&str>,
    shard_raw: &str,
    shard_error: Option<&str>,
    stale_only: bool,
    stale_raw: &str,
    stale_error: Option<&str>,
    build_id_filter: Option<&str>,
    limit: i64,
    limit_raw: &str,
    limit_error: Option<&str>,
) -> Markup {
    let build_id_value = build_id_filter.unwrap_or("");
    // Echo exactly what the operator typed on a parse failure, matching the
    // Workflows page's `render_filters`. Fall back to the resolved value
    // when the field was absent or already valid.
    let limit_value = if limit_raw.is_empty() {
        limit.to_string()
    } else {
        limit_raw.to_string()
    };
    html! {
        form.filters method="get" action="workers" {
            label {
                "Status"
                select name="status" {
                    option value="" selected[status_filter.is_none() && status_error.is_none()] { "All" }
                    @for s in ["Active", "Draining", "Stopped"] {
                        option value=(s) selected[status_filter == Some(s)] { (s) }
                    }
                    // An unrecognized value is rendered as its own option so
                    // the select echoes it back until the operator picks a
                    // valid one. It does not silently revert to "All". This
                    // is the `<select>` equivalent of a text input's
                    // `value=` (#1378).
                    @if status_error.is_some() {
                        option value=(status_raw) selected { (status_raw) }
                    }
                }
                @if let Some(error) = status_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Build ID"
                input type="text" name="build_id" value=(build_id_value) placeholder="e.g. abc123";
            }
            label {
                "Shard"
                input type="text" inputmode="numeric" pattern="-?[0-9]*" name="shard" value=(shard_raw) placeholder="e.g. 0";
                @if let Some(error) = shard_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Stale only"
                select name="stale" {
                    option value="" selected[!stale_only && stale_error.is_none()] { "All" }
                    option value="true" selected[stale_only] { "Stale only" }
                    @if stale_error.is_some() {
                        option value=(stale_raw) selected { (stale_raw) }
                    }
                }
                @if let Some(error) = stale_error {
                    span.field-error role="alert" { (error) }
                }
            }
            label {
                "Per page"
                // `type="text"`, not `type="number"`. A number input
                // sanitizes an invalid value (e.g. "not-a-number") to
                // blank at render time. The operator could then never see
                // or correct their own bad input. Matches the Workflows
                // page's "Per page" field and this page's own `shard`
                // filter.
                input type="text" inputmode="numeric" pattern="[0-9]*" name="limit" value=(limit_value);
                @if let Some(error) = limit_error {
                    span.field-error role="alert" { (error) }
                }
            }
            button type="submit" { "Apply" }
            a.reset href="workers" { "Reset" }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_worker_pagination(
    page: i64,
    limit: i64,
    limit_raw: &str,
    has_next: bool,
    status_raw: &str,
    shard_raw: &str,
    stale_raw: &str,
    build_id_filter: Option<&str>,
    page_error: Option<&str>,
) -> Markup {
    let base = build_worker_query_string(
        limit,
        limit_raw,
        status_raw,
        shard_raw,
        stale_raw,
        build_id_filter,
    );
    html! {
        @if let Some(error) = page_error {
            span.field-error role="alert" { (error) }
        }
        div.pagination {
            @if page > 0 {
                a href={ "workers?page=" (page - 1) (PreEscaped(&base)) } {
                    (PreEscaped("&larr;")) " Previous"
                }
            } @else {
                span.disabled { (PreEscaped("&larr;")) " Previous" }
            }

            span { "Page " (page + 1) }

            @if has_next {
                a href={ "workers?page=" (page + 1) (PreEscaped(&base)) } {
                    "Next " (PreEscaped("&rarr;"))
                }
            } @else {
                span.disabled { "Next " (PreEscaped("&rarr;")) }
            }
        }
    }
}

pub(super) fn build_worker_query_string(
    limit: i64,
    limit_raw: &str,
    status_raw: &str,
    shard_raw: &str,
    stale_raw: &str,
    build_id_filter: Option<&str>,
) -> String {
    let mut out = String::new();
    // `limit_raw` is non-empty only on a genuine parse failure (see
    // `parse_limit_query_field`), never for a valid-but-clamped value. An
    // invalid limit the operator has not yet corrected must not silently
    // vanish from a Next/Previous link — same as the Workflows page's
    // `build_query_string`.
    if !limit_raw.is_empty() {
        let _ = write!(out, "&limit={}", url_encode(limit_raw));
    } else if limit != DEFAULT_PAGE_SIZE {
        let _ = write!(out, "&limit={limit}");
    }
    // Carry the raw text (not the parsed value) so an invalid value's inline
    // error persists across pagination instead of being silently dropped.
    // The reasoning is the same as for `build_query_string`'s
    // started_after/started_before handling on the Workflows page (#1378).
    if !status_raw.is_empty() {
        let _ = write!(out, "&status={}", url_encode(status_raw));
    }
    if let Some(build_id) = build_id_filter {
        let _ = write!(out, "&build_id={}", url_encode(build_id));
    }
    if !shard_raw.is_empty() {
        let _ = write!(out, "&shard={}", url_encode(shard_raw));
    }
    if !stale_raw.is_empty() {
        let _ = write!(out, "&stale={}", url_encode(stale_raw));
    }
    out
}

pub(super) fn worker_status_badge(status: &str, stale: bool) -> Markup {
    let class = format!("badge {status}");
    html! {
        span class=(class) {
            (status)
            @if stale { " (stale)" }
        }
    }
}

/// Format a `Timestamp` as a human-readable relative time string.
pub(super) fn relative_time(ts: Timestamp) -> String {
    let elapsed = std::time::Duration::try_from(Timestamp::now().duration_since(ts))
        .unwrap_or(std::time::Duration::ZERO);
    let secs = elapsed.as_secs();
    if secs < 5 {
        "just now".to_string()
    } else if secs < 60 {
        format!("{secs}s ago")
    } else if secs < 3600 {
        format!("{}m ago", secs / 60)
    } else if secs < 86400 {
        format!("{}h ago", secs / 3600)
    } else {
        format!("{}d ago", secs / 86400)
    }
}

pub(super) fn layout_workers(title: &str, body: &Markup, refresh: Option<u64>) -> Markup {
    html! {
        (PreEscaped("<!DOCTYPE html>"))
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width,initial-scale=1";
                @if let Some(secs) = refresh {
                    meta http-equiv="refresh" content=(secs);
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
                        a.active href="workers" { "Workers" }
                        a href="schedules" { "Schedules" }
                        a href="dead-letters" { "Dead Letters" }
                        a href="build-routing" { "Build Routing" }
                    }
                }
                main { (body) }
                footer { "Read-only dashboard — autumn-harvest" }
            }
        }
    }
}
