//! The schedule backfill form and its confirmation.

use super::common::format_timestamp;
use super::common::js_escape;
use super::common::url_encode;
use super::schedule_drilldown::load_schedule_for_drilldown;
use super::schedule_drilldown::render_schedule_drilldown_header;
use super::schedules_render::SCHEDULE_DRILLDOWN_BASE;
use super::schedules_render::layout_schedules;
use super::schedules_render::schedule_drilldown_href;
use super::schedules_render::schedule_leaf_path;
use super::schedules_render::schedule_target_name;
use crate::api::HarvestApiState;
use autumn_harvest::audit::SOURCE_UI;
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::extract::Path;
use autumn_web::reexports::axum;
use axum::Extension;
use axum::Form;
use axum::response::IntoResponse as _;
use jiff::Timestamp;
use maud::Markup;
use maud::html;
use serde::Deserialize;

// ── Backfill launcher (issue #951 AC6) ──────────────────────────────────────

/// The backfill window an operator typed, normalised and re-checked.
///
/// Kept as strings so the confirmation step can round-trip the *exact*
/// previewed window into its hidden fields. The committed backfill is then
/// provably the one whose counts the operator was shown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct BackfillFormParams {
    pub(super) from: String,
    pub(super) to: String,
    pub(super) max_count: Option<usize>,
    pub(super) include_paused: bool,
}

impl BackfillFormParams {
    /// Validate and normalise a submitted window.
    ///
    /// # Errors
    ///
    /// Returns a human-readable message for an unparseable instant or an
    /// inverted window, which the caller renders as a form error — never a 500.
    pub(super) fn parse(
        from: &str,
        to: &str,
        max_count: Option<usize>,
        include_paused: bool,
    ) -> Result<Self, String> {
        let parse_one = |label: &str, raw: &str| {
            autumn_harvest::time::parse::rfc3339(raw.trim()).map_err(|_| {
                format!(
                    "invalid {label} '{raw}': expected an RFC 3339 instant, \
                         e.g. 2026-08-01T00:00:00Z"
                )
            })
        };
        let from_at = parse_one("start", from)?;
        let to_at = parse_one("end", to)?;
        if to_at < from_at {
            return Err("the backfill end must be at or after its start".to_string());
        }
        // `AutoSi`, not `Secs`: truncating to whole seconds would change the
        // *window*, not merely its spelling. An `interval:` backfill treats
        // `from` as its first slot, so a submitted `…00.900Z` normalised to
        // `…00Z` shifts every slot in the plan. `AutoSi` keeps a whole-second
        // window spelled `…:00Z` and preserves fractional digits when present.
        Ok(Self {
            from: autumn_harvest::time::rfc3339_opts(
                from_at,
                autumn_harvest::time::SecondsFormat::AutoSi,
                true,
            ),
            to: autumn_harvest::time::rfc3339_opts(
                to_at,
                autumn_harvest::time::SecondsFormat::AutoSi,
                true,
            ),
            max_count,
            include_paused,
        })
    }

    /// Build the request for the shared backfill implementation.
    ///
    /// `dry_run` is the API's own flag: `true` projects, `false` dispatches. It
    /// is deliberately *not* the same polarity as the UI's `commit` stage —
    /// `commit` must map to `dry_run: false` — so callers pass `!commit`.
    pub(super) fn to_request(
        &self,
        dry_run: bool,
    ) -> Result<crate::api::ScheduleBackfillRequest, String> {
        let parse_one = |raw: &str| {
            raw.parse::<Timestamp>()
                .map_err(|_| "the backfill window is no longer parseable".to_string())
        };
        Ok(crate::api::ScheduleBackfillRequest {
            from: parse_one(&self.from)?,
            to: parse_one(&self.to)?,
            dry_run,
            include_paused: self.include_paused,
            max_count: self.max_count,
        })
    }
}

/// Submitted backfill form. `stage` decides what happens, and **defaults to the
/// dry run**: a POST that omits it can never dispatch work.
#[derive(Debug, Deserialize)]
pub struct ScheduleBackfillForm {
    #[serde(default)]
    from: String,
    #[serde(default)]
    to: String,
    #[serde(default)]
    max_count: Option<String>,
    #[serde(default)]
    include_paused: Option<String>,
    #[serde(default)]
    stage: Option<String>,
}

/// `GET /schedules/{id}/backfill` — the empty launcher form.
///
/// Purely a read. The dry run writes a `harvest_backfill_log` row and an
/// audit record, so it may not sit on a GET. See issue #951 AC9: "read path
/// stays read-only and side-effect-free".
pub(super) async fn schedule_backfill_form_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id_str): Path<String>,
) -> Result<Markup, AutumnError> {
    let (row, shard_id) = load_schedule_for_drilldown(&api_state, &id_str).await?;
    Ok(schedule_backfill_form_page(&row, shard_id))
}

/// The empty backfill form of `row`. Both backends render it.
pub fn schedule_backfill_form_page(row: &HarvestSchedule, shard_id: ShardId) -> Markup {
    render_schedule_backfill_form(row, shard_id, None, &BackfillFormEcho::default())
}

/// The route of the backfill form, as its audit rows name it.
pub const SCHEDULE_BACKFILL_UI_ROUTE: &str = "POST /ui/schedules/{id}/backfill";

/// `POST /schedules/{id}/backfill` — the two-stage backfill launcher.
///
/// `stage=commit` dispatches; anything else (including an absent `stage`) runs
/// the dry run and renders the preview-count confirmation. Both stages go
/// through `api::schedule_backfill`. So the audit record, the backfill log row
/// and every guard (paused, exhausted, `max_active_runs`, `max_runs`) are the
/// API's, not a second copy.
pub(super) async fn schedule_backfill_ui(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id_str): Path<String>,
    headers: axum::http::HeaderMap,
    Form(form): Form<ScheduleBackfillForm>,
) -> axum::response::Response {
    let (row, shard_id) = match load_schedule_for_drilldown(&api_state, &id_str).await {
        Ok(found) => found,
        Err(e) => return e.into_response(),
    };

    // Attribute the audit record to the UI, exactly as the pause/resume actions do.
    let mut headers = headers;
    headers.insert(
        autumn_harvest::audit::HEADER_SOURCE,
        axum::http::HeaderValue::from_static(SOURCE_UI),
    );

    // Shares the endpoint's body (every guard, the backfill log row and the
    // audit record). The audit carries the UI's own route, so a
    // dashboard-initiated backfill is not recorded as an API call. Mirrors
    // `dag_retry_commit_ui`.
    schedule_backfill_page(&row, shard_id, &id_str, &form, |request| {
        crate::api::schedule_backfill_inner(
            &api_state,
            &id_str,
            &headers,
            request,
            SCHEDULE_BACKFILL_UI_ROUTE,
        )
    })
    .await
}

/// The answer to one backfill form post for `row`. Both backends use it.
///
/// It checks the form, then calls `backfill` with the request of the stage.
/// A dry run renders the confirmation. A commit goes to the run history
/// with a flash. A refusal renders the form again with the message.
pub async fn schedule_backfill_page<F, Fut>(
    row: &HarvestSchedule,
    shard_id: ShardId,
    id_str: &str,
    form: &ScheduleBackfillForm,
    backfill: F,
) -> axum::response::Response
where
    F: FnOnce(crate::api::ScheduleBackfillRequest) -> Fut,
    Fut: std::future::Future<Output = Result<crate::api::ScheduleBackfillResponse, AutumnError>>,
{
    // Echoed back verbatim on every rejection below, so a typo in one field
    // does not cost the operator the whole window.
    let echo = BackfillFormEcho::from(form);

    let max_count = match form
        .max_count
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        // Clamped: `max_count` *replaces* the endpoint's default planning
        // guard rather than being capped by it. An unbounded value from a
        // form would let a wide window enumerate millions of timestamps.
        Some(raw) => match raw.parse::<usize>() {
            Ok(n) if n > 0 => Some(n.min(SCHEDULE_BACKFILL_MAX_SLOTS)),
            _ => {
                return render_schedule_backfill_form(
                    row,
                    shard_id,
                    Some(&format!(
                        "invalid max count '{raw}': expected a positive integer"
                    )),
                    &echo,
                )
                .into_response();
            }
        },
        None => None,
    };
    let include_paused = form.include_paused.is_some();

    let params = match BackfillFormParams::parse(&form.from, &form.to, max_count, include_paused) {
        Ok(params) => params,
        Err(message) => {
            return render_schedule_backfill_form(row, shard_id, Some(&message), &echo)
                .into_response();
        }
    };

    // Default to the dry run: only an explicit `stage=commit` dispatches.
    let commit = form.stage.as_deref() == Some("commit");

    // `dry_run` is the inverse of `commit`: the preview stage projects, the
    // commit stage dispatches.
    let request = match params.to_request(!commit) {
        Ok(request) => request,
        Err(message) => {
            return render_schedule_backfill_form(row, shard_id, Some(&message), &echo)
                .into_response();
        }
    };

    let result = backfill(request).await;

    match result {
        Ok(response) => {
            if commit {
                // AC6: land the operator on this schedule's run history so the
                // runs they just launched are one click from the confirmation.
                let flash = format!(
                    "Backfill dispatched {} of {} planned run(s); {} skipped, {} failed.",
                    response.dispatched, response.total, response.skipped, response.failed
                );
                axum::response::Redirect::to(&format!(
                    "../../{}?flash={}",
                    schedule_leaf_path(id_str, "runs"),
                    url_encode(&flash)
                ))
                .into_response()
            } else {
                render_schedule_backfill_confirm(row, shard_id, &response, &params).into_response()
            }
        }
        // A rejected backfill (paused, exhausted, window too large, unknown
        // DAG) shows the API's own message on the form, not a bare error page.
        Err(e) => render_schedule_backfill_form(row, shard_id, Some(&e.to_string()), &echo)
            .into_response(),
    }
}

/// Raw, unvalidated form values echoed back when a submission is rejected, so
/// the operator does not have to retype two RFC 3339 instants.
#[derive(Debug, Clone, Default)]
pub(super) struct BackfillFormEcho {
    pub(super) from: String,
    pub(super) to: String,
    pub(super) max_count: String,
    pub(super) include_paused: bool,
}

impl From<&ScheduleBackfillForm> for BackfillFormEcho {
    fn from(form: &ScheduleBackfillForm) -> Self {
        Self {
            from: form.from.clone(),
            to: form.to.clone(),
            max_count: form.max_count.clone().unwrap_or_default(),
            include_paused: form.include_paused.is_some(),
        }
    }
}

pub(super) fn render_schedule_backfill_form(
    row: &HarvestSchedule,
    shard_id: ShardId,
    error: Option<&str>,
    echo: &BackfillFormEcho,
) -> Markup {
    let id_str = row.id.to_string();
    let body = html! {
        h2 { "Backfill — " code { (schedule_target_name(row)) } }
        (render_schedule_drilldown_header(row, shard_id, "backfill"))

        @if let Some(message) = error {
            div.degraded-banner role="status" tabindex="-1" autofocus {
                strong { "Backfill not started. " } (message)
            }
        }

        div.card {
            p.note {
                "A backfill replays this schedule's missed slots over a window. "
                "Submitting runs a "
                strong { "dry run" }
                " first: nothing is dispatched until you confirm the planned count."
            }
            form method="post" action={ "../../" (schedule_leaf_path(&id_str, "backfill")) } {
                input type="hidden" name="stage" value="preview";
                div.filters {
                    label {
                        "Start (RFC 3339 UTC)"
                        input type="text" name="from" required value=(echo.from)
                            placeholder="2026-08-01T00:00:00Z";
                    }
                    label {
                        "End (RFC 3339 UTC)"
                        input type="text" name="to" required value=(echo.to)
                            placeholder="2026-08-02T00:00:00Z";
                    }
                    label {
                        "Max slots"
                        input type="number" name="max_count" min="1"
                            max=(SCHEDULE_BACKFILL_MAX_SLOTS) value=(echo.max_count)
                            placeholder=(SCHEDULE_BACKFILL_MAX_SLOTS);
                    }
                    label {
                        "Include paused"
                        input type="checkbox" name="include_paused" value="1"
                            checked[echo.include_paused];
                    }
                }
                div.actions { button type="submit" { "Preview backfill" } }
            }
        }

        div.actions {
            a.drilldown href=(schedule_drilldown_href(&id_str, "preview")) { "Fire-time preview" }
            a.drilldown href=(schedule_drilldown_href(&id_str, "runs")) { "Run history" }
        }
    };
    layout_schedules(
        "Schedule backfill · Vantage",
        &body,
        None,
        SCHEDULE_DRILLDOWN_BASE,
        "",
    )
}

pub(super) fn render_schedule_backfill_confirm(
    row: &HarvestSchedule,
    shard_id: ShardId,
    dry_run: &crate::api::ScheduleBackfillResponse,
    form: &BackfillFormParams,
) -> Markup {
    let id_str = row.id.to_string();
    // `schedule_backfill` rejects a paused *DAG* schedule in non-dry-run mode
    // outright. The dry run can then report a healthy `dispatched` count for a
    // commit that can only ever 400. Say so instead of offering a button that
    // cannot succeed.
    let paused_dag = row.is_paused && row.dag_name.is_some();
    let nothing_to_do = dry_run.total == 0 || dry_run.dispatched == 0;
    let mut skip_reasons: Vec<(&String, &usize)> = dry_run.skipped_reasons.iter().collect();
    skip_reasons.sort_by(|a, b| a.0.cmp(b.0));

    let body = html! {
        h2 { "Confirm backfill — " code { (schedule_target_name(row)) } }
        (render_schedule_drilldown_header(row, shard_id, "backfill"))

        div.card {
            h3 { "Dry run" }
            p.note { "Nothing has been dispatched yet." }
            dl.kv {
                dt { "Window" }
                dd { code { (form.from) } " → " code { (form.to) } }
                dt { "Planned slots" } dd { (dry_run.total) }
                dt { "Would dispatch" } dd { (dry_run.dispatched) }
                dt { "Would skip" } dd { (dry_run.skipped) }
                @if let Some(max_count) = form.max_count {
                    dt { "Max slots" } dd { (max_count) }
                }
                dt { "Include paused" }
                dd { (if form.include_paused { "yes" } else { "no" }) }
            }
            @if !skip_reasons.is_empty() {
                h3 { "Skip reasons" }
                ul {
                    @for (reason, count) in &skip_reasons {
                        li { code { (reason) } ": " (count) }
                    }
                }
            }
            @if let Some(ref warning) = dry_run.paused_schedule_warning {
                div.degraded-banner role="status" tabindex="-1" autofocus { (warning) }
            }
            @if !dry_run.planned_timestamps.is_empty() {
                h3 { "Planned fire times" }
                ul {
                    @for ts in dry_run.planned_timestamps.iter().take(SCHEDULE_BACKFILL_PREVIEW_ROWS) {
                        li { (format_timestamp(Some(*ts))) }
                    }
                }
                @if dry_run.planned_timestamps.len() > SCHEDULE_BACKFILL_PREVIEW_ROWS {
                    p.note {
                        "… and " (dry_run.planned_timestamps.len() - SCHEDULE_BACKFILL_PREVIEW_ROWS)
                        " more."
                    }
                }
            }
        }

        @if paused_dag {
            div.card.empty {
                "This DAG schedule is paused, so a backfill cannot be dispatched: "
                "backfilled runs would sit QUEUED and never execute. "
                "Resume the schedule first, then preview again."
            }
        } @else if nothing_to_do {
            div.card.empty {
                "Nothing to backfill in this window — no slot would be dispatched. "
                "Widen the window, or clear whatever is skipping these slots, and preview again."
            }
        } @else {
            div.card {
                form method="post" action={ "../../" (schedule_leaf_path(&id_str, "backfill")) }
                    onsubmit={
                        "return confirm('Dispatch " (dry_run.dispatched)
                        " backfill run(s) for schedule " (js_escape(&id_str)) "?')"
                    } {
                    input type="hidden" name="stage" value="commit";
                    input type="hidden" name="from" value=(form.from);
                    input type="hidden" name="to" value=(form.to);
                    @if let Some(max_count) = form.max_count {
                        input type="hidden" name="max_count" value=(max_count);
                    }
                    @if form.include_paused {
                        input type="hidden" name="include_paused" value="1";
                    }
                    div.actions {
                        button type="submit" { "Dispatch " (dry_run.dispatched) " run(s)" }
                        a.drilldown href=(schedule_drilldown_href(&id_str, "backfill")) {
                            "Cancel"
                        }
                    }
                }
            }
        }
    };
    layout_schedules(
        "Confirm backfill · Vantage",
        &body,
        None,
        SCHEDULE_DRILLDOWN_BASE,
        "",
    )
}

/// How many planned fire times the confirmation lists before rolling up.
const SCHEDULE_BACKFILL_PREVIEW_ROWS: usize = 20;

/// Ceiling on the launcher's `max_count`.
///
/// The endpoint treats `max_count` as the *planning* limit. A supplied value
/// replaces `DEFAULT_BACKFILL_MAX_COUNT` rather than being capped by it. So an
/// unbounded value from a browser form could enumerate millions of timestamps
/// in one request. The UI caps it at the endpoint's own default.
const SCHEDULE_BACKFILL_MAX_SLOTS: usize = autumn_harvest::scheduler::DEFAULT_BACKFILL_MAX_COUNT;
