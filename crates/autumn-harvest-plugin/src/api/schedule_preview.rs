//! The schedule firing preview route.

use super::schedule_bodies::{
    default_buffer_all_max, default_max_active_runs, default_overlap_policy, default_skip_policy,
    default_timezone,
};
use super::schedule_candidate::compute_schedule_preview;
use super::state::HarvestApiState;
use autumn_harvest::models::HarvestSchedule;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, Query};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};

// ── Schedule next-fires preview API (issues #337, #348) ──────────────────────

/// Query parameters for `GET /admin/schedules/{id}/preview`.
#[derive(Debug, Deserialize)]
pub(super) struct SchedulePreviewQuery {
    /// Number of fire-time entries to return. Defaults to 10, max 100.
    #[serde(default = "default_preview_count")]
    pub(super) count: usize,
    /// ISO-8601 UTC instant to start the preview from. Defaults to now.
    #[serde(default)]
    pub(super) from: Option<String>,
}

const fn default_preview_count() -> usize {
    10
}

/// A single enriched entry in the schedule next-fires preview (issue #348).
#[derive(Debug, Clone, Serialize)]
pub struct ScheduleFirePreviewEntry {
    /// UTC wall-clock instant the cron/interval computed.
    pub scheduled_at: jiff::Timestamp,
    /// `scheduled_at` rendered in the schedule's configured timezone (RFC 3339).
    pub local_at: String,
    /// Effective fire time after calendar adjustment and jitter application.
    /// `None` means the firing is suppressed (calendar exclusion with `skip` policy).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effective_at: Option<jiff::Timestamp>,
    /// `effective_at` rendered in the schedule's timezone. Omitted when `effective_at` is `None`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effective_local_at: Option<String>,
    /// Human-readable reason for this instant:
    /// - `"cron"` — fires as scheduled.
    /// - `"cron+jitter"` — fires at `effective_at` after deterministic jitter.
    /// - `"skipped:calendar-excluded"` — suppressed by calendar exclusion.
    /// - `"deferred:calendar"` — moved to a different day by calendar skip-policy.
    pub reason: String,
    /// Earliest possible fire time when jitter is enabled (`= scheduled_at`).
    /// Omitted when `jitter_secs = 0`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jitter_earliest_at: Option<jiff::Timestamp>,
    /// Latest possible fire time when jitter is enabled (`= scheduled_at + jitter_secs`).
    /// Omitted when `jitter_secs = 0`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jitter_latest_at: Option<jiff::Timestamp>,
    /// `true` when the overlap policy (`"skip"` or `"buffer_one"`) could silently drop this
    /// firing if `max_active_runs` is already running at dispatch time. Preview is stateless
    /// and cannot know the future run count; treat this as an advisory warning.
    pub would_skip_if_active: bool,
}

/// Request body for `POST /admin/schedules/preview` — validate a candidate schedule
/// config and preview its next N fire times without persisting anything.
///
/// Same field set as `CreateWorkflowScheduleRequest` (issue #348).
#[derive(Debug, Deserialize)]
pub(super) struct CandidateSchedulePreviewRequest {
    pub(super) schedule_expr: String,
    #[serde(default = "default_timezone")]
    pub(super) timezone: String,
    #[serde(default)]
    #[allow(dead_code)] // part of the public request shape; included for spec completeness
    catchup: bool,
    #[serde(default = "default_max_active_runs")]
    #[allow(dead_code)] // part of the public request shape; included for spec completeness
    max_active_runs: u32,
    #[serde(default)]
    pub(super) paused: bool,
    /// If the request omits this field, the preview uses `default_schedule_jitter`,
    /// as create does.
    #[serde(default)]
    pub(super) jitter_secs: Option<u64>,
    #[serde(default = "default_overlap_policy")]
    pub(super) overlap_policy: String,
    #[serde(default = "default_buffer_all_max")]
    #[allow(dead_code)] // part of the public request shape; included for spec completeness
    buffer_all_max: u32,
    #[serde(default)]
    pub(super) calendar: Option<String>,
    #[serde(default = "default_skip_policy")]
    pub(super) skip_policy: String,
    /// Number of entries to return. Defaults to 10, max 100.
    #[serde(default = "default_preview_count")]
    pub(super) count: usize,
    /// ISO-8601 UTC instant to start the preview from. Defaults to now.
    #[serde(default)]
    pub(super) from: Option<String>,
}

/// Convert a raw `ScheduleFirePreview` (from calendar.rs) into the enriched API entry
/// format required by issue #348. This is the pure transformation function that tests
/// exercise directly.
///
/// `pre_jitter_base` is the calendar-adjusted fire time BEFORE jitter was applied
/// (i.e., `effective_at` from the original unmodified entry). Jitter bounds are
/// computed from this base so that deferred-calendar entries report bounds on the
/// correct (adjusted) day, not the original excluded date.
pub(super) fn build_preview_entry(
    raw: &autumn_harvest::calendar::ScheduleFirePreview,
    pre_jitter_base: Option<jiff::Timestamp>,
    jitter_secs: i64,
    timezone: &str,
    overlap_policy: &str,
) -> ScheduleFirePreviewEntry {
    let has_jitter = jitter_secs > 0;

    // Map old calendar.rs reason strings to the v2 reason vocabulary.
    let reason = if raw.reason.starts_with("SkippedByCalendar:") {
        "skipped:calendar-excluded".to_string()
    } else if raw.reason.starts_with("DeferredFrom:") {
        "deferred:calendar".to_string()
    } else if has_jitter {
        "cron+jitter".to_string()
    } else {
        "cron".to_string()
    };

    // Jitter bounds: [pre_jitter_base, pre_jitter_base + jitter_window].
    // Using the calendar-adjusted base (not raw.scheduled_at) ensures deferred
    // entries show bounds on the correct day, not the original excluded date.
    // `checked_add` guards against oversized stored values (e.g. a saturated
    // i64::MAX written by the schedule create path).
    let (jitter_earliest_at, jitter_latest_at) = if has_jitter {
        pre_jitter_base.map_or((None, None), |base| {
            let latest = base
                .checked_add(jiff::SignedDuration::from_secs(jitter_secs))
                .ok();
            (Some(base), latest)
        })
    } else {
        (None, None)
    };

    let local_at = format_in_timezone(raw.scheduled_at, timezone);
    let effective_local_at = raw.effective_at.map(|t| format_in_timezone(t, timezone));

    // would_skip_if_active: advisory flag set when the overlap policy can silently
    // drop a firing if capacity is saturated at dispatch time. The `max_active_runs > 0`
    // guard is intentionally absent: max_active_runs = 0 means the scheduler's
    // `running >= max_active_runs` check is always true, so every firing is dropped.
    let would_skip_if_active =
        (overlap_policy == "skip" || overlap_policy == "buffer_one") && raw.effective_at.is_some();

    ScheduleFirePreviewEntry {
        scheduled_at: raw.scheduled_at,
        local_at,
        effective_at: raw.effective_at,
        effective_local_at,
        reason,
        jitter_earliest_at,
        jitter_latest_at,
        would_skip_if_active,
    }
}

/// Truncate preview entries at a schedule's `end_at` and run budget (issue #543 / #478).
///
/// Entries are in time order, so the first entry at or after `end_at` drops
/// with everything after it. `remaining_budget` is `max_runs - runs_started`.
/// When it is `Some(n)`, the first `n` firing entries (`effective_at.is_some()`)
/// stay. A calendar-suppressed
/// entry passes through without consuming budget. That mirrors the scheduler
/// contract: a skipped firing does not consume a remaining action.
///
/// **Known approximation:** the preview is stateless (see `would_skip_if_active`
/// on [`ScheduleFirePreviewEntry`]) and cannot see future concurrency. So it
/// cannot know which entries an `OverlapPolicy::Skip`/`BufferOne` schedule will
/// drop at dispatch. Each calendar-visible entry is assumed to consume one unit
/// of budget. That is a worst case: at runtime the schedule can cover *more*
/// wall-clock time than this truncation shows, never less.
pub(super) fn truncate_preview_entries_by_bounds(
    entries: Vec<ScheduleFirePreviewEntry>,
    end_at: Option<jiff::Timestamp>,
    remaining_budget: Option<i32>,
) -> Vec<ScheduleFirePreviewEntry> {
    let mut budget = remaining_budget;
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        // Check this for every entry. A spent budget makes the schedule terminal,
        // so even a calendar-suppressed entry must not show past that point.
        if let Some(remaining) = budget
            && remaining <= 0
        {
            break;
        }
        if let Some(cutoff) = end_at {
            let compare_at = entry.effective_at.unwrap_or(entry.scheduled_at);
            if compare_at >= cutoff {
                break;
            }
        }
        if entry.effective_at.is_some()
            && let Some(remaining) = budget
        {
            budget = Some(remaining - 1);
        }
        out.push(entry);
    }
    out
}

/// Format a UTC timestamp in the given IANA timezone as RFC 3339.
/// Falls back to UTC representation when the timezone name is unknown.
fn format_in_timezone(utc: jiff::Timestamp, tz_name: &str) -> String {
    autumn_harvest::time::zone(tz_name)
        .and_then(|tz| rfc3339_in_zone(utc, &tz))
        .unwrap_or_else(|| autumn_harvest::time::rfc3339(utc))
}

/// Writes `at` in `tz` as `chrono::DateTime::<Tz>::to_rfc3339` wrote it.
///
/// The wall clock time takes the fraction digits of
/// [`autumn_harvest::time::rfc3339`]. `chrono` rounded the offset to the
/// nearest minute, so this function does too. It returns `None` when the
/// wall clock time is outside the jiff range.
fn rfc3339_in_zone(at: jiff::Timestamp, tz: &jiff::tz::TimeZone) -> Option<String> {
    let offset = tz.to_offset(at).seconds();
    let wall = at
        .checked_add(jiff::SignedDuration::from_secs(i64::from(offset)))
        .ok()?;
    let text = autumn_harvest::time::rfc3339(wall);
    let body = text.strip_suffix("+00:00")?;
    let sign = if offset < 0 { '-' } else { '+' };
    let minutes = (offset.abs() + 30) / 60;
    Some(format!(
        "{body}{sign}{:02}:{:02}",
        minutes / 60,
        minutes % 60
    ))
}

/// Parse an optional ISO-8601 `from` string.
///
/// Returns the instant when present, `jiff::Timestamp::now()` when absent, and
/// `Err(String)` when malformed or too far in the future. The caller maps the
/// error to a 400.
///
/// Years above 9000 are rejected. Interval schedules add `period` to `from`
/// repeatedly, and a very large `from` can overflow `DateTime` arithmetic. It
/// can also produce RFC 3339 strings (year > 9999) that most clients cannot parse.
pub(super) fn parse_from_param(from: Option<&str>) -> Result<jiff::Timestamp, String> {
    from.map_or_else(
        || Ok(jiff::Timestamp::now()),
        |s| {
            // jiff reads a signed six-digit year. chrono read four digits only.
            if s.starts_with(['+', '-']) {
                return Err(format!(
                    "invalid `from` timestamp '{s}': expected a four-digit year"
                ));
            }
            let dt = autumn_harvest::time::parse::rfc3339(s)
                .map_err(|e| format!("invalid `from` timestamp '{s}': {e}"))?;
            if autumn_harvest::time::utc_date(dt).year() > 9000 {
                return Err(format!(
                    "invalid `from` timestamp '{s}': year must be \u{2264} 9000"
                ));
            }
            Ok(dt)
        },
    )
}

/// The `GET /admin/schedules/{id}/preview` payload (issue #348).
///
/// Typed, so the Vantage schedules page (issue #951) renders exactly what the
/// API returns. It does not re-derive bounded-run truncation or pause and
/// exhaustion handling. So the UI and the API cannot disagree about *why a
/// schedule will not fire*. The field set and JSON key names match the original
/// hand-built object.
#[derive(Debug, Clone, Serialize)]
pub struct SchedulePreview {
    /// The projected fire times, already truncated by `end_at` / the remaining
    /// run budget (issues #478 / #543). Empty for a paused, exhausted, or
    /// unparseable schedule.
    pub entries: Vec<ScheduleFirePreviewEntry>,
    /// Whether the schedule is paused (a paused schedule previews zero entries).
    pub is_paused: bool,
    /// The recorded pause reason — surfaced **only** while `is_paused`, so a
    /// stale reason left on an active row is never leaked. An auto-paused row
    /// gets a generated reason instead (#360).
    pub pause_reason: Option<String>,
    /// The instant the preview was projected from.
    pub from: jiff::Timestamp,
    /// The requested entry count, after clamping.
    pub count_requested: usize,
    /// Absolute cutoff for this schedule (issue #478), echoed so a caller can see
    /// why a preview is short.
    pub end_at: Option<jiff::Timestamp>,
    /// Remaining run budget (issue #478), `None` when the schedule is unlimited.
    pub remaining_runs: Option<i32>,
    /// Machine-readable exhaustion reason (issue #478), `None` when not exhausted.
    pub exhausted_reason: Option<String>,
}

/// Build the zero-entry preview response shared by the paused, exhausted, and
/// unparsable-schedule short-circuits in [`compute_schedule_preview_for`].
///
/// The stored `pause_reason` shows only when `is_paused` is true. Some legacy
/// pause paths, such as `PATCH /dags/{dag_name}`, clear `is_paused` but keep
/// `pause_reason`. An unconditional read of the column could leak a stale
/// reason. An auto-paused row gets a generated reason instead.
pub(super) fn empty_preview_response(
    schedule: &HarvestSchedule,
    remaining_runs: Option<i32>,
    from: jiff::Timestamp,
    count: usize,
) -> SchedulePreview {
    // `is_paused` mirrors the column. An auto-paused row has it `false` but
    // still previews empty, so the reason explains why a healthy-looking
    // schedule projects nothing (#360).
    let pause_reason = if schedule.is_paused {
        schedule.pause_reason.clone()
    } else if schedule.auto_paused_at.is_some() {
        Some(format!(
            "auto-paused after {} consecutive failures; resume to restore firing",
            schedule.consecutive_failure_count
        ))
    } else {
        None
    };
    SchedulePreview {
        entries: vec![],
        is_paused: schedule.is_paused,
        pause_reason,
        from,
        count_requested: count,
        end_at: schedule.end_at,
        remaining_runs,
        exhausted_reason: schedule.exhausted_reason.clone(),
    }
}

/// `GET /admin/schedules/{id}/preview?count=N&from=<ISO8601>` — preview the next N
/// planned firing instants for a saved schedule (issue #348 supersedes issue #337).
pub(super) async fn preview_schedule_firings_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<uuid::Uuid>,
    Query(params): Query<SchedulePreviewQuery>,
) -> Result<impl IntoResponse, AutumnError> {
    let count = params.count.clamp(1, 100);
    let from = parse_from_param(params.from.as_deref()).map_err(AutumnError::bad_request_msg)?;
    let preview = compute_schedule_preview(&api_state, id, count, from).await?;
    Ok((StatusCode::OK, Json(preview)))
}
