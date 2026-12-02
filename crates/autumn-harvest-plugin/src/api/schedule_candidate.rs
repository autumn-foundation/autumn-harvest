//! The candidate schedule preview route.

use super::backfill::{load_schedule_by_id, parse_schedule_expr_with_tz};
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::schedule_bodies::requested_jitter;
use super::schedule_preview::{
    CandidateSchedulePreviewRequest, ScheduleFirePreviewEntry, SchedulePreview,
    build_preview_entry, empty_preview_response, parse_from_param,
    truncate_preview_entries_by_bounds,
};
use super::schedules::{add_jitter_offset, schedule_remaining_runs};
use super::state::HarvestApiState;
use autumn_harvest::calendar::{
    get_calendar, load_exclusions_for_calendar, preview_schedule_firings,
};
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::policy::{compute_jitter_offset, validate_jitter};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};

/// The body of `GET /admin/schedules/{id}/preview`.
///
/// The Vantage preview drill-down (issue #951) renders the *same* projection
/// the API returns, not a second implementation. That includes the #478/#543
/// bounded-run truncation and the paused/exhausted zero-entry branches.
///
/// Read-only: it loads the schedule row and (when a calendar is attached) that
/// calendar's exclusions, and writes nothing.
///
/// # Errors
///
/// Propagates the schedule lookup's `404`/`503` and any storage error.
pub async fn compute_schedule_preview(
    api_state: &HarvestApiState,
    id: uuid::Uuid,
    count: usize,
    from: jiff::Timestamp,
) -> Result<SchedulePreview, AutumnError> {
    // load_schedule_by_id fans out across all shards so schedules on any shard are found.
    let schedule = load_schedule_by_id(api_state, id).await?;
    compute_schedule_preview_for(api_state, schedule, count, from).await
}

/// [`compute_schedule_preview`] for a caller that has already resolved the row.
///
/// `load_schedule_by_id` stops at the first shard whose connection fails. A
/// caller that resolved the row through the resilient
/// [`resolve_schedule_with_shard`], such as the Vantage drill-downs (issue #951),
/// must not look it up again by id. In a multi-shard deployment with an earlier
/// shard down, that second lookup fails on a row the caller already holds.
///
/// # Errors
///
/// Propagates storage errors from the calendar-exclusion read.
pub async fn compute_schedule_preview_for(
    api_state: &HarvestApiState,
    schedule: HarvestSchedule,
    count: usize,
    from: jiff::Timestamp,
) -> Result<SchedulePreview, AutumnError> {
    use autumn_harvest::policy::SkipPolicy;
    use autumn_harvest::scheduler::parse_schedule_from_expr_pub;

    // Surfaced on every branch below so a caller can see why a schedule is
    // bounded even when it returns zero entries. Uses the `max > 0` convention,
    // so a legacy `max_runs = 0` row is unlimited rather than reporting a spent
    // budget and truncating the preview to nothing.
    let remaining_runs = schedule_remaining_runs(schedule.max_runs, schedule.runs_started);

    // Paused schedules return zero entries with a paused reason summary.
    //
    // Exhausted schedules (issue #478 / #543: `end_at` reached or run budget
    // spent) never fire again. So the preview reports zero entries, not fire
    // times the scheduler will never dispatch. A budget already at zero takes
    // the same path, even before the row gets `exhausted_at`. The scheduler
    // sets that eagerly, so this check is a cheap safeguard.
    // `truncate_preview_entries_by_bounds` returns an empty list for `Some(0)`
    // anyway. This check only skips the schedule parsing and calendar reads.
    // `auto_paused_at` stops firing just as `is_paused` does. The due-list
    // filters on `auto_paused_at IS NULL` (#360), so an auto-paused schedule
    // does not fire although its `is_paused` is false. Fire times for it would
    // tell an operator that a stopped schedule has upcoming firings.
    if schedule.is_paused
        || schedule.auto_paused_at.is_some()
        || schedule.exhausted_at.is_some()
        || remaining_runs == Some(0)
    {
        return Ok(empty_preview_response(
            &schedule,
            remaining_runs,
            from,
            count,
        ));
    }

    let parsed_schedule = schedule
        .schedule_expr
        .as_deref()
        .and_then(parse_schedule_from_expr_pub);
    let Some(ref sched) = parsed_schedule else {
        return Ok(empty_preview_response(
            &schedule,
            remaining_runs,
            from,
            count,
        ));
    };

    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut conn = acquire_conn(pool.default_pool()).await?;
    let calendar_name = schedule.calendar_name.as_deref();
    let skip_policy = SkipPolicy::from_db(&schedule.skip_policy);

    let excluded_dates = if let Some(cal_name) = calendar_name {
        load_exclusions_for_calendar(&mut conn, cal_name)
            .await
            .map_err(map_error)?
    } else {
        vec![]
    };

    let jitter_secs = schedule.jitter_secs;
    let schedule_id = schedule.id;
    let timezone = &schedule.timezone;

    let mut raw_entries = preview_schedule_firings(
        sched,
        from,
        count,
        calendar_name,
        &excluded_dates,
        skip_policy,
    );

    // Capture pre-jitter calendar-adjusted bases before modifying entries in-place.
    // These become the lower bound of the jitter window for deferred-calendar entries.
    let pre_jitter_bases: Vec<Option<jiff::Timestamp>> =
        raw_entries.iter().map(|e| e.effective_at).collect();

    // Apply jitter to each effective_at (mirrors effective_fire_time logic).
    if jitter_secs > 0 {
        let jitter_window = std::time::Duration::from_secs(jitter_secs.cast_unsigned());
        for entry in &mut raw_entries {
            if let Some(t) = entry.effective_at {
                let offset = compute_jitter_offset(schedule_id, t, jitter_window);
                if let Some(jittered) = add_jitter_offset(t, offset) {
                    entry.effective_at = Some(jittered);
                }
            }
        }
    }

    let entries: Vec<ScheduleFirePreviewEntry> = raw_entries
        .iter()
        .zip(pre_jitter_bases.iter())
        .map(|(r, &base)| {
            build_preview_entry(r, base, jitter_secs, timezone, &schedule.overlap_policy)
        })
        .collect();

    // Truncate at `end_at` and the run budget (issue #543 / #478). The preview
    // then never shows a fire time the scheduler would refuse to dispatch.
    let entries = truncate_preview_entries_by_bounds(entries, schedule.end_at, remaining_runs);

    Ok(SchedulePreview {
        entries,
        is_paused: false,
        pause_reason: None,
        from,
        count_requested: count,
        end_at: schedule.end_at,
        remaining_runs,
        exhausted_reason: schedule.exhausted_reason,
    })
}

/// `POST /admin/schedules/preview` — validate a candidate schedule config and return
/// the next N firing instants without persisting anything (issue #348).
///
/// Returns `400 Bad Request` when the `schedule_expr` or `timezone` is invalid,
/// so operators get an actionable parse error before committing the config.
#[allow(clippy::too_many_lines)]
pub(super) async fn preview_candidate_schedule_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Json(body): Json<CandidateSchedulePreviewRequest>,
) -> Result<impl IntoResponse, AutumnError> {
    use autumn_harvest::policy::SkipPolicy;

    let count = body.count.clamp(1, 100);
    let from = parse_from_param(body.from.as_deref()).map_err(AutumnError::bad_request_msg)?;

    // Validate and parse the schedule expression; return 400 on error.
    // Infer `field` from the error message so timezone parse failures are
    // correctly attributed to the `timezone` field, not `schedule_expr`.
    let schedule = match parse_schedule_expr_with_tz(&body.schedule_expr, &body.timezone) {
        Ok(s) => s,
        Err(e) => {
            let field = if e.to_lowercase().contains("timezone") || e.to_lowercase().contains("tz")
            {
                "timezone"
            } else {
                "schedule_expr"
            };
            return Ok((
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": e, "field": field})),
            ));
        }
    };

    // Validate skip_policy strictly — from_db silently falls back to Skip.
    let skip_policy = match SkipPolicy::from_user_input(&body.skip_policy) {
        Ok(p) => p,
        Err(bad) => {
            return Ok((
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": format!("unknown skip_policy '{bad}'; valid: skip, run_next_business_day, run_prev_business_day"),
                    "field": "skip_policy"
                })),
            ));
        }
    };

    // Validate overlap_policy strictly before it is used in build_preview_entry.
    if let Err(bad) = autumn_harvest::OverlapPolicy::from_user_input(&body.overlap_policy) {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": format!(
                    "unknown overlap_policy '{bad}'; valid: {}",
                    autumn_harvest::OverlapPolicy::VALID_VALUES
                ),
                "field": "overlap_policy"
            })),
        ));
    }

    // Validate jitter before the i64 conversion. A u64 second count can
    // overflow that conversion.
    let jitter_duration = requested_jitter(body.jitter_secs, &schedule);
    if let Err(e) = validate_jitter(&schedule, jitter_duration) {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": e, "field": "jitter_secs"})),
        ));
    }
    // Safe after validate_jitter: valid jitter is at most 3600 s for cron,
    // or less than the interval period, both well within i64 range.
    let jitter_secs = i64::try_from(jitter_duration.as_secs()).unwrap_or(i64::MAX);

    // Verify the calendar exists before returning any result so that a typo
    // here gets a 400 even when the schedule is paused.  Exclusion dates are
    // only loaded for active schedules further below.
    let calendar_name = body.calendar.as_deref();
    if let Some(cal_name) = calendar_name {
        let pool = api_state.storage_pool().map_err(map_error)?;
        let mut conn = acquire_conn(pool.default_pool()).await?;
        match get_calendar(&mut conn, cal_name).await {
            Ok(_) => {}
            Err(autumn_harvest::HarvestError::NotFound(_)) => {
                return Ok((
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": format!("calendar '{cal_name}' not found; create it first with POST /calendars"),
                        "field": "calendar"
                    })),
                ));
            }
            Err(e) => return Err(map_error(e)),
        }
    }

    // A paused candidate returns no entries. Every validation above runs first,
    // so the preview rejects the same configs as POST /admin/schedules/workflow,
    // whatever the pause state.
    if body.paused {
        return Ok((
            StatusCode::OK,
            Json(serde_json::json!({
                "entries": [],
                "is_paused": true,
                "pause_reason": serde_json::Value::Null,
                "from": from,
                "count_requested": count,
            })),
        ));
    }

    let excluded_dates = if let Some(cal_name) = calendar_name {
        let pool = api_state.storage_pool().map_err(map_error)?;
        let mut conn = acquire_conn(pool.default_pool()).await?;
        load_exclusions_for_calendar(&mut conn, cal_name)
            .await
            .map_err(map_error)?
    } else {
        vec![]
    };
    // Use the timezone of the schedule variant, so `local_at` matches what the
    // DB stores. `CronInTimezone` carries its timezone. `Interval` and `Manual`
    // are UTC (`Schedule::timezone_str()` returns "UTC"), so `body.timezone`
    // there would show a timezone the persisted schedule does not honour.
    let effective_timezone: &str = match &schedule {
        autumn_harvest::policy::Schedule::CronInTimezone { tz, .. } => tz.as_str(),
        _ => "UTC",
    };

    // Use a deterministic placeholder UUID so jitter offsets are stable per request.
    let schedule_id = uuid::Uuid::nil();

    let mut raw_entries = preview_schedule_firings(
        &schedule,
        from,
        count,
        calendar_name,
        &excluded_dates,
        skip_policy,
    );

    // Capture pre-jitter calendar-adjusted bases before modifying entries in-place.
    let pre_jitter_bases: Vec<Option<jiff::Timestamp>> =
        raw_entries.iter().map(|e| e.effective_at).collect();

    if jitter_secs > 0 {
        for entry in &mut raw_entries {
            if let Some(t) = entry.effective_at {
                let offset = compute_jitter_offset(schedule_id, t, jitter_duration);
                if let Some(jittered) = add_jitter_offset(t, offset) {
                    entry.effective_at = Some(jittered);
                }
            }
        }
    }

    let entries: Vec<ScheduleFirePreviewEntry> = raw_entries
        .iter()
        .zip(pre_jitter_bases.iter())
        .map(|(r, &base)| {
            build_preview_entry(
                r,
                base,
                jitter_secs,
                effective_timezone,
                &body.overlap_policy,
            )
        })
        .collect();

    Ok((
        StatusCode::OK,
        Json(serde_json::json!({
            "entries": entries,
            "is_paused": false,
            "pause_reason": serde_json::Value::Null,
            "from": from,
            "count_requested": count,
        })),
    ))
}
