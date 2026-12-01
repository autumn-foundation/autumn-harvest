//! The schedule backfill route and its run budget.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::parsing::parse_uuid;
use super::schedule_bodies::ScheduleKind;
use super::schedules::resolve_schedule_with_shard;
use super::start_support::{clamp_info_default_sla, workflow_resolving_throttle};
use super::state::HarvestApiState;
use crate::state::HarvestDbPool;
use autumn_harvest::audit::{
    self, OP_SCHEDULE_BACKFILL, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_SCHEDULE,
};
use autumn_harvest::calendar::{
    BackfillSlot, calendar_excludes_weekends, load_exclusions_for_calendar,
    plan_backfill_with_calendar,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::{HarvestSchedule, NewAuditRecord, NewBackfillLogRow};
use autumn_harvest::policy::SkipPolicy;
use autumn_harvest::scheduler::{
    BackfillPlanError, DEFAULT_BACKFILL_MAX_COUNT, legacy_scheduled_workflow_id,
    parse_schedule_from_expr_pub, plan_backfill_timestamps, scheduled_workflow_id_pub,
};
use autumn_harvest::schema::{harvest_backfill_log, harvest_workflow_executions};
use autumn_harvest::types::{ExecutionId, ShardId, WorkflowIdReusePolicy};
use autumn_harvest::worker::DispatchDeadline;
use autumn_harvest::{
    StartWorkflowParams, start_or_load_workflow_execution_with_metrics_and_codecs,
};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::{Extension, Json};
use diesel::{BoolExpressionMethods, ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use serde::{Deserialize, Serialize};

/// Undo the pre-incremented `runs_started` slot of `trigger_schedule_now` when
/// the trigger produced no run.
///
/// The causes are a start failure, or an oversized input or throttle-admission
/// error before the start primitive runs (issue #607). Do not guard the
/// decrement on `exhausted_at IS NULL`. A scheduler tick can set
/// `exhausted_at` after the pre-increment. The guard would then skip the
/// rollback and leave `runs_started` inflated (issue #478). If the decrement
/// brought `runs_started` below `max_runs`, clear any exhaustion the
/// pre-increment caused. `next_run_at` is not restored here. A later
/// `upsert_workflow_schedule` call recalculates it, such as on restart for a
/// code-declared schedule.
pub(super) async fn rollback_manual_trigger_budget(
    sched_conn: &mut diesel_async::AsyncPgConnection,
    schedule_id: uuid::Uuid,
    at: jiff::Timestamp,
) {
    use autumn_harvest::schema::harvest_schedules::dsl as sdsl;
    let _ = diesel::update(sdsl::harvest_schedules.find(schedule_id))
        .set((
            sdsl::runs_started.eq(sdsl::runs_started - 1),
            sdsl::updated_at.eq(at.to_diesel()),
        ))
        .execute(sched_conn)
        .await;
    let _ = diesel::update(
        sdsl::harvest_schedules
            .find(schedule_id)
            .filter(sdsl::exhausted_at.is_not_null())
            .filter(
                sdsl::max_runs
                    .is_null()
                    .or(diesel::dsl::sql::<diesel::sql_types::Bool>(
                        "runs_started < max_runs",
                    )),
            ),
    )
    .set((
        sdsl::exhausted_at.eq(None::<jiff_diesel::Timestamp>),
        sdsl::exhausted_reason.eq(None::<String>),
        sdsl::updated_at.eq(at.to_diesel()),
    ))
    .execute(sched_conn)
    .await;
}

/// Build the atomic reservation UPDATE statement for a backfill dispatch
/// (issue #688).
///
/// This is a macro because the diesel `UpdateStatement` type with
/// `.set(..).returning(..)` cannot be named cleanly or boxed here. The live
/// path (`reserve_backfill_budget_slot`) and the no-DB shape test share it. So
/// an edit to the guard, the increment or the RETURNING clause breaks the shape
/// test instead of drifting silently. The statement increments
/// `runs_started`, guards on `exhausted_at IS NULL` and the `max_runs` budget,
/// and RETURNs the post-increment `runs_started`. A non-positive `max_runs` is
/// UNLIMITED here. `transition_backfill_exhausted_stmt!`, the up-front
/// exhaustion check and the dry-run projection agree. So a row with
/// `max_runs = 0` never wrongly reserves 0 rows.
macro_rules! reserve_backfill_budget_slot_stmt {
    ($schedule_id:expr, $at:expr) => {{
        use autumn_harvest::schema::harvest_schedules::dsl as sdsl;
        diesel::update(
            sdsl::harvest_schedules
                .find($schedule_id)
                .filter(sdsl::exhausted_at.is_null())
                // Diesel does not group a raw fragment, and AND binds tighter than OR.
                // Without the parentheses the guard matches other schedules (issue #2423).
                .filter(diesel::dsl::sql::<diesel::sql_types::Bool>(
                    "(max_runs IS NULL OR max_runs <= 0 OR runs_started < max_runs)",
                )),
        )
        .set((
            sdsl::runs_started.eq(sdsl::runs_started + 1),
            sdsl::updated_at.eq(($at).to_diesel()),
        ))
        .returning(sdsl::runs_started)
    }};
}
#[cfg(test)]
pub(super) use reserve_backfill_budget_slot_stmt;

/// Build the "clear a stale `max_runs_exhausted` exhaustion" UPDATE used by
/// `release_backfill_budget_slot` when a decrement drops `runs_started` back
/// below the cap (issue #688 review). A macro (like
/// `reserve_backfill_budget_slot_stmt!`) so the live path and the no-DB shape
/// test share one source of truth. It is guarded on `exhausted_reason =
/// 'max_runs_exhausted'`, so an `end_at` exhaustion set by a concurrent tick is
/// NEVER resurrected. It is also guarded on `exhausted_at IS NOT NULL` and on
/// the below-cap predicate, where `max_runs <= 0` means unlimited as in the
/// reservation guard. It clears `exhausted_at`/`exhausted_reason` only. It does
/// NOT touch `next_run_at`. The backfill transition no longer nulls it, so it
/// keeps the tick's last valid forward pointer.
macro_rules! clear_stale_max_runs_exhaustion_stmt {
    ($schedule_id:expr, $at:expr) => {{
        use autumn_harvest::schema::harvest_schedules::dsl as sdsl;
        diesel::update(
            sdsl::harvest_schedules
                .find($schedule_id)
                .filter(sdsl::exhausted_at.is_not_null())
                .filter(sdsl::exhausted_reason.eq("max_runs_exhausted"))
                // Diesel does not group a raw fragment, and AND binds tighter than OR.
                // Without the parentheses the guard matches other schedules (issue #2423).
                .filter(diesel::dsl::sql::<diesel::sql_types::Bool>(
                    "(max_runs IS NULL OR max_runs <= 0 OR runs_started < max_runs)",
                )),
        )
        .set((
            sdsl::exhausted_at.eq(None::<jiff_diesel::Timestamp>),
            sdsl::exhausted_reason.eq(None::<String>),
            sdsl::updated_at.eq(($at).to_diesel()),
        ))
    }};
}
#[cfg(test)]
pub(super) use clear_stale_max_runs_exhaustion_stmt;

/// Build the "re-arm `next_run_at`" UPDATE used by `release_backfill_budget_slot`
/// (issue #688 review) after the clear above un-exhausts a
/// `max_runs_exhausted` row.
///
/// A scheduler *tick* that exhausts the schedule nulls `next_run_at`
/// (`tick_one_workflow_schedule` in scheduler.rs). The due-list query requires
/// `next_run_at IS NOT NULL`. A concurrent tick can exhaust the row during a
/// backfill, and the backfill then releases below cap. A clear alone then
/// leaves the schedule un-exhausted yet off the due-list. This restores the
/// forward pointer to the next slot after now. The tick refines that
/// approximation with calendar/skip adjustments on its next firing. It is
/// guarded on `next_run_at IS NULL`. So the common intra-backfill case, where
/// the backfill transition never nulled it, is a no-op. It is also guarded on
/// `exhausted_at IS NULL`, so it re-arms only a row just un-exhausted.
macro_rules! rearm_backfill_next_run_stmt {
    ($schedule_id:expr, $next:expr, $at:expr) => {{
        use autumn_harvest::schema::harvest_schedules::dsl as sdsl;
        diesel::update(
            sdsl::harvest_schedules
                .find($schedule_id)
                .filter(sdsl::exhausted_at.is_null())
                .filter(sdsl::next_run_at.is_null()),
        )
        .set((
            sdsl::next_run_at.eq(($next).to_diesel()),
            sdsl::updated_at.eq(($at).to_diesel()),
        ))
    }};
}
#[cfg(test)]
pub(super) use rearm_backfill_next_run_stmt;

/// Atomically reserve one `max_runs` slot for a backfill dispatch (issue #688),
/// mirroring `trigger_schedule_now`'s pre-increment. Runs on the schedule's own
/// shard. Returns `Ok(Some(new_runs_started))` when a slot was reserved (the
/// post-increment value), `Ok(None)` when the budget is exhausted (0 rows), or a
/// DB error. Unlimited schedules (`max_runs IS NULL`) always reserve and
/// increment for observability, matching the prior post-loop batch increment.
async fn reserve_backfill_budget_slot(
    sched_conn: &mut diesel_async::AsyncPgConnection,
    schedule_id: uuid::Uuid,
    at: jiff::Timestamp,
) -> Result<Option<i32>, diesel::result::Error> {
    reserve_backfill_budget_slot_stmt!(schedule_id, at)
        .get_result::<i32>(sched_conn)
        .await
        .optional()
}

/// Release a `max_runs` slot reserved by `reserve_backfill_budget_slot` when the
/// dispatch did not ultimately happen (issue #688). Decrement of `runs_started`,
/// then a *guarded* clear of a `max_runs_exhausted` exhaustion when the decrement
/// drops back below the cap.
///
/// The clear is guarded on `exhausted_reason = 'max_runs_exhausted'`. So an
/// `end_at` exhaustion set by a concurrent tick is NEVER resurrected. A blanket
/// clear could revive a *foreign* exhaustion. The target case is two
/// concurrent near-cap backfill reservations that both increment
/// `runs_started`. One transitions the row to `max_runs_exhausted` on the
/// temporary count. The other slot then releases back below the cap
/// (`AlreadyExists`, oversized input or admission error). A decrement-only
/// release would leave the schedule stuck exhausted with a free slot.
/// Neither UPDATE touches `next_run_at`. `transition_backfill_exhausted_if_reached`
/// no longer nulls it. So the row keeps the tick's last valid forward pointer
/// and returns to the due-list once un-exhausted.
///
/// Conservative by design: at worst a released slot leaves the schedule marked
/// exhausted with a spare slot (never an over-run). All UPDATEs are best-effort
/// and warn on error so a leaked `+1` or a stale exhaustion is diagnosable rather
/// than silently drifting.
///
/// `rearm_next` (issue #688 review): a concurrent scheduler *tick* can exhaust
/// a row mid-backfill and null its `next_run_at`. When the clear above
/// un-exhausts that row, re-arm the forward pointer. The schedule then returns
/// to the due-list and is not stranded until an unrelated PATCH or restart.
/// `rearm_next` is the pre-tick due `next_run_at` snapshot from backfill
/// request start. It is NOT a recompute from the release timestamp. It is
/// `None` for a manual schedule with no due slot, so there is no re-arm.
/// A recompute from `now` would advance PAST an already-due slot the tick
/// skipped. That drops the run for a catchup schedule. The snapshot restores
/// the exact slot to retry, and the tick refines it on its next firing. The
/// guard (see `rearm_backfill_next_run_stmt!`) makes the common intra-backfill
/// case a no-op, because the backfill transition never nulls `next_run_at`.
async fn release_backfill_budget_slot(
    sched_conn: &mut diesel_async::AsyncPgConnection,
    schedule_id: uuid::Uuid,
    at: jiff::Timestamp,
    rearm_next: Option<jiff::Timestamp>,
) {
    use autumn_harvest::schema::harvest_schedules::dsl as sdsl;
    if let Err(e) = diesel::update(sdsl::harvest_schedules.find(schedule_id))
        .set((
            sdsl::runs_started.eq(sdsl::runs_started - 1),
            sdsl::updated_at.eq(at.to_diesel()),
        ))
        .execute(sched_conn)
        .await
    {
        tracing::warn!(
            schedule_id = %schedule_id,
            error = %e,
            "issue #688: failed to release a reserved backfill max_runs slot; runs_started may be transiently inflated"
        );
    }
    // If the decrement dropped runs_started back below the cap, clear a
    // max_runs exhaustion from the transition of a *concurrent* near-cap
    // backfill reservation (issue #688 review). Guarded so an end_at
    // exhaustion is never resurrected.
    match clear_stale_max_runs_exhaustion_stmt!(schedule_id, at)
        .execute(sched_conn)
        .await
    {
        Ok(cleared_rows) => {
            // Only when this call un-exhausted a max_runs exhaustion. A
            // concurrent tick that exhausted the row and nulled next_run_at
            // mid-backfill would otherwise leave it off the due-list. The
            // re-arm is guarded on next_run_at IS NULL, so the common case is
            // a no-op.
            if cleared_rows > 0
                && let Some(next) = rearm_next
                && let Err(e) = rearm_backfill_next_run_stmt!(schedule_id, next, at)
                    .execute(sched_conn)
                    .await
            {
                tracing::warn!(
                    schedule_id = %schedule_id,
                    error = %e,
                    "issue #688: failed to re-arm next_run_at after clearing a tick-nulled max_runs exhaustion"
                );
            }
        }
        Err(e) => {
            tracing::warn!(
                schedule_id = %schedule_id,
                error = %e,
                "issue #688: failed to clear stale max_runs exhaustion on backfill budget release"
            );
        }
    }
}

/// Build the "transition a backfill schedule to exhausted" UPDATE (issue #688).
///
/// A macro (like `reserve_backfill_budget_slot_stmt!` /
/// `clear_stale_max_runs_exhaustion_stmt!` / `rearm_backfill_next_run_stmt!`) so
/// the live path (`transition_backfill_exhausted_if_reached`) and the no-DB shape
/// test share one source of truth. The WHERE clause reads `max_runs` and
/// `runs_started` FROM THE ROW ITSELF, not a request-start snapshot. So it
/// matches the same live row as the reservation UPDATE. That makes exhaustion
/// race-safe against a concurrent `PATCH /admin/schedules/{id}` (issue #771)
/// between the reservation and this call. A raised or removed cap no longer
/// wrongly exhausts. A lowered cap correctly exhausts an at-cap row.
/// `max_runs <= 0`/NULL are UNLIMITED (never exhaust), matching the reservation
/// guard. Guarded on `exhausted_at IS NULL`, so there is no double-exhaust race
/// with the tick. `next_run_at` is NOT touched. Backfill dispatches historical
/// slots and does not own the forward-cadence pointer; the scheduler tick does.
/// The `exhausted_at IS NULL` due-list filter already excludes an exhausted
/// row. A null pointer would strand the schedule off the due-list once
/// `release_backfill_budget_slot` clears the exhaustion.
macro_rules! transition_backfill_exhausted_stmt {
    ($schedule_id:expr, $at:expr) => {{
        use autumn_harvest::schema::harvest_schedules::dsl as sdsl;
        diesel::update(
            sdsl::harvest_schedules
                .find($schedule_id)
                .filter(sdsl::exhausted_at.is_null())
                .filter(diesel::dsl::sql::<diesel::sql_types::Bool>(
                    "max_runs IS NOT NULL AND max_runs > 0 AND runs_started >= max_runs",
                )),
        )
        .set((
            sdsl::exhausted_at.eq(Some($at).to_diesel()),
            sdsl::exhausted_reason.eq(Some("max_runs_exhausted")),
            sdsl::updated_at.eq(($at).to_diesel()),
        ))
    }};
}
#[cfg(test)]
pub(super) use transition_backfill_exhausted_stmt;

/// After a successful `reserve_backfill_budget_slot`, transition the schedule to
/// exhausted iff the LIVE row is at/over its LIVE `max_runs` cap (issue #688).
///
/// The UPDATE reads `max_runs` and `runs_started` from the row, not from a
/// request-start snapshot. That makes it race-safe against a concurrent
/// `PATCH /admin/schedules/{id}` (issue #771) between the reservation and this
/// call. The reservation UPDATE also uses live row values, so both budget
/// decisions are snapshot-free. Best-effort but visible. A failed transition
/// heals itself, because the next tick or backfill re-detects
/// `runs_started >= max_runs`. The failure is still logged (issue #688).
async fn transition_backfill_exhausted_if_reached(
    sched_conn: &mut diesel_async::AsyncPgConnection,
    schedule_id: uuid::Uuid,
    at: jiff::Timestamp,
) {
    if let Err(e) = transition_backfill_exhausted_stmt!(schedule_id, at)
        .execute(sched_conn)
        .await
    {
        tracing::warn!(
            schedule_id = %schedule_id,
            error = %e,
            "issue #688: failed to transition backfill-exhausted schedule to exhausted; next tick/backfill will re-detect"
        );
    }
}

// ── Schedule backfill (issue #177) ────────────────────────────────────────────

/// Request body for `POST /admin/schedules/{id}/backfill`.
#[derive(Debug, Deserialize)]
pub struct ScheduleBackfillRequest {
    #[serde(deserialize_with = "autumn_harvest::time::parse::de::required")]
    pub from: jiff::Timestamp,
    #[serde(deserialize_with = "autumn_harvest::time::parse::de::required")]
    pub to: jiff::Timestamp,
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub include_paused: bool,
    pub max_count: Option<usize>,
}

/// A shard that could not be reached or dispatched during a backfill.
#[derive(Debug, Serialize)]
pub struct BackfillShardFailure {
    pub shard_id: i32,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum BackfillPriorPrecheck {
    NoPriorRun,
    PriorRunExists,
    PrecheckFailed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum BackfillRunningCountCheck {
    Count(i64),
    CountFailed(String),
}

pub(super) fn classify_backfill_prior_count(
    result: diesel::QueryResult<i64>,
) -> BackfillPriorPrecheck {
    match result {
        Ok(count) if count > 0 => BackfillPriorPrecheck::PriorRunExists,
        Ok(_) => BackfillPriorPrecheck::NoPriorRun,
        Err(error) => BackfillPriorPrecheck::PrecheckFailed(error.to_string()),
    }
}

pub(super) fn classify_backfill_running_count(
    result: diesel::QueryResult<i64>,
) -> BackfillRunningCountCheck {
    match result {
        Ok(count) => BackfillRunningCountCheck::Count(count),
        Err(error) => BackfillRunningCountCheck::CountFailed(error.to_string()),
    }
}

/// Response for `POST /admin/schedules/{id}/backfill`.
#[derive(Debug, Serialize)]
pub struct ScheduleBackfillResponse {
    /// `"dry_run"`, `"complete"`, or `"partial"`.
    pub status: String,
    pub schedule_id: uuid::Uuid,
    pub kind: ScheduleKind,
    pub name: String,
    pub from: jiff::Timestamp,
    pub to: jiff::Timestamp,
    pub planned_timestamps: Vec<jiff::Timestamp>,
    pub total: usize,
    pub dispatched: usize,
    pub skipped: usize,
    pub failed: usize,
    /// Machine-readable breakdown of why timestamps were skipped.
    /// Keys: `"already_exists"`, `"max_active_runs"`.
    pub skipped_reasons: std::collections::HashMap<String, usize>,
    pub partial_shard_failures: Vec<BackfillShardFailure>,
    /// Set when a DAG schedule is paused and `include_paused=true`: inserted
    /// QUEUED runs will not execute until the schedule is resumed because
    /// `activate_queued_runs` skips paused schedules.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_schedule_warning: Option<String>,
}

pub(super) async fn schedule_backfill(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    Json(request): Json<ScheduleBackfillRequest>,
) -> Result<Json<ScheduleBackfillResponse>, AutumnError> {
    schedule_backfill_inner(
        &api_state,
        &id,
        &headers,
        request,
        "POST /admin/schedules/{id}/backfill",
    )
    .await
    .map(Json)
}

/// The run cap that a backfill enforces for `schedule`.
///
/// `AllowAll` ignores `max_active_runs` (issue #1985), so its backfill has no
/// run cap. The `max_runs` budget and the backfill count limit still apply.
pub(super) fn backfill_max_active(schedule: &autumn_harvest::models::HarvestSchedule) -> i64 {
    if autumn_harvest::OverlapPolicy::from_db(&schedule.overlap_policy)
        == autumn_harvest::OverlapPolicy::AllowAll
    {
        i64::MAX
    } else {
        i64::from(schedule.max_active_runs)
    }
}

/// The backfill implementation, with the audited `route_or_command` supplied by
/// the caller.
///
/// The Vantage backfill launcher (issue #951) shares this body. So it inherits
/// every guard, the `harvest_backfill_log` row and the audit record. It passes
/// its **own** route string. A dashboard backfill is then recorded as
/// `POST /ui/schedules/{id}/backfill`, not as an API call. Mirrors how
/// `retry_dag_run_inner` is shared with `dag_retry_commit_ui`.
///
/// # Errors
///
/// Propagates the same errors as `POST /admin/schedules/{id}/backfill`.
#[allow(clippy::too_many_lines)]
pub async fn schedule_backfill_inner(
    api_state: &HarvestApiState,
    id: &str,
    headers: &axum::http::HeaderMap,
    request: ScheduleBackfillRequest,
    route: &str,
) -> Result<ScheduleBackfillResponse, AutumnError> {
    let (actor, source, req_id) = audit_context(headers, api_state);
    let started_at = jiff::Timestamp::now();

    let schedule_id = parse_uuid(id, "schedule id")?;
    let pool = api_state.storage_pool().map_err(map_error)?;
    let runtime = api_state.runtime().map_err(map_error)?;

    if request.to < request.from {
        return Err(AutumnError::bad_request_msg(
            "backfill 'to' must be at or after 'from'",
        ));
    }

    // Load the schedule row (fan out across shards; schedule rows are not shard-assigned).
    let (schedule, schedule_shard) = load_schedule_by_id_with_shard(api_state, schedule_id).await?;

    // Respect paused state unless the caller explicitly opts in.
    if schedule.is_paused && !request.include_paused {
        return Err(AutumnError::bad_request_msg(format!(
            "schedule {schedule_id} is paused; pass include_paused=true to backfill a paused schedule"
        )));
    }

    // Reject exhausted schedules — bounds have been reached and no more runs
    // should start via any path (issue #478). Also check live bounds in case
    // the scheduler has not yet processed an already-violated row.
    {
        let now = jiff::Timestamp::now();
        let live_end_at_exceeded = schedule.end_at.is_some_and(|end| now >= end);
        let live_budget_exhausted = schedule
            .max_runs
            .is_some_and(|max| max > 0 && schedule.runs_started >= max);
        if schedule.exhausted_at.is_some() || live_end_at_exceeded || live_budget_exhausted {
            return Err(AutumnError::bad_request_msg(format!(
                "schedule {schedule_id} is exhausted (end_at or max_runs reached); \
                 extend the limits before backfilling"
            ))
            .with_status(axum::http::StatusCode::CONFLICT));
        }
    }

    let parsed_schedule = schedule
        .schedule_expr
        .as_deref()
        .and_then(parse_schedule_from_expr_pub);

    let max_count = request.max_count.unwrap_or(DEFAULT_BACKFILL_MAX_COUNT);

    let limit_err = |e| match e {
        BackfillPlanError::LimitExceeded { limit } => AutumnError::bad_request_msg(format!(
            "backfill window contains more than {limit} timestamps; lower the window or pass a higher max_count"
        )),
    };
    // Each entry is (original_slot, fire_time). original_slot is the raw cron
    // timestamp that seeds the deterministic workflow ID. Calendar rebasing (e.g.
    // RunNextBusinessDay) can move two logical slots to the same day. The raw
    // slot keeps their derived workflow IDs distinct.
    let timestamp_pairs: Vec<BackfillSlot> = if let Some(ref cal_name) = schedule.calendar_name {
        let mut conn = acquire_conn(pool.default_pool()).await?;
        let excluded_dates = load_exclusions_for_calendar(&mut conn, cal_name)
            .await
            .map_err(map_error)?;
        let skip_policy = SkipPolicy::from_db(&schedule.skip_policy);
        let exclude_weekends = calendar_excludes_weekends(cal_name);
        plan_backfill_with_calendar(
            parsed_schedule.as_ref(),
            request.from,
            request.to,
            max_count,
            &excluded_dates,
            skip_policy,
            exclude_weekends,
        )
        .map_err(limit_err)?
    } else {
        plan_backfill_timestamps(
            parsed_schedule.as_ref(),
            request.from,
            request.to,
            max_count,
        )
        .map_err(limit_err)?
        .into_iter()
        .map(|ts| (ts, ts))
        .collect()
    };
    // Filter out any timestamp pairs whose effective fire time is at or past
    // end_at (issue #478). This is a second guard. The exhaustion check above
    // already rejects a schedule whose end_at passed at request time. But a
    // tight end_at window can still hold some past-cutoff slots in a valid batch.
    let timestamp_pairs: Vec<_> = if let Some(end_at) = schedule.end_at {
        timestamp_pairs
            .into_iter()
            .filter(|(_, ft)| *ft < end_at)
            .collect()
    } else {
        timestamp_pairs
    };

    // fire_times is the calendar-adjusted list used for display and dedup checks.
    let fire_times: Vec<jiff::Timestamp> = timestamp_pairs.iter().map(|(_, ft)| *ft).collect();

    let total = timestamp_pairs.len();
    let (kind, name) = if let Some(ref dag_name) = schedule.dag_name {
        (ScheduleKind::Dag, dag_name.clone())
    } else if let Some(ref wf_name) = schedule.workflow_name {
        (ScheduleKind::Workflow, wf_name.clone())
    } else {
        return Err(AutumnError::service_unavailable_msg(
            "schedule row has neither dag_name nor workflow_name",
        ));
    };

    if kind == ScheduleKind::Dag && !runtime.is_registered_dag(&name) {
        return Err(AutumnError::not_found_msg(format!(
            "DAG '{name}' is not registered"
        )));
    }

    let max_active = backfill_max_active(&schedule);
    // `AllowAll` has no run cap, so the shard-wide counts below are not
    // needed. Skipping them also stops a shard outage from failing the
    // whole backfill (issue #1985).
    let uncapped = max_active == i64::MAX;

    if schedule.is_paused && request.include_paused && kind == ScheduleKind::Dag && !request.dry_run
    {
        return Err(AutumnError::bad_request_msg(format!(
            "paused DAG schedule {schedule_id} cannot be backfilled in non-dry-run mode; resume the schedule before dispatching backfill work"
        )));
    }

    // Dry-run: query current running count and project what would happen.
    if request.dry_run {
        let running = query_running_count_best_effort(&pool, &kind, &name, schedule_id).await;
        // Workflow IDs are derived from original_slot (not fire_time), so duplicate
        // detection must use the same set of timestamps that dispatch will use.
        let original_slots: Vec<_> = timestamp_pairs.iter().map(|(orig, _)| *orig).collect();
        let already_exists =
            count_existing_in_window(&pool, &kind, schedule_id, &name, &original_slots).await;
        let remaining = total.saturating_sub(already_exists);
        let available_slots = usize::try_from((max_active - running).max(0)).unwrap_or(0);
        // Mirror the dispatch loop's gates so the preview matches the real path: the
        // max_runs budget is checked first (#478), then max_active_runs concurrency.
        let budget_remaining: Option<usize> = schedule.max_runs.and_then(|max| {
            (max > 0)
                .then(|| {
                    usize::try_from((i64::from(max) - i64::from(schedule.runs_started)).max(0)).ok()
                })
                .flatten()
        });
        let budget_passed = budget_remaining.map_or(remaining, |b| remaining.min(b));
        let would_dispatch = budget_passed.min(available_slots);
        let would_skip_budget = remaining - budget_passed;
        let would_skip_max = budget_passed - would_dispatch;

        let mut skipped_reasons = std::collections::HashMap::new();
        if already_exists > 0 {
            skipped_reasons.insert("already_exists".to_string(), already_exists);
        }
        if would_skip_budget > 0 {
            skipped_reasons.insert("max_runs_exhausted".to_string(), would_skip_budget);
        }
        if would_skip_max > 0 {
            skipped_reasons.insert("max_active_runs".to_string(), would_skip_max);
        }

        let paused_schedule_warning = (schedule.is_paused
            && request.include_paused
            && kind == ScheduleKind::Dag)
            .then(|| {
                "Schedule is paused; backfilled DAG runs are QUEUED but will not \
                 execute until the schedule is resumed (`harvest schedule resume`)."
                    .to_string()
            });

        let would_skip = already_exists + would_skip_budget + would_skip_max;
        write_backfill_log(
            &pool,
            schedule_id,
            &actor,
            &source,
            request.from,
            request.to,
            true,
            total,
            would_dispatch,
            would_skip,
            0,
            "dry_run",
            None,
            started_at,
        )
        .await;
        write_audit(
            &pool,
            &actor,
            &source,
            req_id.as_deref(),
            route,
            id,
            STATUS_SUCCEEDED,
            None,
        )
        .await;
        return Ok(ScheduleBackfillResponse {
            status: "dry_run".to_string(),
            schedule_id,
            kind,
            name,
            from: request.from,
            to: request.to,
            planned_timestamps: fire_times.clone(),
            total,
            dispatched: would_dispatch,
            skipped: would_skip,
            failed: 0,
            skipped_reasons,
            partial_shard_failures: vec![],
            paused_schedule_warning,
        });
    }

    // Non-dry-run: dispatch each timestamp idempotently, respecting max_active_runs.
    let dag_default_queue = if kind == ScheduleKind::Dag {
        runtime
            .dags()
            .get(&name)
            .and_then(|dag| dag.default_queue.as_deref())
    } else {
        None
    };
    let dispatch_queue = schedule
        .queue_name
        .as_deref()
        .or(dag_default_queue)
        .unwrap_or("default");
    let mut dispatched = 0usize;
    let mut skipped = 0usize;
    let mut failed = 0usize;
    let mut shard_failures: Vec<BackfillShardFailure> = Vec::new();
    let mut skipped_reasons: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();

    // Warn when the operator uses include_paused=true for a paused DAG schedule.
    // `activate_queued_runs` skips paused schedules, so the inserted QUEUED runs
    // will not execute until the schedule is resumed.
    let paused_schedule_warning =
        (schedule.is_paused && request.include_paused && kind == ScheduleKind::Dag).then(|| {
            "Schedule is paused; backfilled DAG runs are QUEUED but will not \
             execute until the schedule is resumed (`harvest schedule resume`)."
                .to_string()
        });

    // Count running executions once before the loop; track dispatched_this_call separately
    // so we do not re-query on every timestamp. This value gates max_active_runs,
    // so non-dry-run dispatch must not treat count failures as zero.
    let running_at_start = if uncapped {
        0
    } else {
        match query_running_count(&pool, &kind, &name, schedule_id).await {
            Ok(count) => count,
            Err(count_failures) => {
                let status = "partial";
                let error_summary = Some("one or more shard failures");
                write_backfill_log(
                    &pool,
                    schedule_id,
                    &actor,
                    &source,
                    request.from,
                    request.to,
                    false,
                    total,
                    0,
                    0,
                    total,
                    status,
                    error_summary,
                    started_at,
                )
                .await;
                let id_str = schedule_id.to_string();
                write_audit(
                    &pool,
                    &actor,
                    &source,
                    req_id.as_deref(),
                    route,
                    &id_str,
                    STATUS_FAILED,
                    error_summary,
                )
                .await;

                return Ok(ScheduleBackfillResponse {
                    status: status.to_string(),
                    schedule_id,
                    kind,
                    name,
                    from: request.from,
                    to: request.to,
                    planned_timestamps: fire_times.clone(),
                    total,
                    dispatched: 0,
                    skipped: 0,
                    failed: total,
                    skipped_reasons,
                    partial_shard_failures: count_failures,
                    paused_schedule_warning,
                });
            }
        }
    };
    // A throttled scheduled or backfill fire (issue #607) durably defers before
    // any `harvest_workflow_executions` row exists. So `running_at_start` alone
    // undercounts the in-flight commitment of a workflow schedule. A later
    // backfill request would not see the pending deferred slots of an earlier
    // one, because they never became RUNNING/PAUSED executions. It could then
    // dispatch past `max_active_runs`. The throttle scanner later fires those
    // pending rows without the overlap gate, so nothing else catches it (issue
    // #607). DAG schedules have no throttle field (`DagInfo` carries none). So
    // this applies only to workflow schedules. Throttle-aware overlap counting
    // in scheduler.rs (`tick_one_workflow_schedule`,
    // `drain_buffered_schedule_runs`) has the same scope.
    let running_at_start = if kind == ScheduleKind::Workflow && !uncapped {
        match query_pending_throttle_count(&pool, &name).await {
            Ok(pending) => running_at_start + pending,
            Err(count_failures) => {
                let status = "partial";
                let error_summary = Some("one or more shard failures");
                write_backfill_log(
                    &pool,
                    schedule_id,
                    &actor,
                    &source,
                    request.from,
                    request.to,
                    false,
                    total,
                    0,
                    0,
                    total,
                    status,
                    error_summary,
                    started_at,
                )
                .await;
                let id_str = schedule_id.to_string();
                write_audit(
                    &pool,
                    &actor,
                    &source,
                    req_id.as_deref(),
                    route,
                    &id_str,
                    STATUS_FAILED,
                    error_summary,
                )
                .await;

                return Ok(ScheduleBackfillResponse {
                    status: status.to_string(),
                    schedule_id,
                    kind,
                    name,
                    from: request.from,
                    to: request.to,
                    planned_timestamps: fire_times.clone(),
                    total,
                    dispatched: 0,
                    skipped: 0,
                    failed: total,
                    skipped_reasons,
                    partial_shard_failures: count_failures,
                    paused_schedule_warning,
                });
            }
        }
    } else {
        running_at_start
    };
    let mut dispatched_this_call: i64 = 0;
    let mut budget_hit = false;
    // Atomic per-slot max_runs reservation runs on the schedule's OWN shard
    // (issue #688). A schedule row may live on another shard than the
    // execution, as in the budget accounting of trigger_schedule_now.
    //
    // Pool-connection safety (issue #688 review): each loop arm below chooses
    // the schedule-shard connection for budget accounting. In a SINGLE-shard
    // deployment the schedule shard and the execution shard are the SAME pool.
    // So the loop must NOT hold a second schedule connection while each slot
    // also checks out a per-slot exec `conn`. With a web pool of size 1
    // (pool.rs forbids only size 0), that self-deadlocks. The route waits on a
    // connection it already holds. The pre-#688 backfill held one connection at
    // a time and was safe at pool size 1. To keep that, when
    // `schedule_shard == exec_shard` (`same_pool`), budget ops reuse the
    // per-slot exec `conn`. All budget statements are then sequential, never two
    // concurrent connections. Only a GENUINELY different pool (multi-shard) holds a separate
    // schedule connection across the loop. Concurrent holds across distinct pools
    // do not contend. Assumption: distinct ShardIds map to distinct
    // pools in standard single/multi-shard topologies (single-shard always has
    // schedule_shard == exec_shard).

    match kind {
        ScheduleKind::Workflow => {
            let wf_name = name.clone();
            // Workflow schedules are always dispatched through the scheduler's own
            // connection, which uses `ExecutionId::new()` (ShardId::UNENCODED → default
            // shard). The backfill writes to the same shard. The partial unique index
            // on (workflow_name, workflow_id) then stops the scheduler from creating a
            // second run for the same timestamp after the backfill window.
            let wf_shard_pool = pool.default_pool();
            // Budget-connection selection: the per-slot exec `conn` comes from
            // `pool.default_pool()`, backed by the pool's own default shard. So
            // `exec_shard` comes from there too, not from the router's default
            // shard, a separate field that is not asserted equal. `same_pool` then
            // compares against the shard that backs `conn`, like the DAG arm.
            // When it equals the schedule shard, budget ops run on that per-slot
            // exec `conn`, which is safe at pool size 1. Otherwise a separate
            // schedule-pool connection is held across the loop. That pool is
            // distinct, so it is safe to hold with the exec pool.
            let exec_shard = pool.sharded_pool().default_shard();
            let same_pool = schedule_shard == exec_shard;
            let mut sched_conn_opt = if same_pool {
                None
            } else {
                Some(acquire_conn(pool.pool_for(schedule_shard)).await?)
            };
            for (original_slot, _fire_time) in &timestamp_pairs {
                // Once the atomic DB max_runs reservation (issue #688) fails for one
                // slot, the budget is exhausted for every remaining slot too. Report
                // each as skipped without another DB round-trip. The authoritative
                // budget check is the atomic conditional UPDATE below, after the
                // admission gate. It is race-safe against a concurrent backfill or
                // `trigger_schedule_now`, because both use the same guarded UPDATE.
                // It is NOT race-safe against the scheduler tick. The tick still gates
                // `max_runs` with an in-memory `live_runs_started` snapshot
                // (`tick_one_workflow_schedule` in `scheduler.rs`). So a tick that
                // fires a due slot on a near-capacity schedule can still jointly
                // over-run the budget. That gap predates #688 and also exists for
                // `trigger_schedule_now` against the tick. #688 fixes only the
                // backfill-vs-backfill race. A complete fix converts the in-loop
                // budget gate of the tick to the same atomic reserve. The atomic
                // UPDATE replaces a stale in-memory
                // `runs_started + dispatched_this_call` check. That check let two
                // concurrent requests both pass with one slot left (PR #677).
                if budget_hit {
                    skipped += 1;
                    *skipped_reasons
                        .entry("max_runs_exhausted".to_string())
                        .or_insert(0) += 1;
                    continue;
                }
                // In-memory budget attribution gate (issue #688): the atomic reservation below
                // is the authoritative race-safe gate, but it runs after the prior-run/max_active/
                // admission checks. Keep this cheap snapshot gate at loop position 1. A slot
                // blocked only because the single-request budget is spent is then attributed
                // `max_runs_exhausted` and skipped BEFORE those later gates. That keeps the
                // pre-#688 single-request skipped_reasons/status envelope. The gate is stale
                // under concurrency, because it cannot see the reservations of another
                // request. So the atomic reservation and the `budget_hit` fast path remain.
                if schedule.max_runs.is_some_and(|max| {
                    max > 0
                        && i64::from(schedule.runs_started) + dispatched_this_call >= i64::from(max)
                }) {
                    skipped += 1;
                    *skipped_reasons
                        .entry("max_runs_exhausted".to_string())
                        .or_insert(0) += 1;
                    continue;
                }
                // Respect max_active_runs: skip once the limit is saturated.
                if running_at_start + dispatched_this_call >= max_active {
                    skipped += 1;
                    *skipped_reasons
                        .entry("max_active_runs".to_string())
                        .or_insert(0) += 1;
                    continue;
                }

                // Use original_slot (pre-calendar-rebase) for ID so that two distinct
                // logical slots that calendar-adjust to the same fire_time do not collide.
                let workflow_id = scheduled_workflow_id_pub(schedule_id, &wf_name, *original_slot);
                let legacy_workflow_id = legacy_scheduled_workflow_id(&wf_name, *original_slot);
                // Match the scheduler: ExecutionId::new() encodes ShardId::UNENCODED so
                // the execution lands on the default shard, same as tick_one_workflow_schedule.
                let exec_id = ExecutionId::new();
                let Ok(mut conn) = acquire_conn(wf_shard_pool).await else {
                    shard_failures.push(BackfillShardFailure {
                        shard_id: 0,
                        reason: "failed to acquire connection".to_string(),
                    });
                    failed += 1;
                    continue;
                };

                // Pre-check across ALL states including CONTINUED_AS_NEW / TERMINATED.
                // The partial unique index of `start_or_load_workflow_execution`
                // excludes sealed rows. So a sealed prior execution does not conflict,
                // and a duplicate could be created. Backfill must not reuse sealed
                // workflow IDs, because the timestamp was already dispatched.
                let prior_check = harvest_workflow_executions::table
                    .filter(harvest_workflow_executions::workflow_name.eq(&wf_name))
                    .filter(
                        harvest_workflow_executions::workflow_id
                            .eq(&workflow_id)
                            .or(harvest_workflow_executions::workflow_id.eq(&legacy_workflow_id)),
                    )
                    .count()
                    .get_result::<i64>(&mut conn)
                    .await;
                match classify_backfill_prior_count(prior_check) {
                    BackfillPriorPrecheck::PriorRunExists => {
                        skipped += 1;
                        *skipped_reasons
                            .entry("already_exists".to_string())
                            .or_insert(0) += 1;
                        continue;
                    }
                    BackfillPriorPrecheck::NoPriorRun => {}
                    BackfillPriorPrecheck::PrecheckFailed(reason) => {
                        shard_failures.push(BackfillShardFailure {
                            shard_id: 0,
                            reason: format!(
                                "failed to check prior workflow execution for {workflow_id}: {reason}"
                            ),
                        });
                        failed += 1;
                        continue;
                    }
                }

                // A stored input that does not decode never starts a run. A
                // slot that already ran needs no input, so the prior-run check
                // above comes first (issue #2043).
                let input = match schedule.workflow_input.as_ref() {
                    Some(stored) => {
                        let Ok(plain) = runtime.registry.payload_codecs().decode_column(stored)
                        else {
                            shard_failures.push(BackfillShardFailure {
                                shard_id: 0,
                                reason: "stored schedule input could not be decoded".to_string(),
                            });
                            failed += 1;
                            continue;
                        };
                        plain
                    }
                    None => serde_json::Value::Null,
                };

                let (owner, runbook_url, severity, info_sla, info_execution_timeout) = runtime
                    .registry
                    .workflows
                    .get(&wf_name)
                    .map_or((None, None, None, None, None), |info| {
                        (
                            info.owner,
                            info.runbook_url,
                            info.severity,
                            info.sla,
                            info.execution_timeout,
                        )
                    });
                // Issues #2387 and #2406: an operator override wins over the declared value.
                let (info_execution_timeout, info_sla) =
                    runtime
                        .registry
                        .apply_run_defaults(&wf_name, info_execution_timeout, info_sla);
                let info_chain_execution_timeout =
                    runtime.registry.chain_execution_timeout(&wf_name);
                let sla = clamp_info_default_sla(info_sla, info_execution_timeout);
                // Issue #1412: thread the declared execution_timeout and the
                // fleet-wide ceiling into the start below, via the same shared
                // lookup the DAG branch uses right below. `info_execution_timeout`
                // above still separately feeds the `sla` clamp on the raw
                // `std::time::Duration` form -- `resolve_dispatch_deadline` returns
                // an unclamped `sla` too, so it is discarded here.
                let DispatchDeadline {
                    execution_timeout: workflow_execution_timeout,
                    max_execution_timeout_ceiling: workflow_max_execution_timeout_ceiling,
                    ..
                } = runtime.registry.resolve_dispatch_deadline(&wf_name);

                // issue #377: check admission gates before firing a backfill run.
                // Workflow backfill writes to pool.default_pool() and creates
                // ExecutionId::new() (ShardId::UNENCODED). That resolves to the
                // configured default shard, so use that shard ID here. A
                // hard-coded 0 is wrong when the default shard has another ID.
                if let Some((gate_id, gate_reason, scope_kind)) = api_state.gate_cache().check(
                    &wf_name,
                    dispatch_queue,
                    runtime.router.default_shard().as_i32(),
                    owner,
                ) {
                    let reason_label = match gate_reason.char_indices().nth(64) {
                        Some((idx2, _)) => &gate_reason[..idx2],
                        None => &gate_reason,
                    };
                    runtime
                        .registry
                        .telemetry()
                        .metrics
                        .record_admission_blocked(scope_kind, reason_label);
                    shard_failures.push(BackfillShardFailure {
                        shard_id: 0,
                        reason: format!("admission blocked by gate {gate_id}: {gate_reason}"),
                    });
                    failed += 1;
                    continue;
                }

                // Atomically reserve one max_runs slot on the schedule's own shard
                // BEFORE committing to a start (issue #688). It follows the prior-run
                // and admission checks, so only a run that will try to start reserves
                // a slot. Every non-committing path below releases it through
                // `release_backfill_budget_slot`.
                let now = jiff::Timestamp::now();
                // Re-arm target for a release that clears a tick-nulled exhaustion.
                // Restore the pre-tick due `next_run_at` snapshot from backfill request
                // start, NOT a recompute from `now`. A recompute advances PAST an
                // already-due slot the tick skipped. That drops the run for a catchup
                // schedule. The snapshot is the exact slot to retry. The re-arm UPDATE
                // stays guarded on `next_run_at IS NULL`. So the common intra-backfill
                // case is a no-op. It fires only after the clear un-exhausted a
                // `max_runs_exhausted` row.
                let rearm_next = schedule.next_run_at;
                // The reserved `runs_started` value is unused. The exhaustion
                // transition below re-evaluates the LIVE row (issue #688). So no
                // request-start snapshot is threaded through.
                {
                    // same_pool → reuse the per-slot exec `conn`; else the separate
                    // schedule connection. `conn` is not otherwise borrowed here.
                    let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                    match reserve_backfill_budget_slot(budget_conn, schedule_id, now).await {
                        Ok(Some(_)) => {}
                        Ok(None) => {
                            budget_hit = true;
                            skipped += 1;
                            *skipped_reasons
                                .entry("max_runs_exhausted".to_string())
                                .or_insert(0) += 1;
                            continue;
                        }
                        Err(e) => {
                            shard_failures.push(BackfillShardFailure {
                                shard_id: 0,
                                reason: format!("failed to reserve run budget: {e}"),
                            });
                            failed += 1;
                            continue;
                        }
                    }
                }

                // Start-throttle admission (issue #607): pace backfill admissions,
                // defer the excess rather than admitting an entire backfill window
                // at once. A deferred slot counts as dispatched, and the throttle
                // scanner admits it later. Its timestamp is consumed. Its
                // schedule_id/scheduled_for/origin=backfill persist, so carryover
                // (#488) and run-history (#534) lineage survive the deferral. Mirrors
                // the throttle block of `tick_one_workflow_schedule` (scheduler.rs)
                // and its size-check ordering, as at the other three call sites
                // (issue #607).
                let mut backfill_throttle_bucket: Option<String> = None;
                if let Some((throttle_policy, resolved_throttle_key)) =
                    workflow_resolving_throttle(&runtime.registry, &wf_name, &input)
                {
                    let effective_cap = runtime
                        .registry
                        .workflows
                        .get(&wf_name)
                        .and_then(|info| info.max_input_bytes)
                        .map_or(runtime.registry.max_workflow_input_bytes, |per| {
                            per.max(runtime.registry.max_workflow_input_bytes)
                        });
                    let skip_cap_check = match autumn_harvest::throttle::skip_size_check(
                        &mut conn,
                        &wf_name,
                        &workflow_id,
                        Some("reject_duplicate"),
                    )
                    .await
                    {
                        Ok(skip) => skip,
                        Err(e) => {
                            let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                            release_backfill_budget_slot(budget_conn, schedule_id, now, rearm_next)
                                .await;
                            shard_failures.push(BackfillShardFailure {
                                shard_id: 0,
                                reason: e.to_string(),
                            });
                            failed += 1;
                            continue;
                        }
                    };
                    if !skip_cap_check && effective_cap > 0 {
                        let observed =
                            serde_json::to_string(&input).map_or(0u64, |s| s.len() as u64);
                        if observed > effective_cap {
                            let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                            release_backfill_budget_slot(budget_conn, schedule_id, now, rearm_next)
                                .await;
                            skipped += 1;
                            *skipped_reasons
                                .entry("oversized_input".to_string())
                                .or_insert(0) += 1;
                            continue;
                        }
                    }
                    // A schedule policy carries its source (issue #2409).
                    let effective_retry = autumn_harvest::workflow_retry::schedule_retry_value(
                        schedule.retry_policy.as_ref(),
                        runtime
                            .registry
                            .workflows
                            .get(&wf_name)
                            .and_then(|info| info.retry_policy.as_ref()),
                    );
                    let start_options = autumn_harvest::debounce::DebounceStartOptions {
                        reuse_policy: Some("reject_duplicate".to_string()),
                        // Issue #743 review (PR #1141, Finding #5): a throttled
                        // (deferred) backfill fire must ALSO carry the declared
                        // execution_timeout and the fleet-wide ceiling. This
                        // matches the non-throttled backfill start path above
                        // and the `chain_execution_timeout_secs` field below.
                        execution_timeout_secs: workflow_execution_timeout.map(|d| d.as_secs()),
                        memo: None,
                        search_attrs: None,
                        sla_secs: sla.map(|d| d.as_secs()),
                        context_headers: None,
                        priority: None,
                        concurrency_key: None,
                        concurrency_limit: None,
                        concurrency_on_conflict: None,
                        owner: owner.map(str::to_string),
                        runbook_url: runbook_url.map(str::to_string),
                        severity: severity.map(str::to_string),
                        max_execution_timeout_ceiling_secs: workflow_max_execution_timeout_ceiling
                            .map(|d| d.as_secs()),
                        // Chain-scoped lifetime cap (issue #617): capture the
                        // workflow-type default and the fleet-wide ceiling. A
                        // throttled backfill fire then keeps the cap, like the
                        // non-throttled backfill start path.
                        chain_execution_timeout_secs: info_chain_execution_timeout
                            .and_then(autumn_harvest::time::from_std_bounded)
                            .map(|d| d.as_secs()),
                        max_workflow_chain_timeout_ceiling_secs: api_state
                            .max_workflow_chain_timeout()
                            .and_then(autumn_harvest::time::from_std_bounded)
                            .map(|d| d.as_secs()),
                        max_workflow_input_bytes: Some(effective_cap),
                        trace_context: None,
                        workflow_retry_policy: effective_retry,
                        max_workflow_attempts_ceiling: runtime
                            .registry
                            .max_workflow_attempts_ceiling,
                        completion_callbacks: None,
                        schedule_id: Some(schedule_id),
                        scheduled_for: Some(*original_slot),
                        origin: Some(autumn_harvest::execution::ORIGIN_BACKFILL.to_string()),
                        // Schedule backfill (issue #740): provenance is
                        // `backfill`, referencing the schedule id, operator.
                        start_source: Some(
                            autumn_harvest::StartSource::Backfill.as_str().to_string(),
                        ),
                        start_source_ref: Some(schedule_id.to_string()),
                        started_by: Some(actor.clone()),
                    };
                    match autumn_harvest::throttle::reserve_or_defer_with_codecs(
                        &mut conn,
                        autumn_harvest::throttle::AdmitThrottleParams {
                            workflow_name: &wf_name,
                            throttle_key: &resolved_throttle_key,
                            workflow_id: &workflow_id,
                            queue_name: dispatch_queue,
                            input: input.clone(),
                            start_options,
                            refill_per_sec: throttle_policy.refill_per_sec,
                            burst: throttle_policy.burst,
                            schedule_to_start: throttle_policy.schedule_to_start,
                            shard_id: runtime.router.default_shard().as_i32(),
                        },
                        runtime.registry.payload_codecs(),
                    )
                    .await
                    {
                        Ok(autumn_harvest::throttle::ThrottleAdmission::Deferred(outcome)) => {
                            if outcome.fresh {
                                runtime
                                    .registry
                                    .telemetry()
                                    .metrics
                                    .record_start_throttled(&wf_name);
                                dispatched += 1;
                                dispatched_this_call += 1;
                                let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                                transition_backfill_exhausted_if_reached(
                                    budget_conn,
                                    schedule_id,
                                    now,
                                )
                                .await;
                            } else {
                                // A repeated backfill call can cover a slot
                                // still durably deferred from an earlier call.
                                // It resolves to the *same* pending row through
                                // the idempotency shortcut of
                                // `reserve_or_defer`, not a new admission. Report it as
                                // already-consumed rather than a fresh
                                // dispatch. A repeated identical backfill
                                // request then cannot double-count the slot
                                // as dispatched. Nor can it double-spend
                                // max_runs budget for it (issue #607).
                                let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                                release_backfill_budget_slot(
                                    budget_conn,
                                    schedule_id,
                                    now,
                                    rearm_next,
                                )
                                .await;
                                skipped += 1;
                                *skipped_reasons
                                    .entry("already_exists".to_string())
                                    .or_insert(0) += 1;
                            }
                            continue;
                        }
                        Ok(autumn_harvest::throttle::ThrottleAdmission::Reserved {
                            bucket_key,
                        }) => {
                            backfill_throttle_bucket = Some(bucket_key);
                            // Fall through to the normal start below, on the same
                            // connection.
                        }
                        Ok(autumn_harvest::throttle::ThrottleAdmission::Bypassed) => {
                            // Active execution already resolves this reuse policy
                            // as a no-op; no token reserved, fall through.
                        }
                        Err(e) => {
                            let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                            release_backfill_budget_slot(budget_conn, schedule_id, now, rearm_next)
                                .await;
                            shard_failures.push(BackfillShardFailure {
                                shard_id: 0,
                                reason: e.to_string(),
                            });
                            failed += 1;
                            continue;
                        }
                    }
                }

                // Provenance for a non-throttled workflow backfill (issue #740):
                // `backfill`, referencing the schedule id and the operator actor —
                // matching the throttled branch above.
                let schedule_id_str = schedule_id.to_string();
                // A schedule policy wins and carries its source (issue #2409).
                let (backfill_retry_policy, backfill_retry_source) =
                    autumn_harvest::workflow_retry::schedule_retry_policy(
                        schedule.retry_policy.as_ref(),
                        runtime
                            .registry
                            .workflows
                            .get(&wf_name)
                            .and_then(|info| info.retry_policy.as_ref()),
                    );
                let result = start_or_load_workflow_execution_with_metrics_and_codecs(
                    &mut conn,
                    StartWorkflowParams {
                        execution_timeout: workflow_execution_timeout,
                        reuse_policy: WorkflowIdReusePolicy::RejectDuplicate,
                        max_execution_timeout_ceiling: workflow_max_execution_timeout_ceiling,
                        // Chain-scoped lifetime cap (issue #617): backfilled runs
                        // inherit the workflow-type default and the fleet-wide
                        // ceiling-as-default. So a whole scheduled chain is capped
                        // even when a workflow under-specifies (AC4).
                        chain_execution_timeout: info_chain_execution_timeout
                            .and_then(autumn_harvest::time::from_std_bounded),
                        max_workflow_chain_timeout_ceiling: api_state
                            .max_workflow_chain_timeout()
                            .map(|d| {
                                autumn_harvest::time::from_std_bounded(d)
                                    .unwrap_or(autumn_harvest::time::CHRONO_MAX_DURATION)
                            }),
                        concurrency_on_conflict:
                            autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
                        max_workflow_input_bytes: runtime
                            .registry
                            .workflows
                            .get(&wf_name)
                            .and_then(|info| info.max_input_bytes)
                            .map_or(runtime.registry.max_workflow_input_bytes, |per| {
                                per.max(runtime.registry.max_workflow_input_bytes)
                            }),
                        owner,
                        runbook_url,
                        severity,
                        sla,
                        // Backfilled runs share the schedule's carryover lineage (issue #488).
                        schedule_id: Some(schedule_id),
                        scheduled_for: Some(*original_slot),
                        workflow_retry_policy: backfill_retry_policy,
                        workflow_retry_source: backfill_retry_source,
                        max_workflow_attempts_ceiling: runtime
                            .registry
                            .max_workflow_attempts_ceiling,
                        // Distinguish a backfill storm from normal cadence (issue #534).
                        origin: Some(autumn_harvest::execution::ORIGIN_BACKFILL),
                        start_source: autumn_harvest::StartSource::Backfill,
                        start_source_ref: Some(&schedule_id_str),
                        started_by: Some(actor.as_str()),
                        ..StartWorkflowParams::new(
                            &wf_name,
                            &workflow_id,
                            exec_id,
                            input.clone(),
                            dispatch_queue,
                        )
                    },
                    Some(runtime.registry.telemetry().metrics.as_ref()),
                    None,
                    runtime.registry.payload_codecs(),
                )
                .await;
                match result {
                    Ok(started) if started.created => {
                        dispatched += 1;
                        dispatched_this_call += 1;
                        let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                        transition_backfill_exhausted_if_reached(budget_conn, schedule_id, now)
                            .await;
                    }
                    Ok(_) | Err(HarvestError::AlreadyExists { .. }) => {
                        // AC-a: an id-reuse short-circuit consumed no admission.
                        // Refund the reserved throttle token FIRST. That `&mut conn`
                        // borrow must end before `budget_conn` re-borrows `conn` in
                        // the same_pool case. Then release the reserved max_runs
                        // slot (issue #688).
                        if let Some(ref bucket) = backfill_throttle_bucket {
                            let _ =
                                autumn_harvest::queue::refund_rate_limit_token(&mut conn, bucket)
                                    .await;
                        }
                        let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                        release_backfill_budget_slot(budget_conn, schedule_id, now, rearm_next)
                            .await;
                        skipped += 1;
                        *skipped_reasons
                            .entry("already_exists".to_string())
                            .or_insert(0) += 1;
                    }
                    Err(e) => {
                        // No run admitted — refund the reserved throttle token FIRST
                        // (borrow-ordering, as above), then release the reserved
                        // max_runs slot (issue #688) before propagating the failure.
                        if let Some(ref bucket) = backfill_throttle_bucket {
                            let _ =
                                autumn_harvest::queue::refund_rate_limit_token(&mut conn, bucket)
                                    .await;
                        }
                        let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                        release_backfill_budget_slot(budget_conn, schedule_id, now, rearm_next)
                            .await;
                        shard_failures.push(BackfillShardFailure {
                            shard_id: 0,
                            reason: e.to_string(),
                        });
                        failed += 1;
                    }
                }
            }
        }
        ScheduleKind::Dag => {
            let dag_name = name.clone();
            let shard_id = runtime.router().pick_for_dag(&dag_name);
            let shard_pool = pool.pool_for(shard_id);
            // Budget-connection selection: when the DAG exec shard equals the
            // schedule shard, budget ops run on the per-slot exec `conn`. That is
            // safe at pool size 1. Otherwise hold a separate schedule-pool connection.
            let same_pool = schedule_shard == shard_id;
            let mut sched_conn_opt = if same_pool {
                None
            } else {
                Some(acquire_conn(pool.pool_for(schedule_shard)).await?)
            };

            for (original_slot, _fire_time) in &timestamp_pairs {
                // Once the atomic DB max_runs reservation (issue #688) fails for one
                // slot, the budget is exhausted for every remaining slot too. See the
                // workflow loop. The atomic reservation below is race-safe against a
                // concurrent backfill or `trigger_schedule_now`, but NOT the scheduler
                // tick. Its in-memory `live_runs_started` gate can still jointly over-run
                // a near-capacity schedule. That gap predates #688 and is out of its
                // scope. Replaces the prior stale in-memory snapshot check.
                if budget_hit {
                    skipped += 1;
                    *skipped_reasons
                        .entry("max_runs_exhausted".to_string())
                        .or_insert(0) += 1;
                    continue;
                }
                // In-memory budget attribution gate (issue #688): the atomic reservation below
                // is the authoritative race-safe gate, but it runs after the prior-run/max_active/
                // admission checks. Keep this cheap snapshot gate at loop position 1. A slot
                // blocked only because the single-request budget is spent is then attributed
                // `max_runs_exhausted` and skipped BEFORE those later gates. That keeps the
                // pre-#688 single-request skipped_reasons/status envelope. The gate is stale
                // under concurrency, because it cannot see the reservations of another
                // request. So the atomic reservation and the `budget_hit` fast path remain.
                if schedule.max_runs.is_some_and(|max| {
                    max > 0
                        && i64::from(schedule.runs_started) + dispatched_this_call >= i64::from(max)
                }) {
                    skipped += 1;
                    *skipped_reasons
                        .entry("max_runs_exhausted".to_string())
                        .or_insert(0) += 1;
                    continue;
                }
                // Respect max_active_runs for DAGs (now counted via workflow executions).
                if running_at_start + dispatched_this_call >= max_active {
                    skipped += 1;
                    *skipped_reasons
                        .entry("max_active_runs".to_string())
                        .or_insert(0) += 1;
                    continue;
                }

                let Ok(mut conn) = acquire_conn(shard_pool).await else {
                    shard_failures.push(BackfillShardFailure {
                        shard_id: shard_id.as_i32(),
                        reason: "failed to acquire connection".to_string(),
                    });
                    failed += 1;
                    continue;
                };
                // Use original_slot for ID, same as the workflow path above.
                let workflow_id = scheduled_workflow_id_pub(schedule_id, &dag_name, *original_slot);
                let legacy_workflow_id = legacy_scheduled_workflow_id(&dag_name, *original_slot);
                let exec_id = autumn_harvest::types::ExecutionId::new_for_shard(shard_id);
                let dag_queue = schedule
                    .queue_name
                    .as_deref()
                    .or(dag_default_queue)
                    .unwrap_or("default");

                // Pre-check across ALL states including CONTINUED_AS_NEW / TERMINATED.
                // start_or_load_workflow_execution uses a partial unique index that
                // excludes sealed rows. A sealed prior run would not conflict. A
                // duplicate would then be created for the same scheduled slot.
                let prior_check = harvest_workflow_executions::table
                    .filter(harvest_workflow_executions::workflow_name.eq(&dag_name))
                    .filter(
                        harvest_workflow_executions::workflow_id
                            .eq(&workflow_id)
                            .or(harvest_workflow_executions::workflow_id.eq(&legacy_workflow_id)),
                    )
                    .count()
                    .get_result::<i64>(&mut conn)
                    .await;
                match classify_backfill_prior_count(prior_check) {
                    BackfillPriorPrecheck::PriorRunExists => {
                        skipped += 1;
                        *skipped_reasons
                            .entry("already_exists".to_string())
                            .or_insert(0) += 1;
                        continue;
                    }
                    BackfillPriorPrecheck::NoPriorRun => {}
                    BackfillPriorPrecheck::PrecheckFailed(reason) => {
                        shard_failures.push(BackfillShardFailure {
                            shard_id: shard_id.as_i32(),
                            reason: format!(
                                "failed to check prior DAG execution for {workflow_id}: {reason}"
                            ),
                        });
                        failed += 1;
                        continue;
                    }
                }

                let (owner, runbook_url, severity) =
                    runtime
                        .dags()
                        .get(&dag_name)
                        .map_or((None, None, None), |dag| {
                            (
                                dag.owner.as_deref(),
                                dag.runbook_url.as_deref(),
                                dag.severity.as_deref(),
                            )
                        });

                // Issue #1412: a DAG backfill must thread the DAG's declared
                // execution_timeout/sla/ceiling. The scheduler tick's dispatch path
                // and the manual/MCP trigger (`trigger_unified_dag`) already do this.
                // One shared lookup resolves these fields from the DAG's own shadow
                // `WorkflowInfo`. `DagInfo::as_workflow_info()` registers this shadow
                // entry under `dag_name` in `registry.workflows`.
                //
                // This lookup stays separate from the `(owner, runbook_url, severity)`
                // tuple above. That tuple comes from `runtime.dags()`. Keeping the
                // lookups separate scopes this fix to the deadline fields only; it
                // never touches classic-DAG behavior for those three unrelated fields.
                //
                // `chain_execution_timeout` stays `None` for a DAG start (issue #617).
                // DAGs carry no chain-scoped lifetime cap. This matches
                // `DagInfo::as_workflow_info()`'s own `chain_execution_timeout: None`.
                let DispatchDeadline {
                    execution_timeout: dag_execution_timeout,
                    sla: dag_sla,
                    max_execution_timeout_ceiling: dag_max_execution_timeout_ceiling,
                } = runtime.registry.resolve_dispatch_deadline(&dag_name);

                // issue #377: enforce admission gates for DAG backfills, mirroring
                // the workflow backfill branch gate check.
                if let Some((gate_id, gate_reason, scope_kind)) =
                    api_state
                        .gate_cache()
                        .check(&dag_name, dag_queue, shard_id.as_i32(), owner)
                {
                    let reason_label = match gate_reason.char_indices().nth(64) {
                        Some((idx2, _)) => &gate_reason[..idx2],
                        None => &gate_reason,
                    };
                    runtime
                        .registry
                        .telemetry()
                        .metrics
                        .record_admission_blocked(scope_kind, reason_label);
                    shard_failures.push(BackfillShardFailure {
                        shard_id: shard_id.as_i32(),
                        reason: format!("admission blocked by gate {gate_id}: {gate_reason}"),
                    });
                    failed += 1;
                    continue;
                }

                // Atomically reserve one max_runs slot on the schedule's own shard
                // BEFORE committing to a start (issue #688). Placed after the prior-run
                // and admission checks; every non-committing path below releases it.
                let now = jiff::Timestamp::now();
                // Re-arm target for a release that clears a tick-nulled exhaustion.
                // Restore the pre-tick due `next_run_at` snapshot from backfill request
                // start, NOT a recompute from `now`. A recompute advances PAST an
                // already-due slot the tick skipped. That drops the run for a catchup
                // schedule. The snapshot is the exact slot to retry. The re-arm UPDATE
                // stays guarded on `next_run_at IS NULL`. So the common intra-backfill
                // case is a no-op. It fires only after the clear un-exhausted a
                // `max_runs_exhausted` row.
                let rearm_next = schedule.next_run_at;
                // The reserved `runs_started` value is unused. The exhaustion
                // transition below re-evaluates the LIVE row (issue #688). So no
                // request-start snapshot is threaded through.
                {
                    // same_pool → reuse the per-slot exec `conn`; else the separate
                    // schedule connection. `conn` is not otherwise borrowed here.
                    let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                    match reserve_backfill_budget_slot(budget_conn, schedule_id, now).await {
                        Ok(Some(_)) => {}
                        Ok(None) => {
                            budget_hit = true;
                            skipped += 1;
                            *skipped_reasons
                                .entry("max_runs_exhausted".to_string())
                                .or_insert(0) += 1;
                            continue;
                        }
                        Err(e) => {
                            shard_failures.push(BackfillShardFailure {
                                shard_id: shard_id.as_i32(),
                                reason: format!("failed to reserve run budget: {e}"),
                            });
                            failed += 1;
                            continue;
                        }
                    }
                }

                // Provenance for a non-throttled DAG backfill (issue #740):
                // `backfill`, referencing the schedule id and the operator actor.
                let schedule_id_str = schedule_id.to_string();
                // A DAG declares no retry policy. A schedule policy carries its
                // source (issue #2409).
                let (dag_retry_policy, dag_retry_source) =
                    autumn_harvest::workflow_retry::schedule_retry_policy(
                        schedule.retry_policy.as_ref(),
                        None,
                    );
                let start_result = start_or_load_workflow_execution_with_metrics_and_codecs(
                    &mut conn,
                    StartWorkflowParams {
                        execution_timeout: dag_execution_timeout,
                        reuse_policy: autumn_harvest::types::WorkflowIdReusePolicy::RejectDuplicate,
                        max_execution_timeout_ceiling: dag_max_execution_timeout_ceiling,
                        concurrency_on_conflict:
                            autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
                        owner,
                        runbook_url,
                        severity,
                        sla: dag_sla,
                        // Backfilled runs share the schedule's carryover lineage (issue #488).
                        schedule_id: Some(schedule_id),
                        scheduled_for: Some(*original_slot),
                        workflow_retry_policy: dag_retry_policy,
                        workflow_retry_source: dag_retry_source,
                        max_workflow_attempts_ceiling: runtime
                            .registry
                            .max_workflow_attempts_ceiling,
                        // Distinguish a backfill storm from normal cadence (issue #534).
                        origin: Some(autumn_harvest::execution::ORIGIN_BACKFILL),
                        start_source: autumn_harvest::StartSource::Backfill,
                        start_source_ref: Some(&schedule_id_str),
                        started_by: Some(actor.as_str()),
                        ..StartWorkflowParams::new(
                            &dag_name,
                            &workflow_id,
                            exec_id,
                            serde_json::json!({"_harvest_run_source": "backfill"}),
                            dag_queue,
                        )
                    },
                    Some(runtime.registry.telemetry().metrics.as_ref()),
                    None,
                    runtime.registry.payload_codecs(),
                )
                .await;
                match start_result {
                    Ok(started) if started.created => {
                        dispatched += 1;
                        dispatched_this_call += 1;
                        let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                        transition_backfill_exhausted_if_reached(budget_conn, schedule_id, now)
                            .await;
                    }
                    Ok(_) => {
                        // RejectDuplicate → already exists; release the reserved slot (#688).
                        let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                        release_backfill_budget_slot(budget_conn, schedule_id, now, rearm_next)
                            .await;
                        skipped += 1;
                        *skipped_reasons
                            .entry("already_exists".to_string())
                            .or_insert(0) += 1;
                    }
                    Err(autumn_harvest::HarvestError::AlreadyExists { .. }) => {
                        let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                        release_backfill_budget_slot(budget_conn, schedule_id, now, rearm_next)
                            .await;
                        skipped += 1;
                        *skipped_reasons
                            .entry("already_exists".to_string())
                            .or_insert(0) += 1;
                    }
                    Err(e) => {
                        let budget_conn = sched_conn_opt.as_mut().unwrap_or(&mut conn);
                        release_backfill_budget_slot(budget_conn, schedule_id, now, rearm_next)
                            .await;
                        shard_failures.push(BackfillShardFailure {
                            shard_id: shard_id.as_i32(),
                            reason: e.to_string(),
                        });
                        failed += 1;
                    }
                }
            }
        }
    }

    // Budget is now consumed per-slot atomically via `reserve_backfill_budget_slot`
    // (issue #688) inside the dispatch loops, replacing the prior post-loop batch
    // increment which raced against concurrent requests. `dispatched_this_call`
    // still gates `max_active_runs` above, but no longer drives budget accounting.

    let status = if shard_failures.is_empty() && failed == 0 {
        "complete"
    } else {
        "partial"
    };
    let error_summary = if status == "partial" {
        Some("one or more shard failures")
    } else {
        None
    };

    write_backfill_log(
        &pool,
        schedule_id,
        &actor,
        &source,
        request.from,
        request.to,
        false,
        total,
        dispatched,
        skipped,
        failed,
        status,
        error_summary,
        started_at,
    )
    .await;
    let id_str = schedule_id.to_string();
    write_audit(
        &pool,
        &actor,
        &source,
        req_id.as_deref(),
        route,
        &id_str,
        if status == "complete" {
            STATUS_SUCCEEDED
        } else {
            STATUS_FAILED
        },
        error_summary,
    )
    .await;

    Ok(ScheduleBackfillResponse {
        status: status.to_string(),
        schedule_id,
        kind,
        name,
        from: request.from,
        to: request.to,
        planned_timestamps: fire_times,
        total,
        dispatched,
        skipped,
        failed,
        skipped_reasons,
        partial_shard_failures: shard_failures,
        paused_schedule_warning,
    })
}

/// Count active (RUNNING or PAUSED) workflow executions or DAG runs for the
/// named entity. A PAUSED run still occupies an active slot for
/// `max_active_runs`/overlap enforcement (issue #383), matching the scheduler.
/// The `schedule_id` disjunct (issue #1160) also counts a cross-type
/// continue-as-new successor of this schedule, matching
/// `scheduler::schedule_running_basis`.
/// Returns the total count across all shards, or all shard failures that made
/// the count unsafe to use for `max_active_runs` enforcement.
pub(super) async fn query_running_count(
    pool: &HarvestDbPool,
    kind: &ScheduleKind,
    name: &str,
    schedule_id: uuid::Uuid,
) -> Result<i64, Vec<BackfillShardFailure>> {
    let mut total = 0i64;
    let mut failures = Vec::new();
    for (shard_id, shard_pool) in pool.iter_shards() {
        let Ok(mut conn) = acquire_conn(shard_pool).await else {
            failures.push(BackfillShardFailure {
                shard_id: shard_id.as_i32(),
                reason: "failed to acquire connection while counting running backfill slots"
                    .to_string(),
            });
            continue;
        };
        // Both DAG and Workflow kinds query harvest_workflow_executions since
        // DAGs are now unified as workflows (issue #256 step 5).
        let count_result = harvest_workflow_executions::table
            .filter(
                harvest_workflow_executions::workflow_name
                    .eq(name)
                    .or(harvest_workflow_executions::schedule_id.eq(Some(schedule_id))),
            )
            .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
            .count()
            .get_result::<i64>(&mut conn)
            .await;
        let _ = kind; // consumed for pattern coverage above
        match classify_backfill_running_count(count_result) {
            BackfillRunningCountCheck::Count(count) => total += count,
            BackfillRunningCountCheck::CountFailed(reason) => {
                failures.push(BackfillShardFailure {
                    shard_id: shard_id.as_i32(),
                    reason: format!("failed to count running backfill slots: {reason}"),
                });
            }
        }
    }
    if failures.is_empty() {
        Ok(total)
    } else {
        Err(failures)
    }
}

/// Dry-run uses the running-count estimate for operator preview only, so it
/// stays best-effort and preserves the historical conservative response shape.
async fn query_running_count_best_effort(
    pool: &HarvestDbPool,
    kind: &ScheduleKind,
    name: &str,
    schedule_id: uuid::Uuid,
) -> i64 {
    query_running_count(pool, kind, name, schedule_id)
        .await
        .unwrap_or(0)
}

/// Fan out across shards summing pending (not-yet-fired) start-throttle rows
/// (issue #607) for workflow `name`, mirroring `query_running_count`'s shape
/// and shard scope. Used to fold a workflow schedule's already-deferred
/// backfill slots into `running_at_start`. The deferred slots of an earlier
/// request can still sit in the throttle queue. They have not yet become a
/// real execution that `query_running_count` alone would see. The fold stops
/// a subsequent, separate backfill request from dispatching (and deferring)
/// past `max_active_runs` meanwhile.
async fn query_pending_throttle_count(
    pool: &HarvestDbPool,
    name: &str,
) -> Result<i64, Vec<BackfillShardFailure>> {
    let mut total = 0i64;
    let mut failures = Vec::new();
    for (shard_id, shard_pool) in pool.iter_shards() {
        let Ok(mut conn) = acquire_conn(shard_pool).await else {
            failures.push(BackfillShardFailure {
                shard_id: shard_id.as_i32(),
                reason: "failed to acquire connection while counting pending throttled \
                         backfill slots"
                    .to_string(),
            });
            continue;
        };
        match autumn_harvest::throttle::pending_throttle_count_for_workflow(&mut conn, name).await {
            Ok(count) => total += count,
            Err(e) => failures.push(BackfillShardFailure {
                shard_id: shard_id.as_i32(),
                reason: format!("failed to count pending throttled backfill slots: {e}"),
            }),
        }
    }
    if failures.is_empty() {
        Ok(total)
    } else {
        Err(failures)
    }
}

/// Count how many of the planned timestamps already have an execution or DAG run.
/// Used in dry-run mode to improve the accuracy of the would-dispatch estimate.
/// Returns 0 on any DB error (safe: slightly over-estimates would-dispatch).
async fn count_existing_in_window(
    pool: &HarvestDbPool,
    kind: &ScheduleKind,
    schedule_id: uuid::Uuid,
    name: &str,
    timestamps: &[jiff::Timestamp],
) -> usize {
    if timestamps.is_empty() {
        return 0;
    }
    let mut total = 0usize;
    match kind {
        ScheduleKind::Workflow => {
            let mut workflow_ids: Vec<String> = timestamps
                .iter()
                .map(|ts| scheduled_workflow_id_pub(schedule_id, name, *ts))
                .collect();
            let legacy_ids: Vec<String> = timestamps
                .iter()
                .map(|ts| legacy_scheduled_workflow_id(name, *ts))
                .collect();
            workflow_ids.extend(legacy_ids);
            for (_, shard_pool) in pool.iter_shards() {
                let Ok(mut conn) = acquire_conn(shard_pool).await else {
                    continue;
                };
                let count: i64 = harvest_workflow_executions::table
                    .filter(harvest_workflow_executions::workflow_name.eq(name))
                    .filter(harvest_workflow_executions::workflow_id.eq_any(&workflow_ids))
                    .count()
                    .get_result(&mut conn)
                    .await
                    .unwrap_or(0);
                total += usize::try_from(count).unwrap_or(0);
            }
        }
        ScheduleKind::Dag => {
            let mut workflow_ids: Vec<String> = timestamps
                .iter()
                .map(|ts| scheduled_workflow_id_pub(schedule_id, name, *ts))
                .collect();
            let legacy_ids: Vec<String> = timestamps
                .iter()
                .map(|ts| legacy_scheduled_workflow_id(name, *ts))
                .collect();
            workflow_ids.extend(legacy_ids);
            for (_, shard_pool) in pool.iter_shards() {
                let Ok(mut conn) = acquire_conn(shard_pool).await else {
                    continue;
                };
                let count: i64 = harvest_workflow_executions::table
                    .filter(harvest_workflow_executions::workflow_name.eq(name))
                    .filter(harvest_workflow_executions::workflow_id.eq_any(&workflow_ids))
                    .count()
                    .get_result(&mut conn)
                    .await
                    .unwrap_or(0);
                total += usize::try_from(count).unwrap_or(0);
            }
        }
    }
    total
}

/// Write a backfill log row; silently swallows errors (best-effort durability).
#[allow(clippy::too_many_arguments)]
async fn write_backfill_log(
    pool: &HarvestDbPool,
    schedule_id: uuid::Uuid,
    actor: &str,
    source: &str,
    from: jiff::Timestamp,
    to: jiff::Timestamp,
    dry_run: bool,
    total: usize,
    dispatched: usize,
    skipped: usize,
    failed: usize,
    status: &str,
    error_summary: Option<&str>,
    started_at: jiff::Timestamp,
) {
    let Ok(mut conn) = acquire_conn(pool.default_pool()).await else {
        return;
    };
    let row = NewBackfillLogRow {
        id: uuid::Uuid::new_v4(),
        schedule_id,
        actor: actor.to_string(),
        source: source.to_string(),
        from_ts: from,
        to_ts: to,
        dry_run,
        total: i32::try_from(total).unwrap_or(i32::MAX),
        dispatched: i32::try_from(dispatched).unwrap_or(i32::MAX),
        skipped: i32::try_from(skipped).unwrap_or(i32::MAX),
        failed: i32::try_from(failed).unwrap_or(i32::MAX),
        status: status.to_string(),
        error_summary: error_summary.map(str::to_string),
        started_at,
        completed_at: Some(jiff::Timestamp::now()),
    };
    let _ = diesel::insert_into(harvest_backfill_log::table)
        .values(row)
        .execute(&mut conn)
        .await;
}

/// Write an audit record; silently swallows errors.
#[allow(clippy::too_many_arguments)]
async fn write_audit(
    pool: &HarvestDbPool,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    route: &str,
    target_id: &str,
    status: &str,
    error_summary: Option<&str>,
) {
    let Ok(mut conn) = acquire_conn(pool.default_pool()).await else {
        return;
    };
    let ar = NewAuditRecord {
        actor,
        operation: OP_SCHEDULE_BACKFILL,
        target_type: TARGET_SCHEDULE,
        target_id: Some(target_id),
        route_or_command: route,
        request_id,
        idempotency_key: None,
        status,
        error_summary,
        shard_id: None,
        source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;
}

/// Load a schedule row by UUID across all shards.
pub(super) async fn load_schedule_by_id(
    api_state: &HarvestApiState,
    schedule_id: uuid::Uuid,
) -> Result<HarvestSchedule, AutumnError> {
    let (schedule, _shard) = load_schedule_by_id_with_shard(api_state, schedule_id).await?;
    Ok(schedule)
}

/// Like [`load_schedule_by_id`] but also returns the [`ShardId`] of the shard
/// the schedule was found on, so callers can route subsequent writes correctly.
///
/// Delegates to [`resolve_schedule_with_shard`], so one rule governs every
/// schedule lookup. A down shard must not hide a schedule on a later healthy
/// shard. The earlier code `?`-propagated the first `acquire_conn` failure. That
/// broke `GET /admin/schedules/{id}/preview` and `POST /admin/schedules/{id}/backfill`
/// (and the Vantage drill-downs) for readable rows. The shared resolver keeps
/// scanning and returns the row when any shard has it. It tells an authoritative
/// `404` from a `503` when a shard could not be checked. It never returns a bare
/// "not found" during an outage.
pub(super) async fn load_schedule_by_id_with_shard(
    api_state: &HarvestApiState,
    schedule_id: uuid::Uuid,
) -> Result<(HarvestSchedule, ShardId), AutumnError> {
    resolve_schedule_with_shard(api_state, schedule_id).await
}

pub fn parse_schedule_expr_with_tz(
    expr: &str,
    timezone: &str,
) -> Result<autumn_harvest::policy::Schedule, String> {
    use autumn_harvest::policy::Schedule;

    let trimmed = expr.trim();
    let schedule = if let Some(rest) = trimmed.strip_prefix("cron_tz:") {
        // Canonical round-trip format emitted by GET /admin/schedules.
        // The embedded timezone takes precedence over the separate `timezone` field.
        let (tz, cron_expr) = rest.split_once(':').ok_or_else(|| {
            format!("malformed cron_tz expression '{expr}'; expected 'cron_tz:<tz>:<expr>'")
        })?;
        Schedule::CronInTimezone {
            expr: cron_expr.to_string(),
            tz: tz.to_string(),
        }
    } else if let Some(cron) = trimmed.strip_prefix("cron:") {
        let cron_expr = cron.trim().to_string();
        if timezone == "UTC" {
            Schedule::Cron(cron_expr)
        } else {
            Schedule::CronInTimezone {
                expr: cron_expr,
                tz: timezone.to_string(),
            }
        }
    } else if let Some(secs_str) = trimmed.strip_prefix("interval:") {
        let secs: u64 = secs_str
            .trim()
            .parse()
            .map_err(|_| format!("invalid interval seconds '{secs_str}'"))?;
        if secs == 0 {
            return Err("interval must be at least 1 second".to_string());
        }
        Schedule::Interval(std::time::Duration::from_secs(secs))
    } else if trimmed == "manual" {
        Schedule::Manual
    } else {
        // Treat a bare expression as a cron string for convenience.
        if timezone == "UTC" {
            Schedule::Cron(trimmed.to_string())
        } else {
            Schedule::CronInTimezone {
                expr: trimmed.to_string(),
                tz: timezone.to_string(),
            }
        }
    };
    // Validate cron expressions and timezone names eagerly. A caller then gets a
    // 400, not a stored expression that never fires or a timezone that misfires.
    autumn_harvest::validate_schedule(&schedule)?;
    Ok(schedule)
}
