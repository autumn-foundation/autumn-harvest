//! Schedule list, detail, decision and run routes.

use super::audit_list::parse_audit_datetime;
use super::db_access::acquire_conn;
use super::errors::map_error;
use super::list_filters::KNOWN_WORKFLOW_STATES;
use super::list_query::fanout_list_json;
use super::parsing::parse_uuid;
use super::schedule_bodies::{BackfillSummary, ScheduleEntry};
use super::schedule_create::{load_schedule_overdue_aux_by_shard, schedule_entry_from_row};
use super::shard_loads::load_schedules_from_shards;
use super::state::{HarvestApiRuntime, HarvestApiState};
use crate::schedule_runs;
use crate::shard_fanout::{FanoutRows, ShardObservation, collect_fanout_rows};
use autumn_harvest::audit::{self, OP_SCHEDULE_CREATE, STATUS_FAILED, TARGET_SCHEDULE};
use autumn_harvest::error::database_error;
use autumn_harvest::models::{BackfillLogRow, HarvestSchedule, NewAuditRecord, ScheduleDecision};
use autumn_harvest::policy::{WorkflowSchedule, compute_jitter_offset};
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, Query};
use axum::{Extension, Json};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl, SelectableHelper};
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use serde_json::Value;

pub fn effective_fire_time(
    schedule_id: uuid::Uuid,
    next_run_at: Option<jiff::Timestamp>,
    jitter_secs: i64,
) -> Option<jiff::Timestamp> {
    let t = next_run_at?;
    if jitter_secs <= 0 {
        return None;
    }
    let jitter_window = std::time::Duration::from_secs(jitter_secs.cast_unsigned());
    let offset = compute_jitter_offset(schedule_id, t, jitter_window);
    add_jitter_offset(t, offset)
}

/// Adds a jitter offset to a fire time, as the `chrono` sum did.
///
/// An offset past the `chrono` duration range gives `None`. A stored fire
/// time can read back as [`jiff::Timestamp::MAX`]. A sum past the jiff range
/// saturates to that value, so a far fire time stays far and never panics.
pub fn add_jitter_offset(
    t: jiff::Timestamp,
    offset: std::time::Duration,
) -> Option<jiff::Timestamp> {
    autumn_harvest::time::from_std_bounded(offset).map(|d| {
        autumn_harvest::time::checked_add_chrono_range(t, d).unwrap_or(jiff::Timestamp::MAX)
    })
}

/// Derived remaining run budget (issue #478 / #543): `max_runs - runs_started`,
/// clamped to zero.
///
/// Every `harvest_schedules` read site that surfaces this value uses it. Keep
/// the scheduler's exhaustion check (`tick_one_workflow_schedule` in
/// `scheduler.rs`) in sync with this formula. Callers map this over an
/// `Option<i32> max_runs`, where `None` means unlimited.
pub fn remaining_runs_budget(max_runs: i32, runs_started: i32) -> i32 {
    (max_runs - runs_started).max(0)
}

/// The remaining run budget for a schedule row, encoding the engine's
/// **`max_runs > 0`** convention: a non-positive cap means *unlimited*, not a
/// spent budget.
///
/// That convention is applied at every bound check in the engine
/// (`schedule_backfill_inner`, `trigger_schedule_now`, the scheduler's
/// reservation predicate and `schedule_overdue`) and is pinned by
/// `backfill_max_runs_zero_is_treated_as_unlimited`. A plain map of
/// [`remaining_runs_budget`] over the raw `Option<i32>` yields `Some(0)` for a
/// legacy `max_runs = 0` row. That reads as "exhausted" everywhere, the
/// preview's zero-entry short-circuit included.
pub fn schedule_remaining_runs(max_runs: Option<i32>, runs_started: i32) -> Option<i32> {
    max_runs
        .filter(|max| *max > 0)
        .map(|max| remaining_runs_budget(max, runs_started))
}

pub(super) async fn list_schedules(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Value>, AutumnError> {
    // Issue #756: fan out collect-and-continue so an unreachable shard degrades
    // to a partial `200` naming `unavailable_shards`, not a `500`. Shared with
    // `GET /dags` via `load_schedules_from_shards`.
    let FanoutRows {
        rows: schedules,
        status,
        unavailable_shards,
    } = load_schedules_from_shards(&api_state).await?;

    let schedule_ids: Vec<uuid::Uuid> = schedules.iter().map(|s| s.id).collect();

    // Best-effort: load the most recent backfill log row for each schedule.
    let recent_backfills = load_recent_backfills(&api_state, &schedule_ids).await;
    // Shard-local overdue inputs (at-capacity §2 + calendar-adjusted fire time,
    // issue #696), keyed by schedule id so the read agrees with
    // the gauge and the tick.
    let overdue_aux = load_schedule_overdue_aux_by_shard(&api_state).await;
    // issue #743 AC9: resolved once (not per row) and threaded through so the
    // list reflects the effective DAG/workflow execution_timeout/sla.
    let runtime = api_state.runtime().ok();
    let registry = runtime.as_ref().map(|rt| rt.registry.as_ref());

    let entries: Vec<ScheduleEntry> = schedules
        .into_iter()
        .map(|s| {
            let last_backfill = recent_backfills
                .get(&s.id)
                .cloned()
                .map(BackfillSummary::from);
            let aux = overdue_aux.get(&s.id).copied().unwrap_or_default();
            schedule_entry_from_row(
                s,
                last_backfill,
                aux.at_capacity,
                aux.effective_fire_at,
                registry,
            )
        })
        .collect();
    fanout_list_json("schedules", entries, status, &unavailable_shards)
}

/// Merge and sort per-shard schedule observations (pure, no DB) — issue #756.
///
/// Sort order matches the pre-#756 `load_schedules_from_shards`: by effective
/// name (`dag_name` or `workflow_name`), tie-broken on `id`.
pub(super) fn build_schedule_fanout(
    observations: Vec<ShardObservation<HarvestSchedule>>,
) -> FanoutRows<HarvestSchedule> {
    let FanoutRows {
        mut rows,
        status,
        unavailable_shards,
    } = collect_fanout_rows(observations);
    rows.sort_by(|left, right| {
        let left_name = left
            .dag_name
            .as_deref()
            .or(left.workflow_name.as_deref())
            .unwrap_or("");
        let right_name = right
            .dag_name
            .as_deref()
            .or(right.workflow_name.as_deref())
            .unwrap_or("");
        left_name
            .cmp(right_name)
            .then_with(|| left.id.cmp(&right.id))
    });
    FanoutRows {
        rows,
        status,
        unavailable_shards,
    }
}

pub(super) async fn get_schedule(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id_str): Path<String>,
) -> Result<Json<ScheduleEntry>, AutumnError> {
    use autumn_harvest::schema::harvest_schedules::dsl;

    let id = parse_uuid(&id_str, "schedule id")?;
    let pool = api_state.storage_pool().map_err(map_error)?;

    let mut found: Option<HarvestSchedule> = None;
    // Computed shard-locally on the schedule's OWN shard (issue #696 §2), so the
    // read agrees with the gauge and the tick — never a cross-shard sum.
    let mut at_capacity = false;
    // Calendar-adjusted fire time (issue #696), resolved on the same shard.
    let mut effective_fire_at: Option<jiff::Timestamp> = None;
    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let row: Option<HarvestSchedule> = dsl::harvest_schedules
            .find(id)
            .select(HarvestSchedule::as_select())
            .first(&mut conn)
            .await
            .optional()
            .map_err(database_error)
            .map_err(map_error)?;
        if let Some(sched) = &row {
            let name = sched
                .dag_name
                .as_deref()
                .or(sched.workflow_name.as_deref())
                .unwrap_or("");
            // Tick-exact shard-local basis (RUNNING/PAUSED, cross-type #1160
            // successors of this schedule_id included, + #607 pending throttle).
            at_capacity =
                autumn_harvest::scheduler::schedule_running_basis(&mut conn, name, sched.id)
                    .await
                    .is_ok_and(|basis| basis >= i64::from(sched.max_active_runs));
            effective_fire_at = autumn_harvest::scheduler::resolve_effective_fire_at(
                &mut conn,
                sched.calendar_name.as_deref(),
                &sched.skip_policy,
                sched.schedule_expr.as_deref(),
                sched.next_run_at,
            )
            .await
            .unwrap_or(None);
            found = row;
            break;
        }
    }

    let s = found.ok_or_else(|| AutumnError::not_found_msg(format!("schedule {id}")))?;

    let last_backfill = load_recent_backfills(&api_state, std::slice::from_ref(&s.id))
        .await
        .remove(&s.id)
        .map(BackfillSummary::from);

    // issue #743 AC9: surface the effective DAG/workflow execution_timeout/sla.
    let runtime = api_state.runtime().ok();
    let registry = runtime.as_ref().map(|rt| rt.registry.as_ref());

    Ok(Json(schedule_entry_from_row(
        s,
        last_backfill,
        at_capacity,
        effective_fire_at,
        registry,
    )))
}

#[derive(Debug, serde::Deserialize)]
pub(super) struct DecisionsQuery {
    since: Option<String>,
    decision: Option<String>,
    reason: Option<String>,
    limit: Option<i64>,
}

pub(super) async fn get_schedule_decisions(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id_str): Path<String>,
    Query(query): Query<DecisionsQuery>,
) -> Result<Json<Vec<ScheduleDecision>>, AutumnError> {
    use autumn_harvest::schema::harvest_schedule_decisions::dsl;

    let id = parse_uuid(&id_str, "schedule id")?;
    let pool = api_state.storage_pool().map_err(map_error)?;

    let limit = query.limit.unwrap_or(50).clamp(1, 500);
    let since = query
        .since
        .as_deref()
        .map(parse_audit_datetime)
        .transpose()?;

    let mut records: Vec<ScheduleDecision> = Vec::new();

    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let mut q = dsl::harvest_schedule_decisions.into_boxed();

        q = q.filter(dsl::schedule_id.eq(id));

        if let Some(ref since_dt) = since {
            q = q.filter(dsl::occurred_at.ge((*since_dt).to_diesel()));
        }
        if let Some(ref dec_val) = query.decision {
            q = q.filter(dsl::decision.eq(dec_val));
        }
        if let Some(ref reason_val) = query.reason {
            q = q.filter(dsl::reason_code.eq(reason_val));
        }

        let mut rows: Vec<ScheduleDecision> = q
            .order(dsl::occurred_at.desc())
            .limit(limit)
            .select(ScheduleDecision::as_select())
            .load(&mut conn)
            .await
            .map_err(database_error)
            .map_err(map_error)?;

        records.append(&mut rows);
    }

    // Merge shards: sort by occurred_at DESC, then id for determinism.
    records.sort_by(|a, b| {
        b.occurred_at
            .cmp(&a.occurred_at)
            .then_with(|| b.id.cmp(&a.id))
    });
    records.truncate(usize::try_from(limit).unwrap_or(usize::MAX));

    Ok(Json(records))
}

/// Resolve the schedule row on whichever shard owns it (issue #762).
///
/// The runs handler then echoes `next_run_at`. It also returns `404` for an
/// unknown id, not a silently empty run list.
///
/// A not-found result is `404` only when every *expected* shard answered.
/// The expected shards are every shard with a live pool **and** every shard
/// the router knows. If any expected shard could not be checked, existence is
/// indeterminate. So it returns `503`, not a false `404` (issue #762 review).
/// A shard goes unchecked when it has no pool yet during a shard add, when its
/// connection is unreachable, or when its lookup fails. Never `500`.
///
/// The 404-vs-503 decision itself is the pure [`resolve_not_found_outcome`] so
/// it can be unit-tested without a database or shard fan-out.
async fn resolve_schedule_for_runs(
    api_state: &HarvestApiState,
    schedule_id: uuid::Uuid,
) -> Result<HarvestSchedule, AutumnError> {
    resolve_schedule_with_shard(api_state, schedule_id)
        .await
        .map(|(row, _shard)| row)
}

/// [`resolve_schedule_for_runs`], also reporting which shard the row was found
/// on.
///
/// Shared with the Vantage schedule drill-downs (issue #951). A page opened
/// during a shard outage then reports `503 indeterminate` like the API. It
/// never tells an operator that a schedule in the list does not exist.
///
/// # Errors
///
/// `404` when every expected shard was checked and none had the row; `503` when
/// any expected shard could not be checked. Never `500`.
pub async fn resolve_schedule_with_shard(
    api_state: &HarvestApiState,
    schedule_id: uuid::Uuid,
) -> Result<(HarvestSchedule, autumn_harvest::types::ShardId), AutumnError> {
    use autumn_harvest::schema::harvest_schedules::dsl;

    // Consult every shard the router knows, not only those with a live pool.
    // During a shard add, readable_shards can widen before this process has
    // the pool. Such a shard counts as unreachable, not omitted. This mirrors
    // `workflow_reachability`/`workflow_count`.
    let pools = crate::shard_fanout::pools_by_shard(api_state);
    let expected = crate::shard_fanout::expected_shards(api_state, &pools);

    let mut any_shard_unreachable = false;
    for shard_id in &expected {
        // Router-known but poolless (mid shard-add): cannot check it, so treat
        // it as unreachable — a not-found result becomes 503-indeterminate
        // rather than an authoritative 404.
        let Some(shard_pool) = pools.get(shard_id) else {
            any_shard_unreachable = true;
            continue;
        };
        // An unreachable shard is skipped rather than 500ing the whole request
        // (mirroring the run fan-out's partial-result philosophy).
        let Ok(mut conn) = acquire_conn(shard_pool).await else {
            any_shard_unreachable = true;
            continue;
        };
        let row: Result<Option<HarvestSchedule>, _> = dsl::harvest_schedules
            .find(schedule_id)
            .select(HarvestSchedule::as_select())
            .first(&mut conn)
            .await
            .optional();
        match row {
            Ok(Some(row)) => return Ok((row, autumn_harvest::types::ShardId::new(*shard_id))),
            Ok(None) => {}
            // A per-shard lookup error (DB restarted after checkout, shard
            // mid-migration) counts as an unreachable shard. Mark it and keep
            // scanning. A schedule on a *later* healthy shard still resolves.
            Err(_) => any_shard_unreachable = true,
        }
    }

    match resolve_not_found_outcome(any_shard_unreachable) {
        // Not found, but at least one expected shard could not be checked —
        // existence is indeterminate. Never lie with a 404, never 500.
        ScheduleExistenceOutcome::Indeterminate => {
            Err(AutumnError::service_unavailable_msg(format!(
                "cannot determine whether schedule {schedule_id} exists: one or more \
                 shards are unreachable; retry once shards recover"
            )))
        }
        // Not found and every expected shard was reachable — genuinely unknown.
        ScheduleExistenceOutcome::NotFound => Err(AutumnError::not_found_msg(format!(
            "schedule {schedule_id}"
        ))),
    }
}

/// The 404-vs-503 decision for a not-found schedule lookup (issue #762 review).
///
/// Pure so it can be unit-tested without a database or shard fan-out.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) enum ScheduleExistenceOutcome {
    /// Every expected shard was queried successfully and none had the row — the
    /// id is genuinely unknown, so an authoritative `404`.
    NotFound,
    /// The row was not found, but at least one expected shard could not be
    /// checked (no configured pool, unreachable connection, or a per-shard lookup
    /// error). Existence is indeterminate, so `503` rather than a lying `404`.
    Indeterminate,
}

/// Decide 404 vs 503 for a not-found schedule: an authoritative `404` only when
/// every expected shard was checked successfully, otherwise `503`.
pub(super) const fn resolve_not_found_outcome(
    any_shard_unreachable: bool,
) -> ScheduleExistenceOutcome {
    if any_shard_unreachable {
        ScheduleExistenceOutcome::Indeterminate
    } else {
        ScheduleExistenceOutcome::NotFound
    }
}

/// Validate the state/origin vocabularies up front so a typo is a `400`, not a
/// silently-empty match.
fn validate_run_filters(params: &schedule_runs::ScheduleRunsParams) -> Result<(), AutumnError> {
    const KNOWN_ORIGINS: [&str; 3] = [
        autumn_harvest::execution::ORIGIN_SCHEDULED,
        autumn_harvest::execution::ORIGIN_BACKFILL,
        autumn_harvest::execution::ORIGIN_MANUAL_TRIGGER,
    ];
    for state in &params.states {
        if !KNOWN_WORKFLOW_STATES.contains(&state.as_str()) {
            return Err(AutumnError::bad_request_msg(format!(
                "invalid state '{state}'; expected one of {KNOWN_WORKFLOW_STATES:?}"
            )));
        }
    }
    for origin in &params.origins {
        if !KNOWN_ORIGINS.contains(&origin.as_str()) {
            return Err(AutumnError::bad_request_msg(format!(
                "invalid origin '{origin}'; expected one of {KNOWN_ORIGINS:?}"
            )));
        }
    }
    Ok(())
}

/// Query one shard for its run list + cadence summary (issue #762).
///
/// Returns a [`schedule_runs::ShardRunsObservation`], not an error. So one
/// unreachable shard never fails the whole fan-out. The caller folds it into
/// the partial/unavailable status of `build_runs_response`. A `None` pool is
/// a router-known shard with no pool here yet, during a shard add. It gives an
/// unavailable observation, like `workflow_count::observe_shard`.
pub(super) async fn observe_schedule_runs_shard(
    shard_id: i32,
    pool: Option<DbPool>,
    schedule_id: uuid::Uuid,
    query: &autumn_harvest::ScheduleRunQuery,
    since: Option<jiff::Timestamp>,
    until: Option<jiff::Timestamp>,
) -> schedule_runs::ShardRunsObservation {
    let unavailable = |error: String| schedule_runs::ShardRunsObservation {
        shard_id,
        runs: Vec::new(),
        summary: Vec::new(),
        error: Some(error),
    };

    let Some(pool) = pool else {
        return unavailable(format!("shard {shard_id} has no configured storage pool"));
    };
    let mut conn = match acquire_conn(&pool).await {
        Ok(conn) => conn,
        Err(err) => return unavailable(err.to_string()),
    };

    let runs =
        match autumn_harvest::list_schedule_runs(&mut conn, schedule_id, shard_id, query).await {
            Ok(runs) => runs,
            Err(err) => return unavailable(err.to_string()),
        };

    let summary = match autumn_harvest::schedule_run_state_summary(
        &mut conn,
        schedule_id,
        shard_id,
        since,
        until,
    )
    .await
    {
        Ok(summary) => summary,
        Err(err) => return unavailable(err.to_string()),
    };

    schedule_runs::ShardRunsObservation {
        shard_id,
        runs,
        summary,
        error: None,
    }
}

/// `GET /admin/schedules/{id}/runs` — per-schedule run history (issue #534).
///
/// Lists the executions a schedule launched, newest-first, each with its
/// terminal outcome and dispatch `origin` (`scheduled`/`backfill`/
/// `manual_trigger`). The cadence summary counts only `scheduled`-origin runs.
/// So a backfill storm or an ad-hoc trigger never inflates the failure ratio.
/// Fans out across shards and flags partial results when a shard is
/// unavailable (never a hard 500).
pub(super) async fn list_schedule_runs_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id_str): Path<String>,
    axum::extract::RawQuery(raw_query): axum::extract::RawQuery,
) -> Result<Json<schedule_runs::ScheduleRunsResponse>, AutumnError> {
    let pairs = crate::strict_query::decode_or_autumn_error(raw_query.as_deref())?;
    let schedule_id = parse_uuid(&id_str, "schedule id")?;
    let params =
        schedule_runs::ScheduleRunsParams::from_query_pairs(&pairs, jiff::Timestamp::now())
            .map_err(AutumnError::bad_request_msg)?;

    Ok(Json(
        load_schedule_runs(&api_state, schedule_id, params).await?,
    ))
}

/// The body of `GET /admin/schedules/{id}/runs`.
///
/// The Vantage run-history drill-down (issue #951) shares it. So the page gets
/// the same keyset merge, cadence summary and `complete`/`partial`/`unavailable`
/// status as the API. It never renders a truncated cross-shard list as whole.
///
/// Read-only.
///
/// # Errors
///
/// Returns `400` for an invalid state/origin filter. Returns `404` when every
/// expected shard was reachable and none had the schedule. Returns `503` when
/// a shard could not be checked, so existence is indeterminate.
pub async fn load_schedule_runs(
    api_state: &HarvestApiState,
    schedule_id: uuid::Uuid,
    params: schedule_runs::ScheduleRunsParams,
) -> Result<schedule_runs::ScheduleRunsResponse, AutumnError> {
    validate_run_filters(&params)?;

    // Existence + next_run_at resolution consults the full expected shard set
    // (router ∪ pools). So it 503s rather than 404s when a shard could not be
    // checked. The runs fan-out below uses the *same* expected shard set. Its
    // partial/complete status can then never read `complete` while a
    // router-known shard was never queried (issue #762).
    let schedule = resolve_schedule_for_runs(api_state, schedule_id).await?;
    let next_run_at = schedule.next_run_at;

    // Fetch limit + 1 per shard so the merge can detect whether a further page
    // exists across the combined keyset.
    let query = autumn_harvest::ScheduleRunQuery {
        states: params.states.clone(),
        origins: params.origins.clone(),
        since: params.since,
        until: params.until,
        cursor: params.cursor,
        limit: params.limit.saturating_add(1),
    };

    // Fan out across every shard the router knows, not only those with a live
    // pool. A router-known shard with no pool (during a shard add) becomes an
    // unavailable observation. So `build_runs_response` reports
    // `partial`/`unavailable`, never a false `complete`. This mirrors
    // `workflow_count`/`workflow_reachability`.
    let pools = crate::shard_fanout::pools_by_shard(api_state);
    let expected = crate::shard_fanout::expected_shards(api_state, &pools);

    let mut observations = Vec::new();
    for shard_id in &expected {
        let pool = pools.get(shard_id).cloned();
        observations.push(
            observe_schedule_runs_shard(
                *shard_id,
                pool,
                schedule_id,
                &query,
                params.since,
                params.until,
            )
            .await,
        );
    }

    Ok(schedule_runs::build_runs_response(
        schedule_id,
        next_run_at,
        params.limit,
        observations,
    ))
}

#[derive(Debug, serde::Deserialize)]
pub(super) struct FleetDecisionsQuery {
    schedule_name: Option<String>,
    since: Option<String>,
    decision: Option<String>,
    reason: Option<String>,
    limit: Option<i64>,
}

pub(super) async fn list_fleet_decisions(
    Extension(api_state): Extension<HarvestApiState>,
    Query(query): Query<FleetDecisionsQuery>,
) -> Result<Json<Vec<ScheduleDecision>>, AutumnError> {
    use autumn_harvest::schema::harvest_schedule_decisions::dsl;

    let pool = api_state.storage_pool().map_err(map_error)?;

    let limit = query.limit.unwrap_or(50).clamp(1, 500);
    let since = query
        .since
        .as_deref()
        .map(parse_audit_datetime)
        .transpose()?;

    let mut records: Vec<ScheduleDecision> = Vec::new();

    for (_shard, shard_pool) in pool.iter_shards() {
        let mut conn = acquire_conn(shard_pool).await?;
        let mut q = dsl::harvest_schedule_decisions.into_boxed();

        if let Some(ref name_val) = query.schedule_name {
            q = q.filter(dsl::schedule_name.eq(name_val));
        }
        if let Some(ref since_dt) = since {
            q = q.filter(dsl::occurred_at.ge((*since_dt).to_diesel()));
        }
        if let Some(ref dec_val) = query.decision {
            q = q.filter(dsl::decision.eq(dec_val));
        }
        if let Some(ref reason_val) = query.reason {
            q = q.filter(dsl::reason_code.eq(reason_val));
        }

        let mut rows: Vec<ScheduleDecision> = q
            .order(dsl::occurred_at.desc())
            .limit(limit)
            .select(ScheduleDecision::as_select())
            .load(&mut conn)
            .await
            .map_err(database_error)
            .map_err(map_error)?;

        records.append(&mut rows);
    }

    // Merge shards: sort by occurred_at DESC, then id for determinism.
    records.sort_by(|a, b| {
        b.occurred_at
            .cmp(&a.occurred_at)
            .then_with(|| b.id.cmp(&a.id))
    });
    records.truncate(usize::try_from(limit).unwrap_or(usize::MAX));

    Ok(Json(records))
}

/// Load the most recent backfill log row for each of the given schedule IDs.
/// Returns a map from `schedule_id` to row. Silently returns empty map on any error.
pub(super) async fn load_recent_backfills(
    api_state: &HarvestApiState,
    schedule_ids: &[uuid::Uuid],
) -> std::collections::HashMap<uuid::Uuid, BackfillLogRow> {
    use autumn_harvest::schema::harvest_backfill_log::dsl;

    if schedule_ids.is_empty() {
        return std::collections::HashMap::new();
    }
    let Ok(pool) = api_state.storage_pool() else {
        return std::collections::HashMap::new();
    };
    let Ok(mut conn) = acquire_conn(pool.default_pool()).await else {
        return std::collections::HashMap::new();
    };

    // Load all recent backfill rows for these schedules in one query, ordered by
    // started_at DESC, then de-duplicate keeping only the most recent per schedule.
    let rows: Vec<BackfillLogRow> = dsl::harvest_backfill_log
        .filter(dsl::schedule_id.eq_any(schedule_ids))
        .order((dsl::schedule_id, dsl::started_at.desc()))
        .select(BackfillLogRow::as_select())
        .load(&mut conn)
        .await
        .unwrap_or_default();

    let mut map: std::collections::HashMap<uuid::Uuid, BackfillLogRow> =
        std::collections::HashMap::new();
    for row in rows {
        map.entry(row.schedule_id).or_insert(row);
    }
    map
}

pub(super) async fn schedule_create_audit_failed(
    api_state: &HarvestApiState,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    workflow_name: &str,
    error_summary: &str,
) {
    let Ok(pool) = api_state.storage_pool() else {
        return;
    };
    let Ok(mut conn) = acquire_conn(pool.default_pool()).await else {
        return;
    };
    let ar = NewAuditRecord {
        actor,
        operation: OP_SCHEDULE_CREATE,
        target_type: TARGET_SCHEDULE,
        target_id: Some(workflow_name),
        route_or_command: "POST /admin/schedules/workflow",
        request_id,
        idempotency_key: None,
        status: STATUS_FAILED,
        error_summary: Some(error_summary),
        shard_id: None,
        source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;
}

pub(super) async fn reject_workflow_schedule_for_registered_dag(
    api_state: &HarvestApiState,
    runtime: &HarvestApiRuntime,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    workflow_name: &str,
) -> Result<(), AutumnError> {
    if !runtime.is_registered_dag(workflow_name) {
        return Ok(());
    }

    schedule_create_audit_failed(
        api_state,
        actor,
        source,
        request_id,
        workflow_name,
        "registered DAG cannot be scheduled via workflow schedule API",
    )
    .await;
    Err(AutumnError::bad_request_msg(format!(
        "workflow '{workflow_name}' is a registered DAG; manage its schedule through the DAG registration"
    )))
}

pub(super) async fn reject_unknown_workflow_schedule_target(
    api_state: &HarvestApiState,
    runtime: &HarvestApiRuntime,
    actor: &str,
    source: &str,
    request_id: Option<&str>,
    workflow_name: &str,
) -> Result<(), AutumnError> {
    if runtime.registry.workflows.contains_key(workflow_name) {
        return Ok(());
    }

    let registered: Vec<&str> = runtime
        .registry
        .workflows
        .keys()
        .map(String::as_str)
        .collect();
    schedule_create_audit_failed(
        api_state,
        actor,
        source,
        request_id,
        workflow_name,
        "workflow not registered",
    )
    .await;
    Err(AutumnError::not_found_msg(format!(
        "workflow '{workflow_name}' is not registered; registered: {registered:?}"
    )))
}

pub(super) async fn upsert_workflow_schedule_and_read_back(
    conn: &mut diesel_async::AsyncPgConnection,
    ws: &WorkflowSchedule,
    registry: Option<&HandlerRegistry>,
) -> Result<ScheduleEntry, AutumnError> {
    use autumn_harvest::schema::harvest_schedules::dsl;
    // The registry holds the write codec (issue #2043).
    let identity_codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let codecs = registry.map_or(&identity_codecs, HandlerRegistry::payload_codecs);
    autumn_harvest::register_workflow_schedules_with_codecs(conn, std::slice::from_ref(ws), codecs)
        .await
        .map_err(map_error)?;
    let row: autumn_harvest::models::HarvestSchedule = dsl::harvest_schedules
        .filter(dsl::workflow_name.eq(&ws.workflow_name))
        .select(autumn_harvest::models::HarvestSchedule::as_select())
        .first(conn)
        .await
        .map_err(database_error)
        .map_err(map_error)?;
    // Compute the tick-exact, shard-local `at_capacity` for the returned row on
    // its own shard. `conn` is already the schedule's shard connection. A
    // same-cadence re-register keeps the existing `next_run_at`
    // (`apply_workflow_schedule_update` recomputes it only on a cadence
    // change). Consider a wedged-in-the-past Skip+catchup schedule
    // at capacity. It would otherwise report `overdue == true` here, because the
    // hardcoded `false` skipped the at-capacity suppression. The list/get reads
    // and the `harvest.schedule.overdue` gauge correctly suppress it to `false`.
    // That breaks the read == gauge == tick invariant (issue #696).
    // Reuse the single-source `scheduler::schedule_running_basis` that list/get
    // use. It is the shard-local `RUNNING`/`PAUSED` count, with cross-type #1160
    // successors of this schedule_id included, + #607 pending-throttle backlog. A
    // count failure falls back to `false` (do not suppress the wedge signal).
    let name = row
        .dag_name
        .as_deref()
        .or(row.workflow_name.as_deref())
        .unwrap_or("");
    let at_capacity = autumn_harvest::scheduler::schedule_running_basis(conn, name, row.id)
        .await
        .is_ok_and(|basis| basis >= i64::from(row.max_active_runs));
    // Calendar-adjusted fire time (issue #696), resolved on the same shard
    // conn, so a re-registered calendar-deferred schedule is not falsely flagged.
    let effective_fire_at = autumn_harvest::scheduler::resolve_effective_fire_at(
        conn,
        row.calendar_name.as_deref(),
        &row.skip_policy,
        row.schedule_expr.as_deref(),
        row.next_run_at,
    )
    .await
    .unwrap_or(None);
    Ok(schedule_entry_from_row(
        row,
        None,
        at_capacity,
        effective_fire_at,
        registry,
    ))
}
