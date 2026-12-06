//! The fire of one due workflow schedule.

use crate::schema::harvest_schedules_ext;
use crate::table_split::SetExt;
use jiff_diesel::ToDiesel;
use std::sync::Arc;

use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

use crate::error::HarvestResult;
use crate::models::HarvestSchedule;
use crate::policy::{OverlapPolicy, Schedule, compute_jitter_offset};
use crate::types::ShardId;
use crate::worker::DispatchDeadline;

use super::cadence::next_run_after;
use super::catchup::CatchupPlan;
use super::catchup::catchup_run_plan;
use super::fire::cancel_in_flight_runs;
use super::fire::record_catchup_drops;
use super::fire::terminate_in_flight_runs;
use super::fire_id::scheduled_start_outcome;
use super::fire_id::scheduled_workflow_id;
use super::fire_id::scheduled_workflow_reuse_policy;
use super::overdue::schedule_running_basis;
use super::overlap::ALLOW_ALL_MAX_STARTS_PER_TICK;
use super::overlap::OverlapAction;
use super::overlap::apply_overlap_policy;
use super::overlap::buffered_runs_to_json;
use super::overlap::parse_buffered_runs;
use super::routing::scheduled_fire_exec_id;
use super::runtime::DagCatalog;
use super::schedule_rows::ensure_schedule_input_decodes;

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) async fn tick_one_workflow_schedule(
    conn: &mut AsyncPgConnection,
    wf_name: &str,
    catchup_policy: crate::policy::CatchupPolicy,
    parsed_schedule: Option<&Schedule>,
    schedule: &HarvestSchedule,
    logical_date: Timestamp,
    now: Timestamp,
    current_shard: ShardId,
    claim_token: uuid::Uuid,
    registered_dags: &DagCatalog,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
) -> HarvestResult<()> {
    use crate::execution::StartWorkflowParams;
    use crate::schema::harvest_schedules::dsl;

    let catchup = catchup_policy.is_catchup_enabled();

    // Re-read the auto-pause inputs (consecutive_failure_count, auto_paused_at)
    // under the HA claim up front. A concurrent worker completion can reset the
    // failure counter or set auto_paused_at after this tick loaded the row.
    // The pre-plan short-circuit below and the auto-pause guard further down
    // MUST consult the same *fresh* values. Otherwise the short-circuit can
    // empty the plan off a stale "at limit" snapshot. The guard, with the reset
    // count, then declines to auto-pause. The schedule silently stops with
    // next_run_at = NULL (issue #360 / #1928).
    let (db_failure_count, db_auto_paused_at): (i32, Option<crate::time::sql::SqlTimestamp>) =
        dsl::harvest_schedules
            .find(schedule.id)
            .select((dsl::consecutive_failure_count, dsl::auto_paused_at))
            .first(conn)
            .await
            .map_err(crate::error::database_error)?;

    // Compute the bounded catchup plan up front from the *original* oldest
    // overdue slot. Then rebind `logical_date` to the earliest slot the policy
    // intends to fire. The calendar suppression, overlap buffering, jitter
    // window and dispatch logic below then use a policy-approved slot, not the
    // oldest missed one. Issue #484: bounded policies apply *before* those
    // branches, not after.
    //
    // For SkipAll / Unbounded / legacy `catchup` schedules, `run_dates.first()`
    // is exactly the original `logical_date`, so their behavior is unchanged.
    // Only the new MostRecent / Window policies shift the anchor.
    // Skip materializing the full overdue backlog for an Unbounded / legacy
    // `catchup = true` schedule that a guard below exhausts, auto-pauses, or
    // otherwise returns on without firing. Take a high-frequency schedule left
    // down past its cutoff / run budget (end_at / max_runs, issue #478) or its
    // consecutive-failure limit (auto-pause, issue #360). It otherwise
    // allocates one slot per missed interval only to discard every slot
    // (#1829 / #1938). Those guards below still make the authoritative
    // exhaustion / auto-pause decision against a fresh DB read. This only
    // avoids the wasted allocation. The bounded MostRecent / Window policies
    // compute in O(1) (closed-form for interval schedules), so this
    // short-circuit is scoped to the unbounded path.
    let will_exhaust_before_firing =
        matches!(catchup_policy, crate::policy::CatchupPolicy::Unbounded)
            && (schedule.end_at.is_some_and(|end_at| logical_date >= end_at)
                || schedule
                    .max_runs
                    .is_some_and(|max_runs| max_runs > 0 && schedule.runs_started >= max_runs)
                || db_auto_paused_at.is_some()
                || schedule
                    .consecutive_failure_limit
                    .is_some_and(|limit| limit > 0 && db_failure_count >= limit));
    let catchup_plan = if will_exhaust_before_firing {
        // Empty plan: `logical_date` rebinding below keeps the original slot
        // (the `[]` arm). The calendar / jitter / exhaustion branches then see
        // the same `logical_date` as with the full plan.
        CatchupPlan {
            run_dates: Vec::new(),
            next_run_at: None,
            dropped: 0,
        }
    } else {
        catchup_run_plan(
            parsed_schedule,
            logical_date,
            now,
            catchup_policy,
            schedule.end_at,
        )
    };
    // Slice pattern rather than `.first()` to avoid colliding with diesel's
    // `RunQueryDsl::first` brought into scope by the schema `dsl` import.
    let logical_date = match catchup_plan.run_dates.as_slice() {
        [earliest, ..] => *earliest,
        [] => logical_date,
    };

    let jitter_window =
        std::time::Duration::from_secs(u64::try_from(schedule.jitter_secs.max(0)).unwrap_or(0));

    // If jitter for this slot has not yet elapsed, skip the overlap check and any
    // dispatch. The scheduler revisits on the next tick (next_run_at unchanged).
    {
        let jitter_offset = compute_jitter_offset(schedule.id, logical_date, jitter_window);
        let effective_fire_time =
            logical_date + jiff::SignedDuration::try_from(jitter_offset).unwrap_or_default();
        if now < effective_fire_time {
            // Release the HA claim so peers are not blocked for the full 30 s
            // TTL while the jitter window elapses. The next tick re-claims
            // once the effective fire time has passed. Guard by token so a
            // slow late-running tick cannot clear a successor's live claim.
            diesel::update(
                dsl::harvest_schedules
                    .find(schedule.id)
                    .filter(dsl::fire_claim_token.eq(Some(claim_token))),
            )
            .set((
                dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
                dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            ))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
            return Ok(());
        }
    }

    // ── Calendar check ────────────────────────────────────────────────────────
    // If the schedule has a named calendar, load its exclusion dates and apply
    // the skip policy to the logical fire date. Suppressed firings (SkipPolicy::Skip)
    // are recorded as skipped with `reason = "calendar"` and the scheduler advances
    // past this slot. Deferred firings proceed with the adjusted date.
    //
    // `excluded` and `exclude_weekends` are kept for re-use in the dispatch loop
    // below so that individual catchup slots are also calendar-filtered.
    let (calendar_excluded, calendar_exclude_weekends, calendar_skip_policy) = if let Some(
        ref cal_name,
    ) =
        schedule.calendar_name
    {
        let excluded = crate::calendar::load_exclusions_for_calendar(conn, cal_name)
                .await
                .map_err(|e| {
                    tracing::error!(
                        workflow_name = %wf_name,
                        calendar = %cal_name,
                        error = %e,
                        "harvest: failed to load calendar exclusions; aborting tick to preserve calendar guarantees"
                    );
                    e
                })?;
        let exclude_weekends = crate::calendar::calendar_excludes_weekends(cal_name);
        let skip_policy = crate::policy::SkipPolicy::from_db(&schedule.skip_policy);

        let fire_date = crate::calendar::schedule_local_date(logical_date, parsed_schedule);
        match crate::calendar::apply_skip_policy(
            fire_date,
            skip_policy,
            &excluded,
            exclude_weekends,
        ) {
            None if catchup_plan.run_dates.len() <= 1 => {
                // The earliest (and only) planned slot is calendar-excluded, so
                // there is nothing else to fire this tick: suppress and advance.
                // For catchup schedules advance to the next slot after the
                // excluded date so overdue non-excluded slots are not dropped; for
                // non-catchup schedules advance from now.
                //
                // The `None` fall-through arm below handles a *multi-slot* catchup
                // plan (Window, or Unbounded). An abort of the whole tick here
                // strands the later in-window allowed slots. So the per-slot
                // calendar filter in the dispatch loop skips the excluded slot(s)
                // and fires the allowed ones (issue #484 / #1867).
                tracing::info!(
                    workflow_name = %wf_name,
                    calendar = %cal_name,
                    fire_date = %fire_date,
                    "harvest: workflow schedule firing suppressed by calendar"
                );
                metrics.record_schedule_skipped("workflow", wf_name, "calendar");
                // This branch advances next_run_at past the single policy-approved
                // slot. Older slots the bounded policy already dropped are now
                // durably discarded. Record their catchup-drop audit here, on the
                // committing path. Take a MostRecent / single-slot-Window recovery
                // whose kept slot lands on an excluded calendar date. It then still
                // emits the `catchup_window_exceeded` decision + `last_catchup_*`
                // summary (issue #484 / #2012).
                record_catchup_drops(
                    conn,
                    metrics,
                    schedule.id,
                    wf_name,
                    catchup_policy,
                    schedule.catchup_window_secs,
                    catchup_plan.dropped,
                    now,
                    current_shard,
                    claim_token,
                )
                .await;
                let next = if catchup {
                    next_run_after(parsed_schedule, logical_date)
                } else {
                    next_run_after(parsed_schedule, now)
                };
                crate::schedule_decision::record_decision_graceful(
                    conn,
                    Some(&**metrics),
                    Some(schedule.id),
                    wf_name,
                    "workflow",
                    "skipped",
                    "calendar",
                    Some(serde_json::json!({
                        "calendar": cal_name,
                        "fire_date": fire_date,
                    })),
                    now,
                    next.unwrap_or(now),
                    i16::try_from(current_shard.as_i32()).unwrap_or(0),
                )
                .await;
                diesel::update(
                    dsl::harvest_schedules
                        .find(schedule.id)
                        .filter(dsl::fire_claim_token.eq(Some(claim_token))),
                )
                .set((
                    dsl::next_run_at.eq(next.to_diesel()),
                    dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
                    dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
                    dsl::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
                return Ok(());
            }
            None => {
                // Multi-slot catchup plan whose earliest slot is calendar-excluded:
                // do not abort the tick. Fall through so the dispatch loop applies
                // per-slot calendar filtering (skipping excluded slots and firing
                // the later allowed ones in the same bounded window).
            }
            Some(_adjusted) => {
                // Firing proceeds on `_adjusted` day. Do NOT rebase `logical_date`
                // here — `due_run_plan` must start from the original slot so that
                // catchup planning covers the full overdue window. Per-slot
                // adjustment happens in the dispatch loop below for every slot
                // (including this first one) via `effective_scheduled_for`.
            }
        }
        (excluded, exclude_weekends, skip_policy)
    } else {
        (vec![], false, crate::policy::SkipPolicy::Skip)
    };

    // ── Auto-pause check (issue #360) ─────────────────────────────────────────
    // Uses `db_auto_paused_at` / `db_failure_count` read under the HA claim at the
    // top of the tick. The pre-plan short-circuit consulted the same fresh values.
    // A concurrent worker completion that sets auto_paused_at or resets the
    // failure counter cannot make the two disagree (issue #360 / #1928).
    if db_auto_paused_at.is_some() {
        // Already auto-paused by a concurrent worker; release the claim and stop.
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        return Ok(());
    }

    // If the schedule has a non-zero consecutive_failure_limit and the fresh
    // counter has reached (or exceeded) that limit, auto-pause now.
    // A limit of 0 is treated as disabled (same as NULL).
    if let Some(limit) = schedule.consecutive_failure_limit
        && limit > 0
        && db_failure_count >= limit
    {
        tracing::info!(
            workflow_name = %wf_name,
            consecutive_failure_count = db_failure_count,
            consecutive_failure_limit = limit,
            "harvest: auto-pausing schedule after consecutive failures"
        );
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::auto_paused_at.eq(Some(now).to_diesel()),
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        metrics.record_schedule_auto_paused(wf_name);
        return Ok(());
    }

    // ── Bounded-run checks (issue #478) ───────────────────────────────────────
    // Both checks run *after* the HA claim so only one replica records the
    // exhaustion decision and advances next_run_at.

    // Check 1 — absolute end-time cutoff.
    if let Some(end_at) = schedule.end_at
        && logical_date >= end_at
    {
        tracing::info!(
            workflow_name = %wf_name,
            logical_date = %logical_date,
            end_at = %end_at,
            "harvest: schedule end_at reached; transitioning to exhausted"
        );
        crate::schedule_decision::record_decision_graceful(
            conn,
            Some(&**metrics),
            Some(schedule.id),
            wf_name,
            "workflow",
            "skipped",
            "end_at_reached",
            Some(serde_json::json!({
                "end_at": end_at,
                "logical_date": logical_date,
            })),
            now,
            now,
            i16::try_from(current_shard.as_i32()).unwrap_or(0),
        )
        .await;
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::exhausted_at.eq(Some(now).to_diesel()),
            dsl::exhausted_reason.eq(Some("end_at_reached")),
            dsl::next_run_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        return Ok(());
    }

    // Check 2 — max_runs budget exhausted.
    if let Some(max_runs) = schedule.max_runs
        && max_runs > 0
        && schedule.runs_started >= max_runs
    {
        tracing::info!(
            workflow_name = %wf_name,
            runs_started = schedule.runs_started,
            max_runs,
            "harvest: schedule max_runs budget exhausted; transitioning to exhausted"
        );
        crate::schedule_decision::record_decision_graceful(
            conn,
            Some(&**metrics),
            Some(schedule.id),
            wf_name,
            "workflow",
            "skipped",
            "max_runs_exhausted",
            Some(serde_json::json!({
                "runs_started": schedule.runs_started,
                "max_runs": max_runs,
            })),
            now,
            now,
            i16::try_from(current_shard.as_i32()).unwrap_or(0),
        )
        .await;
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::exhausted_at.eq(Some(now).to_diesel()),
            dsl::exhausted_reason.eq(Some("max_runs_exhausted")),
            dsl::next_run_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        return Ok(());
    }

    // Reuse the plan computed at the top of the tick (which also rebound
    // `logical_date`); recomputing here from the rebound anchor would zero the
    // dropped count.
    //
    // The catchup-drop audit (skip metrics + decision row + `last_catchup_*`
    // columns) is NOT emitted here. `record_catchup_drops` emits it only on the
    // paths that *commit* an advanced `next_run_at` past the dropped slots.
    // Those are the overlap Drop/Buffer early-returns (issue #484 / #2297) and
    // the dispatch finalize below. A transient
    // `start_or_load_workflow_execution` failure returns `Err` before the
    // finalize and leaves `next_run_at` unchanged. Those slots are retried on
    // the next tick. An audit here, before the fallible dispatch, produces
    // false or duplicated recovery data for slots that were not durably
    // dropped (issue #484 / #2174).
    let CatchupPlan {
        run_dates,
        next_run_at: next_run_after_plan,
        dropped: catchup_slots_dropped,
    } = catchup_plan;

    // A bounded plan can have nothing to fire, e.g. a Window that dropped every
    // eligible slot. It must still advance next_run_at past the dropped backlog
    // and record the drops exactly once. Otherwise the overlap branch below
    // treats the stale rebound `logical_date` as a runnable slot. The `[]`
    // rebind arm still pins it to the oldest overdue slot. Under Skip +
    // catchup it then retains `next_run_at = logical_date`. It re-audits the
    // same backlog on every tick until capacity opens (issue #484 / #1952).
    if run_dates.is_empty() {
        record_catchup_drops(
            conn,
            metrics,
            schedule.id,
            wf_name,
            catchup_policy,
            schedule.catchup_window_secs,
            catchup_slots_dropped,
            now,
            current_shard,
            claim_token,
        )
        .await;
        // Mirror the dispatch finalize's end_at exhaustion. If the next planned
        // slot is at/after end_at (or there is none), no future fire is legal.
        // Mark the schedule terminal here. Do not leave it active until a due
        // tick that never fires, or indefinitely when next_run_after_plan is
        // None (issue #478 / #2323).
        let exhausted = schedule
            .end_at
            .is_some_and(|end| next_run_after_plan.is_none_or(|next| next >= end));
        if exhausted {
            crate::schedule_decision::record_decision_graceful(
                conn,
                Some(&**metrics),
                Some(schedule.id),
                wf_name,
                "workflow",
                "skipped",
                "end_at_reached",
                Some(serde_json::json!({
                    "end_at": schedule.end_at,
                    "next_run_after_plan": next_run_after_plan,
                    "empty_catchup_plan": true,
                })),
                now,
                now,
                i16::try_from(current_shard.as_i32()).unwrap_or(0),
            )
            .await;
        }
        let (final_next, exhausted_at, exhausted_reason) = if exhausted {
            (None, Some(now), Some("end_at_reached"))
        } else {
            (next_run_after_plan, None, None)
        };
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::next_run_at.eq(final_next.to_diesel()),
            dsl::exhausted_at.eq(exhausted_at.to_diesel()),
            dsl::exhausted_reason.eq(exhausted_reason),
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        return Ok(());
    }

    // Tick-exact running basis (RUNNING/PAUSED count, `schedule_id`-scoped
    // cross-type successors included per issue #1160, plus the #607 pending-
    // throttle backlog) -- see `schedule_running_basis`.
    // `AllowAll` ignores `max_active_runs`, so it skips the count (issue
    // #1985). A failed count query then cannot block its firing.
    let overlap_policy = OverlapPolicy::from_db(&schedule.overlap_policy);
    let allow_all = overlap_policy == OverlapPolicy::AllowAll;
    let mut running: i64 = if allow_all {
        0
    } else {
        schedule_running_basis(conn, wf_name, schedule.id).await?
    };

    if !allow_all && running >= i64::from(schedule.max_active_runs) {
        let mut buffered = parse_buffered_runs(&schedule.buffered_runs);
        let buffer_all_max = usize::try_from(schedule.buffer_all_max.max(1)).unwrap_or(usize::MAX);

        let action = apply_overlap_policy(overlap_policy, logical_date, &buffered, buffer_all_max);

        match action {
            OverlapAction::Drop { reason } => {
                // Committing path: next_run_at advances past the dropped slots,
                // or stays at the policy-approved slot beyond them. So emit the
                // catchup-drop audit here (issue #484 / #2297).
                record_catchup_drops(
                    conn,
                    metrics,
                    schedule.id,
                    wf_name,
                    catchup_policy,
                    schedule.catchup_window_secs,
                    catchup_slots_dropped,
                    now,
                    current_shard,
                    claim_token,
                )
                .await;
                tracing::info!(
                    workflow_name = %wf_name,
                    running,
                    max_active_runs = schedule.max_active_runs,
                    overlap_policy = %overlap_policy.as_str(),
                    reason,
                    "harvest workflow schedule firing skipped due to overlap policy"
                );
                metrics.record_schedule_skipped("workflow", wf_name, reason);
                // For Skip drops (reason = "max_active_runs_reached"), retain
                // logical_date under catchup so the overdue slot fires once
                // capacity opens. A buffer-full drop discards the slot for good.
                // Advance past it so newer catchup slots are not blocked behind
                // the same overdue timestamp on every tick.
                let retain_for_retry = catchup && reason == "max_active_runs_reached";
                let next = if retain_for_retry {
                    Some(logical_date)
                } else {
                    next_run_after(parsed_schedule, now)
                };
                crate::schedule_decision::record_decision_graceful(
                    conn,
                    Some(&**metrics),
                    Some(schedule.id),
                    wf_name,
                    "workflow",
                    "skipped",
                    reason,
                    Some(serde_json::json!({
                        "overlap_policy": overlap_policy.as_str(),
                        "running_runs": running,
                        "max_active_runs": schedule.max_active_runs,
                    })),
                    now,
                    next.unwrap_or(now),
                    i16::try_from(current_shard.as_i32()).unwrap_or(0),
                )
                .await;
                diesel::update(
                    dsl::harvest_schedules
                        .find(schedule.id)
                        .filter(dsl::fire_claim_token.eq(Some(claim_token))),
                )
                .set((
                    dsl::next_run_at.eq(next.to_diesel()),
                    dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
                    dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
                    dsl::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
                return Ok(());
            }
            OverlapAction::Buffer { fire_time } => {
                // Committing path (next_run_at advances past the dropped slots),
                // so emit the catchup-drop audit here (issue #484 / #2297).
                record_catchup_drops(
                    conn,
                    metrics,
                    schedule.id,
                    wf_name,
                    catchup_policy,
                    schedule.catchup_window_secs,
                    catchup_slots_dropped,
                    now,
                    current_shard,
                    claim_token,
                )
                .await;
                buffered.push(fire_time);
                tracing::info!(
                    workflow_name = %wf_name,
                    buffered_count = buffered.len(),
                    overlap_policy = %overlap_policy.as_str(),
                    "harvest: buffering schedule firing for later dispatch"
                );
                // Advance next_run_at past the buffered slot so new firings
                // can be evaluated normally on subsequent ticks.
                let next = if catchup {
                    next_run_after(parsed_schedule, logical_date)
                } else {
                    next_run_after(parsed_schedule, now)
                };
                crate::schedule_decision::record_decision_graceful(
                    conn,
                    Some(&**metrics),
                    Some(schedule.id),
                    wf_name,
                    "workflow",
                    "skipped",
                    "overlap_buffered",
                    Some(serde_json::json!({
                        "overlap_policy": overlap_policy.as_str(),
                        "buffered_runs": buffered.len(),
                        "running_runs": running,
                        "max_active_runs": schedule.max_active_runs,
                    })),
                    now,
                    next.unwrap_or(now),
                    i16::try_from(current_shard.as_i32()).unwrap_or(0),
                )
                .await;
                diesel::update(
                    dsl::harvest_schedules
                        .find(schedule.id)
                        .filter(dsl::fire_claim_token.eq(Some(claim_token))),
                )
                .set((
                    dsl::next_run_at.eq(next.to_diesel()),
                    dsl::buffered_runs.eq(buffered_runs_to_json(&buffered)),
                    dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
                    dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
                    dsl::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
                return Ok(());
            }
            OverlapAction::CancelAndProceed => {
                ensure_schedule_input_decodes(schedule, registry.payload_codecs())?;
                // Cancel only the oldest scheduled runs needed to free one slot,
                // then fall through to dispatch. Subtract the cancelled count so
                // the dispatch loop sees the correct remaining capacity.
                let needed =
                    u32::try_from(running.saturating_sub(i64::from(schedule.max_active_runs)) + 1)
                        .unwrap_or(1);
                let cancelled = cancel_in_flight_runs(
                    conn,
                    schedule.id,
                    "overlap policy CancelOther: new firing",
                    needed,
                    metrics.as_ref(),
                )
                .await?;
                running -= i64::from(cancelled);
            }
            OverlapAction::TerminateAndProceed => {
                ensure_schedule_input_decodes(schedule, registry.payload_codecs())?;
                // Terminate only the minimum needed to free one slot.
                let needed =
                    u32::try_from(running.saturating_sub(i64::from(schedule.max_active_runs)) + 1)
                        .unwrap_or(1);
                let terminated = terminate_in_flight_runs(
                    conn,
                    schedule.id,
                    "overlap policy TerminateOther: new firing",
                    needed,
                    metrics.as_ref(),
                )
                .await?;
                running -= i64::from(terminated);
            }
            // `AllowAll` keeps the in-flight runs. The dispatch loop below
            // also skips its `max_active_runs` check for this policy.
            OverlapAction::Proceed => {}
        }
    }

    let dispatch_queue = schedule.queue_name.as_deref().unwrap_or("default");

    // Re-read runs_started now that the HA claim is held and the overlap handling
    // is done. This captures concurrent manual trigger pre-increments since the
    // outer tick query. The dispatch loop then has a fresh budget baseline. It
    // does not over-dispatch against a budget a manual trigger partly consumed.
    let live_runs_started: i32 = dsl::harvest_schedules
        .find(schedule.id)
        .filter(dsl::fire_claim_token.eq(Some(claim_token)))
        .select(dsl::runs_started)
        .first(conn)
        .await
        .map_err(crate::error::database_error)?;

    let mut dispatched: u32 = 0;
    let mut last_dispatched_at: Option<Timestamp> = None;
    // The pre-rebase original slot of the last dispatched run. It anchors
    // next_run_at when a calendar rebases the fire time forward. The natural
    // next cron slot after the original due slot is then not skipped.
    let mut last_original_slot_dispatched: Option<Timestamp> = None;
    // The first slot not dispatched due to max_active_runs or jitter. If Some,
    // it becomes next_run_at so catchup slots are not silently dropped.
    let mut deferred_next_run_at: Option<Timestamp> = None;
    for original_slot in &run_dates {
        // Apply calendar filtering for every slot (including the first one, since
        // the pre-loop check no longer rebases `logical_date`).
        let effective_scheduled_for = if schedule.calendar_name.is_some() {
            let slot_date = crate::calendar::schedule_local_date(*original_slot, parsed_schedule);
            let Some(adjusted) = crate::calendar::apply_skip_policy(
                slot_date,
                calendar_skip_policy,
                &calendar_excluded,
                calendar_exclude_weekends,
            ) else {
                metrics.record_schedule_skipped("workflow", wf_name, "calendar");
                continue;
            };
            if adjusted == slot_date {
                *original_slot
            } else {
                crate::calendar::rebase_to_date(*original_slot, adjusted, parsed_schedule)
            }
        } else {
            *original_slot
        };
        let scheduled_for = &effective_scheduled_for;

        // `AllowAll` ignores `max_active_runs`. Its own per-tick limit stops
        // one tick from starting every slot of a long outage (issue #1985).
        let (at_limit, limit_reason) = if allow_all {
            (
                dispatched >= ALLOW_ALL_MAX_STARTS_PER_TICK,
                "allow_all_tick_limit",
            )
        } else {
            (
                running + i64::from(dispatched) >= i64::from(schedule.max_active_runs),
                "max_active_runs_reached",
            )
        };
        if at_limit {
            deferred_next_run_at = Some(*original_slot);
            tracing::info!(
                workflow_name = %wf_name,
                max_active_runs = schedule.max_active_runs,
                reason = limit_reason,
                "harvest workflow schedule: start limit reached during catchup; deferring remaining"
            );
            crate::schedule_decision::record_decision_graceful(
                conn,
                Some(&**metrics),
                Some(schedule.id),
                wf_name,
                "workflow",
                "skipped",
                limit_reason,
                Some(serde_json::json!({
                    // `AllowAll` does not count its running runs.
                    "running_runs": (!allow_all).then_some(running),
                    "dispatched_runs": dispatched,
                    "max_active_runs": schedule.max_active_runs,
                    "deferred_slot": original_slot,
                })),
                now,
                *original_slot,
                i16::try_from(current_shard.as_i32()).unwrap_or(0),
            )
            .await;
            break;
        }
        // Per-slot end_at guard (issue #478): compare against the calendar-rebased
        // effective value (effective_scheduled_for), not original_slot. A slot that
        // was originally before end_at but was rebased to a business day at or past
        // end_at must also stop. Defer back to original_slot only when it too is
        // >= end_at. The post-loop end_at_now_exhausted check then sees it and
        // exhausts correctly. When original_slot < end_at, a defer to it creates
        // the same stuck retry loop as the jitter case, so just break.
        if let Some(end_at) = schedule.end_at
            && effective_scheduled_for >= end_at
        {
            if *original_slot >= end_at {
                deferred_next_run_at = Some(*original_slot);
            }
            break;
        }
        // Budget cap (issue #478): use the DB-fresh live_runs_started (re-read after
        // claim, above), not the stale schedule.runs_started. Concurrent manual
        // trigger pre-increments are then visible here and prevent over-dispatch.
        if let Some(max_runs) = schedule.max_runs {
            let already =
                live_runs_started.saturating_add(i32::try_from(dispatched).unwrap_or(i32::MAX));
            if max_runs > 0 && already >= max_runs {
                deferred_next_run_at = Some(*original_slot);
                break;
            }
        }
        // Jitter: stall dispatch until the effective fire time has elapsed.
        // effective_fire_time = scheduled_for + hash(schedule_id, scheduled_for) % jitter_window
        let jitter_offset = compute_jitter_offset(schedule.id, *scheduled_for, jitter_window);
        let jitter = jiff::SignedDuration::try_from(jitter_offset).unwrap_or_else(|_| {
            tracing::warn!(
                schedule_id = %schedule.id,
                jitter_secs = schedule.jitter_secs,
                "harvest: jitter_secs overflows jiff::SignedDuration; falling back to zero jitter"
            );
            jiff::SignedDuration::ZERO
        });
        let effective_fire_time = *scheduled_for + jitter;
        if now < effective_fire_time {
            deferred_next_run_at = Some(*original_slot);
            tracing::debug!(
                workflow_name = %wf_name,
                logical_date = %scheduled_for,
                effective_fire_time = %effective_fire_time,
                "harvest: schedule jitter pending; deferring dispatch"
            );
            break;
        }
        // Secondary end_at guard: jitter may push the effective dispatch time past
        // the cutoff even when the original slot was before it.
        // Do NOT set deferred_next_run_at here. original_slot is still < end_at, so
        // a defer to it makes every tick retry the same slot forever without
        // firing or exhausting. Fall through to the post-loop end_at_now_exhausted
        // check with deferred_next_run_at = None. It then uses next_run_after_plan
        // (which is >= end_at) and correctly marks the schedule exhausted.
        if let Some(end_at) = schedule.end_at
            && effective_fire_time >= end_at
        {
            break;
        }
        // Clone-class note: the concurrency-key resolution and the
        // owner/runbook/severity merge below repeat verbatim in
        // `drain_claimed_buffered_schedule`. Apply any change to either
        // block to both functions.
        //
        // Two instances only. Commit 6b3fb18c (issue #372, PR #550)
        // introduced both copies together. Commit f138c3b0 (issue #811,
        // PR #1196) later updated both copies together again. No
        // missed-fix has occurred on either copy since. The merge bar
        // (rule of three, or a missed-fix) is not met yet, so the
        // duplication stays.
        let workflow_id = scheduled_workflow_id(schedule.id, wf_name, *original_slot);
        let exec_id = scheduled_fire_exec_id(wf_name, schedule.dag_name.is_some(), current_shard);
        // A stored input that does not decode never starts a run. The error
        // leaves the slot unclaimed, so the next tick retries it (issue #2043).
        let input = match schedule.workflow_input.as_ref() {
            Some(stored) => registry.payload_codecs().decode_column(stored)?,
            None => serde_json::Value::Null,
        };
        let wf_info = registry.workflows.get(wf_name);
        // Issue #2407: an operator override wins over the declared limit.
        let (concurrency_key, concurrency_limit, concurrency_on_conflict) =
            registry.concurrency_policy(wf_name).map_or(
                (None, None, crate::concurrency::ConcurrencyOnConflict::Defer),
                |policy| {
                    let key = crate::concurrency::resolve_concurrency_key(policy.key_expr, &input);
                    (key, Some(policy.limit), policy.on_conflict)
                },
            );
        let (owner, runbook_url, severity) = {
            let wf_meta = wf_info.map(|info| (info.owner, info.runbook_url, info.severity));
            let dag_meta = registered_dags.get(wf_name).map(|dag| {
                (
                    dag.owner.as_deref(),
                    dag.runbook_url.as_deref(),
                    dag.severity.as_deref(),
                )
            });
            match (wf_meta, dag_meta) {
                (Some((o, r, s)), Some((dag_owner, dag_runbook, dag_severity))) => {
                    (o.or(dag_owner), r.or(dag_runbook), s.or(dag_severity))
                }
                (Some((o, r, s)), None) => (o, r, s),
                (None, Some((dag_owner, dag_runbook, dag_severity))) => {
                    (dag_owner, dag_runbook, dag_severity)
                }
                (None, None) => (None, None, None),
            }
        };
        // Issue #1412: one shared lookup resolves the declared execution_timeout,
        // sla, and fleet-wide ceiling for this fire. A DAG's own shadow
        // `WorkflowInfo` carries these fields identically to a `#[workflow]`.
        // `DagInfo::as_workflow_info()` registers that shadow entry under the
        // DAG's own name, so this one lookup covers both kinds.
        let DispatchDeadline {
            execution_timeout,
            sla,
            max_execution_timeout_ceiling,
        } = registry.resolve_dispatch_deadline(wf_name);
        tracing::info!(
            workflow_name = %wf_name, workflow_id = %workflow_id,
            scheduled_for = %scheduled_for, "harvest: dispatching scheduled workflow run"
        );

        // Start-throttle admission (issue #607): pace scheduled fires, defer the
        // excess. A deferred fire counts as dispatched, so the slot is consumed
        // and not re-fired. The throttle scanner admits it later. Its
        // schedule_id/scheduled_for/origin are persisted so carryover (#488) and
        // run-history (#534) lineage survive the deferral. On reserve the token
        // is refunded below if the start short-circuits under the reuse policy.
        let mut scheduled_throttle_bucket: Option<String> = None;
        if let Some(throttle_policy) = wf_info.and_then(|info| info.throttle) {
            let throttle_key = throttle_policy.key_expr.map_or_else(
                || Some(String::new()),
                |k| crate::throttle::resolve_throttle_key(k, &input),
            );
            if let Some(resolved_throttle_key) = throttle_key {
                let effective_cap = wf_info
                    .and_then(|info| info.max_input_bytes)
                    .map_or(registry.max_workflow_input_bytes, |per| {
                        per.max(registry.max_workflow_input_bytes)
                    });
                // Fail fast on an oversized input. A persisted pending row would
                // fail at fire time on every scanner tick (issue #607). The error
                // return here, not a fall-through to defer, mirrors the
                // non-throttled path's `return Err(error)` a few lines below.
                // `dispatched`/`last_dispatched_at`/`last_original_slot_dispatched`
                // are never touched, so `last_run_at` is not advanced and the
                // next tick retries the same firing. Skipped when
                // `reserve_or_defer` would resolve via `Bypassed` or an
                // idempotent attach to an already-pending row.
                let skip_cap_check = crate::throttle::skip_size_check(
                    conn,
                    wf_name,
                    &workflow_id,
                    Some("reject_duplicate"),
                )
                .await?;
                if !skip_cap_check && effective_cap > 0 {
                    let observed = serde_json::to_string(&input).map_or(0u64, |s| s.len() as u64);
                    if observed > effective_cap {
                        return Err(crate::error::HarvestError::PayloadTooLarge {
                            kind: crate::error::PayloadKind::WorkflowInput,
                            observed_bytes: observed,
                            cap_bytes: effective_cap,
                            workflow_type: wf_name.to_string(),
                            activity_name: None,
                        });
                    }
                }
                // A schedule policy carries its source (issue #2409).
                let effective_retry = crate::workflow_retry::schedule_retry_value(
                    schedule.retry_policy.as_ref(),
                    wf_info.and_then(|info| info.retry_policy.as_ref()),
                );
                let start_options = crate::debounce::DebounceStartOptions {
                    reuse_policy: Some("reject_duplicate".to_string()),
                    execution_timeout_secs: execution_timeout.map(|d| d.as_secs()),
                    memo: None,
                    search_attrs: None,
                    sla_secs: sla.map(|d| d.as_secs()),
                    context_headers: None,
                    priority: None,
                    concurrency_key: concurrency_key.clone(),
                    concurrency_limit,
                    concurrency_on_conflict: Some(concurrency_on_conflict),
                    owner: owner.map(str::to_string),
                    runbook_url: runbook_url.map(str::to_string),
                    severity: severity.map(str::to_string),
                    // Fleet-wide execution_timeout ceiling (issue #1412): a throttled
                    // scheduled fire must be capped by the same operator-configured
                    // ceiling a manual/HTTP start applies. This is parity with the
                    // chain-cap ceiling right below.
                    max_execution_timeout_ceiling_secs: max_execution_timeout_ceiling
                        .map(|d| d.as_secs()),
                    // Chain-scoped lifetime cap (issue #617): capture the
                    // workflow-type default + fleet-wide ceiling. The ceiling comes
                    // via the registry, since the core scheduler has no api_state.
                    // A throttled scheduled fire then keeps the cap, as the tick's
                    // normal start path does.
                    chain_execution_timeout_secs: registry
                        .chain_execution_timeout(wf_name)
                        .and_then(crate::time::from_std_bounded)
                        .map(|d| d.as_secs()),
                    max_workflow_chain_timeout_ceiling_secs: registry
                        .max_workflow_chain_timeout
                        .and_then(crate::time::from_std_bounded)
                        .map(|d| d.as_secs()),
                    max_workflow_input_bytes: Some(effective_cap),
                    trace_context: None,
                    workflow_retry_policy: effective_retry,
                    max_workflow_attempts_ceiling: registry.max_workflow_attempts_ceiling,
                    completion_callbacks: None,
                    schedule_id: Some(schedule.id),
                    scheduled_for: Some(*original_slot),
                    origin: Some(crate::execution::ORIGIN_SCHEDULED.to_string()),
                    // Scheduled-tick throttle admission (issue #740): provenance
                    // is `schedule`, referencing the triggering schedule id.
                    start_source: Some(crate::types::StartSource::Schedule.as_str().to_string()),
                    start_source_ref: Some(schedule.id.to_string()),
                    started_by: None,
                };
                match crate::throttle::reserve_or_defer_with_codecs(
                    conn,
                    crate::throttle::AdmitThrottleParams {
                        workflow_name: wf_name,
                        throttle_key: &resolved_throttle_key,
                        workflow_id: &workflow_id,
                        queue_name: dispatch_queue,
                        input: input.clone(),
                        start_options,
                        refill_per_sec: throttle_policy.refill_per_sec,
                        burst: throttle_policy.burst,
                        schedule_to_start: throttle_policy.schedule_to_start,
                        shard_id: current_shard.as_i32(),
                    },
                    registry.payload_codecs(),
                )
                .await
                {
                    Ok(crate::throttle::ThrottleAdmission::Deferred(_)) => {
                        metrics.record_start_throttled(wf_name);
                        dispatched += 1;
                        last_dispatched_at = Some(*scheduled_for);
                        last_original_slot_dispatched = Some(*original_slot);
                        continue;
                    }
                    Ok(crate::throttle::ThrottleAdmission::Reserved { bucket_key }) => {
                        scheduled_throttle_bucket = Some(bucket_key);
                    }
                    Ok(crate::throttle::ThrottleAdmission::Bypassed) => {
                        // Active execution already resolves this reuse policy as a
                        // no-op/immediate reject; no token reserved, fall through to
                        // the normal start below.
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        // Provenance ref for a scheduled fire is the triggering schedule id (#740).
        let schedule_id_str = schedule.id.to_string();
        // A schedule policy wins and carries its source (issue #2409).
        let schedule_retry = crate::workflow_retry::schedule_retry_policy(
            schedule.retry_policy.as_ref(),
            wf_info.and_then(|info| info.retry_policy.as_ref()),
        );
        // Latest-wins supersede counters (issue #811): the metrics-less
        // wrapper discards the collected cancellations. A scheduled fire that
        // sheds an incumbent then emitted neither
        // `harvest.concurrency.superseded` nor the cancelled terminal.
        let start_result =
            crate::execution::start_or_load_workflow_execution_with_metrics_and_codecs(
                conn,
                StartWorkflowParams {
                    execution_timeout,
                    reuse_policy: scheduled_workflow_reuse_policy(),
                    // Fleet-wide execution_timeout ceiling (issue #1412): parity with
                    // the throttled branch above and with the chain-cap ceiling right
                    // below.
                    max_execution_timeout_ceiling,
                    // Chain-scoped lifetime cap (issue #617): carry the workflow-type
                    // default AND the fleet-wide chain ceiling-as-default. A whole
                    // scheduled continue-as-new chain is then capped even when the
                    // workflow under-specifies (AC4). The ceiling reaches the core
                    // scheduler via the `HandlerRegistry`, since it has no
                    // `api_state`. The per-run `execution_timeout` ceiling differs:
                    // it is a pure cap, not a fleet-wide default.
                    chain_execution_timeout: registry
                        .chain_execution_timeout(wf_name)
                        .and_then(crate::time::from_std_bounded),
                    max_workflow_chain_timeout_ceiling: registry
                        .max_workflow_chain_timeout
                        .and_then(crate::time::from_std_bounded),
                    concurrency_key,
                    concurrency_limit,
                    concurrency_on_conflict,
                    max_workflow_input_bytes: wf_info
                        .and_then(|info| info.max_input_bytes)
                        .map_or(registry.max_workflow_input_bytes, |per| {
                            per.max(registry.max_workflow_input_bytes)
                        }),
                    owner,
                    runbook_url,
                    severity,
                    sla,
                    schedule_id: Some(schedule.id),
                    // Logical slot = the slot encoded in workflow_id (original_slot), so
                    // carryover ordering and the migration backfill agree (issue #488).
                    scheduled_for: Some(*original_slot),
                    workflow_retry_policy: schedule_retry.0,
                    workflow_retry_source: schedule_retry.1,
                    max_workflow_attempts_ceiling: registry.max_workflow_attempts_ceiling,
                    // Normal scheduler-tick fire — attributed as the schedule's cadence (issue #534).
                    origin: Some(crate::execution::ORIGIN_SCHEDULED),
                    start_source: crate::types::StartSource::Schedule,
                    start_source_ref: Some(schedule_id_str.as_str()),
                    ..StartWorkflowParams::new(
                        wf_name,
                        &workflow_id,
                        exec_id,
                        input,
                        dispatch_queue,
                    )
                },
                Some(metrics.as_ref()),
                None,
                registry.payload_codecs(),
            )
            .await;
        match scheduled_start_outcome(start_result) {
            Ok(outcome) => {
                dispatched += 1;
                last_dispatched_at = Some(*scheduled_for);
                last_original_slot_dispatched = Some(*original_slot);
                if outcome.created() {
                    metrics.record_schedule_run("workflow", wf_name);
                } else if let Some(ref bucket) = scheduled_throttle_bucket {
                    // AC-a: RejectDuplicate returned an existing run — no admission,
                    // refund the reserved throttle token.
                    let _ = crate::queue::refund_rate_limit_token(conn, bucket).await;
                }
                tracing::info!(
                    workflow_name = %wf_name,
                    execution_id = %outcome.exec_id(),
                    state = %outcome.state(),
                    created = outcome.created(),
                    "harvest: scheduled workflow run dispatched"
                );
                let next_slot = next_run_after(parsed_schedule, *original_slot).unwrap_or(now);
                crate::schedule_decision::record_decision_graceful(
                    conn,
                    Some(&**metrics),
                    Some(schedule.id),
                    wf_name,
                    "workflow",
                    "fired",
                    "fired_ok",
                    Some(serde_json::json!({
                        "execution_id": outcome.exec_id(),
                        "state": outcome.state().to_string(),
                        "created": outcome.created(),
                    })),
                    now,
                    next_slot,
                    i16::try_from(current_shard.as_i32()).unwrap_or(0),
                )
                .await;
            }
            Err(error) => {
                // No run admitted — refund the reserved throttle token before
                // propagating.
                if let Some(ref bucket) = scheduled_throttle_bucket {
                    let _ = crate::queue::refund_rate_limit_token(conn, bucket).await;
                }
                // Propagate the error so last_run_at is not advanced — the next
                // tick will retry the same firing rather than silently dropping it.
                tracing::warn!(
                    error = %error, workflow_name = %wf_name, workflow_id = %workflow_id,
                    "harvest: failed to start scheduled workflow run"
                );
                return Err(error);
            }
        }
    }

    // Chaos: kill/delay after this tick's scheduled starts have committed but
    // before next_run_at/last_run_at advance — the #350 crash-after-fire window.
    // A re-fire on recovery must dedupe (reject_duplicate on the sched: id) to
    // exactly one run (AC4). Fire only when this tick committed or deferred at
    // least one start. `dispatched` counts both a throttle defer and a
    // committed/attached start in the loop above. A tick that dispatched
    // nothing (empty due list, jitter not-yet-due, calendar exclusion,
    // max_active_runs cap, or an exhausted budget) reaches here with
    // `dispatched == 0`. It has no crash-after-fire window to model, so the
    // point is skipped, as its name and the #350 reproducer intend.
    if dispatched > 0 {
        crate::chaos_point!(SCHED_AFTER_START_BEFORE_ADVANCE);
    }

    // Deferred catchup slots become next_run_at so the next tick retries them.
    // last_run_at only advances to the last slot actually started.
    let effective_last_run_at = last_dispatched_at.or(schedule.last_run_at);
    // With calendar rebasing, next_run_after_plan is anchored to the original
    // due slot. Its `filter(t > now)` guard can spuriously fail when `now` has
    // advanced past the rebased fire time. The natural next cron slot is then
    // skipped. Re-anchor from the last original (pre-rebase) slot instead.
    // Keep the non-catchup skip-overdue semantics: filter out past successors
    // and fall back to next_run_after_plan. That value already contains the
    // `or_else(next_run_after(now))` fallback.
    let effective_next_run_at = deferred_next_run_at.or_else(|| {
        if schedule.calendar_name.is_some() {
            last_original_slot_dispatched
                .and_then(|slot| next_run_after(parsed_schedule, slot))
                .filter(|&t| t > now)
                .or(next_run_after_plan)
        } else {
            next_run_after_plan
        }
    });

    // ── Budget accounting and exhaustion (issue #478) ────────────────────────
    // Increment runs_started using the DB-fresh live_runs_started baseline (re-read
    // after claim). Manual trigger pre-increments are NOT serialized under the HA
    // claim. So the final UPDATE uses a DB-side expression (runs_started +
    // dispatched), not the in-memory value. The tick and any concurrent manual
    // trigger then each add their own delta without overwriting the other's.
    let new_runs_started =
        live_runs_started.saturating_add(i32::try_from(dispatched).unwrap_or(i32::MAX));
    // Treat the schedule as budget-exhausted when the live count reaches max_runs,
    // even if *this* tick dispatched nothing. A concurrent manual trigger or
    // backfill can consume the last slot after the stale `schedule.runs_started`
    // snapshot but before the `live_runs_started` read.
    let now_budget_exhausted = schedule
        .max_runs
        .is_some_and(|max| max > 0 && new_runs_started >= max);
    // Eagerly exhaust on end_at: if the next valid slot is at or past end_at, mark
    // the schedule exhausted now. Operators then see it as done after the last
    // valid firing, not after the next tick discovers it.
    let end_at_now_exhausted = schedule
        .end_at
        .is_some_and(|end| effective_next_run_at.is_none_or(|next| next >= end));
    if now_budget_exhausted {
        let max = schedule.max_runs.unwrap_or(0);
        tracing::info!(
            workflow_name = %wf_name,
            runs_started = new_runs_started,
            max_runs = max,
            "harvest: schedule max_runs budget exhausted after dispatch; transitioning to exhausted"
        );
        crate::schedule_decision::record_decision_graceful(
            conn,
            Some(&**metrics),
            Some(schedule.id),
            wf_name,
            "workflow",
            "skipped",
            "max_runs_exhausted",
            Some(serde_json::json!({
                "runs_started": new_runs_started,
                "max_runs": max,
                "exhausted_after_dispatch": true,
            })),
            now,
            now,
            i16::try_from(current_shard.as_i32()).unwrap_or(0),
        )
        .await;
    } else if end_at_now_exhausted {
        let end = schedule.end_at.unwrap_or(now);
        tracing::info!(
            workflow_name = %wf_name,
            end_at = %end,
            "harvest: schedule end_at boundary reached after dispatch; transitioning to exhausted"
        );
        crate::schedule_decision::record_decision_graceful(
            conn,
            Some(&**metrics),
            Some(schedule.id),
            wf_name,
            "workflow",
            "skipped",
            "end_at_reached",
            Some(serde_json::json!({
                "end_at": end,
                "effective_next_run_at": effective_next_run_at,
            })),
            now,
            now,
            i16::try_from(current_shard.as_i32()).unwrap_or(0),
        )
        .await;
    }
    let any_exhausted = now_budget_exhausted || end_at_now_exhausted;
    let budget_exhausted_at: Option<Timestamp> = any_exhausted.then_some(now);
    let budget_exhausted_reason: Option<&str> = if now_budget_exhausted {
        Some("max_runs_exhausted")
    } else if end_at_now_exhausted {
        Some("end_at_reached")
    } else {
        None
    };

    // Resolve effective_next_run_at: NULL when the schedule is now exhausted so
    // it never re-appears in the due-list query.
    let final_next_run_at = if any_exhausted {
        None
    } else {
        effective_next_run_at
    };

    // Dispatch reached the commit point without a `start_or_load` error. The
    // dropped slots are now durably past `next_run_at`. So emit the catchup-drop
    // audit here, and only here on the dispatch path. Never emit it before the
    // fallible dispatch loop above (issue #484 / #2174).
    record_catchup_drops(
        conn,
        metrics,
        schedule.id,
        wf_name,
        catchup_policy,
        schedule.catchup_window_secs,
        catchup_slots_dropped,
        now,
        current_shard,
        claim_token,
    )
    .await;

    // Use a DB-side runs_started + dispatched expression. The HA claim does not
    // block concurrent manual trigger pre-increments. This stale in-memory value
    // must not overwrite them (issue #478).
    let dispatched_i32 = i32::try_from(dispatched).unwrap_or(i32::MAX);
    diesel::update(
        dsl::harvest_schedules
            .find(schedule.id)
            .filter(dsl::fire_claim_token.eq(Some(claim_token))),
    )
    .set((
        SetExt(harvest_schedules_ext::last_run_at.eq(effective_last_run_at.to_diesel())),
        dsl::next_run_at.eq(final_next_run_at.to_diesel()),
        dsl::runs_started.eq(dsl::runs_started + dispatched_i32),
        dsl::exhausted_at.eq(budget_exhausted_at.to_diesel()),
        dsl::exhausted_reason.eq(budget_exhausted_reason),
        // Clear the HA claim so the column stays clean after a successful
        // fire. Guarded by token so a slow late tick cannot overwrite a
        // successor replica's live claim if the 30 s TTL expired.
        dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
        dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
        // NOTE: last_catchup_dropped / last_catchup_at are intentionally NOT set
        // here. A separate conditional update persists them in the
        // `catchup_slots_dropped > 0` block above. Ordinary zero-drop ticks then
        // do not wipe the most-recent recovery audit trail (issue #484).
        dsl::updated_at.eq(now.to_diesel()),
    ))
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(())
}
