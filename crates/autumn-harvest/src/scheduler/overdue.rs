//! Detection and sampling of overdue schedules (issue #696).

use std::collections::HashMap;
use std::time::Duration;

use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel::{BoolExpressionMethods, ExpressionMethods};
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

use crate::error::HarvestResult;
use crate::models::HarvestSchedule;
use crate::policy::{OverlapPolicy, Schedule};
use crate::schema::{harvest_schedules, harvest_workflow_executions};

use super::cadence::next_run_after;
use super::catchup::interval_period;
use super::fire_id::parse_schedule_from_expr;
use super::runtime::SCHEDULER_TICK_INTERVAL;

/// Verdict of the overdue predicate (issue #696).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OverdueVerdict {
    /// Whether the schedule is overdue to fire relative to its own cadence.
    pub overdue: bool,
    /// How long past its scheduled fire the schedule is (`now − next_run_at`)
    /// in whole seconds, or `None` when it is not overdue.
    pub overdue_by_secs: Option<i64>,
}

impl OverdueVerdict {
    const NOT_OVERDUE: Self = Self {
        overdue: false,
        overdue_by_secs: None,
    };
}

/// The nominal cadence step at `anchor` (the slot that should have fired).
///
/// - `Interval` → the fixed interval.
/// - `Cron`/`CronInTimezone` → the gap to the next occurrence strictly after
///   `anchor`. A DST-variable cron step then reflects the real step after the
///   missed slot, not a fixed assumption.
/// - `Manual`/`None`/unparseable → `None` (no cadence; never overdue).
fn cadence_step(schedule: Option<&Schedule>, anchor: Timestamp) -> Option<jiff::SignedDuration> {
    if let Some(period) = interval_period(schedule) {
        return Some(period);
    }
    match schedule {
        Some(Schedule::Cron(_) | Schedule::CronInTimezone { .. }) => {
            let next = next_run_after(schedule, anchor)?;
            let step = next - anchor;
            (step > jiff::SignedDuration::ZERO).then_some(step)
        }
        // Interval was handled above; Manual/None have no cadence.
        _ => None,
    }
}

/// Inputs to the pure [`schedule_overdue`] predicate (issue #696).
///
/// Grouped into a struct because the exclusions must mirror the scheduler tick's
/// exact semantics, which depend on several raw schedule fields. Both callers
/// build this directly from the schedule row: the gauge sampler from a
/// `HarvestSchedule`, the read from a `ScheduleEntry`/`HarvestSchedule`.
#[derive(Debug, Clone, Copy)]
pub struct OverdueInputs<'a> {
    /// Parsed cadence (from `schedule_expr`). `None`/`Manual` ⇒ never overdue.
    pub schedule: Option<&'a Schedule>,
    /// The pending fire slot. `None` ⇒ never overdue.
    pub next_run_at: Option<Timestamp>,
    /// Reference instant (`Timestamp::now()` at the caller).
    pub now: Timestamp,
    /// Jitter window (`jitter_secs`), a grace term.
    pub jitter: Duration,
    /// Scheduler tick interval, a grace term.
    pub tick_interval: Duration,
    /// `is_paused` (#229) — AC3 exclusion.
    pub is_paused: bool,
    /// `auto_paused_at` (#360) — AC3 exclusion.
    pub auto_paused_at: Option<Timestamp>,
    /// `exhausted_at` (#478/#543) — AC3 exclusion. **Note:** the tick sets it.
    /// So the raw `end_at`/`max_runs`/`runs_started` fields below are also
    /// consulted. They catch a bounded-out schedule whose tick died before it
    /// stamped `exhausted_at`.
    pub exhausted_at: Option<Timestamp>,
    /// `end_at` (#478) hard cutoff.
    pub end_at: Option<Timestamp>,
    /// `max_runs` (#478) budget.
    pub max_runs: Option<i32>,
    /// `runs_started` (#478) consumed budget.
    pub runs_started: i32,
    /// Resolved overlap policy (`OverlapPolicy::from_db(&overlap_policy)`).
    pub overlap_policy: OverlapPolicy,
    /// Resolved catchup-enabled flag
    /// (`CatchupPolicy::from_db(...).is_catchup_enabled()`).
    pub catchup: bool,
    /// Whether the schedule is at/over `max_active_runs` (the tick-exact running
    /// basis: shard-local `RUNNING`/`PAUSED` + #607 pending throttle).
    pub at_capacity: bool,
    /// Calendar-adjusted effective fire time for the pinned `next_run_at` slot
    /// (issue #696). `Some(rebased)` when a calendar skip policy
    /// (`run_next_business_day`/`run_prev_business_day`) has rebased an excluded
    /// slot to a different business day. `None` when there is no calendar
    /// deferral (no calendar, slot not excluded, `SkipPolicy::Skip`-suppressed,
    /// or unparseable cadence).
    ///
    /// The predicate anchors the lag test on `max(next_run_at,
    /// effective_fire_at)`. So a schedule that the tick holds for a *future*
    /// calendar-adjusted fire is not falsely flagged overdue. One wedged
    /// **past** its adjusted fire still is. The caller resolves this, because it
    /// needs the calendar's exclusions. So the predicate stays DB-free (AC2);
    /// see [`resolve_effective_fire_at`].
    pub effective_fire_at: Option<Timestamp>,
}

/// Pure overdue predicate (issue #696, AC2). No database.
///
/// A schedule is **overdue** iff it is *active* AND `now − next_run_at > grace`,
/// where `grace = cadence_step + jitter + tick_interval`. The cadence-step term
/// gives a full extra cadence of slack, so the first missed fire is detected
/// within ~one more cadence step. The jitter term absorbs jitter-deferred
/// dispatch. The tick term absorbs the scheduler's own poll latency. So a
/// healthy schedule caught mid-tick, or deferred by jitter, is never flagged.
///
/// **Bounded-out exclusion, derived from RAW fields.** The tick stamps
/// `exhausted_at`, and the tick is the very thing that may be wedged. So the
/// predicate must also recognise a schedule that the tick *would* exhaust but
/// has not yet. It mirrors `tick_one_workflow_schedule` byte-for-byte
/// (`now_budget_exhausted`/`end_at_now_exhausted`, scheduler/): bounded-out =
/// `exhausted_at.is_some()` **or** `max_runs > 0 && runs_started >= max_runs`
/// **or** `next_run_at >= end_at`. A slot with `next_run_at < end_at` that has
/// not fired is a GENUINE missed slot (still overdue). Only
/// `next_run_at >= end_at` is bounded-out.
///
/// **`at_capacity` suppression, gated to the tick's deferring config.**
/// The tick only retains `next_run_at` in the past under
/// `retain_for_retry = catchup && reason == "max_active_runs_reached"`, and only
/// `OverlapPolicy::Skip` produces that reason. Every other config *advances*
/// `next_run_at`: non-catchup Skip drops-and-advances, BufferOne/BufferAll
/// advance, CancelOther/TerminateOther cancel/terminate and proceed.
/// `AllowAll` proceeds too (issue #1985). So the
/// `at_capacity` suppression applies **only** when
/// `overlap_policy == Skip && catchup && at_capacity`. For every other config, a
/// past `next_run_at` at capacity is a GENUINE stall the gauge must flag.
///
/// AC3: intentionally-not-firing states (`is_paused`, `auto_paused_at` set
/// (#360), `Schedule::Manual`, and bounded-out schedules) are never overdue.
#[must_use]
pub fn schedule_overdue(inputs: &OverdueInputs) -> OverdueVerdict {
    // Bounded-out via RAW fields: mirror the tick's exhaustion conditions
    // exactly. A schedule the tick *would* mark exhausted is then not flagged,
    // even when its tick died first and left exhausted_at NULL.
    let max_runs_bounded_out = inputs
        .max_runs
        .is_some_and(|max| max > 0 && inputs.runs_started >= max);
    // The at-capacity suppression applies ONLY under the tick's deferring config:
    // Skip + catchup. For every other policy a stale next_run_at while at
    // capacity is a genuine stall.
    let at_capacity_suppresses =
        inputs.at_capacity && inputs.overlap_policy == OverlapPolicy::Skip && inputs.catchup;

    // AC3 exclusions + the gated §2 guard: never overdue.
    if inputs.is_paused
        || inputs.auto_paused_at.is_some()
        || inputs.exhausted_at.is_some()
        || max_runs_bounded_out
        || at_capacity_suppresses
    {
        return OverdueVerdict::NOT_OVERDUE;
    }
    // No pending fire (Manual, never-scheduled, exhausted-with-nulled-next).
    let Some(next_run_at) = inputs.next_run_at else {
        return OverdueVerdict::NOT_OVERDUE;
    };
    // end_at bounded-out: mirrors `end_at_now_exhausted`. The next slot is
    // at/past the cutoff, so no legal slot is left to fire.
    if inputs.end_at.is_some_and(|end| next_run_at >= end) {
        return OverdueVerdict::NOT_OVERDUE;
    }
    // No cadence (Manual/None/unparseable): nothing to be "overdue" against.
    let Some(step) = cadence_step(inputs.schedule, next_run_at) else {
        return OverdueVerdict::NOT_OVERDUE;
    };
    // A value past `i64::MAX` milliseconds counts as zero, as `chrono` did.
    let jitter = crate::time::from_std_bounded(inputs.jitter).unwrap_or(jiff::SignedDuration::ZERO);
    let tick =
        crate::time::from_std_bounded(inputs.tick_interval).unwrap_or(jiff::SignedDuration::ZERO);
    // `jiff::SignedDuration`'s `+` panics on overflow; a pathological (near-i64-seconds)
    // interval + jitter could overflow. Treat an unrepresentable grace as "no
    // cadence" (never overdue), consistent with how the module treats a
    // non-representable interval elsewhere.
    let Some(grace) = step
        .checked_add(jitter)
        .and_then(|partial| partial.checked_add(tick))
    else {
        return OverdueVerdict::NOT_OVERDUE;
    };
    // Calendar-deferred anchor (issue #696): a calendar skip policy can rebase
    // an excluded slot to a later business day. While that adjusted fire is
    // still in the future, the tick deliberately keeps `next_run_at` pinned to
    // the (now past) original slot. The lag anchors on `max(next_run_at,
    // effective_fire_at)`. So a schedule that waits for a *future* calendar fire
    // is not falsely flagged. A schedule wedged **past** its adjusted fire is
    // still caught, because its `effective_fire_at` is itself in the past. With
    // no calendar, `effective_fire_at` is `None` ⇒ anchor == `next_run_at`
    // (byte-for-byte unchanged). A backward rebase (`run_prev_business_day`, so
    // `effective_fire_at < next_run_at`) also keeps the raw anchor via the `max`,
    // preserving detection.
    let anchor = inputs
        .effective_fire_at
        .filter(|eff| *eff > next_run_at)
        .unwrap_or(next_run_at);
    let lag = inputs.now - anchor;
    if lag > grace {
        OverdueVerdict {
            overdue: true,
            overdue_by_secs: Some(lag.as_secs()),
        }
    } else {
        OverdueVerdict::NOT_OVERDUE
    }
}

/// One schedule's overdue verdict, tagged with its bounded `kind` and `name`
/// (issue #696). Returned by [`overdue_schedule_samples`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OverdueSample {
    /// `"workflow"` or `"dag"`.
    pub kind: String,
    /// The registered workflow or DAG name.
    pub name: String,
    /// Whether this schedule is overdue.
    pub overdue: bool,
    /// `now − next_run_at` in whole seconds when overdue, else `None`.
    pub overdue_by_secs: Option<i64>,
}

/// The scheduler tick's exact at-capacity running basis for a schedule's
/// workflow (or DAG) name on **one shard** connection (issue #696).
///
/// Replicates `tick_one_workflow_schedule`'s own count byte-for-byte: the
/// shard-local `COUNT(state IN ('RUNNING','PAUSED') WHERE workflow_name = name OR
/// schedule_id = schedule_id)` **plus** the #607 pending-throttle backlog
/// (`throttle::pending_throttle_count_for_workflow`) that the tick adds before
/// comparing against `max_active_runs`. A DAG schedule's executions carry
/// `workflow_name == dag_name`, and the DAG tick uses the same two-term basis.
/// So callers pass `dag_name` for a DAG schedule and `workflow_name` for a
/// workflow schedule. The count runs on the schedule's own shard `conn`, so
/// it is shard-local, like the tick's `max_active_runs` check. So
/// `at_capacity` from this basis suppresses `overdue` *exactly* when the tick
/// would deliberately hold `next_run_at` in the past.
///
/// The `schedule_id` disjunct (issue #1160) additively counts a
/// `ctx.continue_as_new_as(...)` (#803) successor. That successor carries this
/// schedule's `schedule_id` under a DIFFERENT `workflow_name`, which a
/// name-only count misses. It is one `COUNT(*)`, so a same-type row matching
/// both clauses is still counted once.
/// See `docs/getting-started/08-dags-and-schedules.md`'s overlap-policy section for
/// the full rationale and the rejected alternative.
///
/// # Errors
///
/// Returns a database error if either count query fails.
pub async fn schedule_running_basis(
    conn: &mut AsyncPgConnection,
    name: &str,
    schedule_id: uuid::Uuid,
) -> HarvestResult<i64> {
    let running: i64 = harvest_workflow_executions::table
        .filter(
            harvest_workflow_executions::workflow_name
                .eq(name)
                .or(harvest_workflow_executions::schedule_id.eq(Some(schedule_id))),
        )
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .count()
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;
    let pending = crate::throttle::pending_throttle_count_for_workflow(conn, name).await?;
    Ok(running.saturating_add(pending))
}

/// Batched form of [`schedule_running_basis`] for many schedules at once.
///
/// One grouped `RUNNING`/`PAUSED` count query plus one grouped
/// pending-throttle query ([`throttle::pending_throttle_counts_for_workflows`]).
/// Both cover every schedule in `schedules`, on **one shard** connection. A
/// loop of `schedule_running_basis` issues two queries *per schedule* instead
/// (Ledger perf pass on `GET /admin/schedules`).
///
/// Returns a map keyed by `schedule_id` rather than by name (issue #1160).
/// With the `schedule_id` disjunct of `schedule_running_basis`, two schedules
/// no longer have independent, name-only bases. So the caller must look up
/// results by the schedule it asked about. A schedule with zero total
/// (same-type + cross-type) running/pending executions is absent from the
/// map. Treat a missing key as `0`, which matches a per-schedule call to
/// `schedule_running_basis`.
///
/// # Errors
///
/// Returns a database error if either grouped count query fails.
pub async fn schedule_running_basis_batch(
    conn: &mut AsyncPgConnection,
    schedules: &[(uuid::Uuid, &str)],
) -> HarvestResult<HashMap<uuid::Uuid, i64>> {
    if schedules.is_empty() {
        return Ok(HashMap::new());
    }
    // Dedupe by schedule id defensively. A duplicate `(id, name)` pair would
    // otherwise double-add the pending-throttle term for that id below.
    // `by_name`/`cross_type_by_schedule` are idempotent under a repeat, but
    // the throttle map is merged with `+=`. No caller passes duplicates today.
    // The contract is cheap to hold unconditionally, not as a caller duty.
    let owner_name: HashMap<uuid::Uuid, &str> =
        schedules.iter().map(|(id, name)| (*id, *name)).collect();
    let ids: Vec<uuid::Uuid> = owner_name.keys().copied().collect();
    let name_set: std::collections::HashSet<&str> = owner_name.values().copied().collect();
    let names: Vec<&str> = name_set.iter().copied().collect();

    // Grouped by (workflow_name, schedule_id): every RUNNING/PAUSED row that
    // matches EITHER this batch's names or its schedule ids, bucketed by its
    // own exact pair. A row lands in one bucket only. So the sum below never
    // double-counts it, even when a bucket's name AND schedule_id both belong
    // to the same schedule in the batch.
    let grouped: Vec<(String, Option<uuid::Uuid>, i64)> = harvest_workflow_executions::table
        .filter(
            harvest_workflow_executions::workflow_name
                .eq_any(&names)
                .or(harvest_workflow_executions::schedule_id.eq_any(&ids)),
        )
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .group_by((
            harvest_workflow_executions::workflow_name,
            harvest_workflow_executions::schedule_id,
        ))
        .select((
            harvest_workflow_executions::workflow_name,
            harvest_workflow_executions::schedule_id,
            diesel::dsl::count_star(),
        ))
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    // Same-type count per name, as in the pre-#1160 batch. It counts every
    // RUNNING/PAUSED execution of that workflow type, manual runs included,
    // whatever schedule_id it carries, if any.
    let mut by_name: HashMap<String, i64> = HashMap::new();
    // Cross-type successor count per schedule id (issue #1160): rows carrying
    // that schedule's `schedule_id` under a DIFFERENT `workflow_name`. Kept
    // separate from `by_name` so the same row is never added to both.
    let mut cross_type_by_schedule: HashMap<uuid::Uuid, i64> = HashMap::new();
    for (row_name, row_schedule_id, count) in &grouped {
        if name_set.contains(row_name.as_str()) {
            *by_name.entry(row_name.clone()).or_insert(0) += count;
        }
        if let Some(sched_id) = row_schedule_id
            && let Some(own_name) = owner_name.get(sched_id)
            && *own_name != row_name.as_str()
        {
            *cross_type_by_schedule.entry(*sched_id).or_insert(0) += count;
        }
    }

    let pending = crate::throttle::pending_throttle_counts_for_workflows(conn, &names).await?;
    let mut basis: HashMap<uuid::Uuid, i64> = HashMap::new();
    for (sched_id, name) in owner_name {
        let total = by_name.get(name).copied().unwrap_or(0)
            + cross_type_by_schedule.get(&sched_id).copied().unwrap_or(0)
            + pending.get(name).copied().unwrap_or(0);
        if total > 0 {
            basis.insert(sched_id, total);
        }
    }
    Ok(basis)
}

/// Pure (DB-free) core of [`resolve_effective_fire_at`]'s calendar-rebasing logic.
///
/// Parameterized on already-loaded calendar exclusions instead of loading
/// them itself. So a caller that resolves many schedules against a shared pool
/// of calendars ([`crate::calendar::load_exclusions_for_calendars`]) loads
/// each distinct calendar's exclusions once. It reuses them for every
/// schedule that references it, rather than re-querying per schedule.
///
/// Kept as a separate function rather than a shared refactor of
/// `resolve_effective_fire_at` so this addition cannot change behavior for
/// that function's existing (single-schedule) callers.
///
/// `excluded` should be the calendar's exclusion dates. An empty slice is
/// correct only when the calendar has no exclusion rows. It is **never** a
/// stand-in for "the load failed". `exclude_weekends` is a pure name
/// check (`calendar_name == "weekends-off"`) independent of `excluded`. So
/// an empty slice does **not** reliably degrade to "no rebasing". A
/// `weekends-off` calendar still rebases a weekend slot on an empty slice
/// (see `resolve_effective_fire_at_pure_rebases_a_weekend_slot_from_the_weekend_flag_alone_even_with_empty_exclusions`
/// below). That can hide a genuinely overdue wedge. A caller whose
/// exclusions load failed must skip this function and fall back to the raw
/// anchor. It must not pass `&[]` instead. See
/// `load_schedule_overdue_aux_by_shard` in `crates/autumn-harvest-plugin/src/api/schedule_create.rs`
/// for the pattern (`Option<HashMap<..>>`, `None` on failure, short-circuits
/// before this function is ever called).
#[must_use]
pub fn resolve_effective_fire_at_pure(
    excluded: &[jiff::civil::Date],
    exclude_weekends: bool,
    skip_policy_db: &str,
    schedule_expr: Option<&str>,
    next_run_at: Option<Timestamp>,
) -> Option<Timestamp> {
    let (Some(slot), Some(expr)) = (next_run_at, schedule_expr) else {
        return None;
    };
    let parsed = parse_schedule_from_expr(expr)?;
    let skip_policy = crate::policy::SkipPolicy::from_db(skip_policy_db);
    let slot_date = crate::calendar::schedule_local_date(slot, Some(&parsed));
    match crate::calendar::apply_skip_policy(slot_date, skip_policy, excluded, exclude_weekends) {
        // `SkipPolicy::Skip` on an excluded day: no adjusted fire to defer to.
        None => None,
        // Not excluded: no rebasing.
        Some(adjusted) if adjusted == slot_date => None,
        // Rebased to a business day: the effective fire is at the adjusted slot.
        Some(adjusted) => Some(crate::calendar::rebase_to_date(
            slot,
            adjusted,
            Some(&parsed),
        )),
    }
}

/// Resolve the calendar-adjusted effective fire time for a schedule's pinned
/// `next_run_at` slot (issue #696).
///
/// Mirrors the tick's own calendar rebasing and feeds
/// [`OverdueInputs::effective_fire_at`].
///
/// Returns:
/// - `Ok(None)` when there is no calendar deferral — no calendar, no pending
///   slot, unparseable cadence, the slot is not calendar-excluded, or the slot is
///   `SkipPolicy::Skip`-suppressed. In all these cases the overdue predicate
///   anchors on the raw `next_run_at`, so behavior is unchanged for every
///   non-calendar schedule and every `SkipPolicy::Skip` schedule.
/// - `Ok(Some(rebased))` when a `run_next_business_day`/`run_prev_business_day`
///   policy has rebased an excluded slot to a different business day. The predicate
///   then anchors grace on that adjusted fire (via `max(next_run_at, ..)`). A
///   schedule the tick holds for a future business-day fire is then not flagged
///   overdue.
///
/// Reuses the **same** `calendar::apply_skip_policy` + [`crate::calendar::rebase_to_date`]
/// helpers the tick uses (`tick_one_workflow_schedule`'s dispatch loop), so there
/// is no second calendar implementation to drift. The calendar's exclusion set is
/// loaded on `conn` (shard-local), keeping the pure predicate DB-free (AC2).
///
/// # Errors
///
/// Returns a database error if loading the calendar's exclusions fails.
pub async fn resolve_effective_fire_at(
    conn: &mut AsyncPgConnection,
    calendar_name: Option<&str>,
    skip_policy_db: &str,
    schedule_expr: Option<&str>,
    next_run_at: Option<Timestamp>,
) -> HarvestResult<Option<Timestamp>> {
    let (Some(cal_name), Some(slot), Some(expr)) = (calendar_name, next_run_at, schedule_expr)
    else {
        return Ok(None);
    };
    if parse_schedule_from_expr(expr).is_none() {
        return Ok(None);
    }
    let excluded = crate::calendar::load_exclusions_for_calendar(conn, cal_name).await?;
    Ok(resolve_effective_fire_at_pure(
        &excluded,
        crate::calendar::calendar_excludes_weekends(cal_name),
        skip_policy_db,
        Some(expr),
        Some(slot),
    ))
}

/// One shard's overdue sampling pass (issue #696).
///
/// Carries the per-schedule verdicts plus the minimum active cadence step on the
/// shard. The worker sampler uses that step to adapt its poll interval. So a
/// sub-30s schedule is still detected within its cadence-grace window.
#[derive(Debug, Clone)]
pub struct OverdueSamplePass {
    /// Per-schedule verdicts (all schedules, including not-overdue ones).
    pub samples: Vec<OverdueSample>,
    /// Minimum `cadence_step` across *active* (not paused / auto-paused /
    /// exhausted, and cadence-bearing) schedules on this shard. `None` when no
    /// active schedule has a cadence (a Manual-only / dormant fleet).
    pub min_cadence_step: Option<Duration>,
}

/// Calendar names for the batched exclusions query, restricted to
/// schedules that would actually reach the lookup.
///
/// Mirrors `resolve_effective_fire_at`'s original per-schedule
/// short-circuit: a calendar name, a pending slot, and a parseable
/// cadence must all be present. Not every calendar name any schedule
/// carries reaches that check.
///
/// A calendar used only by manual or exhausted schedules
/// (`next_run_at = None`), or by schedules with an unparseable cadence,
/// was never queried by the old per-schedule loop. Including such a name
/// here would let a failure on it abort the whole pass, when before it
/// never surfaced.
fn calendar_names_needing_exclusions(schedules: &[HarvestSchedule]) -> Vec<&str> {
    schedules
        .iter()
        .filter(|s| s.next_run_at.is_some())
        .filter_map(|s| {
            let cal_name = s.calendar_name.as_deref()?;
            let expr = s.schedule_expr.as_deref()?;
            parse_schedule_from_expr(expr)?;
            Some(cal_name)
        })
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Compute the overdue verdict for every schedule on one shard, plus the shard's
/// fastest active cadence (issue #696).
///
/// Loads all schedule rows on `conn`. It computes the tick's exact
/// shard-local running basis via the batched [`schedule_running_basis_batch`]
/// (`RUNNING`/`PAUSED` count + #607 pending-throttle backlog). It computes
/// the calendar-adjusted fire time via [`resolve_effective_fire_at_pure`],
/// fed by [`crate::calendar::load_exclusions_for_calendars`]. Each of those
/// is one grouped query for every schedule on the shard, instead of up to
/// three round trips *per schedule row*. The `at_capacity` suppression
/// therefore fires *exactly* when the tick would hold `next_run_at`. The
/// pure [`schedule_overdue`] predicate then runs against `now`. ALL
/// schedules are returned (including paused/exhausted, which resolve to
/// not-overdue) so the sampler can keep the gauge fresh. In the same pass it
/// tracks the minimum cadence of active schedules. This feeds the adaptive
/// sampler interval (issue #696) and is gathered here to avoid a second
/// schedule load.
///
/// This mirrors the batching that `crates/autumn-harvest-plugin/src/api/schedule_create.rs`'s
/// `load_schedule_overdue_aux_by_shard` applies to the same three lookups
/// for `GET /admin/schedules` (issue #696, Ledger perf pass). That
/// investigation named this sampler as the identical N+1 shape on a
/// periodic background pass, not a per-HTTP-request path. It left this as
/// a follow-up. See `docs/performance-schedule-overdue-aux.md`'s "Known
/// limitations". Unlike that endpoint, a failed batch here propagates as
/// an `Err` (via `?`). This matches the function's pre-existing
/// per-schedule error behavior: the old loop's
/// `schedule_running_basis(..).await?` and
/// `resolve_effective_fire_at(..).await?` calls already failed the whole
/// pass on any query error. So batching does not change error semantics.
///
/// # Errors
///
/// Returns a database error if the schedule load, the batched running-basis
/// query, or the batched calendar-exclusions query fails.
pub async fn overdue_schedule_pass(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
) -> HarvestResult<OverdueSamplePass> {
    let schedules: Vec<HarvestSchedule> = harvest_schedules::table
        .select(HarvestSchedule::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    // Batched, once per shard (see the doc comment above). Replaces what
    // used to be up to three DB round trips *per schedule row*. Now exactly
    // two grouped queries cover every schedule on the shard at once.
    let schedule_names: Vec<(uuid::Uuid, &str)> = schedules
        .iter()
        .map(|s| {
            (
                s.id,
                s.dag_name
                    .as_deref()
                    .or(s.workflow_name.as_deref())
                    .unwrap_or(""),
            )
        })
        .collect();
    let basis = schedule_running_basis_batch(conn, &schedule_names).await?;

    let calendar_names = calendar_names_needing_exclusions(&schedules);
    let exclusions = crate::calendar::load_exclusions_for_calendars(conn, &calendar_names).await?;

    let mut samples = Vec::with_capacity(schedules.len());
    let mut min_cadence_step: Option<Duration> = None;
    for s in schedules {
        let (kind, name) = if let Some(dag_name) = s.dag_name {
            ("dag".to_string(), dag_name)
        } else {
            ("workflow".to_string(), s.workflow_name.unwrap_or_default())
        };
        let schedule = s
            .schedule_expr
            .as_deref()
            .and_then(parse_schedule_from_expr);
        // Track the fastest *active* cadence for the adaptive sampler interval.
        // "Active" = not intentionally dormant (paused / auto-paused /
        // exhausted). A fast, currently-healthy schedule must still be sampled
        // near its cadence, because it could wedge right after a pass.
        // Over-inclusion (e.g. a bounded-out-but-not-yet-exhausted fast schedule)
        // only samples slightly faster. That is correctness-safe, never slower.
        if !s.is_paused
            && s.auto_paused_at.is_none()
            && s.exhausted_at.is_none()
            && let Some(anchor) = s.next_run_at
            && let Some(step) = cadence_step(schedule.as_ref(), anchor)
                .and_then(|d| std::time::Duration::try_from(d).ok())
        {
            min_cadence_step = Some(min_cadence_step.map_or(step, |cur| cur.min(step)));
        }
        let jitter = Duration::from_secs(u64::try_from(s.jitter_secs).unwrap_or(0));
        // Shard-local + throttle-aware basis (matches the tick exactly),
        // read from the batch loaded once above instead of a per-schedule
        // query. A missing key means zero total running/pending executions
        // (`schedule_running_basis_batch`'s documented contract).
        let at_capacity = basis.get(&s.id).copied().unwrap_or(0) >= i64::from(s.max_active_runs);
        // Resolve overlap/catchup exactly as the tick does, so the gated
        // at-capacity suppression matches when the tick retains.
        let overlap_policy = OverlapPolicy::from_db(&s.overlap_policy);
        let catchup = crate::policy::CatchupPolicy::from_db(
            s.catchup_policy.as_deref(),
            s.catchup_window_secs,
            s.catchup,
        )
        .is_catchup_enabled();
        // Calendar-adjusted fire time (issue #696): resolves the tick's own
        // calendar rebasing in memory, against the exclusions batch loaded
        // once above. A calendar-deferred future fire is therefore not
        // flagged.
        let effective_fire_at = s.calendar_name.as_deref().and_then(|cal_name| {
            let empty: Vec<jiff::civil::Date> = Vec::new();
            let excluded = exclusions.get(cal_name).unwrap_or(&empty);
            let exclude_weekends = crate::calendar::calendar_excludes_weekends(cal_name);
            resolve_effective_fire_at_pure(
                excluded,
                exclude_weekends,
                &s.skip_policy,
                s.schedule_expr.as_deref(),
                s.next_run_at,
            )
        });
        let verdict = schedule_overdue(&OverdueInputs {
            schedule: schedule.as_ref(),
            next_run_at: s.next_run_at,
            now,
            jitter,
            tick_interval: SCHEDULER_TICK_INTERVAL,
            is_paused: s.is_paused,
            auto_paused_at: s.auto_paused_at,
            exhausted_at: s.exhausted_at,
            end_at: s.end_at,
            max_runs: s.max_runs,
            runs_started: s.runs_started,
            overlap_policy,
            catchup,
            at_capacity,
            effective_fire_at,
        });
        samples.push(OverdueSample {
            kind,
            name,
            overdue: verdict.overdue,
            overdue_by_secs: verdict.overdue_by_secs,
        });
    }
    Ok(OverdueSamplePass {
        samples,
        min_cadence_step,
    })
}

/// Compute the overdue verdict for every schedule on one shard (issue #696).
///
/// Thin wrapper over [`overdue_schedule_pass`] returning only the verdicts, for
/// callers that do not need the adaptive-interval cadence (the DB tests and
/// [`sample_overdue_schedules`]).
///
/// # Errors
///
/// Returns a database error if any schedule or count query fails.
pub async fn overdue_schedule_samples(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
) -> HarvestResult<Vec<OverdueSample>> {
    Ok(overdue_schedule_pass(conn, now).await?.samples)
}

/// Sample the overdue verdict for every schedule on **one shard** and emit the
/// `harvest.schedule.overdue` gauge (issue #696).
///
/// Verdicts are aggregated per `(kind, name)` within the shard before
/// emitting. The pair is overdue if any same-named schedule is overdue. A
/// healthy same-named schedule then cannot mask an overdue one.
///
/// This is a single-shard convenience (used by the DB integration tests). The
/// worker's fleet sampler instead calls [`overdue_schedule_samples`] per shard.
/// It OR-aggregates across **all** shard pools into one `(kind, name)` map
/// before emitting. A same-named schedule can exist on two shards for a while,
/// e.g. after a `default_shard`/router reconfiguration. A per-pool
/// last-write-wins `.set()` then cannot mask it.
///
/// # Errors
///
/// Returns a database error if loading schedules or execution counts fails.
pub async fn sample_overdue_schedules(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
    metrics: &dyn crate::telemetry::MetricsRecorder,
) -> HarvestResult<()> {
    let samples = overdue_schedule_samples(conn, now).await?;
    // Aggregate per (kind, name): overdue if ANY same-key schedule is overdue.
    let mut by_key: std::collections::BTreeMap<(String, String), bool> =
        std::collections::BTreeMap::new();
    for s in samples {
        let entry = by_key.entry((s.kind, s.name)).or_insert(false);
        *entry = *entry || s.overdue;
    }
    for ((kind, name), overdue) in by_key {
        metrics.record_schedule_overdue(&kind, &name, overdue);
    }
    Ok(())
}
