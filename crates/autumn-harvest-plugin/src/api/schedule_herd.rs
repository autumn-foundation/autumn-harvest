//! The schedule herd report route.

use super::schedule_preview::parse_from_param;
use super::schedules::{effective_fire_time, schedule_remaining_runs};
use super::shard_loads::load_schedules_from_shards;
use super::state::HarvestApiState;
use crate::shard_fanout::{FanoutRows, FanoutStatus, UnavailableShard};
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::policy::Schedule;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Query;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

// ── Schedule herd forecast ────────────────────────────────────────────────────

/// The longest window of `GET /admin/schedules/herd`, in hours: 31 days.
const HERD_MAX_HOURS: u32 = 744;

/// The widest bucket of `GET /admin/schedules/herd`, in seconds: one day.
const HERD_MAX_BUCKET_SECS: u64 = 86_400;

/// The most spots that one `GET /admin/schedules/herd` response lists.
const HERD_MAX_LIMIT: usize = 500;

/// Query parameters for `GET /admin/schedules/herd`.
#[derive(Debug, Deserialize)]
pub(super) struct ScheduleHerdQuery {
    /// RFC 3339 UTC start of the window. Defaults to now.
    #[serde(default)]
    from: Option<String>,
    /// The length of the window in hours. Defaults to 24, at most 744.
    #[serde(default = "default_herd_hours")]
    hours: u32,
    /// The bucket width in seconds. Defaults to 60, at most 86400.
    #[serde(default = "default_herd_bucket_secs")]
    bucket_secs: u64,
    /// The fewest schedules that make a herd. Defaults to 2.
    #[serde(default = "default_min_herd")]
    min_herd: usize,
    /// The most spots to list. Defaults to 50, at most 500.
    #[serde(default = "default_herd_limit")]
    limit: usize,
}

const fn default_herd_hours() -> u32 {
    24
}

const fn default_herd_bucket_secs() -> u64 {
    60
}

const fn default_min_herd() -> usize {
    2
}

const fn default_herd_limit() -> usize {
    50
}

/// One schedule in a herd report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HerdScheduleRef {
    /// The schedule row id.
    pub id: uuid::Uuid,
    /// The DAG name or the workflow name of the schedule.
    pub name: String,
}

/// One bucket in which several schedules start runs together.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HerdSpotEntry {
    /// The start of the bucket.
    pub at: jiff::Timestamp,
    /// The number of distinct schedules in the bucket.
    pub size: usize,
    /// The schedules in the bucket.
    pub schedules: Vec<HerdScheduleRef>,
}

/// A schedule ranked by the number of spots that include it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HerdOffender {
    /// The schedule row id.
    pub id: uuid::Uuid,
    /// The DAG name or the workflow name of the schedule.
    pub name: String,
    /// The number of spots that include the schedule.
    pub spots: usize,
    /// The jitter window of the schedule. A larger one spreads its runs.
    pub jitter_secs: i64,
}

/// The body of `GET /admin/schedules/herd`.
#[derive(Debug, Clone, Serialize)]
pub struct ScheduleHerdReport {
    /// The start of the window.
    pub from: jiff::Timestamp,
    /// The end of the window. It is not included.
    pub until: jiff::Timestamp,
    /// The bucket width in seconds.
    pub bucket_secs: u64,
    /// The fewest schedules that make a herd.
    pub min_herd: usize,
    /// The number of runs that start inside the window, over every active
    /// schedule. A start is the slot plus its jitter.
    pub fires: usize,
    /// The number of spots before `limit` applies.
    pub spot_count: usize,
    /// The largest spots first, at most `limit` of them.
    pub spots: Vec<HerdSpotEntry>,
    /// Every schedule in a spot, the one in the most spots first.
    pub offenders: Vec<HerdOffender>,
    /// Interval schedules. Their fire times depend on their last run.
    pub unanchored: Vec<HerdScheduleRef>,
    /// Paused, exhausted and unparsable schedules. The scheduler fires none.
    pub inactive: Vec<HerdScheduleRef>,
    /// Schedules that fire so often that the forecast stopped reading them.
    ///
    /// It also lists a budgeted schedule with too many slots before the
    /// window, or with an overdue `next_run_at`. Its budget at the window is
    /// unknown, so it is not forecast. So is a schedule whose jitter carries a
    /// run past its next slot.
    pub truncated: Vec<HerdScheduleRef>,
    /// `complete`, or `partial` when a shard did not answer.
    pub status: FanoutStatus,
    /// The shards that did not answer.
    pub unavailable_shards: Vec<UnavailableShard>,
}

/// The name of a schedule row: its DAG name, else its workflow name.
fn herd_schedule_ref(row: &HarvestSchedule) -> HerdScheduleRef {
    HerdScheduleRef {
        id: row.id,
        name: row
            .dag_name
            .as_deref()
            .or(row.workflow_name.as_deref())
            .unwrap_or("")
            .to_string(),
    }
}

/// The most slots that one schedule walks before the herd window opens.
const HERD_MAX_SLOTS_BEFORE: i32 = 100_000;

/// The slots of `schedule` from `next_run_at` up to `from`, at most `cap`.
///
/// The scheduler spends a run of the budget on each of these slots before the
/// window opens. With no `next_run_at`, or one at or after `from`, it is 0.
///
/// Returns `None` when the walk reaches [`HERD_MAX_SLOTS_BEFORE`] first. The
/// budget at the window is then unknown, so the caller does not forecast it.
fn slots_before(
    schedule: &Schedule,
    next_run_at: Option<jiff::Timestamp>,
    from: jiff::Timestamp,
    cap: i32,
) -> Option<i32> {
    let Some(first) = next_run_at.filter(|&first| first < from) else {
        return Some(0);
    };
    let walker = autumn_harvest::schedule_plan::SlotWalker::new(schedule);
    let mut count = 1;
    let mut cursor = first;
    while count < cap {
        if count >= HERD_MAX_SLOTS_BEFORE {
            return None;
        }
        match walker.next_after(cursor).filter(|&slot| slot < from) {
            Some(slot) => {
                count += 1;
                cursor = slot;
            }
            None => break,
        }
    }
    Some(count.min(cap))
}

/// The schedules to forecast, with the run budget each one has at `from`.
///
/// Each budget drops by the slots before the window. A `None` budget means no
/// run limit. Two kinds of budgeted schedule go into the third list and are
/// not forecast, because their budget at the window is unknown:
///
/// - one whose walk before the window is too long to project;
/// - one whose `next_run_at` is before `now`. Its catch-up policy decides how
///   many missed slots spend a run, and the scheduler applies it on its next
///   tick.
///
/// A schedule whose jitter can carry a run past its next slot also goes into
/// the third list, with or without a budget. Its catch-up policy then decides
/// which later slots run.
#[allow(clippy::type_complexity)]
fn project_herd_budgets(
    candidates: Vec<(&HarvestSchedule, Schedule)>,
    now: jiff::Timestamp,
    from: jiff::Timestamp,
    until: jiff::Timestamp,
) -> (
    Vec<(&HarvestSchedule, Schedule)>,
    Vec<Option<i32>>,
    Vec<HerdScheduleRef>,
) {
    let mut active = Vec::new();
    let mut budgets = Vec::new();
    let mut unprojected = Vec::new();
    for (row, schedule) in candidates {
        if jitter_crosses_a_slot(row, &schedule, from, until) {
            unprojected.push(herd_schedule_ref(row));
            continue;
        }
        let budget = schedule_remaining_runs(row.max_runs, row.runs_started);
        let overdue = row.next_run_at.is_some_and(|next| next < now);
        let projected = budget.map_or(Some(None), |left| {
            if overdue {
                return None;
            }
            slots_before(&schedule, row.next_run_at, from, left).map(|spent| Some(left - spent))
        });
        if let Some(budget) = projected {
            budgets.push(budget);
            active.push((row, schedule));
        } else {
            unprojected.push(herd_schedule_ref(row));
        }
    }
    (active, budgets, unprojected)
}

/// `true` when the jitter of `row` carries one of its runs to or past its next
/// slot, between `from` and `until`.
///
/// The scheduler waits for the jittered start of a slot before it moves on.
/// Its catch-up policy then decides which of the passed slots run. The walk
/// stops after [`autumn_harvest::schedule_herd::MAX_FIRES_PER_SCHEDULE`] slots.
fn jitter_crosses_a_slot(
    row: &HarvestSchedule,
    schedule: &Schedule,
    from: jiff::Timestamp,
    until: jiff::Timestamp,
) -> bool {
    if row.jitter_secs <= 0 {
        return false;
    }
    let walker = autumn_harvest::schedule_plan::SlotWalker::new(schedule);
    let before = from
        .checked_sub(jiff::SignedDuration::from_secs(1))
        .unwrap_or(from);
    let mut slot = match walker.next_after(before) {
        Some(slot) if slot < until => slot,
        _ => return false,
    };
    for _ in 0..autumn_harvest::schedule_herd::MAX_FIRES_PER_SCHEDULE {
        let Some(next) = walker.next_after(slot) else {
            return false;
        };
        let start = effective_fire_time(row.id, Some(slot), row.jitter_secs).unwrap_or(slot);
        if start >= next {
            return true;
        }
        if next >= until {
            return false;
        }
        slot = next;
    }
    false
}

/// The lookback of a herd walk and the time at which the walk starts.
///
/// A slot up to one jitter window before `from` can still start inside the
/// window. So the walk looks back by the widest jitter of `candidates`.
fn herd_lookback(
    candidates: &[(&HarvestSchedule, Schedule)],
    from: jiff::Timestamp,
) -> (std::time::Duration, jiff::Timestamp) {
    let widest = candidates
        .iter()
        .map(|(row, _)| row.jitter_secs.max(0).cast_unsigned())
        .max()
        .unwrap_or(0);
    let lookback = std::time::Duration::from_secs(widest);
    let walk_from = jiff::SignedDuration::try_from(lookback)
        .ok()
        .and_then(|back| from.checked_sub(back).ok())
        .unwrap_or(from);
    (lookback, walk_from)
}

/// Split `rows` into the schedules that the scheduler fires and the rest.
///
/// A paused, an auto-paused, an exhausted, a manual and an unparsable schedule
/// never fires, so it goes into the second list.
fn partition_herd_rows(
    rows: &[HarvestSchedule],
) -> (Vec<(&HarvestSchedule, Schedule)>, Vec<HerdScheduleRef>) {
    use autumn_harvest::scheduler::parse_schedule_from_expr_pub;

    let mut active = Vec::new();
    let mut inactive = Vec::new();
    for row in rows {
        let stopped = row.is_paused
            || row.auto_paused_at.is_some()
            || row.exhausted_at.is_some()
            || schedule_remaining_runs(row.max_runs, row.runs_started) == Some(0);
        let parsed = row
            .schedule_expr
            .as_deref()
            .and_then(parse_schedule_from_expr_pub);
        match parsed {
            Some(schedule) if !stopped && !matches!(schedule, Schedule::Manual) => {
                active.push((row, schedule));
            }
            _ => inactive.push(herd_schedule_ref(row)),
        }
    }
    (active, inactive)
}

/// Build the herd report of `rows`. It reads no database.
///
/// The scheduler skips a paused, an auto-paused and an exhausted schedule, so
/// the report lists them as inactive. Each fire moves by the jitter offset of
/// its schedule, as in [`effective_fire_time`]. A schedule stops at its
/// `end_at` and at the end of its run budget. Calendar exclusions are not
/// applied.
pub fn build_herd_report(
    rows: &[HarvestSchedule],
    now: jiff::Timestamp,
    from: jiff::Timestamp,
    hours: u32,
    bucket_secs: u64,
    min_herd: usize,
    limit: usize,
) -> ScheduleHerdReport {
    use autumn_harvest::schedule_herd::{Fire, forecast_shifted};

    let hours = hours.clamp(1, HERD_MAX_HOURS);
    let bucket_secs = bucket_secs.clamp(1, HERD_MAX_BUCKET_SECS);
    let min_herd = min_herd.max(2);
    let limit = limit.clamp(1, HERD_MAX_LIMIT);
    let until = from + jiff::SignedDuration::from_hours(i64::from(hours));

    let (candidates, inactive) = partition_herd_rows(rows);
    let (lookback, walk_from) = herd_lookback(&candidates, from);
    let (active, mut budgets, unprojected) =
        project_herd_budgets(candidates, now, walk_from, until);

    // The forecast keys each schedule by its row id, so two rows with one
    // name stay two schedules.
    let keys: Vec<String> = active.iter().map(|(row, _)| row.id.to_string()).collect();
    let pairs: Vec<(&str, &Schedule)> = keys
        .iter()
        .zip(&active)
        .map(|(key, (_, schedule))| (key.as_str(), schedule))
        .collect();
    let forecast = forecast_shifted(
        &pairs,
        from,
        until,
        std::time::Duration::from_secs(bucket_secs),
        min_herd,
        lookback,
        |index, slot| {
            let row = active[index].0;
            // The lookback can reach slots that the scheduler already
            // processed. It dispatches from `next_run_at` on, so an earlier
            // slot neither runs nor spends the budget.
            if row.next_run_at.is_some_and(|next| slot < next) {
                return Fire::Skip;
            }
            // The scheduler exhausts a schedule at its last run, and at the
            // first slot whose slot time or jittered time reaches `end_at`.
            let fire = effective_fire_time(row.id, Some(slot), row.jitter_secs).unwrap_or(slot);
            let ended = row.end_at.is_some_and(|end| slot >= end || fire >= end);
            if ended || budgets[index] == Some(0) {
                return Fire::Stop;
            }
            if let Some(left) = budgets[index].as_mut() {
                *left -= 1;
            }
            Fire::Start(fire)
        },
    );

    let by_key: HashMap<&str, &HarvestSchedule> = keys
        .iter()
        .zip(&active)
        .map(|(key, (row, _))| (key.as_str(), *row))
        .collect();
    let refs = |names: &[String]| -> Vec<HerdScheduleRef> {
        names
            .iter()
            .filter_map(|key| by_key.get(key.as_str()).map(|row| herd_schedule_ref(row)))
            .collect()
    };
    let offenders = forecast
        .offenders()
        .into_iter()
        .filter_map(|(key, spots)| {
            let row = by_key.get(key.as_str())?;
            let named = herd_schedule_ref(row);
            Some(HerdOffender {
                id: named.id,
                name: named.name,
                spots,
                jitter_secs: row.jitter_secs,
            })
        })
        .collect();
    let spots = forecast
        .spots
        .iter()
        .take(limit)
        .map(|spot| HerdSpotEntry {
            at: spot.at,
            size: spot.size(),
            schedules: refs(&spot.schedules),
        })
        .collect();

    ScheduleHerdReport {
        from,
        until,
        bucket_secs,
        min_herd,
        fires: forecast.fires,
        spot_count: forecast.spots.len(),
        spots,
        offenders,
        unanchored: refs(&forecast.unanchored),
        inactive,
        truncated: refs(&forecast.truncated)
            .into_iter()
            .chain(unprojected)
            .collect(),
        status: FanoutStatus::Complete,
        unavailable_shards: Vec::new(),
    }
}

/// `GET /admin/schedules/herd` — the moments when many schedules fire together.
///
/// Read-only. It loads every schedule row and writes nothing. A shard that does
/// not answer makes the report partial, as on `GET /admin/schedules`.
pub(super) async fn schedule_herd_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Query(params): Query<ScheduleHerdQuery>,
) -> Result<Json<ScheduleHerdReport>, AutumnError> {
    let from = parse_from_param(params.from.as_deref()).map_err(AutumnError::bad_request_msg)?;
    let FanoutRows {
        rows,
        status,
        unavailable_shards,
    } = load_schedules_from_shards(&api_state).await?;
    // The forecast is CPU work with no await point. Run it on the blocking
    // pool, so a large window does not stall the async worker of other tasks.
    let mut report = tokio::task::spawn_blocking(move || {
        build_herd_report(
            &rows,
            jiff::Timestamp::now(),
            from,
            params.hours,
            params.bucket_secs,
            params.min_herd,
            params.limit,
        )
    })
    .await
    .map_err(AutumnError::internal_server_error)?;
    report.status = status;
    report.unavailable_shards = unavailable_shards;
    Ok(Json(report))
}
