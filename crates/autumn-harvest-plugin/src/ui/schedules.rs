//! Schedule list types, health and filters.

use crate::api::HarvestApiState;
use crate::api::acquire_conn;
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::models::ScheduleDecision;
use autumn_harvest::schema::harvest_schedules;
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use serde::Deserialize;

// ---------------------------------------------------------------------------
// Schedules UI page
// ---------------------------------------------------------------------------

pub(super) const DEFAULT_SCHEDULE_PAGE_SIZE: i64 = 50;

type ShardScheduleResult = (ShardId, Result<Vec<HarvestSchedule>, String>);

#[derive(Debug, Deserialize)]
pub struct ScheduleListParams {
    // `page`/`limit` are `String`, not `i64` — same fix as
    // `WorkerListParams`, `WorkflowListParams` and `DeadLetterListParams`
    // (#1540/#1560/#1588). An `i64`-typed field fails axum's query
    // deserialization on non-numeric text with a bare 400 before this
    // handler ever runs. That discards every other filter already on the
    // URL.
    #[serde(default)]
    pub(super) page: Option<String>,
    #[serde(default)]
    pub(super) limit: Option<String>,
    #[serde(default)]
    pub(super) target: Option<String>,
    /// "Workflow", "Dag", or empty/absent for All.
    #[serde(default)]
    pub(super) kind: Option<String>,
    /// "Paused", "Active", or empty/absent for All.
    #[serde(default)]
    pub(super) paused: Option<String>,
    /// "Unhealthy", "Healthy", or empty/absent for All (issue #951).
    #[serde(default)]
    pub(super) health: Option<String>,
    #[serde(default)]
    pub(super) shard_id: Option<String>,
    // `refresh` is `String`, not `u64` — same fix as `page`/`limit` above
    // (issue #1604), reusing `parse_refresh_query_field` (issue #1630).
    #[serde(default)]
    pub(super) refresh: Option<String>,
    #[serde(default)]
    pub(super) flash: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub(super) struct ScheduleBulkParams {
    #[serde(default)]
    pub(super) target: Option<String>,
    #[serde(default)]
    pub(super) kind: Option<String>,
    #[serde(default)]
    pub(super) paused: Option<String>,
    /// Health filter carried through a bulk action so "pause all matching"
    /// means the same set the operator is looking at (issue #951).
    #[serde(default)]
    pub(super) health: Option<String>,
    #[serde(default)]
    pub(super) shard_id: Option<String>,
    /// The filtered list-page path to redirect back to after the action,
    /// including an unresolved invalid value's raw text. Without it, the
    /// redirect always lands on a bare, unfiltered `schedules?flash=…`
    /// (#1437). See `schedule_bulk_redirect_to`.
    #[serde(default)]
    pub(super) return_to: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum ScheduleKindFilter {
    #[default]
    All,
    Workflow,
    Dag,
}

impl ScheduleKindFilter {
    pub(super) fn parse(raw: &str) -> Result<Self, AutumnError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" => Ok(Self::All),
            "workflow" => Ok(Self::Workflow),
            "dag" => Ok(Self::Dag),
            other => Err(AutumnError::bad_request_msg(format!(
                "unknown kind '{other}'; expected Workflow, Dag, or empty"
            ))),
        }
    }

    pub(super) const fn as_label(self) -> &'static str {
        match self {
            Self::All => "",
            Self::Workflow => "Workflow",
            Self::Dag => "Dag",
        }
    }
}

/// Which of the self-inflicted unhealthy states a schedule is currently in
/// (issue #951 AC3).
///
/// These states answer the operator's 3 a.m. question at a glance: "did the
/// nightly billing schedule fire, and if not, why not?"
///
/// A schedule that is *not* firing is almost always in one of them. It is
/// paused, auto-paused after repeated failures (#360), or exhausted against
/// its `end_at` or run budget (#478). Or it is silently dropping missed
/// slots under its catchup policy (#484). Anything else reads as one calm row.
// The four flags are independent booleans, not a state enum. A schedule can
// be paused *and* exhausted *and* dropping catchup slots at once, and an
// operator needs to see all of them.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ScheduleHealth {
    /// The schedule is paused (operator pause, or the auto-pause below).
    pub(super) paused: bool,
    /// The pause was applied automatically after `consecutive_failure_limit`
    /// failures (#360) — a louder signal than a hand pause.
    pub(super) auto_paused: bool,
    /// `end_at` or the `max_runs` budget has been reached (#478); the schedule
    /// will never fire again.
    pub(super) exhausted: bool,
    /// The most recent recovery tick dropped missed slots (#484) — runs the
    /// operator expected that never happened.
    pub(super) catchup_dropped: bool,
}

impl ScheduleHealth {
    pub(super) const fn is_healthy(self) -> bool {
        !(self.paused || self.auto_paused || self.exhausted || self.catchup_dropped)
    }

    /// Sort rank: `0` for unhealthy, `1` for healthy. Unhealthy schedules
    /// float to the top of the list (AC3). Healthy rows keep their existing
    /// `next_run_at`-ascending order among themselves.
    const fn rank(self) -> u8 {
        if self.is_healthy() { 1 } else { 0 }
    }
}

/// Whether a schedule is currently held back from firing, and so is offered
/// **Resume** rather than **Pause**.
///
/// The scheduler's auto-pause (#360) sets `auto_paused_at` and deliberately
/// does **not** set `is_paused`. So a row can be non-firing with
/// `is_paused = false`. Keying the row actions on `is_paused` alone would show
/// an "Auto-paused" badge next to a Pause button. The operator would then have
/// no way to restore firing from this page.
/// `POST /admin/schedules/{id}/resume` treats
/// `is_paused = true OR auto_paused_at IS NOT NULL` as resumable; this mirrors it.
pub(super) const fn schedule_is_resumable(row: &HarvestSchedule) -> bool {
    row.is_paused || row.auto_paused_at.is_some()
}

/// Whether the scheduler hashes jitter against the row's own `next_run_at`.
///
/// Two cases break this (issue #1568). A calendar can rebase an excluded slot
/// to a business day first. The `MostRecent` and `Window` catchup policies can
/// pick a later slot first. The row holds neither the calendar exclusions nor
/// the catchup slot selection, so it cannot show either result.
/// `SkipAll` and `Unbounded` both fire `next_run_at` first. An unknown policy
/// string uses the legacy `catchup` bool, so it is one of those two.
fn scheduler_slot_is_raw(row: &HarvestSchedule) -> bool {
    use autumn_harvest::policy::CatchupPolicy;

    row.calendar_name.is_none()
        && matches!(
            CatchupPolicy::from_db(
                row.catchup_policy.as_deref(),
                row.catchup_window_secs,
                row.catchup,
            ),
            CatchupPolicy::SkipAll | CatchupPolicy::Unbounded
        )
}

/// Whether a schedule has run out of budget or passed its cutoff, whether or
/// not a scheduler tick has got round to stamping `exhausted_at`.
///
/// `exhausted_at` is written *asynchronously* by the tick that observes the
/// bound. A tick that dies first leaves a row that is already terminal —
/// `runs_started >= max_runs`, or `now >= end_at` — with the column still NULL.
/// The engine never trusts the column alone. `schedule_backfill_inner` and
/// `trigger_schedule_now` both reject on `exhausted_at.is_some() ||
/// live_end_at_exceeded || live_budget_exhausted`. The scheduler's own
/// `schedule_overdue` derives the same thing from the raw fields for exactly
/// this reason. Reading the column alone here would render such a row as a
/// calm `Active` schedule. It would leave it out of `health=Unhealthy` and
/// sort it *below* the unhealthy rows. Yet this page's own preview for it
/// correctly reports no upcoming fire times.
///
/// `max_runs = 0` is **unlimited**, not "spent": the `max > 0` guard is the
/// engine's convention at every bound check (and is pinned by
/// `backfill_max_runs_zero_is_treated_as_unlimited`).
///
/// This check judges the `end_at` bound against the jitter-adjusted pending
/// fire time, not the raw slot (issue #1293). The scheduler's own secondary
/// `end_at` guard in `scheduler.rs` rejects a fire whose `effective_fire_time`
/// is at or past `end_at`. It rejects the fire even when the raw slot is
/// still before `end_at`. Reading the raw slot here would call such a row
/// healthy until a tick happens to stamp `exhausted_at`.
///
/// When [`scheduler_slot_is_raw`] is false, this check judges the raw slot
/// instead (issue #1568). A raw slot before `end_at` is then never reported
/// as exhausted, even if the scheduler later stops it.
pub(super) fn schedule_is_bounded_out(row: &HarvestSchedule, now: Timestamp) -> bool {
    if row.exhausted_at.is_some() {
        return true;
    }
    if row
        .max_runs
        .is_some_and(|max| max > 0 && row.runs_started >= max)
    {
        return true;
    }
    // The `end_at` bound is about the **pending slot**, not the wall clock.
    // `schedule_overdue` tests `next_run_at >= end_at`, and the tick refuses a
    // fire whose `effective_fire_time >= end_at`. Comparing `now` instead is
    // wrong in both directions. A schedule whose next slot is past the cutoff
    // never fires again, even while the clock is short of it. `now` would
    // call it healthy. After downtime, an overdue slot from *before* the
    // cutoff is still legal and runs once the clock has passed it. `now`
    // would call it exhausted. Fall back to the wall clock only when there
    // is no pending slot to judge.
    //
    // `effective_fire_time` returns `None` for `jitter_secs <= 0`, so an
    // unjittered schedule falls back to the raw slot below. It also falls back
    // to the raw slot when the scheduler may hash a different slot (#1568).
    let pending = scheduler_slot_is_raw(row)
        .then(|| crate::api::effective_fire_time(row.id, row.next_run_at, row.jitter_secs))
        .flatten()
        .or(row.next_run_at);
    row.end_at
        .is_some_and(|end_at| pending.map_or(now >= end_at, |t| t >= end_at))
}

/// Derive a row's health flags. Pure: every badge, sort and summary decision on
/// the page goes through this one function, so they can never disagree.
///
/// `now` is a parameter rather than read inside so the bounded-out branch is
/// testable without sleeping.
pub(super) fn schedule_health_at(row: &HarvestSchedule, now: Timestamp) -> ScheduleHealth {
    ScheduleHealth {
        paused: row.is_paused,
        auto_paused: row.auto_paused_at.is_some(),
        exhausted: schedule_is_bounded_out(row, now),
        catchup_dropped: row.last_catchup_dropped > 0,
    }
}

/// [`schedule_health_at`] anchored to the current instant.
pub(super) fn schedule_health(row: &HarvestSchedule) -> ScheduleHealth {
    schedule_health_at(row, Timestamp::now())
}

/// Filter the list by health (issue #951 AC3): "show me only what is wrong".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum ScheduleHealthFilter {
    #[default]
    All,
    Unhealthy,
    Healthy,
}

impl ScheduleHealthFilter {
    pub(super) fn parse(raw: &str) -> Result<Self, AutumnError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" => Ok(Self::All),
            "unhealthy" => Ok(Self::Unhealthy),
            "healthy" => Ok(Self::Healthy),
            other => Err(AutumnError::bad_request_msg(format!(
                "unknown health '{other}'; expected Unhealthy, Healthy, or empty"
            ))),
        }
    }

    pub(super) const fn as_label(self) -> &'static str {
        match self {
            Self::All => "",
            Self::Unhealthy => "Unhealthy",
            Self::Healthy => "Healthy",
        }
    }

    fn matches(self, row: &HarvestSchedule) -> bool {
        match self {
            Self::All => true,
            Self::Unhealthy => !schedule_health(row).is_healthy(),
            Self::Healthy => schedule_health(row).is_healthy(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum SchedulePausedFilter {
    #[default]
    All,
    Paused,
    Active,
}

impl SchedulePausedFilter {
    pub(super) fn parse(raw: &str) -> Result<Self, AutumnError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" => Ok(Self::All),
            "paused" => Ok(Self::Paused),
            "active" => Ok(Self::Active),
            other => Err(AutumnError::bad_request_msg(format!(
                "unknown paused value '{other}'; expected Paused, Active, or empty"
            ))),
        }
    }

    pub(super) const fn as_label(self) -> &'static str {
        match self {
            Self::All => "",
            Self::Paused => "Paused",
            Self::Active => "Active",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct ScheduleUiFilters {
    pub(super) target: Option<String>,
    pub(super) kind: ScheduleKindFilter,
    pub(super) paused: SchedulePausedFilter,
    pub(super) health: ScheduleHealthFilter,
    pub(super) shard_id: Option<i32>,
}

impl ScheduleUiFilters {
    pub(super) fn matches(&self, shard_id: ShardId, row: &HarvestSchedule) -> bool {
        let name = row
            .workflow_name
            .as_deref()
            .or(row.dag_name.as_deref())
            .unwrap_or("");

        if !self
            .target
            .as_deref()
            .is_none_or(|t| name.to_lowercase().contains(&t.to_lowercase()))
        {
            return false;
        }
        match self.kind {
            ScheduleKindFilter::Workflow if row.workflow_name.is_none() => return false,
            ScheduleKindFilter::Dag if row.dag_name.is_none() => return false,
            _ => {}
        }
        match self.paused {
            SchedulePausedFilter::Paused if !row.is_paused => return false,
            SchedulePausedFilter::Active if row.is_paused => return false,
            _ => {}
        }
        if self.shard_id.is_some_and(|sid| shard_id.as_i32() != sid) {
            return false;
        }
        if !self.health.matches(row) {
            return false;
        }
        true
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.target.is_none()
            && matches!(self.kind, ScheduleKindFilter::All)
            && matches!(self.paused, SchedulePausedFilter::All)
            && matches!(self.health, ScheduleHealthFilter::All)
            && self.shard_id.is_none()
    }
}

/// Raw text and validation errors for the Schedules page's `kind`, `paused`,
/// `health`, and `shard_id` filters. Carried alongside `ScheduleUiFilters`,
/// which holds only the successfully parsed values. Same `(parsed,
/// raw_display, error)` contract, and the same reason for existing, as
/// `DeadLetterUiFilterRaw` on the DLQ page.
#[derive(Debug, Clone, Default)]
pub(super) struct ScheduleUiFilterRaw {
    pub(super) kind: String,
    pub(super) kind_error: Option<String>,
    pub(super) paused: String,
    pub(super) paused_error: Option<String>,
    pub(super) health: String,
    pub(super) health_error: Option<String>,
    pub(super) shard_id: String,
    pub(super) shard_id_error: Option<String>,
}

/// Parses the Schedules page's `kind` filter from a raw query-string value.
/// Returns `(parsed, raw_display, error)`. On success `error` is `None`.
/// On an unrecognized value `parsed` is `ScheduleKindFilter::All`, so the
/// filter is not applied, and `error` carries a message to render next to
/// the field.
///
/// Issue: `list_schedules_ui` used to `?`-propagate `ScheduleKindFilter::
/// parse`'s `Result` directly. A bad value aborted the whole page with a
/// bare 400. That happened before the filter form, the table, or the
/// operator's other filters ever rendered. It is the exact page-abort
/// defect already fixed on this page's three sibling list pages: Workflows
/// #1333, Workers #1378, Dead-Letters #1420. It is the one page those PRs
/// never reached.
pub(super) fn parse_schedule_kind_filter(
    raw: Option<&str>,
) -> (ScheduleKindFilter, String, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (ScheduleKindFilter::All, String::new(), None);
    };
    match trimmed.to_ascii_lowercase().as_str() {
        "workflow" => (ScheduleKindFilter::Workflow, trimmed.to_string(), None),
        "dag" => (ScheduleKindFilter::Dag, trimmed.to_string(), None),
        other => (
            ScheduleKindFilter::All,
            trimmed.to_string(),
            Some(format!(
                "Unknown kind '{other}'; expected Workflow, Dag, or empty. Filter not applied."
            )),
        ),
    }
}

/// Parses the Schedules page's `paused` filter. Same contract and same fix
/// as [`parse_schedule_kind_filter`].
pub(super) fn parse_schedule_paused_filter(
    raw: Option<&str>,
) -> (SchedulePausedFilter, String, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (SchedulePausedFilter::All, String::new(), None);
    };
    match trimmed.to_ascii_lowercase().as_str() {
        "paused" => (SchedulePausedFilter::Paused, trimmed.to_string(), None),
        "active" => (SchedulePausedFilter::Active, trimmed.to_string(), None),
        other => (
            SchedulePausedFilter::All,
            trimmed.to_string(),
            Some(format!(
                "Unknown paused value '{other}'; expected Paused, Active, or empty. Filter not applied."
            )),
        ),
    }
}

/// Parses the Schedules page's `health` filter. Same contract and same fix
/// as [`parse_schedule_kind_filter`].
pub(super) fn parse_schedule_health_filter(
    raw: Option<&str>,
) -> (ScheduleHealthFilter, String, Option<String>) {
    let Some(trimmed) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return (ScheduleHealthFilter::All, String::new(), None);
    };
    match trimmed.to_ascii_lowercase().as_str() {
        "unhealthy" => (ScheduleHealthFilter::Unhealthy, trimmed.to_string(), None),
        "healthy" => (ScheduleHealthFilter::Healthy, trimmed.to_string(), None),
        other => (
            ScheduleHealthFilter::All,
            trimmed.to_string(),
            Some(format!(
                "Unknown health '{other}'; expected Unhealthy, Healthy, or empty. Filter not applied."
            )),
        ),
    }
}

pub(super) async fn load_schedules_from_shards_ui(
    api_state: &HarvestApiState,
) -> Vec<ShardScheduleResult> {
    let pool = match api_state.storage_pool() {
        Ok(p) => p,
        Err(e) => {
            return vec![(ShardId::UNENCODED, Err(e.to_string()))];
        }
    };

    let futs: Vec<_> = pool
        .iter_shards()
        .map(|(shard_id, shard_pool)| async move {
            let result = async {
                let mut conn = acquire_conn(shard_pool).await.map_err(|e| e.to_string())?;
                harvest_schedules::table
                    .order(harvest_schedules::next_run_at.asc())
                    .select(HarvestSchedule::as_select())
                    .load(&mut conn)
                    .await
                    .map_err(|e| e.to_string())
            }
            .await;
            (shard_id, result)
        })
        .collect();

    futures::future::join_all(futs).await
}

pub(super) async fn load_recent_decisions(
    api_state: &HarvestApiState,
    schedule_ids: &[uuid::Uuid],
) -> std::collections::HashMap<uuid::Uuid, Vec<ScheduleDecision>> {
    use autumn_harvest::schema::harvest_schedule_decisions::dsl;

    if schedule_ids.is_empty() {
        return std::collections::HashMap::new();
    }
    let Ok(pool) = api_state.storage_pool() else {
        return std::collections::HashMap::new();
    };

    let mut all_rows: Vec<ScheduleDecision> = Vec::new();

    for (_shard, shard_pool) in pool.iter_shards() {
        let Ok(mut conn) = acquire_conn(shard_pool).await else {
            continue;
        };
        let mut rows: Vec<ScheduleDecision> = dsl::harvest_schedule_decisions
            .filter(dsl::schedule_id.eq_any(schedule_ids))
            .select(ScheduleDecision::as_select())
            .load(&mut conn)
            .await
            .unwrap_or_default();

        all_rows.append(&mut rows);
    }

    let mut map: std::collections::HashMap<uuid::Uuid, Vec<ScheduleDecision>> =
        std::collections::HashMap::new();

    for row in all_rows {
        if let Some(sched_id) = row.schedule_id {
            map.entry(sched_id).or_default().push(row);
        }
    }

    for decisions in map.values_mut() {
        decisions.sort_by(|a, b| {
            b.occurred_at
                .cmp(&a.occurred_at)
                .then_with(|| b.id.cmp(&a.id))
        });
        decisions.truncate(10);
    }

    map
}

/// Order the schedules list: unhealthy first (issue #951 AC3), then the
/// pre-existing `next_run_at`-ascending / name / id order.
///
/// The health rank is a *prefix* on the existing comparator, not a
/// replacement. Healthy rows keep exactly the relative order they had
/// before this page grew a health column.
pub(super) fn sort_schedule_rows(rows: &mut [(ShardId, HarvestSchedule)]) {
    rows.sort_by(|(_, a), (_, b)| {
        schedule_health(a)
            .rank()
            .cmp(&schedule_health(b).rank())
            .then_with(|| match (a.next_run_at, b.next_run_at) {
                (Some(a_ts), Some(b_ts)) => a_ts.cmp(&b_ts),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => {
                    let a_name = a
                        .workflow_name
                        .as_deref()
                        .or(a.dag_name.as_deref())
                        .unwrap_or("");
                    let b_name = b
                        .workflow_name
                        .as_deref()
                        .or(b.dag_name.as_deref())
                        .unwrap_or("");
                    a_name.cmp(b_name)
                }
            })
            .then_with(|| a.id.cmp(&b.id))
    });
}
