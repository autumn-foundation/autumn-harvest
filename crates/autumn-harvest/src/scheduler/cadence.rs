//! The stored form, the slot walker and the next fire time of a schedule.

use jiff::Timestamp;

use crate::policy::Schedule;

/// Return the stored form of `schedule`.
///
/// `validate_schedule` rejects a fractional period, so `as_secs` loses nothing
/// (issue #1967).
pub(super) fn schedule_expr(schedule: Option<&Schedule>) -> Option<String> {
    match schedule {
        Some(Schedule::Cron(expr)) => Some(format!("cron:{expr}")),
        Some(Schedule::CronInTimezone { expr, tz }) => Some(format!("cron_tz:{tz}:{expr}")),
        Some(Schedule::Interval(interval)) => Some(format!("interval:{}", interval.as_secs())),
        Some(Schedule::Manual) => Some("manual".to_string()),
        None => None,
    }
}

/// Prepare `schedule` for a walk of many slots. `None` never fires.
pub(super) fn slot_walker(schedule: Option<&Schedule>) -> Option<crate::schedule_plan::SlotWalker> {
    schedule.map(crate::schedule_plan::SlotWalker::new)
}

pub(super) fn next_run_after(
    schedule: Option<&Schedule>,
    reference: Timestamp,
) -> Option<Timestamp> {
    schedule.and_then(|schedule| crate::schedule_plan::next_fire_after(schedule, reference))
}

// ── Overdue-schedule detection (issue #696) ──────────────────────────────────
//
// A read/observability slice over existing `harvest_schedules` columns: no new
// `WorkflowEvent` variant, no migration, no change to how schedules fire. The
// core is the pure `schedule_overdue` predicate (unit-tested without a DB); the
// per-shard `sample_overdue_schedules` sampler emits the
// `harvest.schedule.overdue` gauge (issue #696 AC4/AC5).
