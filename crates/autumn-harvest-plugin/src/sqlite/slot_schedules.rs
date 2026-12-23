//! Code schedules in slot mode.
//!
//! Each slot file holds the code schedules that the shard router assigns to
//! its slot, as each Postgres shard holds the rows of its shard:
//!
//! ```text
//! a workflow schedule ──────────► the default slot
//! a DAG schedule ───────────────► the home slot of the DAG (pick_for_dag)
//! all_writable_shards ──────────► every slot
//! ```
//!
//! Each slot file registers its schedules when it opens, before its driver
//! runs. The same open deletes the row of a DAG schedule whose home moved to
//! another slot, as the Postgres scheduler collects a stale DAG row. A
//! doubling of the slot set moves a DAG only onto a new slot. So the stale
//! row is on the old home, and its next open deletes it before any fire.
//!
//! The probes of the synthetic canary stay on the control file, because
//! `GET /admin/canary` reads that file. The control file holds no other code
//! schedule in slot mode. The first boot in slot mode moves each one off
//! it, as the runtime module `schedule_handoff` describes:
//!
//! ```text
//! control file, one transaction ── keep the pause and the override in a
//!                                   handoff row, and delete the schedule
//! each boot ─────────────────────── load every handoff row, before any
//!                                   slot driver starts
//! slot file, one transaction ────── apply the state, and record the take
//! ```
//!
//! Each slot file that the schedule targets registers it, then takes the
//! pause and the override of the old row. So a paused `all_writable_shards`
//! schedule stays paused on every slot. A crash at any step loses no state.
//! The handoff row stays on the control file, and the next boot loads it
//! again. A slot takes a handoff once, so a later operator change on that
//! slot stays. The slot upserts the row and takes the state in two
//! transactions. Its driver starts only after both, so no fire comes in
//! between. A crash in between leaves an unpaused row with no driver, and
//! the next open takes the state before its driver starts.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use autumn_harvest::canary::is_canary_workflow;
use autumn_harvest::policy::WorkflowSchedule;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::shard_rules::schedule_targets_shard;
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{ScheduleHandoff, SqliteError, SqliteRuntime};

use super::driver::Registry;

/// The code schedules that moved off the control file, by workflow name.
///
/// Each boot loads them from the control file before any slot opens. Each
/// slot that a schedule targets takes its state when it opens. The slot
/// file records the take, so a slot that opens again does not take the
/// state again.
#[derive(Debug)]
pub struct CarriedSchedules {
    /// The router over `slots`.
    router: ShardRouter,
    /// The slot set, in ascending order.
    slots: Vec<ShardId>,
    /// The handoff rows of the control file.
    handoffs: Mutex<HashMap<String, ScheduleHandoff>>,
}

impl CarriedSchedules {
    /// No handoff yet, for the slot set `slots` of `router`.
    pub fn new(router: ShardRouter, slots: Vec<ShardId>) -> Self {
        Self {
            router,
            slots,
            handoffs: Mutex::default(),
        }
    }

    /// The slots that `schedule` targets.
    fn targets(&self, schedule: &WorkflowSchedule) -> Vec<ShardId> {
        self.slots
            .iter()
            .copied()
            .filter(|slot| schedule_targets_shard(schedule, &self.router, *slot))
            .collect()
    }

    /// Replace the loaded handoffs with `handoffs`.
    fn load(&self, handoffs: Vec<ScheduleHandoff>) {
        let handoffs = handoffs
            .into_iter()
            .map(|handoff| (handoff.workflow_name.clone(), handoff))
            .collect();
        *self.handoffs.lock().unwrap_or_else(PoisonError::into_inner) = handoffs;
    }

    /// The handoff of `name`, if it targets `slot`. A slot that a later
    /// widening adds is no target, so it keeps the code value.
    fn for_slot(&self, name: &str, slot: ShardId) -> Option<ScheduleHandoff> {
        self.handoffs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .filter(|handoff| handoff.targets.contains(&slot))
            .cloned()
    }
}

/// Whether the code schedule `schedule` runs on the slot files in slot
/// mode. A canary probe runs on the control file.
pub fn on_slots(schedule: &WorkflowSchedule) -> bool {
    !is_canary_workflow(&schedule.workflow_name)
}

/// The code schedule `name` of the slot files, if `registry` registers one.
fn slot_code<'a>(registry: &'a Registry, name: &str) -> Option<&'a WorkflowSchedule> {
    registry
        .schedules
        .iter()
        .find(|schedule| schedule.workflow_name == name && on_slots(schedule))
}

/// Register the code schedules of the control file in slot mode, and move
/// each other code schedule of `registry` off it, into a handoff row. Then
/// load every handoff row into `carried`.
///
/// Each move commits before any slot file registers the schedule. A
/// disabled scheduler moves none, as it registers none.
///
/// # Errors
///
/// Returns a message that names the schedule when a write or a read fails.
pub fn sync_control_schedules(
    runtime: &mut SqliteRuntime,
    registry: &Registry,
    carried: &CarriedSchedules,
) -> Result<(), String> {
    if !registry.scheduler_enabled {
        return Ok(());
    }
    for schedule in registry.schedules.iter().filter(|s| !on_slots(s)) {
        runtime.upsert_schedule(schedule).map_err(|error| {
            let name = &schedule.workflow_name;
            format!("cannot register the schedule of {name} on SQLite: {error}")
        })?;
    }
    let cannot = |name: &str, error: SqliteError| {
        format!("cannot move the schedule of {name} off the control file: {error}")
    };
    let rows = runtime
        .list_schedules()
        .map_err(|error| cannot("each workflow", error))?;
    for row in rows {
        let name = row.workflow_name;
        let Some(schedule) = slot_code(registry, &name) else {
            continue;
        };
        runtime
            .hand_off_schedule(&name, &carried.targets(schedule))
            .map_err(|error| cannot(&name, error))?;
        tracing::info!(schedule = %name, "the code schedule moves off the control file");
    }
    let handoffs = runtime
        .schedule_handoffs()
        .map_err(|error| cannot("each workflow", error))?;
    carried.load(handoffs);
    Ok(())
}

/// Load every handoff row of the control file at `control` into
/// `carried`, read only.
///
/// A standby process uses it: a sibling process drives the control file and
/// moved the code schedules off it. The slot files of the standby then take
/// the same state.
///
/// # Errors
///
/// Returns a message when the read fails.
pub fn load_carried(carried: &CarriedSchedules, control: &std::path::Path) -> Result<(), String> {
    let handoffs = autumn_harvest_sqlite::SqliteReader::open(control)
        .and_then(|reader| reader.schedule_handoffs())
        .map_err(|error| format!("cannot read the moved schedules of the control file: {error}"))?;
    carried.load(handoffs);
    Ok(())
}

/// Register the code schedules of the slot file of `slot`, before its
/// driver runs.
///
/// It upserts each schedule that the router assigns to `slot`. Each such
/// row also takes its state from `carried`, once per slot. A DAG schedule
/// that the router assigns elsewhere loses its row here.
///
/// # Errors
///
/// Returns a message that names the schedule and the refusal, as the
/// control file does. A failed take of the moved state also fails, so no
/// driver fires the schedule without its pause. The next open tries again.
pub fn sync_slot_schedules(
    runtime: &mut SqliteRuntime,
    registry: &Registry,
    router: &ShardRouter,
    slot: ShardId,
    carried: &CarriedSchedules,
) -> Result<(), String> {
    if !registry.scheduler_enabled {
        return Ok(());
    }
    for schedule in registry.schedules.iter().filter(|s| on_slots(s)) {
        let name = &schedule.workflow_name;
        if schedule_targets_shard(schedule, router, slot) {
            runtime.upsert_schedule(schedule).map_err(|error| {
                format!("cannot register the schedule of {name} on SQLite: {error}")
            })?;
            restore(runtime, name, carried, slot)?;
        } else if schedule.dag_name.is_some() {
            match runtime.delete_schedule(name) {
                Ok(()) => tracing::info!(
                    schedule = %name,
                    slot = slot.as_i32(),
                    "the stale row of a DAG schedule left its old home slot"
                ),
                Err(SqliteError::ScheduleNotFound(_)) => {}
                Err(error) => {
                    return Err(format!(
                        "cannot delete the stale schedule row of {name}: {error}"
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Give the row of `name` on `slot` the state that it had on the control
/// file, unless the slot file took it before.
///
/// # Errors
///
/// Returns a message that names the schedule when the take fails.
fn restore(
    runtime: &mut SqliteRuntime,
    name: &str,
    carried: &CarriedSchedules,
    slot: ShardId,
) -> Result<(), String> {
    let Some(handoff) = carried.for_slot(name, slot) else {
        return Ok(());
    };
    let taken = runtime.take_schedule_handoff(&handoff).map_err(|error| {
        format!("cannot give the schedule of {name} its state from the control file: {error}")
    })?;
    if taken {
        tracing::info!(
            schedule = %name,
            slot = slot.as_i32(),
            "the slot took the state of the moved schedule"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX;
    use autumn_harvest::policy::{Schedule, WorkflowSchedule};

    use super::on_slots;

    fn every_minute(name: &str) -> WorkflowSchedule {
        WorkflowSchedule::new(name, Schedule::Interval(Duration::from_secs(60)))
    }

    #[test]
    fn a_canary_probe_stays_on_the_control_file() {
        let probe = format!("{CANARY_WORKFLOW_NAME_PREFIX}__default");
        assert!(!on_slots(&every_minute(&probe)));
        assert!(on_slots(&every_minute("nightly_report")));
    }
}
