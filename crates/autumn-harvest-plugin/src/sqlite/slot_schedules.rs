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
//! it. The delete on the control file commits first. Each slot file that
//! the schedule targets then registers it and takes the pause and the
//! override of the old row. So a paused `all_writable_shards` schedule stays
//! paused on every slot. A crash between the two can miss a fire, but never
//! fires one slot twice.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, PoisonError};

use autumn_harvest::canary::is_canary_workflow;
use autumn_harvest::policy::WorkflowSchedule;
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::shard_rules::schedule_targets_shard;
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{ScheduleOverride, SqliteError, SqliteRuntime};

use super::driver::Registry;

/// The operator state of a code schedule that left the control file.
#[derive(Debug, Clone)]
struct Carried {
    /// The old row is paused.
    paused: bool,
    /// The reason of the pause of the old row.
    pause_reason: Option<String>,
    /// The operator override of the old row.
    over: Option<ScheduleOverride>,
}

/// The state of one moved schedule and the slots that took it.
#[derive(Debug)]
struct Entry {
    /// The state of the old row.
    state: Carried,
    /// The slots that took the state.
    taken: HashSet<ShardId>,
}

/// The code schedules that the first boot in slot mode moved off the
/// control file, by workflow name. Each slot that a schedule targets takes
/// its state once, when it first opens.
///
/// A slot that opens again does not take the state again. So a later
/// operator change on that slot stays.
#[derive(Debug, Default)]
pub struct CarriedSchedules(Mutex<HashMap<String, Entry>>);

impl CarriedSchedules {
    fn put(&self, name: String, state: Carried) {
        let entry = Entry {
            state,
            taken: HashSet::new(),
        };
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name, entry);
    }

    /// The state of `name` for `slot`, if that slot has not taken it yet.
    fn take_for(&self, name: &str, slot: ShardId) -> Option<Carried> {
        let mut carried = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = carried.get_mut(name)?;
        let state = entry.taken.insert(slot).then(|| entry.state.clone());
        drop(carried);
        state
    }
}

/// Whether the code schedule `schedule` runs on the slot files in slot
/// mode. A canary probe runs on the control file.
pub fn on_slots(schedule: &WorkflowSchedule) -> bool {
    !is_canary_workflow(&schedule.workflow_name)
}

/// Whether `registry` registers `name` as a code schedule of the slot files.
fn is_slot_code(registry: &Registry, name: &str) -> bool {
    registry
        .schedules
        .iter()
        .any(|schedule| schedule.workflow_name == name && on_slots(schedule))
}

/// Register the code schedules of the control file in slot mode, and move
/// each other code schedule of `registry` off it, into `carried`.
///
/// Each delete commits before the slot file registers the schedule. A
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
        if !is_slot_code(registry, &name) {
            continue;
        }
        let over = runtime
            .schedule_override(&name)
            .map_err(|error| cannot(&name, error))?;
        runtime
            .delete_schedule(&name)
            .map_err(|error| cannot(&name, error))?;
        tracing::info!(schedule = %name, "the code schedule moves off the control file");
        let state = Carried {
            paused: row.paused,
            pause_reason: row.pause_reason,
            over,
        };
        carried.put(name, state);
    }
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
/// control file does.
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
            restore(runtime, schedule, carried, slot);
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

/// Give the row of `schedule` on `slot` the state that it had on the
/// control file.
///
/// A failure keeps the code value of the row and logs it. The schedule
/// still runs, so the slot open does not fail.
fn restore(
    runtime: &mut SqliteRuntime,
    schedule: &WorkflowSchedule,
    carried: &CarriedSchedules,
    slot: ShardId,
) {
    let name = &schedule.workflow_name;
    let Some(state) = carried.take_for(name, slot) else {
        return;
    };
    if let Some(over) = state.over
        && let Err(error) = runtime.set_schedule_override(
            name,
            &over.fields,
            &over.updated_by,
            over.reason.as_deref(),
        )
    {
        tracing::warn!(schedule = %name, %error, "the override did not move with the schedule");
    }
    if state.paused
        && let Err(error) = runtime.pause_schedule_with_reason(name, state.pause_reason.as_deref())
    {
        tracing::warn!(schedule = %name, %error, "the pause did not move with the schedule");
    }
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
