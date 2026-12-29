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
//! The probes of the synthetic canary go to every slot, as a Postgres probe
//! fires on each writable shard. `GET /admin/canary` reads each slot file.
//! The control file holds no code schedule in slot mode. The first boot in
//! slot mode moves each one off it, as the runtime module
//! `schedule_handoff` describes:
//!
//! ```text
//! control file, one transaction ── keep the pause and the override in a
//!                                   handoff row, and delete the schedule
//! each boot ─────────────────────── load every handoff row, before any
//!                                   slot driver starts
//! slot file, one transaction ────── apply the state, and record the take
//! ```
//!
//! The moves of one boot commit in one transaction. A standby process can
//! see the lock of the owner before that commit. So it waits, and its slot
//! files open only after it loads the complete handoff set:
//!
//! ```text
//! standby ── read the control file ─┬─ complete ──── load, then open slots
//!                                   ├─ not yet ───── wait, then read again
//!                                   └─ read error ── wait, then read again
//! ```
//!
//! The handoff is complete when the control file holds no row of a code
//! schedule of the slot files. Each move deletes its row in the transaction
//! that writes the handoff row, so that state is never half done. The read
//! does not trust a handoff of an earlier boot. A later boot can still move
//! a row, such as a row that app code wrote after that boot.
//!
//! The owner moves the rows also when its scheduler is off. So a standby
//! with the scheduler on does not wait for it. An owner of another build
//! can keep a row that the standby moves. The standby then waits until the
//! owner restarts or dies, as a slot must not run the row with the code
//! values.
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
    /// The handoff rows of the control file. `None` until a complete set
    /// loads, so no slot takes a schedule before then.
    handoffs: Mutex<Option<HashMap<String, ScheduleHandoff>>>,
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
            .filter(|slot| targets_slot(schedule, &self.router, *slot))
            .collect()
    }

    /// Load an empty set: no control file hands a schedule over, so each
    /// slot keeps the code values. A shared control file uses it.
    pub fn load_none(&self) {
        self.load(Vec::new());
    }

    /// Replace the loaded handoffs with `handoffs`, the complete set of the
    /// control file.
    fn load(&self, handoffs: Vec<ScheduleHandoff>) {
        let handoffs = handoffs
            .into_iter()
            .map(|handoff| (handoff.workflow_name.clone(), handoff))
            .collect();
        *self.handoffs.lock().unwrap_or_else(PoisonError::into_inner) = Some(handoffs);
    }

    /// The handoff of `name`, if it targets `slot`. A slot that a later
    /// widening adds is no target, so it keeps the code value.
    ///
    /// # Errors
    ///
    /// Returns a message that names the schedule when no complete set has
    /// loaded. The state of the schedule is then not known, so the slot
    /// must not run it with the code values.
    fn for_slot(&self, name: &str, slot: ShardId) -> Result<Option<ScheduleHandoff>, String> {
        self.handoffs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|handoffs| {
                handoffs
                    .get(name)
                    .filter(|handoff| handoff.targets.contains(&slot))
                    .cloned()
            })
            .ok_or_else(|| {
                format!(
                    "the slot holds the schedule of {name}: the moved schedules of the control \
                     file are not loaded"
                )
            })
    }
}

/// Whether the code schedule `schedule` runs on the slot file of `slot`.
///
/// A canary probe runs on every slot, as a Postgres probe fires on each
/// writable shard. Any other schedule follows the shard rule of Postgres.
pub fn targets_slot(schedule: &WorkflowSchedule, router: &ShardRouter, slot: ShardId) -> bool {
    is_canary_workflow(&schedule.workflow_name) || schedule_targets_shard(schedule, router, slot)
}

/// The code schedule `name` of the slot files, if `registry` registers one.
fn slot_code<'a>(registry: &'a Registry, name: &str) -> Option<&'a WorkflowSchedule> {
    registry
        .schedules
        .iter()
        .find(|schedule| schedule.workflow_name == name)
}

/// Register the code schedules of the control file in slot mode, and move
/// each other code schedule of `registry` off it, into a handoff row. Then
/// load every handoff row into `carried`.
///
/// The moves commit in one transaction, before any slot file registers a
/// schedule. A disabled scheduler registers no schedule, but it still
/// moves the code schedules of the slot files. Their state waits in the
/// handoff rows, and a standby with the scheduler on does not wait.
///
/// # Errors
///
/// Returns a message that names the schedule when a write or a read fails.
pub fn sync_control_schedules(
    runtime: &mut SqliteRuntime,
    registry: &Registry,
    carried: &CarriedSchedules,
) -> Result<(), String> {
    let cannot = |name: &str, error: SqliteError| {
        format!("cannot move the schedule of {name} off the control file: {error}")
    };
    let rows = runtime
        .list_schedules()
        .map_err(|error| cannot("each workflow", error))?;
    let moves: Vec<(String, Vec<ShardId>)> = rows
        .into_iter()
        .filter_map(|row| {
            let targets = carried.targets(slot_code(registry, &row.workflow_name)?);
            Some((row.workflow_name, targets))
        })
        .collect();
    runtime
        .hand_off_schedules(&moves)
        .map_err(|error| cannot("each workflow", error))?;
    for (name, _) in &moves {
        tracing::info!(schedule = %name, "the code schedule moves off the control file");
    }
    let handoffs = runtime
        .schedule_handoffs()
        .map_err(|error| cannot("each workflow", error))?;
    carried.load(handoffs);
    Ok(())
}

/// Load every handoff row of the control file at `control` into
/// `carried`, read only, once the handoff is complete.
///
/// A standby process uses it: a sibling process drives the control file and
/// moves the code schedules off it. The slot files of the standby then take
/// the same state. Returns `false`, and loads nothing, while the handoff is
/// not complete. The [module docs](self) say when it is.
///
/// The read decodes with the codecs of `registry`, as the driving process
/// does. So an override input that the column encoding stored as an
/// envelope reads as plaintext.
///
/// # Errors
///
/// Returns a message when the read fails. The caller then waits, as for an
/// incomplete handoff.
pub fn load_when_complete(
    carried: &CarriedSchedules,
    control: &std::path::Path,
    registry: &Registry,
) -> Result<bool, String> {
    let state = super::open_reader(control, registry)
        .and_then(|reader| {
            reader
                .schedule_handoff_state()
                .map_err(|error| error.to_string())
        })
        .map_err(|error| format!("cannot read the moved schedules of the control file: {error}"))?;
    // A row to move means that a move has not committed yet.
    let unmoved = state
        .schedules
        .iter()
        .any(|name| slot_code(registry, name).is_some());
    if unmoved {
        return Ok(false);
    }
    carried.load(state.handoffs);
    Ok(true)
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
    for schedule in &registry.schedules {
        let name = &schedule.workflow_name;
        if targets_slot(schedule, router, slot) {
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
/// Returns a message that names the schedule when the take fails, or when
/// no complete handoff set has loaded. The slot then does not open, so its
/// driver does not run the schedule with the code values.
fn restore(
    runtime: &mut SqliteRuntime,
    name: &str,
    carried: &CarriedSchedules,
    slot: ShardId,
) -> Result<(), String> {
    let Some(handoff) = carried.for_slot(name, slot)? else {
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
    // The `#[workflow]` macro needs an `async fn`.
    #![allow(clippy::unused_async)]

    use std::time::Duration;

    use autumn_harvest::prelude::*;

    use autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX;
    use autumn_harvest::policy::{Schedule, WorkflowSchedule};
    use autumn_harvest::schedule_patch::WorkflowSchedulePatch;

    use autumn_harvest::shard::ShardRouter;
    use autumn_harvest::types::ShardId;
    use autumn_harvest_sqlite::SqliteRuntime;

    use super::{CarriedSchedules, load_when_complete, sync_control_schedules, targets_slot};
    use crate::sqlite::driver::Registry;

    fn every_minute(name: &str) -> WorkflowSchedule {
        WorkflowSchedule::new(name, Schedule::Interval(Duration::from_secs(60)))
    }

    /// The workflow of the code schedule of each case.
    #[workflow]
    async fn report(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
        Ok(n)
    }

    /// The one slot of each case.
    const SLOT: ShardId = ShardId::new(0);

    /// No handoff yet, over the one slot.
    fn carried() -> CarriedSchedules {
        CarriedSchedules::new(ShardRouter::new(vec![SLOT], vec![SLOT], SLOT), vec![SLOT])
    }

    /// A registry with the code schedule `report` of the slot files.
    fn registry(scheduler_enabled: bool) -> Registry {
        Registry {
            schedules: vec![every_minute("report")],
            scheduler_enabled,
            ..Registry::empty()
        }
    }

    /// The control file at `path`, with a paused row of `report`. With
    /// `earlier`, an earlier boot in slot mode committed a handoff first.
    fn control_with_a_paused_row(path: &std::path::Path, earlier: bool) -> SqliteRuntime {
        let mut runtime = SqliteRuntime::open(path).expect("open");
        runtime.register_workflow(&report_info());
        if earlier {
            runtime.hand_off_schedules(&[]).expect("an earlier handoff");
        }
        runtime
            .upsert_schedule(&every_minute("report"))
            .expect("the row");
        runtime
            .pause_schedule_with_reason("report", Some("incident 7"))
            .expect("the pause");
        runtime
    }

    /// The handoff of an earlier boot does not complete a later move. The
    /// standby waits while the row is on the control file. It loads the
    /// pause once the owner moves the row.
    #[test]
    fn an_earlier_handoff_does_not_complete_a_later_move() {
        let dir = tempfile::tempdir().expect("temp dir");
        let control = dir.path().join("control.db");
        let mut owner = control_with_a_paused_row(&control, true);
        let standby = carried();
        assert_eq!(
            load_when_complete(&standby, &control, &registry(true)),
            Ok(false),
            "the standby loads a handoff set without the unmoved row"
        );
        assert!(standby.for_slot("report", SLOT).is_err());
        sync_control_schedules(&mut owner, &registry(true), &carried()).expect("the move");
        assert_eq!(
            load_when_complete(&standby, &control, &registry(true)),
            Ok(true)
        );
        let handoff = standby
            .for_slot("report", SLOT)
            .expect("a loaded set")
            .expect("the handoff of report");
        assert!(handoff.paused);
        assert_eq!(handoff.pause_reason.as_deref(), Some("incident 7"));
    }

    /// An owner with the scheduler off still moves the code schedules of the
    /// slot files. So a standby with the scheduler on does not wait for it.
    #[test]
    fn an_owner_with_the_scheduler_off_still_moves_the_code_schedules() {
        let dir = tempfile::tempdir().expect("temp dir");
        let control = dir.path().join("control.db");
        let mut owner = control_with_a_paused_row(&control, false);
        sync_control_schedules(&mut owner, &registry(false), &carried()).expect("the open");
        let standby = carried();
        assert_eq!(
            load_when_complete(&standby, &control, &registry(true)),
            Ok(true),
            "the standby waits for an owner with the scheduler off"
        );
        let handoff = standby
            .for_slot("report", SLOT)
            .expect("a loaded set")
            .expect("the handoff of report");
        assert!(handoff.paused);
    }

    /// The codecs of the app: an AES-256-GCM key `k1`, with column encoding
    /// on.
    fn keyed_column_codecs() -> autumn_harvest::payload_codec::PayloadCodecs {
        use autumn_harvest::aead_codec::{AeadCodec, DataKey};
        let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
        let key = DataKey::from_bytes(&[0x11; 32]).expect("key");
        AeadCodec::new("k1", &key)
            .expect("codec")
            .register_with(&codecs)
            .expect("register");
        codecs.set_active_key("k1").expect("activate k1");
        codecs.set_column_encoding(true);
        codecs
    }

    /// The override input of a moved schedule holds an envelope of a keyed
    /// codec. The standby reads the handoff with the codecs of the app, so
    /// the handoff loads and the input reads as plaintext.
    #[test]
    fn a_standby_decodes_an_encoded_override_input() {
        let dir = tempfile::tempdir().expect("temp dir");
        let control = dir.path().join("control.db");
        let codecs = keyed_column_codecs();
        let registry = Registry {
            codecs: codecs.clone(),
            ..registry(true)
        };
        let mut owner = control_with_a_paused_row(&control, false);
        owner.set_payload_codecs(codecs).expect("the codecs");
        let patch = WorkflowSchedulePatch {
            input: Some(serde_json::json!(41)),
            ..WorkflowSchedulePatch::default()
        };
        owner
            .set_schedule_override("report", &patch, "ops", None)
            .expect("the override");
        sync_control_schedules(&mut owner, &registry, &carried()).expect("the move");
        // A reader with the identity codecs only cannot decode the stored
        // input, so the handoff holds it as an envelope.
        let identity = autumn_harvest_sqlite::SqliteReader::open(&control)
            .and_then(|reader| reader.schedule_handoff_state());
        assert!(
            identity.is_err(),
            "the handoff holds the override input in clear"
        );
        let standby = carried();
        assert_eq!(load_when_complete(&standby, &control, &registry), Ok(true));
        let handoff = standby
            .for_slot("report", SLOT)
            .expect("a loaded set")
            .expect("the handoff of report");
        let over = handoff.over.expect("the override of report");
        assert_eq!(over.fields.input, Some(serde_json::json!(41)));
    }

    #[test]
    fn a_slot_holds_a_schedule_until_the_handoff_set_loads() {
        let slot = ShardId::new(0);
        let carried =
            CarriedSchedules::new(ShardRouter::new(vec![slot], vec![slot], slot), vec![slot]);
        let held = carried.for_slot("nightly_report", slot);
        assert!(held.is_err(), "{held:?}");
        carried.load(Vec::new());
        assert!(matches!(carried.for_slot("nightly_report", slot), Ok(None)));
    }

    #[test]
    fn a_canary_probe_runs_on_every_slot() {
        let slots = [ShardId::new(0), ShardId::new(8192)];
        let router = ShardRouter::new(slots.to_vec(), slots.to_vec(), slots[0]);
        let probe = format!("{CANARY_WORKFLOW_NAME_PREFIX}__default");
        for slot in slots {
            assert!(targets_slot(&every_minute(&probe), &router, slot));
        }
        // A plain workflow schedule runs on the default slot only.
        assert!(targets_slot(
            &every_minute("nightly_report"),
            &router,
            slots[0]
        ));
        assert!(!targets_slot(
            &every_minute("nightly_report"),
            &router,
            slots[1]
        ));
    }
}
