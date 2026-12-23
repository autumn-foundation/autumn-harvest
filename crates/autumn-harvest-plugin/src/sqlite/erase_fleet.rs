//! The reach of an erasure into another slot file.
//!
//! A completion trigger starts its target in the file of its source. A
//! fires row can still name a target in another slot. No transaction spans
//! two files. So the erase route first erases the source file, then this
//! module erases each listed target in the file of its slot:
//!
//! ```text
//! source file ── erase_workflow_payloads_in_fleet ──► outcome + elsewhere
//!                                                          │
//!   for each (source, trigger) not seen yet ◄──────────────┘
//!     slot file ── erase_trigger_target_key ──► cascade + more elsewhere
//! ```
//!
//! The files are visited one after the other, and no driver waits on
//! another. So the reach cannot deadlock. A file that this process cannot
//! open, or a shard that names no file of the deployment, is a failure
//! that names the source. The source file has committed by then, as a
//! Postgres target shard commits on its own.
//!
//! A tenant file and a lone file have no slot. They start each target in
//! themselves, so their erasure lists no target elsewhere.
//!
//! The inbox of the control database keeps payload copies of a run. The op
//! of a signal holds its payload, and the op of a front start or update
//! holds its input. The outcome of an await or of a front update holds an
//! output. After the files, the route tombstones those copies for each
//! erased run, as each file does for its applied set. Each row stays, so a
//! retry of the relay or of a front still reads a final outcome.

use std::collections::HashSet;

use autumn_harvest::ExecutionId;
use autumn_harvest::erase::{EraseFailure, EraseOutcome, TriggerTargetCascade};
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::TriggerTargetElsewhere;
use autumn_web::db::fleet::FleetError;
use uuid::Uuid;

use super::api::ApiState;
use super::{HarvestFleet, HarvestSqlite, HarvestSqliteError};

/// The cascade of one target key in a slot file, and the targets that the
/// file lists elsewhere.
type SlotErase = (TriggerTargetCascade, Vec<TriggerTargetElsewhere>);

/// The failure reason of a target whose shard is not a slot of the set.
const NO_SLOT: &str = "the shard names no Harvest file of this deployment";

/// Erase each target of `elsewhere` in the file of its slot, and add the
/// result to `outcome` under the node of its source.
///
/// A target of a chain that a slot file lists in turn joins the work list.
/// Each `(source, trigger)` pair is reached once, so a cycle of files ends.
pub(super) async fn reach(
    state: &ApiState,
    outcome: &mut EraseOutcome,
    elsewhere: Vec<TriggerTargetElsewhere>,
) {
    let fleet = state
        .fleet
        .get()
        .filter(|fleet| fleet.slot_placement().is_some());
    let mut seen: HashSet<(ExecutionId, Uuid)> = HashSet::new();
    let mut work = elsewhere;
    while let Some(entry) = work.pop() {
        if !seen.insert((entry.source, entry.fire.trigger_id)) {
            continue;
        }
        let Some(fleet) = fleet else {
            entry.report_no_fleet(outcome);
            continue;
        };
        match erase_in_slot(fleet, &entry).await {
            Ok(Some((cascade, more))) => {
                entry.attach(outcome, cascade);
                work.extend(more);
            }
            Ok(None) => {}
            Err(why) => entry.report_unreached(outcome, &why),
        }
    }
}

/// Tombstone the payload copies that the inbox of the control database
/// holds for each run that `outcome` erased.
///
/// A failure joins the failures of the root, so the caller sees that a copy
/// of the output stays. An app with no inbox has nothing to erase.
pub(super) async fn erase_inbox_outcomes(state: &ApiState, outcome: &mut EraseOutcome) {
    let Some(inbox) = state.fleet.get().and_then(HarvestFleet::inbox) else {
        return;
    };
    let mut runs = Vec::new();
    erased_runs(outcome, &mut runs);
    if let Err(reason) = inbox.erase_outcomes(&runs).await {
        outcome.failures.push(EraseFailure {
            execution_id: outcome.execution_id.clone(),
            reason: format!("the inbox of the control database keeps a payload copy: {reason}"),
        });
    }
}

/// Add the id of each run that `outcome` erased to `runs`: the root, each
/// child and each trigger target, at each depth.
fn erased_runs(outcome: &EraseOutcome, runs: &mut Vec<String>) {
    runs.push(outcome.execution_id.clone());
    for child in &outcome.children {
        erased_runs(child, runs);
    }
    for target in &outcome.trigger_targets {
        erased_runs(&target.outcome, runs);
    }
}

/// The cascade of one target key in the file of its slot, and the targets
/// that file lists elsewhere. `None` for a slot with no file, which holds
/// no run.
async fn erase_in_slot(
    fleet: &HarvestFleet,
    entry: &TriggerTargetElsewhere,
) -> Result<Option<SlotErase>, String> {
    let key = fleet
        .slot_placement()
        .and_then(|(_, slots)| super::slots::key_of(slots, ShardId::new(entry.target_shard)))
        .ok_or_else(|| NO_SLOT.to_owned())?;
    let (handle, opened): (HarvestSqlite, bool) = match fleet.open_existing_tracked(&key).await {
        Ok(Some(open)) => open,
        Ok(None) => {
            // Another background open holds the room. Free one file, and
            // try once more.
            fleet.close_any_background().await;
            match fleet.open_existing_tracked(&key).await {
                Ok(Some(open)) => open,
                Ok(None) => return Err(super::fleet::no_room(&key).to_string()),
                Err(error) => return missing_or_failure(error),
            }
        }
        Err(error) => return missing_or_failure(error),
    };
    let job = entry.clone();
    let result = handle
        .run(move |runtime| runtime.erase_trigger_target_key(&job))
        .await;
    drop(handle);
    if opened {
        fleet.close_background(&key).await;
    }
    match result {
        Ok(Ok(found)) => Ok(Some(found)),
        Ok(Err(error)) => Err(error.to_string()),
        Err(error) => Err(error.to_string()),
    }
}

/// A slot with no file holds no run, so it is `None`. Another open error
/// is the failure text.
fn missing_or_failure<T>(error: HarvestSqliteError) -> Result<Option<T>, String> {
    match error {
        HarvestSqliteError::Fleet(FleetError::NotFound { .. }) => Ok(None),
        error => Err(error.to_string()),
    }
}
