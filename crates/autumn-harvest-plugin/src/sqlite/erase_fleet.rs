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
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::api::ApiState;
use super::front::Forward;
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
/// holds for each run that `outcome` erased. Delete the task market rows of
/// those runs too.
///
/// A single-file app with a control database has an inbox too, and a front
/// posts its ops of the control file there. So the route reads the inbox
/// from its state first, and from the fleet second.
///
/// A failure joins the failures of the root, so the caller sees that a copy
/// of the output stays. An app with no control database has no inbox, and
/// so nothing to erase.
pub(super) async fn erase_inbox_outcomes(state: &ApiState, outcome: &mut EraseOutcome) {
    let Some(inbox) = state
        .inbox
        .get()
        .or_else(|| state.fleet.get().and_then(HarvestFleet::inbox))
    else {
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
    // A market row holds the sealed input, history and result of its run.
    // The rows go with the erasure, so no envelope outlives it.
    if let Err(reason) = inbox.erase_market_rows(&runs).await {
        outcome.failures.push(EraseFailure {
            execution_id: outcome.execution_id.clone(),
            reason: format!(
                "the task market of the control database keeps a payload copy: {reason}"
            ),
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
    let write = EraseTriggerTarget { job: entry.clone() };
    let result = handle.forward(write).await;
    drop(handle);
    if opened {
        fleet.close_background(&key).await;
    }
    match result {
        Ok(Ok(found)) => Ok(Some(found)),
        Ok(Err(error)) => Err(error),
        Err(error) => Err(error.to_string()),
    }
}

/// The cascade of one trigger target key in the file of its slot. The
/// driver of that file runs it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EraseTriggerTarget {
    pub job: TriggerTargetElsewhere,
}

impl Forward for EraseTriggerTarget {
    type Output = Result<SlotErase, String>;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { job } = self;
        let result = file
            .run(move |runtime| runtime.erase_trigger_target_key(&job))
            .await?;
        Ok(result.map_err(|error| error.to_string()))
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

#[cfg(test)]
mod tests {
    use std::sync::{Arc, OnceLock};
    use std::time::Duration;

    use autumn_harvest::ExecutionId;
    use autumn_harvest::erase::EraseOutcome;
    use serde_json::json;

    use super::super::api::ApiState;
    use super::super::front::{CONTROL_KEY, FrontOp};
    use super::super::inbox::Inbox;
    use super::erase_inbox_outcomes;
    use crate::api::HarvestApiState;

    /// An outcome that erased `exec` alone.
    fn erased(exec: ExecutionId) -> EraseOutcome {
        EraseOutcome {
            execution_id: exec.to_string(),
            events_scrubbed: 0,
            fields_tombstoned: 0,
            execution_row_scrubbed: true,
            summary_scrubbed: false,
            signals_scrubbed: 0,
            logs_deleted: 0,
            stream_chunks_deleted: 0,
            ledger_rows_deleted: 0,
            entity_states_scrubbed: 0,
            completion_deliveries_scrubbed: 0,
            dead_letters_scrubbed: 0,
            trigger_outbox_rows_deleted: 0,
            children: Vec::new(),
            skipped_children: Vec::new(),
            failures: Vec::new(),
            trigger_targets: Vec::new(),
            skipped_trigger_targets: Vec::new(),
            prior_residences: Vec::new(),
            retired_residences: Vec::new(),
        }
    }

    /// A single-file app has a control database and its inbox, but no
    /// fleet. A front posts its ops of the control file to that inbox. The
    /// erase route must still tombstone the payload of each op of the run.
    #[tokio::test]
    async fn a_single_file_erasure_tombstones_the_inbox_copies_of_the_run() {
        let dir = tempfile::tempdir().unwrap();
        let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
            url: Some(format!(
                "sqlite://{}",
                dir.path().join("control.db").display()
            )),
            ..autumn_web::config::DatabaseConfig::default()
        })
        .expect("pool")
        .expect("a url gives a pool");
        let inbox = Arc::new(
            Inbox::open(pool, Duration::from_secs(40))
                .await
                .expect("the inbox table"),
        );
        let exec = ExecutionId::new();
        let signal = FrontOp::Signal {
            exec,
            name: "go".to_owned(),
            payload: json!({ "secret": "front-signal" }),
            idempotency_key: None,
        };
        inbox
            .post_front("front:signal", CONTROL_KEY, -1, &signal)
            .await
            .expect("post");
        let installed = OnceLock::new();
        let _ = installed.set(inbox);
        let state = ApiState {
            handle: Arc::new(OnceLock::new()),
            fleet: Arc::new(OnceLock::new()),
            workers: Arc::new(OnceLock::new()),
            inbox: Arc::new(installed),
            gates: Arc::new(OnceLock::new()),
            serving_breakers: Arc::new(OnceLock::new()),
            flags: HarvestApiState::new(),
        };

        let mut outcome = erased(exec);
        erase_inbox_outcomes(&state, &mut outcome).await;

        assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
        let op: String = rusqlite::Connection::open(dir.path().join("control.db"))
            .unwrap()
            .query_row(
                "SELECT op FROM harvest_fleet_inbox WHERE delivery_id = 'front:signal'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            !op.contains("front-signal"),
            "the inbox keeps the signal payload of the erased run: {op}"
        );
    }
}
