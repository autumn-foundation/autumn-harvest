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
//! A child placed on another slot lives in the file of that slot. The
//! file of the parent lists it from its relay row. After the relay
//! delivers the result, the row is gone, and the history of the parent
//! names the child.
//! This module erases each listed child in its own file in the same way:
//!
//! ```text
//!   for each child not seen yet, with the file that listed it
//!     child file ── erase_cross_slot_child ──► cascade + more elsewhere
//!     parent file ── scrub_cross_slot_child_spec ──► relay spec tombstone
//! ```
//!
//! The relay row of a child lives in the file of its parent. Its spec holds
//! the input of the child. The route tombstones that copy once the file of
//! the child answers. Postgres does the same after the shard of the child
//! answers.
//!
//! The parent of a grandchild is not the root, so its file is not the file
//! of the request. Each entry of the work list keeps the file that listed
//! it. A child that the root lists has the file of the request. A child
//! that a child file or a slot file lists has that file. The scrub goes to
//! that file. A file that holds no run of the parent refuses the scrub, so
//! a wrong route is a failure and not a silent success.
//!
//! The id of a child encodes its slot, so the file of a child needs no
//! fan-out. An `UNENCODED` id names the control file.
//!
//! The files are visited one after the other, and no driver waits on
//! another. So the reach cannot deadlock. Some files are out of reach: a
//! file that this process cannot open, or a shard with no file in the
//! deployment. Each one is a failure. It names the source of a target, or
//! the child. A file that another host drives is reached through its
//! front. A host that does not answer is a failure too, so the erasure
//! never omits an entry. The source file has committed by then, as a
//! Postgres target shard commits on its own.
//!
//! A tenant file and a lone file have no slot. They start each target in
//! themselves, so their erasure lists no target elsewhere. A child placed
//! on a slot is listed all the same.
//!
//! The inbox of the control database keeps payload copies of a run. The op
//! of a signal holds its payload, and the op of a front start or update
//! holds its input. The outcome of an await or of a front update holds an
//! output. After the files, the route tombstones those copies for each
//! erased run, as each file does for its applied set. Each row stays, so a
//! retry of the relay or of a front still reads a final outcome.

use std::collections::HashSet;

use autumn_harvest::ExecutionId;
use autumn_harvest::erase::{ChildCascade, EraseFailure, EraseOutcome, TriggerTargetCascade};
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{ChildElsewhere, EraseElsewhere, SqliteError, TriggerTargetElsewhere};
use autumn_web::db::fleet::FleetError;
use autumn_web::fleet_layout::FleetDbKey;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::api::ApiState;
use super::front::Forward;
use super::{HarvestFleet, HarvestSqlite, HarvestSqliteError};

/// The cascade of one target key in a slot file, and the entries that the
/// file lists elsewhere.
type SlotErase = (TriggerTargetCascade, EraseElsewhere);

/// The cascade of one child in its file, and the entries that the file
/// lists elsewhere.
type ChildErase = (ChildCascade, EraseElsewhere);

/// The failure reason of a target whose shard is not a slot of the set.
const NO_SLOT: &str = "the shard names no Harvest file of this deployment";

/// The failure reason of a scrub whose parent file is gone.
const NO_PARENT_FILE: &str = "the slot file of its parent is gone";

/// The file that holds a run of the walk, and so the relay rows of the
/// children of that run.
#[derive(Debug, Clone)]
enum Home {
    /// The file that the erase route gives the request. It holds the root.
    Request,
    /// The control file. It holds each run with an `UNENCODED` id.
    Control,
    /// The slot file of this key.
    Slot(FleetDbKey),
}

/// Erase each entry of `elsewhere` in its own file, and add the result to
/// `outcome` under the node of its source or its parent.
///
/// An entry that a file lists in turn joins the work list, with that file
/// as the file of its parent. Each `(source, trigger)` pair and each child
/// is reached once, so a cycle of files ends.
pub(super) async fn reach(state: &ApiState, outcome: &mut EraseOutcome, elsewhere: EraseElsewhere) {
    let fleet = state
        .fleet
        .get()
        .filter(|fleet| fleet.slot_placement().is_some());
    let mut seen: HashSet<(ExecutionId, Uuid)> = HashSet::new();
    let mut seen_children: HashSet<ExecutionId> = HashSet::new();
    let mut targets = elsewhere.targets;
    let mut children: Vec<(Home, ChildElsewhere)> = elsewhere
        .children
        .into_iter()
        .map(|entry| (Home::Request, entry))
        .collect();
    loop {
        if let Some((parent_home, entry)) = children.pop() {
            if !seen_children.insert(entry.child.child) {
                continue;
            }
            let Some(fleet) = fleet else {
                entry.report_no_fleet(outcome);
                continue;
            };
            match erase_child(state, fleet, &entry).await {
                Ok((home, (cascade, more))) => {
                    let scrub = scrub_child_spec(state, fleet, &parent_home, &entry, &cascade);
                    if let Err(why) = scrub.await {
                        entry.report_unreached(
                            outcome,
                            &format!("the relay copy of its input stays: {why}"),
                        );
                    }
                    entry.attach(outcome, cascade);
                    targets.extend(more.targets);
                    children.extend(more.children.into_iter().map(|next| (home.clone(), next)));
                }
                Err(why) => entry.report_unreached(outcome, &why),
            }
            continue;
        }
        let Some(entry) = targets.pop() else {
            break;
        };
        if !seen.insert((entry.source, entry.fire.trigger_id)) {
            continue;
        }
        let Some(fleet) = fleet else {
            entry.report_no_fleet(outcome);
            continue;
        };
        match erase_in_slot(fleet, &entry).await {
            Ok(Some((key, (cascade, more)))) => {
                entry.attach(outcome, cascade);
                targets.extend(more.targets);
                let home = Home::Slot(key);
                children.extend(more.children.into_iter().map(|next| (home.clone(), next)));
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
/// that file lists elsewhere. The key of that file comes first, because
/// that file holds the relay rows of each child that it lists. `None` for a
/// slot with no file, which holds no run.
async fn erase_in_slot(
    fleet: &HarvestFleet,
    entry: &TriggerTargetElsewhere,
) -> Result<Option<(FleetDbKey, SlotErase)>, String> {
    let key = fleet
        .slot_placement()
        .and_then(|(_, slots)| super::slots::key_of(slots, ShardId::new(entry.target_shard)))
        .ok_or_else(|| NO_SLOT.to_owned())?;
    let found = forward_in_slot(fleet, &key, EraseTriggerTarget { job: entry.clone() }).await?;
    Ok(found.map(|erase| (key, erase)))
}

/// The cascade of one child in its file, and the entries that file lists
/// elsewhere. The file of the child comes first, because it holds the
/// relay rows of each grandchild that it lists.
///
/// A slot with no file holds no run of the child. The file of the parent
/// committed first, and it named the child, so that answer is an empty
/// resolution of the child, not a failure.
async fn erase_child(
    state: &ApiState,
    fleet: &HarvestFleet,
    entry: &ChildElsewhere,
) -> Result<(Home, ChildErase), String> {
    let home = home_of(fleet, entry.child.child)?;
    let write = EraseCrossSlotChild { job: entry.clone() };
    let found = forward_home(state, fleet, &home, write).await?;
    let erase = found.unwrap_or_else(|| {
        let empty = entry
            .child
            .resolve(autumn_harvest::erase::TargetResolution::Gone);
        (empty, EraseElsewhere::default())
    });
    Ok((home, erase))
}

/// The file of the run `exec`, from the slot that its id encodes.
fn home_of(fleet: &HarvestFleet, exec: ExecutionId) -> Result<Home, String> {
    let Some((_, slots)) = fleet.slot_placement() else {
        return Err(NO_SLOT.to_owned());
    };
    match super::slots::exec_target(slots, exec) {
        super::slots::ExecTarget::Control => Ok(Home::Control),
        super::slots::ExecTarget::Slot(key) => Ok(Home::Slot(key)),
        super::slots::ExecTarget::Unknown(_) => Err(NO_SLOT.to_owned()),
    }
}

/// Run `write` on the driver of the file `home`. `None` for a slot with no
/// file, which holds no run.
///
/// A slot file goes through [`forward_in_slot`], so a slot that another
/// host owns gets a front to that host.
async fn forward_home<W, T>(
    state: &ApiState,
    fleet: &HarvestFleet,
    home: &Home,
    write: W,
) -> Result<Option<T>, String>
where
    W: Forward<Output = Result<T, String>>,
{
    let handle = match home {
        Home::Request => state.handle().map_err(|error| error.to_string())?,
        Home::Control => state
            .handle
            .get()
            .cloned()
            .ok_or_else(|| NO_CONTROL.to_owned())?,
        Home::Slot(key) => return forward_in_slot(fleet, key, write).await,
    };
    handle
        .forward(write)
        .await
        .map_err(|error| error.to_string())?
        .map(Some)
}

/// Tombstone the relay copy of the spec of the child of `entry`. The file
/// of the child gave `cascade`.
///
/// The relay row lives in `parent_home`, the file that listed the child.
/// That file committed before the child file erased the child. So this
/// second write goes back to the same file.
///
/// That file refuses the scrub when it holds no run of the parent. So a
/// scrub that reaches the wrong file is a failure. A missing relay row in
/// the right file is no failure: the relay delivered the child and deleted
/// the row.
async fn scrub_child_spec(
    state: &ApiState,
    fleet: &HarvestFleet,
    parent_home: &Home,
    entry: &ChildElsewhere,
    cascade: &ChildCascade,
) -> Result<(), String> {
    let (erased, gone) = cascade.relay_answer(&entry.child.child.to_string());
    if !erased && !gone {
        return Ok(());
    }
    let write = ScrubCrossSlotChildSpec {
        parent: entry.parent,
        child: entry.child.child,
        erased,
        gone,
    };
    match forward_home(state, fleet, parent_home, write).await? {
        Some(_) => Ok(()),
        None => Err(NO_PARENT_FILE.to_owned()),
    }
}

/// Run `write` on the driver of the slot file `key`. `None` for a slot with
/// no file, which holds no run.
///
/// A file that a sibling process drives, or a slot that another host owns,
/// gets a front handle. The driver of that file then runs the write through
/// the inbox. A front with no answer by its deadline is a failure.
async fn forward_in_slot<W, T>(
    fleet: &HarvestFleet,
    key: &FleetDbKey,
    write: W,
) -> Result<Option<T>, String>
where
    W: Forward<Output = Result<T, String>>,
{
    let (handle, opened): (HarvestSqlite, bool) = match open_or_front(fleet, key).await {
        Ok(Some(open)) => open,
        Ok(None) => {
            // Another background open holds the room. Free one file, and
            // try once more.
            fleet.close_any_background().await;
            match open_or_front(fleet, key).await {
                Ok(Some(open)) => open,
                Ok(None) => return Err(super::fleet::no_room(key).to_string()),
                Err(error) => return missing_or_failure(error),
            }
        }
        Err(error) => return missing_or_failure(error),
    };
    let result = handle.forward(write).await;
    drop(handle);
    if opened {
        fleet.close_background(key).await;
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

    /// A slot with no file holds no run of the key.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Ok((
            TriggerTargetCascade::default(),
            EraseElsewhere::default(),
        )))
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { job } = self;
        let result = file
            .run(move |runtime| runtime.erase_trigger_target_key(&job))
            .await?;
        Ok(result.map_err(|error| error.to_string()))
    }
}

/// The cascade of one child in its own file. The driver of that file runs
/// it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EraseCrossSlotChild {
    pub job: ChildElsewhere,
}

impl Forward for EraseCrossSlotChild {
    type Output = Result<ChildErase, String>;

    /// A slot with no file holds no run of the child.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        let cascade = self
            .job
            .child
            .resolve(autumn_harvest::erase::TargetResolution::Gone);
        Ok(Ok((cascade, EraseElsewhere::default())))
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { job } = self;
        let result = file
            .run(move |runtime| runtime.erase_cross_slot_child(&job))
            .await?;
        Ok(result.map_err(|error| error.to_string()))
    }
}

/// The scrub of the relay copy of a child spec in the file of its parent.
/// The driver of that file runs it. A file that holds no run of the parent
/// refuses it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScrubCrossSlotChildSpec {
    /// The parent, whose file holds the relay row.
    pub parent: ExecutionId,
    /// The child of the relay row.
    pub child: ExecutionId,
    /// `true` when the file of the child erased it.
    pub erased: bool,
    /// `true` when the file of the child held nothing of it.
    pub gone: bool,
}

impl Forward for ScrubCrossSlotChildSpec {
    type Output = Result<bool, String>;

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.parent)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            parent,
            child,
            erased,
            gone,
        } = self;
        let result = file
            .run(move |runtime| runtime.scrub_cross_slot_child_spec((parent, child), erased, gone))
            .await?;
        Ok(result.map_err(|error| match error {
            SqliteError::ExecutionNotFound(_) => {
                format!("the file of the scrub holds no run of the parent {parent}")
            }
            error => error.to_string(),
        }))
    }
}

/// Open the slot file `key` for an erase write, as
/// [`HarvestFleet::open_existing_served`] does. A slot that another host
/// owns gets a front handle to that host.
async fn open_or_front(
    fleet: &HarvestFleet,
    key: &FleetDbKey,
) -> Result<Option<(HarvestSqlite, bool)>, HarvestSqliteError> {
    match fleet.open_existing_served(key).await {
        Err(refusal @ HarvestSqliteError::Fleet(FleetError::NotOwner { .. })) => fleet
            .forward_to_owner(refusal)
            .map(|handle| Some((handle, false))),
        other => other,
    }
}

/// The failure reason of a child in the control file when this process
/// holds no handle of it.
const NO_CONTROL: &str = "this process holds no handle of the control file";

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
