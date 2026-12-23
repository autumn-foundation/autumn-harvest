//! PII erasure of a terminal run, as the Postgres `erase_workflow_payloads`
//! does it.
//!
//! An erasure tombstones each payload field of the stored events of a run.
//! The event type, the `seq`, the order and the append time stay, so an
//! erased history still replays structurally. It also tombstones the run
//! row, the signals, the activity rows and the entity state snapshot. The
//! activity rows include the task inputs and their heartbeat checkpoints.
//! It tombstones the input of each external activity handoff too, and the
//! input of each dead letter and the payload of each completion delivery.
//! It deletes the log lines and the cost ledger rows.
//!
//! An erasure also deletes each completion-trigger start of the run that
//! waits in the outbox, as on Postgres. Its fires row records
//! `source_erased`, so the target never starts from the erased output.
//! The cascade reads the fires rows after that delete, so a deleted start
//! is not a target.
//!
//! A purge with a summary policy keeps only a summary of a run. An erasure
//! of that run tombstones the result and the search attributes of the
//! summary, as on Postgres. The cascade reaches a summarized child too. A
//! purge also keeps a delivery that is not `DELIVERED` and its `CALLBACK`
//! dead letter. An erasure of a purged run tombstones both.
//!
//! The gate refuses a run that is not terminal, and a run under an active
//! legal hold. The cascade then erases each terminal child. A child that is
//! not terminal, or under an active hold, is a skip, not a failure.
//!
//! The cascade also reaches each completion-trigger target of the run, as
//! on Postgres. A fires row with no outcome started a target. The target
//! key is `completion-trigger-{trigger}-{source}`. Each run of that key in
//! the tenant of the source takes the gates and the cascade of a child. A
//! target that is not terminal, or held, is in `skipped_trigger_targets`.
//! Each target runs in its own savepoint. So a target whose erasure fails
//! is a failure, and the source still erases. The cascade follows a chain
//! of triggers. The `visited` set stops a cycle.
//!
//! A target starts in the file of its source. A fires row can name a
//! target in another slot file. No transaction spans two files, so
//! [`SqliteRuntime::erase_workflow_payloads_in_fleet`] lists that target.
//! The plugin then erases it in its own file. A runtime with no fleet
//! reports it as a failure that names the source.
//!
//! One write transaction holds the gate reads and every scrub in the file.
//! So a hold set after a list read is still seen, and a failure of the
//! source changes nothing.

use std::collections::HashSet;

use autumn_harvest::completion_trigger::target_workflow_id;
use autumn_harvest::erase::{
    EraseFailure, EraseOutcome, SkippedChild, StartedFire, TargetResolution, TargetTenant,
    TriggerTargetCascade, target_shard_elsewhere, trigger_target_candidates,
    unreached_target_failure,
};
use jiff::Timestamp;
use rusqlite::Connection;
use uuid::Uuid;

use crate::ExecutionId;
use crate::erase as stored;
use crate::error::{SqliteError, SqliteResult};

use super::SqliteRuntime;

/// A trigger target that a fires row places in another slot file.
///
/// No transaction spans two files. So the erasure of a source lists such a
/// target, and the caller erases it in the file of its slot with
/// [`SqliteRuntime::erase_trigger_target_key`].
#[derive(Debug, Clone)]
pub struct TriggerTargetElsewhere {
    /// The source run that started the target.
    pub source: ExecutionId,
    /// The trigger that started the target.
    pub trigger_id: Uuid,
    /// The type of the target run.
    pub target_workflow_name: String,
    /// The business id of the target run.
    pub target_workflow_id: String,
    /// The slot of the file that holds the target run.
    pub target_shard: i32,
    /// The tenant that the cascade keeps to.
    pub tenant: TargetTenant,
    /// `true` when the file of the source holds a run or a summary of the
    /// target key.
    pub local_found: bool,
}

impl TriggerTargetElsewhere {
    /// The fire of this target, as its fires row records it.
    fn fire(&self) -> StartedFire {
        StartedFire {
            trigger_id: self.trigger_id,
            target_workflow_name: self.target_workflow_name.clone(),
            target_shard: Some(self.target_shard),
        }
    }

    /// Run `apply` on the node of `outcome` that erased the source of this
    /// target. The root is the fallback.
    fn at_source_node(&self, outcome: &mut EraseOutcome, apply: impl FnOnce(&mut EraseOutcome)) {
        match outcome.node_mut(&self.source.to_string()) {
            Some(node) => apply(node),
            None => apply(outcome),
        }
    }

    /// Add to `outcome` the failure of a target that `why` keeps out of
    /// reach. The failure goes under the node of the source.
    pub fn report_unreached(&self, outcome: &mut EraseOutcome, why: &str) {
        let failure = unreached_target_failure(
            &self.source,
            &self.fire(),
            &self.target_workflow_id,
            self.target_shard,
            why,
        );
        self.at_source_node(outcome, |node| node.failures.push(failure));
    }

    /// Add to `outcome` the failure of a target with no fleet to reach its
    /// slot file. A target key that the file of the source holds is not a
    /// failure, as on Postgres.
    pub fn report_no_fleet(&self, outcome: &mut EraseOutcome) {
        if !self.local_found {
            self.report_unreached(outcome, NO_FLEET);
        }
    }

    /// Add to `outcome` the cascade that the file of the target gave. The
    /// cascade goes under the node of the source.
    pub fn attach(&self, outcome: &mut EraseOutcome, cascade: TriggerTargetCascade) {
        self.at_source_node(outcome, |node| cascade.attach(node));
    }
}

/// The reason of the failure of a target in another slot file when the
/// runtime has no fleet.
const NO_FLEET: &str = "this runtime has no fleet to reach that slot file";

impl SqliteRuntime {
    /// Erase the payloads of the terminal run `exec` and of its terminal
    /// children, as the Postgres `erase_workflow_payloads` does.
    ///
    /// A repeat is idempotent. It reports no newly tombstoned field. The
    /// `reason` is for the audit row of the caller, as on Postgres.
    ///
    /// A runtime has no fleet. So it cannot reach a trigger target that a
    /// fires row places in another slot file. That target is a failure that
    /// names the source. A key with a run or a summary in this file is not.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown run, and
    /// [`SqliteError::EraseRefused`] for a run that is not terminal or that
    /// is under an active legal hold. A refusal writes nothing. Returns
    /// [`SqliteError::Sqlite`] when a write fails.
    pub fn erase_workflow_payloads(
        &mut self,
        exec: ExecutionId,
        reason: &str,
    ) -> SqliteResult<EraseOutcome> {
        let (mut outcome, elsewhere) = self.erase_workflow_payloads_in_fleet(exec, reason)?;
        for entry in &elsewhere {
            entry.report_no_fleet(&mut outcome);
        }
        Ok(outcome)
    }

    /// As [`erase_workflow_payloads`](Self::erase_workflow_payloads), and
    /// each trigger target that a fires row places in another slot file.
    ///
    /// The caller erases each listed target in the file of its slot, with
    /// [`erase_trigger_target_key`](Self::erase_trigger_target_key). This
    /// file commits first, so a failure there leaves this erasure in place.
    ///
    /// # Errors
    ///
    /// As [`erase_workflow_payloads`](Self::erase_workflow_payloads).
    pub fn erase_workflow_payloads_in_fleet(
        &mut self,
        exec: ExecutionId,
        _reason: &str,
    ) -> SqliteResult<(EraseOutcome, Vec<TriggerTargetElsewhere>)> {
        let now = (self.now_fn)();
        let own_slot = self.own_slot();
        let tx = self.conn.transaction()?;
        let mut visited = HashSet::from([exec]);
        let mut scope = Scope::new(&tx, now, own_slot);
        let outcome = match stored::gate_row(&tx, exec)? {
            Some(gate) => {
                if let Some(refusal) = gate.refusal(&exec, now) {
                    return Err(SqliteError::EraseRefused(refusal));
                }
                scrub_node(&mut scope, exec, &mut visited)?
            }
            // A purge with a summary policy keeps only a summary of the run.
            // An id with no run and no summary is unknown, as on Postgres.
            None => summary_only_node(&mut scope, exec, &mut visited)?
                .ok_or(SqliteError::ExecutionNotFound(exec))?,
        };
        let elsewhere = scope.elsewhere;
        tx.commit()?;
        self.forget_erased(visited);
        Ok((outcome, elsewhere))
    }

    /// Erase in this file each run of the target key of `entry`, as the
    /// file of its source erases a target.
    ///
    /// Each run takes the gates and the cascade of a child. Returns the
    /// cascade, and each target of a chain that a fires row of this file
    /// places in yet another slot file.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] when a read, a savepoint or the
    /// commit fails. The failure of one target is in the cascade.
    pub fn erase_trigger_target_key(
        &mut self,
        entry: &TriggerTargetElsewhere,
    ) -> SqliteResult<(TriggerTargetCascade, Vec<TriggerTargetElsewhere>)> {
        let now = (self.now_fn)();
        let own_slot = self.own_slot();
        let tx = self.conn.transaction()?;
        let mut visited = HashSet::from([entry.source]);
        let mut scope = Scope::new(&tx, now, own_slot);
        let key = TargetKey {
            source: entry.source,
            fire: &entry.fire(),
            workflow_id: &entry.target_workflow_id,
            tenant: &entry.tenant,
        };
        let (cascade, _) = erase_key(&mut scope, &key, &mut visited)?;
        let elsewhere = scope.elsewhere;
        tx.commit()?;
        self.forget_erased(visited);
        Ok((cascade, elsewhere))
    }

    /// The slot of this file, or `None` for a file with no slot identity.
    fn own_slot(&self) -> Option<i32> {
        self.shard_identity
            .as_ref()
            .map(|identity| identity.slot.as_i32())
    }

    /// Drop the cached history of each erased run. The cache holds the
    /// events from before the scrub.
    fn forget_erased(&mut self, visited: HashSet<ExecutionId>) {
        for erased in visited {
            self.history_cache.forget(erased);
        }
    }
}

/// The state that each node of one erasure shares.
struct Scope<'a> {
    /// The connection of the erase transaction.
    conn: &'a Connection,
    /// The clock of the gates.
    now: Timestamp,
    /// The slot of this file. `None` for a file with no slot identity.
    own_slot: Option<i32>,
    /// Each trigger target in another slot file.
    elsewhere: Vec<TriggerTargetElsewhere>,
}

impl<'a> Scope<'a> {
    const fn new(conn: &'a Connection, now: Timestamp, own_slot: Option<i32>) -> Self {
        Self {
            conn,
            now,
            own_slot,
            elsewhere: Vec::new(),
        }
    }
}

/// Scrub the rows of one run that the gate passed, then cascade to its
/// children and to its trigger targets.
fn scrub_node(
    scope: &mut Scope<'_>,
    exec: ExecutionId,
    visited: &mut HashSet<ExecutionId>,
) -> SqliteResult<EraseOutcome> {
    let conn = scope.conn;
    let (events_scrubbed, fields_tombstoned) = stored::scrub_events(conn, exec)?;
    stored::scrub_execution_row(conn, exec)?;
    let signals_scrubbed = stored::scrub_signals(conn, exec)?;
    stored::scrub_activity_rows(conn, exec)?;
    stored::scrub_external_inputs(conn, exec)?;
    let (completion_deliveries_scrubbed, dead_letters_scrubbed) = scrub_payload_copies(conn, exec)?;
    let logs_deleted = stored::delete_logs(conn, exec)?;
    let stream_chunks_deleted = crate::stream_chunks::delete(conn, exec)?;
    let ledger_rows_deleted = stored::delete_ledger(conn, exec)?;
    // Destroy the write ledger digest key of the run, and leave a marker. No
    // ledger row changes, so the keyed chain still verifies.
    crate::write_ledger::destroy_key(conn, exec)?;
    let entity_states_scrubbed = stored::scrub_entity_state(conn, exec)?;
    let trigger_outbox_rows_deleted = stored::drop_trigger_starts(conn, exec)?;
    // A run and its summary do not exist together. The scrub is harmless and
    // idempotent, as on Postgres.
    let summary_scrubbed = stored::scrub_summary(conn, exec)?;
    let (children, skipped_children, failures) = cascade(scope, exec, visited)?;
    // The target of a fire takes the tenant of its source run.
    let tenant = TargetTenant::Known(stored::run_tenant(conn, exec)?);
    let targets = cascade_trigger_targets(scope, exec, &tenant, visited)?;
    let mut outcome = EraseOutcome {
        execution_id: exec.to_string(),
        events_scrubbed,
        fields_tombstoned,
        execution_row_scrubbed: true,
        summary_scrubbed,
        signals_scrubbed,
        logs_deleted,
        stream_chunks_deleted,
        ledger_rows_deleted,
        entity_states_scrubbed,
        completion_deliveries_scrubbed,
        dead_letters_scrubbed,
        trigger_outbox_rows_deleted,
        children,
        skipped_children,
        failures,
        trigger_targets: Vec::new(),
        skipped_trigger_targets: Vec::new(),
        // A file has one residence.
        prior_residences: Vec::new(),
        retired_residences: Vec::new(),
    };
    targets.attach(&mut outcome);
    Ok(outcome)
}

/// Scrub the frozen copies of the output of `exec` that its run row does
/// not hold, as the Postgres `scrub_payload_copies` does. Returns
/// `(completion_deliveries_scrubbed, dead_letters_scrubbed)`.
///
/// Both tables key on the run id alone, so the scrub works with and without
/// a run row. Retention keeps a delivery that is not `DELIVERED` and its
/// `CALLBACK` dead letter. Each still holds the result or the error of the
/// run.
fn scrub_payload_copies(conn: &Connection, exec: ExecutionId) -> SqliteResult<(usize, usize)> {
    Ok((
        stored::scrub_completion_deliveries(conn, exec)?,
        stored::scrub_dead_letters(conn, exec)?,
    ))
}

/// Scrub the summary of a purged run, then cascade to its children, as the
/// Postgres `erase_summary_only_node` does.
///
/// The purge removed most rows of the run. It kept a waiting trigger start,
/// a delivery that is not `DELIVERED` and a `CALLBACK` dead letter. So only
/// the summary and those rows hold its data. Returns `None` when
/// `exec` has none of them and no child.
fn summary_only_node(
    scope: &mut Scope<'_>,
    exec: ExecutionId,
    visited: &mut HashSet<ExecutionId>,
) -> SqliteResult<Option<EraseOutcome>> {
    let conn = scope.conn;
    let summary_scrubbed = stored::scrub_summary(conn, exec)?;
    // A live key is data to erase, even with no run row. The run is gone, so
    // no attempt can add a key, and this path leaves no marker.
    let key_destroyed = crate::write_ledger::delete_keys_of_run(conn, exec)?;
    // The purge keeps the outbox rows of the run, so a waiting start still
    // holds a copy of the erased output.
    let trigger_outbox_rows_deleted = stored::drop_trigger_starts(conn, exec)?;
    let (completion_deliveries_scrubbed, dead_letters_scrubbed) = scrub_payload_copies(conn, exec)?;
    let (children, skipped_children, failures) = cascade(scope, exec, visited)?;
    // A summary keeps no tenant. A linked run of the key gives it.
    let targets = cascade_trigger_targets(scope, exec, &TargetTenant::Unknown, visited)?;
    if !summary_scrubbed
        && !key_destroyed
        && completion_deliveries_scrubbed == 0
        && dead_letters_scrubbed == 0
        && trigger_outbox_rows_deleted == 0
        && children.is_empty()
        && skipped_children.is_empty()
        && targets.is_empty()
    {
        return Ok(None);
    }
    let mut outcome = EraseOutcome {
        execution_id: exec.to_string(),
        events_scrubbed: 0,
        fields_tombstoned: 0,
        execution_row_scrubbed: false,
        summary_scrubbed,
        signals_scrubbed: 0,
        // The purge removed the log lines, the stream chunks, the ledger
        // rows and the entity state of the run.
        logs_deleted: 0,
        stream_chunks_deleted: 0,
        ledger_rows_deleted: 0,
        entity_states_scrubbed: 0,
        completion_deliveries_scrubbed,
        dead_letters_scrubbed,
        trigger_outbox_rows_deleted,
        children,
        skipped_children,
        failures,
        trigger_targets: Vec::new(),
        skipped_trigger_targets: Vec::new(),
        prior_residences: Vec::new(),
        retired_residences: Vec::new(),
    };
    targets.attach(&mut outcome);
    Ok(Some(outcome))
}

/// The cascade of one run: the erased children, the skipped children and
/// the failures.
type Cascade = (Vec<EraseOutcome>, Vec<SkippedChild>, Vec<EraseFailure>);

/// Erase each child of `exec` that the gate passes.
///
/// The gate of each child is read again here, so a hold placed on a child
/// after a list read is still seen. The `visited` set guards against a
/// cycle of `parent_exec_id` links.
fn cascade(
    scope: &mut Scope<'_>,
    exec: ExecutionId,
    visited: &mut HashSet<ExecutionId>,
) -> SqliteResult<Cascade> {
    let mut children = Vec::new();
    let mut skipped = Vec::new();
    let failures = Vec::new();
    for child in stored::child_ids(scope.conn, exec)? {
        if !visited.insert(child) {
            continue;
        }
        match resolve_node(scope, child, visited)? {
            TargetResolution::Erased(outcome) => children.push(*outcome),
            TargetResolution::Skipped(skip) => skipped.push(skip),
            TargetResolution::Gone => {}
        }
    }
    Ok((children, skipped, failures))
}

/// Gate and erase the run `exec`, as a child of an erased run.
///
/// A run that is not terminal, or under an active hold, is a skip. A
/// purged run keeps only its summary. A run with no row and no summary is
/// gone.
fn resolve_node(
    scope: &mut Scope<'_>,
    exec: ExecutionId,
    visited: &mut HashSet<ExecutionId>,
) -> SqliteResult<TargetResolution> {
    let Some(gate) = stored::gate_row(scope.conn, exec)? else {
        return Ok(summary_only_node(scope, exec, visited)?
            .map_or(TargetResolution::Gone, |outcome| {
                TargetResolution::Erased(Box::new(outcome))
            }));
    };
    if let Some(skip) = gate.child_skip(&exec, scope.now) {
        return Ok(TargetResolution::Skipped(skip));
    }
    Ok(TargetResolution::Erased(Box::new(scrub_node(
        scope, exec, visited,
    )?)))
}

/// One target key of a started fire.
struct TargetKey<'a> {
    /// The source run of the fire.
    source: ExecutionId,
    /// The fire, as its fires row records it.
    fire: &'a StartedFire,
    /// The business id of the target run.
    workflow_id: &'a str,
    /// The tenant that the cascade keeps to.
    tenant: &'a TargetTenant,
}

/// Erase each completion-trigger target that the run `source` started.
///
/// A started fire names the target type. The target key is
/// `completion-trigger-{trigger}-{source}`. Each run of that key in
/// `tenant` takes the gates and the cascade of a child. So a target that is
/// not terminal or held is a skip. A target that fired a trigger of its own
/// is a source too. The `visited` set of the child cascade stops a cycle.
///
/// A fires row that places the target in another slot file goes to the
/// `elsewhere` list of the scope. The caller erases it in that file.
fn cascade_trigger_targets(
    scope: &mut Scope<'_>,
    source: ExecutionId,
    tenant: &TargetTenant,
    visited: &mut HashSet<ExecutionId>,
) -> SqliteResult<TriggerTargetCascade> {
    let mut cascade = TriggerTargetCascade::default();
    for fire in stored::started_trigger_fires(scope.conn, source)? {
        let workflow_id = target_workflow_id(fire.trigger_id, source);
        let key = TargetKey {
            source,
            fire: &fire,
            workflow_id: &workflow_id,
            tenant,
        };
        let (local, local_found) = erase_key(scope, &key, visited)?;
        cascade.extend(local);
        let Some(target_shard) = target_shard_elsewhere(scope.own_slot, &fire) else {
            continue;
        };
        // The file of the target cannot read the source row. So the entry
        // carries the tenant that this file resolved.
        let runs = stored::key_runs(scope.conn, &fire.target_workflow_name, &workflow_id)?;
        let tenant = tenant
            .scope(source, &runs)
            .map_or(TargetTenant::Unknown, |scope| {
                TargetTenant::Known(scope.map(str::to_owned))
            });
        scope.elsewhere.push(TriggerTargetElsewhere {
            source,
            trigger_id: fire.trigger_id,
            target_workflow_name: fire.target_workflow_name.clone(),
            target_workflow_id: workflow_id,
            target_shard,
            tenant,
            local_found,
        });
    }
    Ok(cascade)
}

/// Erase each run of one target key in this file. Returns the cascade and
/// `true` when the key has a run or a summary here in the tenant scope.
///
/// Each target runs in its own savepoint. An error rolls back only the
/// writes of that target. It becomes a failure of that target, and the
/// source erasure goes on. The `elsewhere` entries of a target that rolls
/// back go too.
fn erase_key(
    scope: &mut Scope<'_>,
    key: &TargetKey<'_>,
    visited: &mut HashSet<ExecutionId>,
) -> SqliteResult<(TriggerTargetCascade, bool)> {
    let name = key.fire.target_workflow_name.as_str();
    let runs = stored::key_runs(scope.conn, name, key.workflow_id)?;
    let summaries = stored::key_summaries(scope.conn, name, key.workflow_id)?;
    let candidates = trigger_target_candidates(key.source, key.tenant, &runs, &summaries);
    let mut cascade = TriggerTargetCascade::default();
    for id in &candidates {
        let target = ExecutionId::from_uuid(*id);
        // A target is erased once. The set also stops a cycle of triggers,
        // and a target that is also a child.
        if !visited.insert(target) {
            continue;
        }
        let mark = scope.elsewhere.len();
        let conn = scope.conn;
        let result = in_target_savepoint(conn, || resolve_node(scope, target, visited))?;
        if result.is_err() {
            scope.elsewhere.truncate(mark);
        }
        cascade.record(
            key.fire.trigger_id,
            *id,
            result.map_err(|error| error.to_string()),
        );
    }
    Ok((cascade, !candidates.is_empty()))
}

/// Run `body` inside the savepoint of one trigger target.
///
/// An error of `body` rolls back to the savepoint. The inner result holds
/// that error. The outer result fails only when the savepoint itself fails.
/// A rollback also undoes the sanction row of a scrub that `body` began.
fn in_target_savepoint<T>(
    conn: &Connection,
    body: impl FnOnce() -> SqliteResult<T>,
) -> SqliteResult<SqliteResult<T>> {
    conn.execute_batch("SAVEPOINT harvest_erase_target")?;
    match body() {
        Ok(value) => {
            conn.execute_batch("RELEASE harvest_erase_target")?;
            Ok(Ok(value))
        }
        Err(error) => {
            conn.execute_batch("ROLLBACK TO harvest_erase_target; RELEASE harvest_erase_target")?;
            Ok(Err(error))
        }
    }
}
