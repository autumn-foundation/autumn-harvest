//! Completion triggers on this runtime.
//!
//! The terminal transaction of a run fires its triggers, as the Postgres
//! terminal commit does. [`composition::close_execution`] calls
//! [`fire_closed`] for the closed run and for each child that its cascade
//! ends. So a cancel, a terminate, a timeout and a cascade fire too. The
//! fires row, the target start and the source terminal commit together.
//!
//! The steps run in the Postgres order:
//!
//! 1. A recorded fork and a quiet live fork fire nothing.
//! 2. The shared plan of `autumn_harvest::completion_trigger` decides each
//!    trigger: skip, record a resolved skip, or start the target.
//! 3. A start first inserts its fires row. A row that exists is a dedupe.
//! 4. The target starts with the run defaults, the fleet ceilings and the
//!    tenant of its source. An oversized input records
//!    `payload_too_large`. Any other start error aborts the terminal
//!    transaction.
//!
//! A quota refusal at the target aborts the terminal transaction too. The
//! Postgres outbox defers such a start instead. The SQLite outbox comes
//! with the admission gate in a later slice, and it must land before a
//! release.
//!
//! Each metric goes through the shared helpers, on every terminal path.
//!
//! [`composition::close_execution`]: crate::composition::close_execution

use std::collections::HashMap;

use autumn_harvest::WorkflowIdReusePolicy;
use autumn_harvest::completion_trigger::{
    CompletionTrigger, CompletionTriggerView, FirePlan, FireSource, OUTCOME_PAYLOAD_TOO_LARGE,
    TerminalState, plan_trigger_fire,
};
use autumn_harvest::event::ForkEffects;
use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest::types::{ExecutionId, StartSource};
use rusqlite::Connection;
use serde_json::Value;
use uuid::Uuid;

use crate::completion_trigger::{self as stored, SourceRun, TriggerFire};
use crate::error::{SqliteError, SqliteResult};
use crate::shard_identity::IdMint;
use crate::store;

use super::RunCeilings;
use super::admission::AdmissionPolicy;
use super::checks::check_input_cap;
use super::fork::is_fork;
use super::run_rows::RunFields;
use super::spec::{WorkflowPolicies, WorkflowPolicy, fresh_run_config};
use super::start_tx::{FreshRun, StartMatrix, start_in_tx};

/// What a terminal transaction reads to fire the triggers of a run.
///
/// [`terminal_effects!`] builds it from the fields of the runtime, beside
/// the open transaction.
#[derive(Clone, Copy)]
pub struct TerminalEffects<'a> {
    /// The policies of each type. A target run takes its run defaults.
    pub policies: &'a WorkflowPolicies,
    /// The registered types. A target input meets the schema of its type.
    pub infos: &'a HashMap<String, WorkflowInfo>,
    /// The fleet ceilings of a target run.
    pub ceilings: RunCeilings,
    /// The recorder of the fire metrics.
    pub metrics: &'a (dyn MetricsRecorder + Send + Sync),
    /// The id mint of a target run.
    pub mint: IdMint<'a>,
}

/// Build the [`TerminalEffects`] of the runtime `$rt`.
///
/// A macro, not a method: it borrows single fields. So the caller can hold
/// a transaction on `$rt.conn` at the same time.
macro_rules! terminal_effects {
    ($rt:ident) => {
        $crate::runtime::completion::TerminalEffects {
            policies: &$rt.workflow_policies,
            infos: &$rt.workflow_infos,
            ceilings: $rt.run_ceilings,
            metrics: &*$rt.metrics,
            mint: $crate::shard_identity::IdMint::new(
                $rt.shard_identity.as_ref(),
                $rt.shard_router.as_ref(),
            ),
        }
    };
}
pub(super) use terminal_effects;

/// How a close fires the completion triggers of the runs that it ends.
#[derive(Clone, Copy)]
pub enum Fire<'a> {
    /// Fire nothing. A start that replaces its prior closes it so, as the
    /// Postgres replace does.
    Off,
    /// Fire for each child that the cascade ends, but not for the closed
    /// run. A reset closes its source so, as on Postgres.
    Children(&'a TerminalEffects<'a>),
    /// Fire for the closed run and for each child that the cascade ends.
    All(&'a TerminalEffects<'a>),
}

impl std::fmt::Debug for Fire<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Off => "Off",
            Self::Children(_) => "Children",
            Self::All(_) => "All",
        })
    }
}

impl<'a> Fire<'a> {
    /// The effects that fire for the closed run, if any.
    pub const fn root(self) -> Option<&'a TerminalEffects<'a>> {
        match self {
            Self::All(effects) => Some(effects),
            Self::Off | Self::Children(_) => None,
        }
    }

    /// The effects that fire for a child that the cascade ends, if any.
    pub const fn children(self) -> Option<&'a TerminalEffects<'a>> {
        match self {
            Self::All(effects) | Self::Children(effects) => Some(effects),
            Self::Off => None,
        }
    }
}

/// The trigger state of a stored row state. A continue-as-new and a live
/// run match none.
fn terminal_state(state: &str) -> Option<TerminalState> {
    match state {
        "COMPLETED" => Some(TerminalState::Completed),
        "FAILED" => Some(TerminalState::Failed),
        "CANCELLED" => Some(TerminalState::Cancelled),
        "TIMED_OUT" => Some(TerminalState::TimedOut),
        "TERMINATED" => Some(TerminalState::Terminated),
        _ => None,
    }
}

/// Fire the triggers of the closed run `exec`, inside its terminal
/// transaction. The row state selects the trigger state.
///
/// # Errors
///
/// Returns a persistence error or a start error of a target. The caller
/// then drops the terminal transaction.
pub fn fire_closed(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    exec: ExecutionId,
    now: i64,
) -> SqliteResult<()> {
    let Some(source) = stored::load_source(conn, exec)? else {
        return Ok(());
    };
    let Some(state) = terminal_state(&source.state) else {
        return Ok(());
    };
    evaluate(conn, effects, exec, &source, state, now)
}

/// Whether the run is a fork that notifies no one at its end. A fork with
/// no readable marker fails safe, as recorded, as on Postgres.
fn skips_completion_effects(
    conn: &Connection,
    exec: ExecutionId,
    source: &SourceRun,
) -> SqliteResult<bool> {
    if !is_fork(source.start_source.as_deref()) {
        return Ok(false);
    }
    let history = store::load_history(conn, exec)?;
    let effects = autumn_harvest::fork_plan::fork_marker(&history)
        .map_or(ForkEffects::Recorded, |(_, effects)| effects);
    Ok(!effects.notifies_completion())
}

/// Evaluate the triggers of `exec` for `state`, as the Postgres
/// `evaluate_triggers_for_execution` does.
fn evaluate(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    exec: ExecutionId,
    source: &SourceRun,
    state: TerminalState,
    now: i64,
) -> SqliteResult<()> {
    if skips_completion_effects(conn, exec, source)? {
        return Ok(());
    }
    let triggers = stored::load_by_source(conn, &source.workflow_name)?;
    let fire_source = FireSource {
        exec_id: exec,
        workflow_id: &source.workflow_id,
        workflow_name: &source.workflow_name,
        error: source.error.as_deref(),
    };
    for trigger in &triggers {
        let schema = || {
            effects
                .infos
                .get(&trigger.target_workflow_name)
                .and_then(|info| info.input_schema)
                .map(|schema| schema())
        };
        match plan_trigger_fire(trigger, state, source.output.as_ref(), &fire_source, schema) {
            FirePlan::Skip { reason } => reason.record(effects.metrics, &trigger.id.to_string()),
            FirePlan::Record { outcome } => {
                let inserted =
                    stored::insert_fire(conn, exec, trigger.id, Some(outcome), None, now * 1000)?;
                record_resolution(effects, trigger.id, inserted, |metrics, name| {
                    metrics.record_completion_trigger_skipped(name, outcome);
                });
            }
            FirePlan::Start {
                target_workflow_id,
                input,
            } => {
                let target = Target {
                    trigger,
                    workflow_id: &target_workflow_id,
                    input,
                };
                start_target(conn, effects, exec, source, target, now)?;
            }
        }
    }
    Ok(())
}

/// Record the metric of a fires row: `first` on its insert, or a dedupe.
fn record_resolution(
    effects: &TerminalEffects<'_>,
    trigger: Uuid,
    inserted: bool,
    first: impl FnOnce(&(dyn MetricsRecorder + Send + Sync), &str),
) {
    let name = trigger.to_string();
    if inserted {
        first(effects.metrics, &name);
    } else {
        effects
            .metrics
            .record_completion_trigger_fired(&name, "deduped");
    }
}

/// The target start that a fire plan asks for.
struct Target<'a> {
    trigger: &'a CompletionTriggerView,
    workflow_id: &'a str,
    input: Value,
}

/// Insert the fires row of the pair, then start the target run.
///
/// This backend has one queue (issue #2948). So a target runs on it,
/// whatever queue its trigger names.
fn start_target(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    exec: ExecutionId,
    source: &SourceRun,
    target: Target<'_>,
    now: i64,
) -> SqliteResult<()> {
    let trigger = target.trigger;
    let target_name = trigger.target_workflow_name.as_str();
    let shard = effects
        .mint
        .slot
        .map_or(0, autumn_harvest::types::ShardId::as_i32);
    let inserted = stored::insert_fire(
        conn,
        exec,
        trigger.id,
        None,
        Some((shard, target_name)),
        now * 1000,
    )?;
    if !inserted {
        record_resolution(effects, trigger.id, false, |_, _| {});
        return Ok(());
    }
    let policy = effects.policies.get(target_name);
    let admission = policy.as_ref().map(WorkflowPolicy::admission);
    let started = check_input_cap(
        &target.input,
        admission.map_or_else(
            || AdmissionPolicy::default().input_cap(),
            AdmissionPolicy::input_cap,
        ),
    )
    .and_then(|()| {
        let mut config = fresh_run_config(policy.as_ref(), effects.ceilings, now)?;
        config.tenant.clone_from(&source.tenant);
        start_in_tx(
            conn,
            target_name,
            Some(target.workflow_id),
            target.input,
            WorkflowIdReusePolicy::default(),
            StartMatrix::Plain,
            FreshRun {
                config: &config,
                started_at: now,
                fields: RunFields {
                    tenant: source.tenant.as_deref(),
                    ..RunFields::default()
                },
                input_check: None,
                admission,
                gated: false,
                mint: effects.mint,
                superseded: Fire::All(effects),
            },
        )
    });
    let name = trigger.id.to_string();
    match started {
        Ok(outcome) if outcome.created => {
            store::stamp_start_source(
                conn,
                outcome.exec_id,
                StartSource::CompletionTrigger.as_str(),
                Some(&exec.to_string()),
            )?;
            effects
                .metrics
                .record_completion_trigger_fired(&name, "started");
        }
        Ok(_) => effects
            .metrics
            .record_completion_trigger_fired(&name, "skipped"),
        Err(SqliteError::PayloadTooLarge { .. }) => {
            tracing::warn!(
                trigger_id = %trigger.id,
                target_workflow_name = %target_name,
                "Oversized trigger input payload; skipping trigger execution."
            );
            stored::set_fire_outcome(conn, exec, trigger.id, OUTCOME_PAYLOAD_TOO_LARGE)?;
            effects
                .metrics
                .record_completion_trigger_fired(&name, OUTCOME_PAYLOAD_TOO_LARGE);
        }
        Err(error) => return Err(error),
    }
    Ok(())
}

impl super::SqliteRuntime {
    /// Make `triggers` the static triggers of this file, as the Postgres
    /// runner does for each shard at boot.
    ///
    /// One transaction deletes each static row that `triggers` no longer
    /// holds, and writes each trigger as a static row. A trigger that a
    /// route stored stays. The plugin calls it at each open, and a failure
    /// fails the open.
    ///
    /// # Errors
    ///
    /// Returns a persistence error. The sync then changed nothing.
    pub fn sync_completion_triggers(&mut self, triggers: &[CompletionTrigger]) -> SqliteResult<()> {
        let now = (self.now_fn)().as_microsecond();
        stored::sync_static(&mut self.conn, triggers, now)
    }

    /// Store one trigger, as `POST /admin/completion-triggers` does.
    ///
    /// A new row is not static. An update of a static row keeps it static.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn put_completion_trigger(&mut self, trigger: &CompletionTrigger) -> SqliteResult<()> {
        let now = (self.now_fn)().as_microsecond();
        stored::upsert(&self.conn, trigger, now)
    }

    /// The triggers of this file, the oldest first.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Corrupt`] for a
    /// damaged row.
    pub fn completion_triggers(&self) -> SqliteResult<Vec<CompletionTriggerView>> {
        stored::list(&self.conn)
    }

    /// The fires row of the pair `(source, trigger)`, if the pair resolved.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn completion_trigger_fire(
        &self,
        source: ExecutionId,
        trigger: Uuid,
    ) -> SqliteResult<Option<TriggerFire>> {
        stored::load_fire(&self.conn, source, trigger)
    }

    /// Evaluate the triggers of `exec` for `state` in one transaction, as
    /// the Postgres `evaluate_triggers_for_execution` does.
    ///
    /// The terminal commit of a run calls the same evaluation. A test or a
    /// repair calls this to deliver a terminal again. A pair that resolved
    /// dedupes, so a repeat call starts no second target.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown run, a
    /// persistence error, or a start error of a target.
    pub fn evaluate_completion_triggers(
        &mut self,
        exec: ExecutionId,
        state: TerminalState,
    ) -> SqliteResult<()> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let source = stored::load_source(&tx, exec)?.ok_or(SqliteError::ExecutionNotFound(exec))?;
        let effects = terminal_effects!(self);
        evaluate(&tx, &effects, exec, &source, state, now)?;
        tx.commit()?;
        Ok(())
    }
}
