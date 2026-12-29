//! Completion triggers and completion callbacks on this runtime.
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
//! 2. The completion callbacks write one delivery row for each matching
//!    target, as `enqueue_completion_deliveries` does on Postgres.
//! 3. The shared plan of `autumn_harvest::completion_trigger` decides each
//!    trigger: skip, record a resolved skip, or start the target.
//! 4. An active admission gate on the target drops the start. Its fires
//!    row records `admission_blocked`, and the block counts once.
//! 5. A start then inserts its fires row. A row that exists is a dedupe.
//! 6. The target starts with the run defaults, the fleet ceilings and the
//!    tenant of its source. An oversized input records
//!    `payload_too_large`.
//! 7. A full quota at the target defers the start. The start rolls back to
//!    its savepoint, and an outbox row keeps the encoded input and the
//!    tenant. [`super::completion_outbox`] relays the row on a later pass.
//!    Any other start error aborts the terminal transaction.
//!
//! Each metric goes through the shared helpers, on every terminal path.
//!
//! A run that a remote verdict closes fires with the target types of the
//! decider. The schema check, the gate owner, the input cap, the start and
//! the outbox row read the frozen target first, see `frozen_or`. A fire
//! with no frozen target reads the frozen policy of its target type. Only
//! a fire with neither reads the registry of this process. The frozen
//! keys apply only to the input that the decider planned, see
//! [`target_keys`]. A fire of another input waits in the outbox when this
//! process has no key expression for it.
//!
//! [`composition::close_execution`]: crate::composition::close_execution

use std::collections::HashMap;

use autumn_harvest::completion_callback::{
    CallbackRuntimeConfig, DeliveryFacts, plan_deliveries, stored_callback_targets_text,
};
use autumn_harvest::completion_trigger::{
    CompletionTrigger, CompletionTriggerView, FirePlan, FireSource, OUTCOME_ADMISSION_BLOCKED,
    OUTCOME_PAYLOAD_TOO_LARGE, TerminalState, plan_trigger_fire,
};
use autumn_harvest::event::ForkEffects;
use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest::types::{ExecutionId, ShardId, StartSource};
use autumn_harvest::{WorkflowHandlerFn, WorkflowIdReusePolicy};
use rusqlite::Connection;
use serde_json::Value;
use uuid::Uuid;

use crate::completion_callback::{DeliveryRun, insert_delivery};
use crate::completion_trigger::{self as stored, NewOutboxRow, SourceRun, TriggerFire};
use crate::composition::{Delivery, Registry};
use crate::error::{SqliteError, SqliteResult};
use crate::remote_decision::FrozenRun;
use crate::shard_identity::IdMint;
use crate::store;

use super::RunCeilings;
use super::admission::{AdmissionPolicy, RunKeys};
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
    /// The codecs of the column form of an outbox input and of a callback
    /// payload.
    pub codecs: &'a PayloadCodecs,
    /// The completion-callback config. `None` writes no delivery row.
    pub callbacks: Option<&'a CallbackRuntimeConfig>,
    /// Where a target start reads its admission gates.
    pub gates: super::admission::gate::GateSource<'a>,
    /// The probe over the files of a slot fleet. A target with no trigger
    /// queue reads the schedule queue of the default slot through it.
    pub fleet: Option<&'a dyn crate::fleet_occupancy::FleetOccupancy>,
    /// The types that the remote verdict in settle froze. A fire of its run
    /// reads the frozen target first, see `frozen_or`. `None` outside a
    /// remote settle.
    pub frozen: Option<&'a crate::frozen::FrozenRuns>,
}

impl TerminalEffects<'_> {
    /// What the composition commands of a cycle read, over the handlers
    /// `workflows` of the same runtime.
    ///
    /// Each commit path of a cycle builds its registry here. So a new field
    /// reaches the suspending, the completing, the failing, the continuing
    /// and the cancelled cycle at once.
    pub fn registry<'a>(
        &'a self,
        workflows: &'a autumn_harvest::workflow_table::WorkflowTable<WorkflowHandlerFn>,
    ) -> Registry<'a> {
        Registry {
            workflows,
            policies: self.policies,
            ceilings: self.ceilings,
            fire: Fire::All(self),
            metrics: self.metrics,
            // A file with a fleet occupancy probe sits in slot mode, beside
            // other files.
            delivery: Delivery {
                caller_slot: self.mint.slot.unwrap_or(ShardId::UNENCODED),
                multi_file: self.fleet.is_some(),
            },
            frozen: self.frozen,
        }
    }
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
            codecs: &$rt.payload_codecs,
            callbacks: $rt.callback_config.as_deref(),
            gates: $crate::runtime::admission::gate::gate_source!($rt),
            fleet: $rt.fleet_occupancy.as_deref(),
            frozen: $rt.remote_decisions.frozen.as_ref(),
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
    enqueue_deliveries(conn, effects, exec, source, state, now)?;
    let triggers = stored::load_by_source(conn, &source.workflow_name)?;
    let fire_source = FireSource {
        exec_id: exec,
        workflow_id: &source.workflow_id,
        workflow_name: &source.workflow_name,
        error: source.error.as_deref(),
    };
    for trigger in &triggers {
        // The target that a remote verdict froze wins, see `frozen_or`.
        let frozen = effects.frozen.and_then(|runs| {
            runs.target(
                exec,
                trigger.id,
                &trigger.target_workflow_name,
                (state, source.error.as_deref()),
            )
        });
        // The frozen policy of the type holds for a close with no frozen
        // target, such as a close that the decider did not plan.
        let typed = effects
            .frozen
            .and_then(|runs| runs.target_type(exec, &trigger.target_workflow_name));
        let schema = || match (frozen, typed) {
            (Some(target), _) => target.input_schema.clone(),
            (None, Some(ty)) => ty.input_schema.clone(),
            (None, None) => effects
                .infos
                .get(&trigger.target_workflow_name)
                .and_then(|info| info.input_schema)
                .map(|schema| schema()),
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
                // The frozen type applies to each input. Only its keys
                // depend on the planned input, see `target_keys`.
                let frozen = frozen.and_then(|target| target.run.as_ref());
                let thawed = match (frozen, typed) {
                    (None, Some(ty)) => Some(thawed_type(ty, &input)?),
                    _ => None,
                };
                let frozen = frozen.or(thawed.as_ref());
                let target = Target {
                    trigger,
                    workflow_id: &target_workflow_id,
                    input,
                    frozen,
                    awaits_type: awaits_type(effects, exec, trigger, frozen),
                };
                start_target(conn, effects, exec, source, &target, now)?;
            }
        }
    }
    Ok(())
}

/// Write the completion-callback delivery rows of `exec` for `state`, as
/// the Postgres `enqueue_completion_deliveries` does.
///
/// A runtime with no config writes none. The shared plan decides the rows
/// and checks each target against the live SSRF policy again. Each payload
/// takes the column form of the runtime codec, as the Postgres row does.
fn enqueue_deliveries(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    exec: ExecutionId,
    source: &SourceRun,
    state: TerminalState,
    now: i64,
) -> SqliteResult<()> {
    let Some(config) = effects.callbacks else {
        return Ok(());
    };
    let per_run =
        stored_callback_targets_text(exec.as_uuid(), source.completion_callbacks.as_deref());
    let facts = DeliveryFacts {
        exec_id: exec.as_uuid(),
        workflow_name: &source.workflow_name,
        workflow_id: &source.workflow_id,
        state,
        error: source.error.as_deref(),
        completed_at: source
            .closed_at_us
            .and_then(|us| jiff::Timestamp::from_microsecond(us).ok()),
    };
    // The stored output is plaintext, so the plan decodes nothing.
    let planned = plan_deliveries(config, &per_run, &facts, || Ok(source.output.clone()))
        .map_err(crate::codec::user_error)?;
    let run = DeliveryRun {
        exec,
        workflow_name: &source.workflow_name,
        workflow_id: &source.workflow_id,
    };
    for delivery in &planned {
        let payload = effects
            .codecs
            .encode_column(&delivery.payload)
            .map_err(crate::codec::user_error)?;
        insert_delivery(conn, &run, delivery, &payload.to_string(), now)?;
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
    /// The type of the target that a remote verdict froze. `None` reads
    /// the registry of this process.
    frozen: Option<&'a FrozenRun>,
    /// Whether the start waits in the outbox until this process registers
    /// the target type, see [`awaits_type`].
    awaits_type: bool,
}

/// Whether the start of `trigger` in the remote settle of `exec` waits for
/// a registration of its target type.
///
/// A start can have no frozen type, on a process that does not register
/// the type. It then has no quota key, no concurrency limit and no run
/// timeout. When the decider could have frozen them, the start waits in
/// the outbox, see `FrozenRuns::awaits_type`. The relay starts it once a
/// restart of this process registers the type. The wait has a bound. After
/// it, the relay starts the target with no declared values, as on Postgres.
/// An inline cycle and a cascade close never wait: the registry of this
/// process applies to them, as on Postgres.
fn awaits_type(
    effects: &TerminalEffects<'_>,
    exec: ExecutionId,
    trigger: &CompletionTriggerView,
    frozen: Option<&FrozenRun>,
) -> bool {
    let name = trigger.target_workflow_name.as_str();
    frozen.is_none()
        && effects
            .frozen
            .is_some_and(|runs| runs.awaits_type(exec, trigger.id, name))
        && effects.policies.get(name).is_none()
}

/// The frozen type of a target run of the frozen policy `ty` with `input`.
///
/// The keys resolve with the key expressions of the decider, with the
/// shared rule of a registered policy. The digest names `input`, so the
/// keys apply to this input only, see [`FrozenRun::planned_for`].
///
/// # Errors
///
/// Returns an error of the key resolution other than a refused quota key.
/// A refused key is frozen, so the start fails with it.
fn thawed_type(
    ty: &crate::remote_decision::FrozenTargetType,
    input: &Value,
) -> SqliteResult<FrozenRun> {
    let exprs = super::admission::KeyExprs {
        concurrency: ty
            .concurrency_key_expr
            .as_deref()
            .zip(ty.policy.concurrency.map(|policy| policy.limit)),
        quota: ty.quota_key_expr.as_deref(),
        batch: ty.batch,
    };
    let (keys, quota_key_refusal) = exprs.frozen_keys(input)?;
    Ok(FrozenRun {
        concurrency_key: keys.concurrency,
        quota_key: keys.quota,
        quota_key_refusal,
        input_digest: Some(Value::String(crate::remote_decision::input_digest(input))),
        ..ty.policy.clone()
    })
}

/// The policy of a target run of `name`: the type that a remote verdict
/// froze, else the registry of this process. `None` for a type that
/// neither holds.
pub(super) fn target_policy(
    effects: &TerminalEffects<'_>,
    name: &str,
    frozen: Option<&FrozenRun>,
) -> Option<WorkflowPolicy> {
    frozen.map_or_else(
        || effects.policies.get(name),
        |run| Some(WorkflowPolicy::thawed(run)),
    )
}

/// The admission keys of a target start.
pub(super) enum TargetKeys {
    /// No type is frozen. The start resolves the keys with the registry
    /// of this process.
    Registry,
    /// The keys of the frozen type for the input of the start.
    Frozen(RunKeys),
    /// The frozen type is keyed, and this process has no key expression
    /// for the input of the start. The start waits in the outbox.
    Unresolved,
}

/// The admission keys of a start of the target type `name` with `input`.
///
/// The frozen keys apply to the input that the decider planned. An
/// operator can change the mapping of a trigger before the settle. The
/// driver then plans another input, and the old keys must never admit it.
/// The other frozen values do not depend on the input, so they still
/// apply. Only the key expressions come from the registry of this process.
///
/// A run of a decider of an older build has no input digest. No input
/// matches it, so its keys never apply. The start resolves the keys of
/// its input with the key expressions of this process, as for a changed
/// mapping. So a digestless key never admits the input of a changed
/// mapping.
///
/// # Errors
///
/// Returns the refusal of a quota key over its cap, as an inline start
/// does.
pub(super) fn target_keys(
    effects: &TerminalEffects<'_>,
    name: &str,
    frozen: Option<&FrozenRun>,
    input: &Value,
) -> SqliteResult<TargetKeys> {
    frozen.map_or(Ok(TargetKeys::Registry), |run| {
        frozen_target_keys(effects, name, run, input)
    })
}

/// The admission keys of a start of the frozen type `run` with `input`,
/// see [`target_keys`].
fn frozen_target_keys(
    effects: &TerminalEffects<'_>,
    name: &str,
    run: &FrozenRun,
    input: &Value,
) -> SqliteResult<TargetKeys> {
    if run.planned_for(input) {
        return RunKeys::frozen(&run.admission()).map(TargetKeys::Frozen);
    }
    let registry = effects.policies.get(name);
    let thawed = WorkflowPolicy::thawed(run);
    thawed
        .admission()
        .rekeyed(registry.as_ref().map(WorkflowPolicy::admission))
        .map_or(Ok(TargetKeys::Unresolved), |policy| {
            policy.run_keys(input).map(TargetKeys::Frozen)
        })
}

/// The owner of the target type `name`: the owner that a remote verdict
/// froze, else the owner of the registry of this process.
pub(super) fn target_owner<'a>(
    effects: &TerminalEffects<'_>,
    name: &str,
    frozen: Option<&'a FrozenRun>,
) -> Option<&'a str> {
    frozen.map_or_else(
        || {
            effects
                .policies
                .get(name)
                .and_then(|policy| policy.admission().owner)
        },
        |run| run.owner.as_deref(),
    )
}

/// The task queue of a target run of `target_name`, as the Postgres
/// `resolve_target_queue` picks it.
///
/// The queue of the trigger comes first. Else the queue of the schedule of
/// the target type applies, else `default`. The schedule is read in this
/// file first. Slot mode keeps each workflow schedule in the file of the
/// default slot. So a miss in another file reads that file next. Postgres
/// reads the default shard the same way. A schedule that does not read gives
/// `default`, as the Postgres lookup does. The gate check and the start use
/// the same queue.
pub(super) fn target_queue(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    trigger_queue: Option<&str>,
    target_name: &str,
) -> String {
    if let Some(queue) = trigger_queue {
        return queue.to_string();
    }
    crate::schedule::stored_queue(conn, target_name)
        .ok()
        .flatten()
        .or_else(|| default_slot_queue(effects, target_name))
        .unwrap_or_else(|| store::DEFAULT_QUEUE.to_string())
}

/// The schedule queue of `target_name` in the file of the default slot.
///
/// A file with no fleet probe has no such file. The file of the default
/// slot already read its own row, so it reads nothing here.
fn default_slot_queue(effects: &TerminalEffects<'_>, target_name: &str) -> Option<String> {
    let fleet = effects.fleet?;
    if effects.mint.slot == Some(fleet.router().default_shard()) {
        return None;
    }
    fleet.default_slot_schedule_queue(target_name)
}

/// The shard of a target run: the slot of the mint, or 0.
fn target_shard(effects: &TerminalEffects<'_>) -> i32 {
    effects
        .mint
        .slot
        .map_or(0, autumn_harvest::types::ShardId::as_i32)
}

/// Run `body` inside a savepoint of `conn`. An error rolls back each write
/// of `body`, and the outer transaction goes on.
///
/// # Errors
///
/// Returns the error of `body`, or a persistence error of the savepoint.
pub(super) fn in_savepoint<T>(
    conn: &Connection,
    body: impl FnOnce() -> SqliteResult<T>,
) -> SqliteResult<T> {
    conn.execute_batch("SAVEPOINT harvest_trigger_start")?;
    match body() {
        Ok(value) => {
            conn.execute_batch("RELEASE harvest_trigger_start")?;
            Ok(value)
        }
        Err(error) => {
            conn.execute_batch("ROLLBACK TO harvest_trigger_start; RELEASE harvest_trigger_start")?;
            Err(error)
        }
    }
}

/// One fresh target run of a trigger.
pub(super) struct TargetStart<'a> {
    /// The target type.
    pub name: &'a str,
    /// The workflow id of the target run.
    pub workflow_id: &'a str,
    /// The target input, as plaintext.
    pub input: Value,
    /// The tenant of the source run.
    pub tenant: Option<&'a str>,
    /// The task queue of the target run. See [`target_queue`].
    pub queue: &'a str,
    /// The source run. The target records it as its start source.
    pub source: ExecutionId,
    /// The type of the target that a remote verdict froze. `None` reads
    /// the registry of this process.
    pub frozen: Option<&'a FrozenRun>,
}

/// Start the target run in a savepoint, with the run defaults, the fleet
/// ceilings and the tenant of its source.
///
/// A refusal rolls back each write of the start, so the caller can defer
/// it. The caller checks the input cap and the gate first. `None` when the
/// keys of the frozen type do not resolve, see [`target_keys`]. The start
/// then writes nothing, and the caller defers it.
///
/// # Errors
///
/// Returns the start error, such as [`SqliteError::QuotaExceeded`].
pub(super) fn start_target_run(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    target: TargetStart<'_>,
    now: i64,
) -> SqliteResult<Option<super::StartOutcome>> {
    let frozen_keys = match target_keys(effects, target.name, target.frozen, &target.input)? {
        TargetKeys::Registry => None,
        TargetKeys::Frozen(keys) => Some(keys),
        TargetKeys::Unresolved => return Ok(None),
    };
    let policy = target_policy(effects, target.name, target.frozen);
    let admission = policy.as_ref().map(WorkflowPolicy::admission);
    let config = fresh_run_config(policy.as_ref(), effects.ceilings, now)?
        .of_caller(target.tenant, Some(target.queue));
    in_savepoint(conn, || {
        let outcome = start_in_tx(
            conn,
            target.name,
            Some(target.workflow_id),
            target.input,
            WorkflowIdReusePolicy::default(),
            StartMatrix::Plain,
            FreshRun {
                config: &config,
                started_at: now,
                fields: RunFields {
                    tenant: target.tenant,
                    queue: Some(target.queue),
                    ..RunFields::default()
                },
                input_check: None,
                admission,
                frozen_keys: frozen_keys.as_ref(),
                gated: None,
                shed: None,
                mint: effects.mint,
                superseded: Fire::All(effects),
                metrics: effects.metrics,
            },
        )?;
        if outcome.created {
            store::stamp_start_source(
                conn,
                outcome.exec_id,
                StartSource::CompletionTrigger.as_str(),
                Some(&target.source.to_string()),
            )?;
        }
        Ok(Some(outcome))
    })
}

/// Drop a target start that an active gate matches, as the Postgres
/// evaluation does before its fires insert. The gate matches the queue
/// `queue` of the target run.
///
/// The fires row of the pair records `admission_blocked`. Its insert counts
/// the block. A pair that resolved before counts a dedupe. Returns `true`
/// when a gate matched.
fn gate_blocks(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    exec: ExecutionId,
    trigger: Uuid,
    (target_name, queue, frozen): (&str, &str, Option<&FrozenRun>),
    now: i64,
) -> SqliteResult<bool> {
    let owner = target_owner(effects, target_name, frozen);
    // A trigger start continues admitted work. So a gate store that does
    // not answer gives the gates of its last good read, and the start
    // matches them. The Postgres start matches its cached gates the same way.
    let run = super::admission::gate::NewRun {
        workflow_name: target_name,
        queue,
        owner,
    };
    let gate = super::admission::gate::blocking_gate(
        conn,
        effects.gates,
        run,
        super::admission::gate::OnUnread::Proceed,
    )?;
    let Some(gate) = gate else {
        return Ok(false);
    };
    let inserted = stored::insert_fire(
        conn,
        exec,
        trigger,
        Some(OUTCOME_ADMISSION_BLOCKED),
        Some((target_shard(effects), target_name)),
        now * 1000,
    )?;
    tracing::info!(
        trigger_id = %trigger,
        target_workflow_name = %target_name,
        reason = %gate.reason,
        "completion trigger target blocked by an admission gate; dropped"
    );
    record_resolution(effects, trigger, inserted, |metrics, _| {
        metrics.record_admission_blocked(
            gate.scope.kind_str(),
            autumn_harvest::admission_gate::reason_label(&gate.reason),
        );
    });
    Ok(true)
}

/// Defer a target start that the quota of its target refused, or a start
/// that waits for its target type, see [`awaits_type`].
///
/// The outbox row keeps the column form of the input, the tenant of the
/// source and the start limits of the fire. It also keeps the type that a
/// remote verdict froze, so the relay starts the target with it. A row
/// that waits for its type says so, and the relay keeps it until this
/// process registers the type or the wait ends. The fire counts `started`,
/// as on Postgres.
fn defer_to_outbox(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    exec: ExecutionId,
    source: &SourceRun,
    target: &Target<'_>,
    now: i64,
) -> SqliteResult<()> {
    let target_name = target.trigger.target_workflow_name.as_str();
    let admission = target_policy(effects, target_name, target.frozen)
        .map(|policy| policy.admission().clone())
        .unwrap_or_default();
    // A key that does not resolve stays empty. The relay resolves it
    // again before it starts the target.
    let keys = match target_keys(effects, target_name, target.frozen, &target.input)? {
        TargetKeys::Registry => admission.run_keys(&target.input)?,
        TargetKeys::Frozen(keys) => keys,
        TargetKeys::Unresolved => RunKeys::default(),
    };
    let encoded = effects
        .codecs
        .encode_column(&target.input)
        .map_err(crate::codec::user_error)?;
    // The digest of the planned input takes the column rule of the input.
    let frozen = target
        .frozen
        .map(|run| run.map_digest(|digest| effects.codecs.encode_column(digest)))
        .transpose()
        .map_err(crate::codec::user_error)?;
    let priority = serde_json::to_string(&autumn_harvest::types::Priority::default())?;
    stored::insert_outbox(
        conn,
        &NewOutboxRow {
            source: exec,
            trigger: target.trigger.id,
            target_shard: target_shard(effects),
            target_workflow_name: target_name,
            target_workflow_id: target.workflow_id,
            target_input: &encoded,
            concurrency_key: keys.concurrency.as_deref(),
            concurrency_limit: admission.concurrency.map(|c| c.limit),
            priority: &priority,
            max_workflow_input_bytes: admission.input_cap(),
            tenant: source.tenant.as_deref(),
            queue_name: target.trigger.queue_name.as_deref(),
            frozen: frozen.as_ref(),
            awaits_type: target.awaits_type,
        },
        now * 1000,
    )?;
    tracing::debug!(
        trigger_id = %target.trigger.id,
        target_workflow_name = %target_name,
        "completion trigger target quota is full; the start waits in the outbox"
    );
    effects
        .metrics
        .record_completion_trigger_fired(&target.trigger.id.to_string(), "started");
    Ok(())
}

/// Insert the fires row of the pair, then start the target run on the
/// queue of [`target_queue`].
fn start_target(
    conn: &Connection,
    effects: &TerminalEffects<'_>,
    exec: ExecutionId,
    source: &SourceRun,
    target: &Target<'_>,
    now: i64,
) -> SqliteResult<()> {
    let trigger = target.trigger;
    let target_name = trigger.target_workflow_name.as_str();
    let queue = target_queue(conn, effects, trigger.queue_name.as_deref(), target_name);
    let gated = (target_name, queue.as_str(), target.frozen);
    if gate_blocks(conn, effects, exec, trigger.id, gated, now)? {
        return Ok(());
    }
    let inserted = stored::insert_fire(
        conn,
        exec,
        trigger.id,
        None,
        Some((target_shard(effects), target_name)),
        now * 1000,
    )?;
    if !inserted {
        record_resolution(effects, trigger.id, false, |_, _| {});
        return Ok(());
    }
    if target.awaits_type {
        tracing::warn!(
            trigger_id = %trigger.id,
            target_workflow_name = %target_name,
            "the decider froze no admission for the target, and this process does not \
             register its type; the start waits in the outbox until it does"
        );
        return defer_to_outbox(conn, effects, exec, source, target, now);
    }
    let cap = target_policy(effects, target_name, target.frozen).map_or_else(
        || AdmissionPolicy::default().input_cap(),
        |policy| policy.admission().input_cap(),
    );
    let started = check_input_cap(&target.input, cap).and_then(|()| {
        start_target_run(
            conn,
            effects,
            TargetStart {
                name: target_name,
                workflow_id: target.workflow_id,
                input: target.input.clone(),
                tenant: source.tenant.as_deref(),
                queue: &queue,
                source: exec,
                frozen: target.frozen,
            },
            now,
        )
    });
    let name = trigger.id.to_string();
    match started {
        Ok(Some(outcome)) if outcome.created => effects
            .metrics
            .record_completion_trigger_fired(&name, "started"),
        Ok(None) => {
            tracing::warn!(
                trigger_id = %trigger.id,
                target_workflow_name = %target_name,
                "no key expression of this process resolves the keys of the frozen target; \
                 the start waits in the outbox"
            );
            defer_to_outbox(conn, effects, exec, source, target, now)?;
        }
        Ok(Some(_)) => effects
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
        Err(SqliteError::QuotaExceeded { .. }) => {
            defer_to_outbox(conn, effects, exec, source, target, now)?;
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

    /// Store one trigger, as `POST /admin/completion-triggers` does, and
    /// return the stored row.
    ///
    /// A new row is not static. The builder owns a static row, so the id of
    /// one is refused, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::StaticCompletionTrigger`] for the id of a
    /// static trigger, or a persistence error.
    pub fn put_completion_trigger(
        &mut self,
        trigger: &CompletionTrigger,
    ) -> SqliteResult<CompletionTriggerView> {
        let now = (self.now_fn)().as_microsecond();
        stored::upsert(&mut self.conn, trigger, now)
    }

    /// As [`Self::put_completion_trigger`], and also return the row that
    /// the write replaced, or `None` for a new row.
    ///
    /// The plugin writes a route trigger to each file of a fan-out with it.
    /// A later file that fails then gets each earlier file back with
    /// [`Self::restore_completion_trigger`], as the Postgres route restores
    /// each shard.
    ///
    /// # Errors
    ///
    /// As [`Self::put_completion_trigger`].
    pub fn replace_completion_trigger(
        &mut self,
        trigger: &CompletionTrigger,
    ) -> SqliteResult<(CompletionTriggerView, Option<CompletionTriggerView>)> {
        let now = (self.now_fn)().as_microsecond();
        stored::replace(&mut self.conn, trigger, now)
    }

    /// Put back the trigger `id` as `prior` held it. `None` deletes the
    /// route row. A static row stays.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn restore_completion_trigger(
        &mut self,
        id: uuid::Uuid,
        prior: Option<&CompletionTriggerView>,
    ) -> SqliteResult<()> {
        stored::restore(&self.conn, id, prior)
    }

    /// Copy the route triggers `rows` of another file into this file, and
    /// return how many rows changed.
    ///
    /// The plugin calls it at the open of a slot file or a tenant file,
    /// with the rows of the control file. A missing row is added, and an
    /// older route row takes the newer row. A static row stays.
    ///
    /// # Errors
    ///
    /// Returns a persistence error. The seed then changed nothing.
    pub fn seed_completion_triggers(
        &mut self,
        rows: &[CompletionTriggerView],
    ) -> SqliteResult<usize> {
        stored::seed(&mut self.conn, rows)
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
        self.forget_sealed_strikes()
    }
}

impl crate::SqliteReader {
    /// The triggers of this file, the oldest first, as
    /// [`SqliteRuntime::completion_triggers`](super::SqliteRuntime::completion_triggers)
    /// reads them. A process that does not drive the file reads them here.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Corrupt`] for a
    /// damaged row.
    pub fn completion_triggers(&self) -> SqliteResult<Vec<CompletionTriggerView>> {
        stored::list(&self.conn)
    }
}
