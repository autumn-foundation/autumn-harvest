//! Fork of a workflow run.
//!
//! The rules follow the Postgres `fork_workflow_execution`:
//!
//! - A fork copies a history prefix of its source to a new run with a new
//!   workflow id. It never writes a source row, so it accepts a run in any
//!   state.
//! - The new run appends `WorkflowForked` and one event for each activity
//!   override after the prefix.
//! - A recorded fork serves each activity from the source record when it
//!   schedules the activity. It never runs an effect that the record cannot
//!   serve. A live fork runs each activity that has no override.
//!
//! The planners in [`autumn_harvest::fork_plan`] check the request and
//! resolve each activity, so both backends take the same decisions.

use autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES;
use autumn_harvest::event::ForkEffects;
use autumn_harvest::fork_plan::{
    ForkActivityOverride, ForkResolution, ForkResult, WorkflowForkError, WorkflowForkRequest,
    check_history_caps, check_workflow_id, derived_workflow_id, fork_marker, fork_tail,
    recorded_outcome_refusal, resolve_activity, served_blob_unavailable, settle_holds,
    skip_reason_to_error, stored_result_key, validate_fork,
};
use autumn_harvest::reset_plan::resolve_reset_point;
use autumn_harvest::types::StartSource;
use std::collections::{HashMap, HashSet};

use autumn_harvest::{
    ActivityExecId, ExecutionId, ShardId, WorkflowCommand, WorkflowEvent, WorkflowInfo,
    WorkflowOutcome,
};
use rusqlite::Connection;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::reset::{self as stored, ResetSource};
use crate::shard_identity::IdMint;
use crate::{fork as fork_rows, payload_refs, queue, store};

use super::admission::{AdmissionPolicy, admit_run, enforce_history_bytes, record_keys};
use super::run_rows::{ChainMode, successor_config};
use super::{ActivitySpec, SqliteRuntime};

/// The run configuration of a fork. A fork is a new chain origin with no
/// retry policy, as on Postgres.
///
/// A fork at event 0 carries no decision to replay. So the build policy of
/// its queue picks its build, as for a fresh start. A carried prefix needs
/// a build that can replay it, so a later fork keeps the source build. The
/// Postgres `fork_build` has the same rule.
fn fork_config(
    conn: &rusqlite::Connection,
    exec: ExecutionId,
    now_ms: i64,
    fork_event_id: i64,
) -> SqliteResult<store::RunConfig> {
    let source = store::run_config(conn, exec)?;
    let config = successor_config(source, now_ms, None, 1, None, ChainMode::NewOrigin);
    let build = if fork_event_id > 0 {
        config.build
    } else {
        store::RunBuild::Policy
    };
    Ok(store::RunConfig {
        retry_policy_json: None,
        build,
        ..config
    })
}

/// The most fork ancestors that a lineage walk reads, as on Postgres.
const MAX_FORK_LINEAGE: usize = 64;

/// The task error of an activity that the fork record serves, as on
/// Postgres.
const FORK_SERVED_ERROR: &str = "resolved by the fork record (issue #2000)";

/// Whether a row with `start_source` is a fork. A reset of a fork keeps the
/// `fork` provenance, so it stays a fork.
pub(super) fn is_fork(start_source: Option<&str>) -> bool {
    start_source == Some(StartSource::Fork.as_str())
}

/// The refusal of a fork lineage that reaches an erased run, or that cannot
/// be walked. `None` for a clean lineage.
///
/// The walk follows `start_source_ref` while the row is a fork. A missing or
/// malformed link, or a lineage past [`MAX_FORK_LINEAGE`] links, cannot
/// prove the lineage clean. So the walk fails closed, as on Postgres. A fork
/// and a reset of a fork both walk it.
///
/// # Errors
///
/// Returns a persistence error.
pub(super) fn lineage_refusal(
    conn: &Connection,
    exec: ExecutionId,
    source: &ResetSource,
) -> SqliteResult<Option<WorkflowForkError>> {
    let mut current = (
        is_fork(source.start_source.as_deref()),
        source.start_source_ref.clone(),
    );
    let mut child = exec;
    for _ in 0..MAX_FORK_LINEAGE {
        let (true, reference) = current else {
            return Ok(None);
        };
        let Some(parent) = reference.and_then(|r| r.parse::<ExecutionId>().ok()) else {
            return Ok(Some(WorkflowForkError::LineageMalformed { exec_id: child }));
        };
        let Some((input, start_source, start_source_ref)) =
            stored::lineage_link(conn, &parent.to_string())?
        else {
            return Ok(Some(WorkflowForkError::LineageGap { exec_id: parent }));
        };
        if autumn_harvest::erase::execution_input_is_erased(&input) {
            return Ok(Some(WorkflowForkError::ErasedSource { exec_id: parent }));
        }
        child = parent;
        current = (is_fork(start_source.as_deref()), start_source_ref);
    }
    Ok(match current {
        (true, Some(_)) => Some(WorkflowForkError::LineageTooDeep {
            depth: MAX_FORK_LINEAGE,
        }),
        (true, None) => Some(WorkflowForkError::LineageMalformed { exec_id: child }),
        (false, _) => None,
    })
}

impl SqliteRuntime {
    /// Fork `exec` to a new run with a new workflow id. The source is never
    /// changed.
    ///
    /// One transaction does each step, so a refused fork writes nothing:
    ///
    /// 1. It checks the source. A live fork checks its callback targets.
    ///    Each fork checks an erased source or fork lineage, an unregistered
    ///    type, and the input and activity overrides.
    /// 2. It resolves the fork point and checks it against the source
    ///    history, as [`validate_fork`] does.
    /// 3. It inserts the new run `RUNNING` with the caller's workflow id or a
    ///    derived one. The run keeps the timeout, the memo, the search
    ///    attributes, the callback targets and the context headers of its
    ///    source. It starts at attempt 1, with no retry
    ///    policy and no schedule. Its admission keys resolve from its input
    ///    under the current policy of its type.
    /// 4. It copies the source events up to the point and appends
    ///    `WorkflowForked` and the overrides.
    /// 5. It refuses a history that reaches a history cap or the history
    ///    quota of the tenant.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::ExecutionNotFound`] for an unknown id.
    /// - [`SqliteError::StoredCallbackTargets`] for a live fork whose stored
    ///   callback target does not decode, or fails the live SSRF policy.
    /// - [`SqliteError::Fork`] for a refusal, with the Postgres error.
    /// - [`SqliteError::QuotaExceeded`] when the tenant quota refuses the
    ///   new run.
    /// - [`SqliteError::AdmissionBlocked`] when an admission gate matches
    ///   the type.
    /// - A persistence error if a step fails.
    pub fn fork(
        &mut self,
        exec: ExecutionId,
        request: WorkflowForkRequest,
    ) -> SqliteResult<ForkResult> {
        self.fork_in_fleet(exec, request, None)
    }

    /// [`Self::fork`] in a fleet of files, with the refusal of a
    /// caller-chosen key that a check of the other files found.
    ///
    /// The fork raises `other_files` after its checks of the key in this
    /// file, where Postgres runs its fan-out over the other shards. A derived
    /// key ignores it.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Self::fork`], and `other_files` for a
    /// caller-chosen key.
    pub fn fork_in_fleet(
        &mut self,
        exec: ExecutionId,
        request: WorkflowForkRequest,
        other_files: Option<WorkflowForkError>,
    ) -> SqliteResult<ForkResult> {
        self.refresh_own_run_defaults();
        let request = autumn_harvest::fork_plan::refuse_deep_payloads(request.normalized())?;
        let now = (self.now_fn)();
        // The new run keeps the slot of the file, as a Postgres fork keeps
        // the shard of its source.
        let new_exec = self.id_mint().exec_id();
        let tx = self.conn.transaction()?;
        let source = stored::source_row(&tx, exec)?.ok_or(SqliteError::ExecutionNotFound(exec))?;
        // A live fork sends the targets that it copies, so it checks them
        // first, as the Postgres route does. A recorded fork sends none.
        if request.effects == ForkEffects::Live {
            super::callbacks::checked_stored_targets(
                self.callback_config.as_deref(),
                exec,
                source.completion_callbacks.as_deref(),
            )?;
        }
        if autumn_harvest::erase::execution_input_is_erased(&source.input) {
            return Err(WorkflowForkError::ErasedSource { exec_id: exec }.into());
        }
        if let Some(refusal) = lineage_refusal(&tx, exec, &source)? {
            return Err(refusal.into());
        }
        if !self.workflows.contains_key(&source.workflow_name) {
            return Err(WorkflowForkError::WorkflowNotRegistered {
                workflow_name: source.workflow_name,
            }
            .into());
        }
        let admission = self
            .workflow_policies
            .get(&source.workflow_name)
            .map(|policy| policy.admission().clone())
            .unwrap_or_default();
        let caps = OverrideCaps::read(&tx, exec, &request, &self.activities)?;
        Self::check_overrides(
            &self.workflow_infos,
            &caps,
            self.payload_offloader.as_deref(),
            &source.workflow_name,
            &admission,
            &request,
        )?;

        // The decoded history, as the Postgres fork reads it.
        let events = store::load_history(&tx, exec)?;
        let fork_event_id = match &request.fork_point {
            None => 0,
            Some(point) => resolve_reset_point(&events, point).map_err(skip_reason_to_error)?,
        };
        let plan = validate_fork(&events, fork_event_id, &request)?;
        let mint = IdMint::new(self.shard_identity.as_ref(), self.shard_router.as_ref());
        let workflow_id = fork_workflow_id(&tx, &source, &request, mint, other_files)?;

        let input = request
            .input
            .clone()
            .unwrap_or_else(|| source.input.clone());
        let config = fork_config(&tx, exec, now.as_millisecond(), fork_event_id)?;
        // A fork admits a new run on the queue of its source, so the gate
        // binds, as on Postgres.
        let (name, queue) = (source.workflow_name.as_str(), config.queue());
        super::admission::gate::check_in!(self, &tx, name, queue, admission.owner)?;
        store::insert_execution_with_config(
            &tx,
            new_exec,
            &source.workflow_name,
            &workflow_id,
            &input,
            &config,
        )?;
        stored::stamp_fork_row(
            &tx,
            exec,
            new_exec,
            StartSource::Fork.as_str(),
            now.as_microsecond(),
        )?;
        let keys = admission.run_keys(&input)?;
        record_keys(&tx, new_exec, &keys)?;
        admit_run(
            &tx,
            &*self.metrics,
            new_exec,
            &source.workflow_name,
            &admission,
            &keys,
            None,
        )?;

        let mark = write_history(&tx, exec, new_exec, &events, fork_event_id, &request)?;
        let bytes = mark.bytes;
        // The fork takes its own reference to each stored result that it
        // copies, as the Postgres fork does. Retention of the source then
        // keeps those blobs.
        let carried = events.get(..plan.events_carried_over).unwrap_or(&events);
        crate::payload_refs::share_named_refs(&tx, exec, new_exec, carried, now.as_millisecond())?;
        let count = u64::try_from(mark.next_seq).unwrap_or(u64::MAX);
        check_history_caps(self.history_policy, count, bytes)?;
        if let (Some(quota), Some(key)) = (&admission.quota, &keys.quota)
            && let Some(limit) = quota.max_history_bytes
        {
            enforce_history_bytes(&tx, new_exec, &source.workflow_name, key, limit, bytes)?;
        }
        tx.commit()?;
        Ok(ForkResult {
            new_exec_id: new_exec,
            workflow_id,
            forked_from_exec_id: exec,
            fork_event_id,
            events_carried_over: plan.events_carried_over,
            effects: request.effects,
        })
    }

    /// Check the input override and the override outputs of `request`, in
    /// the Postgres order.
    fn check_overrides(
        workflow_infos: &HashMap<String, WorkflowInfo>,
        caps: &OverrideCaps<'_>,
        offloader: Option<&autumn_harvest::payload_store::PayloadOffloader>,
        workflow_name: &str,
        admission: &AdmissionPolicy,
        request: &WorkflowForkRequest,
    ) -> Result<(), WorkflowForkError> {
        if let Some(input) = &request.input {
            Self::check_input_override(workflow_infos, workflow_name, admission, input)?;
        }
        Self::check_override_outputs(caps, offloader, &request.activity_overrides)
    }

    /// Apply the start checks of `workflow_name` to an input override: the
    /// published input schema and the input byte cap, with the Postgres
    /// texts.
    fn check_input_override(
        workflow_infos: &HashMap<String, WorkflowInfo>,
        workflow_name: &str,
        admission: &AdmissionPolicy,
        input: &Value,
    ) -> Result<(), WorkflowForkError> {
        if let Some(info) = workflow_infos.get(workflow_name)
            && let Err(violations) = info.validate_input(input)
        {
            let detail = violations
                .iter()
                .map(|violation| {
                    violation.field_path.as_ref().map_or_else(
                        || violation.message.clone(),
                        |path| format!("{path}: {}", violation.message),
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            return Err(WorkflowForkError::InvalidOverride {
                message: format!("the input fails the workflow input schema: {detail}"),
            });
        }
        let cap = admission.input_cap();
        let observed = serde_json::to_vec(input).map_or(0, |bytes| bytes.len() as u64);
        if cap > 0 && observed > cap {
            return Err(WorkflowForkError::InvalidOverride {
                message: format!("the input has {observed} bytes, over the cap of {cap}"),
            });
        }
        Ok(())
    }

    /// Apply the result byte cap of each named activity to its override
    /// output, with the Postgres text. An output that the store of
    /// `offloader` takes out of line is exempt, as for a real result.
    ///
    /// The cap is the shared Postgres rule `raised_payload_cap`. The frozen
    /// cap of the source run wins over the registry of this process, see
    /// `frozen_or`. Postgres reads its registry only.
    fn check_override_outputs(
        caps: &OverrideCaps<'_>,
        offloader: Option<&autumn_harvest::payload_store::PayloadOffloader>,
        overrides: &[ForkActivityOverride],
    ) -> Result<(), WorkflowForkError> {
        for item in overrides {
            let cap = caps.of(&item.activity_name);
            let observed = serde_json::to_vec(&item.output).map_or(0, |bytes| bytes.len() as u64);
            let offload_applies =
                offloader.is_some_and(|offloader| observed > offloader.threshold());
            if cap > 0 && observed > cap && !offload_applies {
                return Err(WorkflowForkError::InvalidOverride {
                    message: format!(
                        "the output of '{}' occurrence {} has {observed} bytes, over the cap of \
                         {cap}",
                        item.activity_name, item.occurrence
                    ),
                });
            }
        }
        Ok(())
    }
}

/// The result caps that a fork override of an activity passes.
struct OverrideCaps<'a> {
    /// The frozen cap of the source run for each override name. `None`
    /// for an activity whose task rows froze no cap.
    frozen: HashMap<String, Option<u64>>,
    /// The registry of this process.
    activities: &'a HashMap<String, ActivitySpec>,
}

impl<'a> OverrideCaps<'a> {
    /// Read the cap that the task rows of `exec` froze for each activity
    /// that `request` overrides.
    fn read(
        conn: &Connection,
        exec: ExecutionId,
        request: &WorkflowForkRequest,
        activities: &'a HashMap<String, ActivitySpec>,
    ) -> SqliteResult<Self> {
        let mut frozen = HashMap::new();
        for item in &request.activity_overrides {
            if !frozen.contains_key(&item.activity_name) {
                let cap = queue::frozen_result_cap(conn, exec, &item.activity_name)?;
                frozen.insert(item.activity_name.clone(), cap);
            }
        }
        Ok(Self { frozen, activities })
    }

    /// The result cap of the activity `name`.
    fn of(&self, name: &str) -> u64 {
        let declared = crate::frozen::frozen_or(self.frozen.get(name).copied().flatten(), || {
            self.activities
                .get(name)
                .and_then(|spec| spec.dispatch.max_result_bytes)
        });
        autumn_harvest::builder::raised_payload_cap(declared, DEFAULT_MAX_ACTIVITY_RESULT_BYTES)
    }
}

/// Write the history of the fork `new_exec`: the source prefix up to
/// `fork_event_id`, then the fork marker and the override events. Returns
/// the stored mark of the new history.
///
/// A fork at point 0 with a new input appends the decoded `WorkflowStarted`
/// of `events` with that input. The append encodes it, as the Postgres fork
/// encodes its new start event. Without a new input, each
/// copied row keeps its stored bytes.
fn write_history(
    tx: &Connection,
    exec: ExecutionId,
    new_exec: ExecutionId,
    events: &[WorkflowEvent],
    fork_event_id: i64,
    request: &WorkflowForkRequest,
) -> SqliteResult<store::StoredMark> {
    if let Some(input) = &request.input {
        store::append_event(tx, new_exec, &with_start_input(events, input)?)?;
    } else {
        let recorded_at = jiff::Timestamp::now().as_microsecond();
        stored::copy_prefix(tx, exec, new_exec, fork_event_id, recorded_at)?;
    }
    for event in fork_tail(exec, fork_event_id, request) {
        store::append_event(tx, new_exec, &event)?;
    }
    store::stored_mark(tx, new_exec)
}

/// The workflow id of the fork: the caller's choice, or a new derived id.
///
/// The source key routes by-id signals and updates to the real entity, so a
/// fork must not take it over. A key that another run holds is refused too.
///
/// The fork lives in the file of its source. A claimed file with a router
/// draws the derived id again until it hashes to the slot of the file.
/// Postgres draws it onto the source shard in the same way. Any other file
/// needs no second draw.
fn fork_workflow_id(
    conn: &Connection,
    source: &ResetSource,
    request: &WorkflowForkRequest,
    mint: IdMint<'_>,
    other_files: Option<WorkflowForkError>,
) -> SqliteResult<String> {
    check_workflow_id(request.workflow_id.as_deref())?;
    let workflow_id = match request.workflow_id.clone() {
        Some(workflow_id) => workflow_id,
        None => derived_workflow_id(
            &source.workflow_name,
            &source.workflow_id,
            mint.slot.unwrap_or_else(|| ShardId::new(0)),
            mint.slot.and(mint.router),
        )?,
    };
    if workflow_id == source.workflow_id {
        return Err(WorkflowForkError::InvalidOverride {
            message: "a fork needs a workflow id other than the source id".to_string(),
        }
        .into());
    }
    if store::find_active_execution_by_key(conn, &source.workflow_name, &workflow_id)?.is_some() {
        return Err(WorkflowForkError::WorkflowIdInUse { workflow_id }.into());
    }
    // Postgres checks the other shards after this file, for a caller key only.
    if request.workflow_id.is_some()
        && let Some(refusal) = other_files
    {
        return Err(refusal.into());
    }
    Ok(workflow_id)
}

/// The first event of `events`, a `WorkflowStarted`, with `input` as its
/// input. The other fields keep their decoded values.
fn with_start_input(events: &[WorkflowEvent], input: &Value) -> SqliteResult<WorkflowEvent> {
    let mut started = events.first().cloned();
    match &mut started {
        Some(WorkflowEvent::WorkflowStarted { input: slot, .. }) => slot.clone_from(input),
        _ => return Err(SqliteError::corrupt("WorkflowStarted")),
    }
    started.ok_or_else(|| SqliteError::corrupt("WorkflowStarted"))
}

/// Resolve the activities that a fork scheduled in this cycle, in the cycle
/// transaction. Return `true` when an outcome was appended.
///
/// It mirrors the Postgres `serve_recorded_activities`. The caller knows
/// that `history` holds a fork marker. For each activity in `scheduled` that
/// [`resolve_activity`] serves or holds, it cancels the task row, so no
/// worker runs it. A served activity also gets its outcome appended. A held
/// race loser keeps a mark, so its race can still cancel it.
///
/// A source that retention deleted or that an erasure reached has no
/// record. Recorded mode then fails closed. A live fork never reads its
/// source.
///
/// A served stored result names a blob of the source. The fork takes its
/// own reference to that blob in the same transaction, as on Postgres. So a
/// purge of the source cannot release a blob that the fork still names. A
/// blob that no run references can already be gone. The fork then gets the
/// shared non-retryable `ForkEffectUnavailable` failure instead.
///
/// # Errors
///
/// Returns a persistence error.
pub(super) fn serve_recorded_activities(
    conn: &Connection,
    exec: ExecutionId,
    scheduled: &[ActivityExecId],
    now_ms: i64,
) -> SqliteResult<bool> {
    if scheduled.is_empty() {
        return Ok(false);
    }
    let fork_events = store::load_history(conn, exec)?;
    let record_source = fork_marker(&fork_events).map(|(source, _)| source);
    let source_events = match fork_marker(&fork_events) {
        Some((source, ForkEffects::Recorded)) if fork_rows::record_is_readable(conn, source)? => {
            store::load_history(conn, source)?
        }
        _ => Vec::new(),
    };
    let batch = scheduled
        .iter()
        .map(|id| (*id, resolve_activity(&fork_events, &source_events, *id)))
        .collect();
    let mut served = false;
    for (activity_id, resolution) in settle_holds(&fork_events, &source_events, batch) {
        let outcome = match resolution {
            ForkResolution::Run => continue,
            ForkResolution::Hold => None,
            ForkResolution::Serve(event) => Some(event),
        };
        let mark = if outcome.is_some() {
            FORK_SERVED_ERROR
        } else {
            autumn_harvest::fork_plan::FORK_HOLD_ERROR
        };
        // No open row means that a real outcome exists or is on its way.
        if !queue::settle_fork_task(conn, exec, activity_id, mark)? {
            continue;
        }
        if let Some(mut outcome) = outcome {
            let mut refs = Vec::new();
            if let (Some(key), Some(source)) = (stored_result_key(&outcome), record_source) {
                refs = payload_refs::refs_for_keys(conn, source, &HashSet::from([key.clone()]))?;
                if refs.is_empty() {
                    outcome = served_blob_unavailable(activity_id, &key);
                }
            }
            store::append_event(conn, exec, &outcome)?;
            payload_refs::insert_refs(conn, exec, &refs, now_ms)?;
            served = true;
        }
    }
    Ok(served)
}

/// The failure of a recorded fork cycle that runs an effect the record
/// cannot serve, or `None`.
///
/// The text is the display of the Postgres `HarvestError::Config` refusal.
/// A run with no fork marker reads nothing here.
pub(super) fn recorded_fork_refusal(
    history: &[WorkflowEvent],
    outcome: &WorkflowOutcome,
    pending: &[WorkflowCommand],
) -> Option<String> {
    let effects = fork_marker(history).map(|(_, effects)| effects);
    fork_effects_refusal(effects, outcome, pending)
}

/// The refusal of [`recorded_fork_refusal`] for a run whose last fork
/// marker has `effects`. `None` stands for a run with no marker.
///
/// The deciding process of a remote cycle reads the marker before the
/// executor takes the history. It then refuses the same cycles before a
/// local body runs.
pub(super) fn fork_effects_refusal(
    effects: Option<ForkEffects>,
    outcome: &WorkflowOutcome,
    pending: &[WorkflowCommand],
) -> Option<String> {
    if effects != Some(ForkEffects::Recorded) {
        return None;
    }
    recorded_outcome_refusal(outcome, pending).map(|command| {
        autumn_harvest::HarvestError::Config(format!(
            "recorded fork refused {command}: recorded mode cannot serve it, so fork with \
             effects = live to run it"
        ))
        .to_string()
    })
}
