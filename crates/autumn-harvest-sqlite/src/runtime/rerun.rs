//! Operator rerun of a finished run.
//!
//! The rules follow the Postgres `rerun_workflow_execution`:
//!
//! - A rerun starts a new run from the recorded start parameters of a
//!   finished run. It replays nothing.
//! - Only a run in [`RERUNNABLE_SOURCE_STATES`] can rerun. A failed run with
//!   a retry successor cannot, because the chain moved on.
//! - A rerun under the key of its source seals the source to
//!   `CONTINUED_AS_NEW`, so the new run takes the key. The seal keeps the
//!   first close time, so the source needs no repair.
//! - A rerun under another key never seals its source.
//!
//! The texts of the refusals come from [`autumn_harvest::rerun_plan`], so
//! both backends refuse a source with the same text.
//!
//! [`RERUNNABLE_SOURCE_STATES`]: autumn_harvest::rerun_plan::RERUNNABLE_SOURCE_STATES

use autumn_harvest::rerun_plan::{
    DIVERGENCE_SEARCH_ATTRS, RerunOutcome, erased_input_refusal, key_holder_refusal,
    retry_successor_refusal, schedule_seal_refusal, state_refusal,
    unparseable_retry_policy_refusal,
};
use autumn_harvest::types::StartSource;
use autumn_harvest::{ExecutionId, WorkflowIdReusePolicy};
use serde_json::Value;

use super::completion::Fire;
use crate::error::{SqliteError, SqliteResult};
use crate::rerun::{self as stored, RerunSource};
use crate::store;

use super::SqliteRuntime;
use super::admission::AdmissionPolicy;
use super::checks::{capped, check_input_cap};
use super::run_rows::{ChainMode, RunFields, successor_config};
use super::spec::{RunCeilings, WorkflowPolicy, stored_retry_json};
use super::start_tx::{FreshRun, StartMatrix, start_in_tx};

/// The caller options of [`SqliteRuntime::rerun`].
///
/// Postgres also stamps the caller on `started_by`. This backend has no such
/// column.
#[derive(Debug, Clone, Default)]
pub struct SqliteRerunRequest {
    /// The input of the new run. `None` clones the stored input of the
    /// source. `Some(Value::Null)` is a real override.
    pub input_override: Option<Value>,
    /// The business key of the new run. `None` reuses the key of the source.
    pub workflow_id_override: Option<String>,
    /// The refusal of the override key that a check of the other files of a
    /// fleet found. The rerun raises it after the checks of its source,
    /// where Postgres runs its fan-out over the other shards. `None` when the
    /// key is free in the other files, or when no other file exists.
    pub other_files_refusal: Option<String>,
}

/// The stored retry policy of a rerun of `exec`, from the source `config`.
///
/// The rerun keeps the source of the policy. The attempts ceiling of
/// `ceilings` clamps it, as on a fresh start. A stored policy that does not
/// decode refuses the rerun, as on Postgres.
fn rerun_retry_json(
    config: &store::RunConfig,
    exec: ExecutionId,
    ceilings: RunCeilings,
) -> SqliteResult<Option<String>> {
    let Some(json) = config.retry_policy_json.as_deref() else {
        return Ok(None);
    };
    let decoded = serde_json::from_str::<Value>(json)
        .ok()
        .and_then(|value| autumn_harvest::workflow_retry::decode_stored(&value));
    let Some((policy, source)) = decoded else {
        return Err(SqliteError::Rerun(unparseable_retry_policy_refusal(exec)));
    };
    stored_retry_json(&policy, source, ceilings).map(Some)
}

/// The run config of a rerun of `exec` that starts at `now`.
///
/// A rerun is a fresh chain origin. It keeps the timeout and the retry
/// policy of its source, and its deadline counts from now. The fleet
/// ceilings apply again, as on a Postgres rerun.
fn rerun_config(
    conn: &rusqlite::Connection,
    exec: ExecutionId,
    now: i64,
    ceilings: RunCeilings,
) -> SqliteResult<store::RunConfig> {
    let config = store::run_config(conn, exec)?;
    let retry_policy_json = rerun_retry_json(&config, exec, ceilings)?;
    let rerun = ChainMode::Rerun(ceilings);
    // A Postgres rerun is a fresh start, so the build policy of its queue
    // picks its build.
    Ok(store::RunConfig {
        retry_policy_json,
        build: store::RunBuild::Policy,
        ..successor_config(config, now, None, 1, None, rerun)
    })
}

/// The refusal of a source that cannot rerun, in the Postgres order: the
/// state, a retry successor, then an erased input. `None` when the source
/// passes.
fn source_refusal(
    conn: &rusqlite::Connection,
    exec: ExecutionId,
    source: &RerunSource,
    input_override: Option<&Value>,
) -> SqliteResult<Option<String>> {
    if let Some(refusal) = state_refusal(exec, &source.state) {
        return Ok(Some(refusal));
    }
    // Only a failed run can have a workflow retry successor.
    if source.state == "FAILED" && stored::has_retry_successor(conn, exec)? {
        return Ok(Some(retry_successor_refusal(exec)));
    }
    if input_override.is_none() && autumn_harvest::erase::execution_input_is_erased(&source.input) {
        return Ok(Some(erased_input_refusal(exec)));
    }
    Ok(None)
}

/// The reuse policy of the new run under `target`, and whether it seals the
/// source.
///
/// The source key keeps its source while the source holds it, so the start
/// replaces the source. A run that is not the source and holds the key
/// refuses the rerun. A free key and an override key take a plain insert.
fn reuse_of(
    conn: &rusqlite::Connection,
    exec: ExecutionId,
    source: &RerunSource,
    target: &str,
) -> SqliteResult<(WorkflowIdReusePolicy, bool)> {
    if target != source.workflow_id {
        return Ok((WorkflowIdReusePolicy::RejectDuplicate, false));
    }
    match store::find_active_execution_by_key(conn, &source.workflow_name, target)? {
        Some((holder, _)) if holder == exec => {
            Ok((WorkflowIdReusePolicy::TerminateIfRunning, true))
        }
        Some((holder, state)) => Err(SqliteError::Rerun(key_holder_refusal(
            target, holder, &state,
        ))),
        None => Ok((WorkflowIdReusePolicy::RejectDuplicate, false)),
    }
}

/// The refusal of a seal of a schedule run. A seal would move the slot out
/// of the states that the schedule reads, so an override key must serve it.
fn schedule_refusal(exec: ExecutionId, source: &RerunSource) -> Option<String> {
    let schedule = source.schedule_name.as_deref()?;
    let slot = source.scheduled_for.map_or_else(
        || "?".to_string(),
        |us| autumn_harvest::time::rfc3339(autumn_harvest::time::from_microsecond_clamped(us)),
    );
    Some(schedule_seal_refusal(exec, schedule, &slot))
}

/// The search attributes of the new run. A rerun has never diverged, so the
/// divergence diagnostic does not carry over. An erased value reads as none.
fn cloned_search_attrs(source: &RerunSource) -> Option<serde_json::Map<String, Value>> {
    let mut attrs = source.search_attrs.clone()?;
    if autumn_harvest::erase::is_erasure_tombstone(&Value::Object(attrs.clone())) {
        return None;
    }
    for key in DIVERGENCE_SEARCH_ATTRS {
        attrs.remove(key);
    }
    Some(attrs)
}

impl SqliteRuntime {
    /// Start a new run from the recorded start parameters of `exec`.
    ///
    /// One transaction does each step, so a refused rerun writes nothing:
    ///
    /// 1. It checks that the type is registered and that no debounce,
    ///    throttle or batch would hold the start. A held start returns no
    ///    run.
    /// 2. It checks the source, in the Postgres order: its state, a retry
    ///    successor and an erased input.
    /// 3. It resolves the key. A rerun under the source key seals the
    ///    source, unless another run holds the key or a schedule started the
    ///    source.
    /// 4. It starts the new run with the input, the memo and the search
    ///    attributes of the source. The run also keeps the callback
    ///    targets, the context headers, the timeout and the retry policy of
    ///    the source. It starts at attempt 1 with no schedule. Its admission
    ///    keys resolve from its input under the current policy of its type.
    /// 5. It records the provenance `rerun` with the source id.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::ExecutionNotFound`] for an unknown id.
    /// - [`SqliteError::UnknownWorkflow`] for a type with no handler.
    /// - [`SqliteError::DeferrableStart`] for a start that a policy holds.
    /// - [`SqliteError::BlankWorkflowId`] for a blank override key.
    /// - [`SqliteError::StoredCallbackTargets`] for a stored callback target
    ///   that does not decode or that the live SSRF policy refuses.
    /// - [`SqliteError::Rerun`] for a refused source, with the Postgres text.
    /// - [`SqliteError::AlreadyExists`] when a run holds the override key.
    /// - [`SqliteError::PayloadTooDeep`] for an input past the depth cap.
    /// - [`SqliteError::PayloadTooLarge`] for an input over the cap.
    /// - [`SqliteError::QuotaExceeded`] when the tenant quota refuses it.
    /// - A persistence error if a step fails.
    pub fn rerun(
        &mut self,
        exec: ExecutionId,
        request: SqliteRerunRequest,
    ) -> SqliteResult<RerunOutcome> {
        self.refresh_own_run_defaults();
        let SqliteRerunRequest {
            input_override,
            workflow_id_override,
            other_files_refusal,
        } = request;
        let input_override = checked_overrides(input_override, workflow_id_override.as_deref())?;
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let source = stored::source_row(&tx, exec)?.ok_or(SqliteError::ExecutionNotFound(exec))?;
        if !self.workflows.contains_key(&source.workflow_name) {
            return Err(SqliteError::UnknownWorkflow(source.workflow_name));
        }
        let policy = self.workflow_policies.get(&source.workflow_name);
        let admission = policy.as_ref().map(WorkflowPolicy::admission);
        let input = input_override
            .clone()
            .unwrap_or_else(|| source.input.clone());
        if let Some(feature) = admission.and_then(|policy| policy.deferring_feature(&input)) {
            return Err(SqliteError::DeferrableStart {
                workflow: source.workflow_name,
                feature,
            });
        }
        // The rerun sends the targets that it copies, so it checks them
        // first. Postgres checks them before the source state too.
        let completion_callbacks = super::callbacks::checked_stored_targets(
            self.callback_config.as_deref(),
            exec,
            source.completion_callbacks.as_deref(),
        )?;
        if let Some(refusal) = source_refusal(&tx, exec, &source, input_override.as_ref())? {
            return Err(SqliteError::Rerun(refusal));
        }
        let target = workflow_id_override.unwrap_or_else(|| source.workflow_id.clone());
        if target != source.workflow_id
            && let Some(refusal) = other_files_refusal
        {
            return Err(SqliteError::Rerun(refusal));
        }
        let (policy, will_seal) = reuse_of(&tx, exec, &source, &target)?;
        if will_seal && let Some(refusal) = schedule_refusal(exec, &source) {
            return Err(SqliteError::Rerun(refusal));
        }
        let config = rerun_config(&tx, exec, now, self.run_ceilings)?;
        check_input_cap(
            &input,
            admission.map_or_else(
                || AdmissionPolicy::default().input_cap(),
                AdmissionPolicy::input_cap,
            ),
        )?;

        let memo = source
            .memo
            .clone()
            .filter(|memo| !autumn_harvest::erase::is_erasure_tombstone(memo));
        let search_attrs = cloned_search_attrs(&source);
        let effects = super::completion::terminal_effects!(self);
        let started = start_in_tx(
            &tx,
            &source.workflow_name,
            Some(&target),
            input,
            policy,
            StartMatrix::Plain,
            FreshRun {
                config: &config,
                started_at: now,
                fields: RunFields {
                    memo: memo.as_ref(),
                    search_attrs: search_attrs.as_ref(),
                    completion_callbacks: completion_callbacks.as_ref(),
                    context_headers: source.context_headers.as_ref(),
                    ..RunFields::default()
                },
                input_check: None,
                admission,
                frozen_keys: None,
                gated: Some(effects.gates),
                // A rerun admits a fresh run for a caller that can act on
                // `Retry-After`, so the shedder binds, as on Postgres.
                shed: self.load_shedder.as_deref(),
                mint: effects.mint,
                superseded: Fire::All(&effects),
                metrics: effects.metrics,
            },
        )?;
        store::stamp_start_source(
            &tx,
            started.exec_id,
            StartSource::Rerun.as_str(),
            Some(&exec.to_string()),
        )?;
        tx.commit()?;
        // The seal of the source ends its cache entry.
        self.forget_sealed_strikes()?;
        Ok(RerunOutcome {
            exec_id: started.exec_id,
            workflow_name: source.workflow_name,
            workflow_id: target,
            state: "RUNNING".to_string(),
            reran_from: exec,
            source_prior_state: source.state,
            source_sealed: will_seal,
        })
    }
}

/// The input override of a rerun after the depth cap, once the override key
/// passes its blank check.
///
/// The clone and the later checks recurse over the input. So a deep
/// override is refused first, and it drops without recursion.
fn checked_overrides(
    input_override: Option<Value>,
    workflow_id_override: Option<&str>,
) -> SqliteResult<Option<Value>> {
    let input_override = input_override
        .map(|input| capped("workflow_input", input))
        .transpose()?;
    if workflow_id_override.is_some_and(|id| id.trim().is_empty()) {
        return Err(SqliteError::BlankWorkflowId);
    }
    Ok(input_override)
}
