//! `#[dag]` registration and triggers (issue #2934).
//!
//! A unified DAG runs as a workflow execution on both backends. The `#[dag]`
//! macro lowers the graph onto a shadow [`WorkflowInfo`], whose handler is
//! `autumn_harvest::dag::run_unified_dag`. So the drive and the replay use
//! the same code as on Postgres. That holds for every DAG feature: bindings,
//! mapped fan-out, trigger rules, conditions, compensation and gates. This
//! module adds the parts around the walker: the catalog, the registration
//! checks of the Postgres builder, and the trigger contract of
//! `autumn_harvest::scheduler::trigger_unified_dag`.

use autumn_harvest::policy::{OverlapPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::schedule_patch::{
    ScheduleOverrideFields, ScheduleOverridePatch, WorkflowSchedulePatch,
};
use autumn_harvest::types::StartSource;
use autumn_harvest::{DagInfo, WorkflowIdReusePolicy};
use serde_json::Value;

use super::completion::Fire;
use crate::error::{SqliteError, SqliteResult};
use crate::schedule::StoredCode;
use crate::{ExecutionId, schedule, store};

use super::SqliteRuntime;
use super::checks::{capped, check_input_cap};
use super::run_rows::RunFields;
use super::start_tx::{FreshRun, StartMatrix, start_in_tx};

impl SqliteRuntime {
    /// Register a `#[dag]`, as `HarvestBuilder::dags` does on Postgres.
    ///
    /// The call registers the shadow workflow of the DAG under the DAG name.
    /// It does not write the schedule of a scheduled DAG. Upsert
    /// `info.as_workflow_schedule()` with
    /// [`upsert_schedule`](Self::upsert_schedule), as for any workflow.
    /// Start a run with [`trigger_dag`](Self::trigger_dag), or with any
    /// start call under the DAG name.
    ///
    /// # Panics
    ///
    /// Panics at setup, as the Postgres builder fails its build, when:
    ///
    /// - the graph does not build (a cycle, or an unknown upstream);
    /// - the `#[dag]` was compiled without `unified-dag-execution`;
    /// - a node or a compensator names a registered local activity.
    ///
    /// Each panic names the DAG. A `#[dag(mcp)]` logs the `WARN` of
    /// [`register_workflow`](Self::register_workflow).
    pub fn register_dag(&mut self, info: &DagInfo) {
        self.register_dag_inner(info, true);
    }

    /// Register a DAG for a caller that serves its `mcp` tools.
    ///
    /// This is [`register_dag`](Self::register_dag) without the `mcp`
    /// warning. The `autumn-harvest-plugin` SQLite driver uses it.
    ///
    /// # Panics
    ///
    /// Panics on the same definitions as `register_dag`.
    pub fn register_dag_mcp_served(&mut self, info: &DagInfo) {
        self.register_dag_inner(info, false);
    }

    fn register_dag_inner(&mut self, info: &DagInfo, warn_mcp: bool) {
        if let Err(error) = info.build_definition() {
            panic!("DAG `{}` has an invalid definition: {error}", info.name);
        }
        let Some(workflow) = info.as_workflow_info() else {
            panic!(
                "DAG `{}` has no workflow handler. Build its crate with the \
                 `unified-dag-execution` feature of autumn-harvest.",
                info.name
            );
        };
        if let Some(activity) = local_node(info, |name| self.local_activities.contains(name)) {
            panic!(
                "DAG `{}` dispatches the local activity `{activity}`. A DAG node \
                 runs as a durable activity, as on Postgres. Register a durable \
                 activity for it.",
                info.name
            );
        }
        self.register_workflow_inner(&workflow, warn_mcp);
        self.dags.insert(info.name.to_string(), info.clone());
    }

    /// The registered DAGs, in name order.
    pub fn dags(&self) -> impl Iterator<Item = &DagInfo> {
        self.dags.values()
    }

    /// The registered DAG named `name`, or `None`.
    #[must_use]
    pub fn dag(&self, name: &str) -> Option<&DagInfo> {
        self.dags.get(name)
    }

    /// Start one run of the DAG `dag_name` now, with `conf` as its input.
    ///
    /// This is the Postgres `trigger_unified_dag` contract:
    ///
    /// - The run's `workflow_id` is `<dag_name>-<uuid>`, so each trigger
    ///   starts a distinct run.
    /// - A paused DAG schedule refuses the trigger. So does a schedule at its
    ///   `max_active_runs`, unless its overlap policy is `AllowAll`. The run
    ///   counts against the schedule. So does a run that `start_workflow`
    ///   started (issue #2951).
    /// - A DAG with no schedule row gets one at its first trigger, as
    ///   `ensure_dag_schedule` does on Postgres. The row is `Manual`, so it
    ///   never fires, but it holds the `max_active_runs` of the DAG. A
    ///   trigger never installs the cadence of a scheduled DAG.
    /// - The DAG's `execution_timeout` applies, from its shadow workflow.
    /// - The run records the `manual_trigger` origin and no slot.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::UnknownDag`]: no DAG of that name is registered.
    /// - [`SqliteError::DagTriggerRejected`]: the schedule is paused, or at
    ///   its run limit.
    /// - [`SqliteError::PayloadTooLarge`]: `conf` is over the input cap.
    /// - [`SqliteError::PayloadTooDeep`]: `conf` nests past the depth cap.
    ///   This check comes first.
    /// - [`SqliteError::AdmissionBlocked`]: an admission gate matches the
    ///   DAG.
    /// - [`SqliteError::Sqlite`]: the write fails.
    pub fn trigger_dag(
        &mut self,
        dag_name: &str,
        conf: Option<Value>,
    ) -> SqliteResult<ExecutionId> {
        let conf = conf
            .map(|conf| capped("workflow_input", conf))
            .transpose()?;
        if !self.dags.contains_key(dag_name) {
            return Err(SqliteError::UnknownDag(dag_name.to_string()));
        }
        let input = conf.unwrap_or(Value::Null);
        check_input_cap(&input, self.input_cap(dag_name))?;
        let now = (self.now_fn)().as_millisecond();
        self.ensure_dag_schedule(dag_name, now)?;
        // The run takes the declared queue of the DAG, else `default`, as the
        // Postgres trigger does.
        let queue = self.dags.get(dag_name).and_then(|info| info.default_queue);
        let mut config = self.start_config(dag_name, now)?;
        config.queue_name = queue.map(str::to_owned);
        let owner = self.gate_owner(dag_name);
        let tx = self.conn.transaction()?;
        // The gate binds before the pause and the run limit, as on Postgres.
        // The owner is the owner of the DAG.
        super::admission::gate::check_in!(self, &tx, dag_name, config.queue(), owner)?;
        let scheduled = schedule::load_manual(&tx, dag_name)?;
        if let Some(manual) = &scheduled {
            if manual.paused {
                return Err(SqliteError::DagTriggerRejected {
                    dag: dag_name.to_string(),
                    reason: "the DAG schedule is paused; a trigger waits for a resume".to_string(),
                });
            }
            if manual.overlap_policy != OverlapPolicy::AllowAll {
                let running = schedule::active_runs(&tx, dag_name, now)?;
                if running >= manual.max_active_runs {
                    return Err(SqliteError::DagTriggerRejected {
                        dag: dag_name.to_string(),
                        reason: format!(
                            "max_active_runs reached ({running}/{})",
                            manual.max_active_runs
                        ),
                    });
                }
            }
        }
        let policy = self.workflow_policies.get(dag_name);
        let workflow_id = format!("{dag_name}-{}", uuid::Uuid::new_v4());
        let effects = super::completion::terminal_effects!(self);
        // A trigger records the `schedule` source, as the Postgres trigger
        // does. The reference is the id of the DAG schedule row.
        let schedule_ref = scheduled
            .as_ref()
            .map(|_| schedule::schedule_id_on(dag_name, effects.mint.schedule_slot()).to_string());
        let fresh = FreshRun {
            config: &config,
            started_at: now,
            fields: RunFields {
                queue,
                start_source: Some(StartSource::Schedule.as_str()),
                start_source_ref: schedule_ref.as_deref(),
                ..RunFields::default()
            },
            input_check: None,
            admission: policy
                .as_ref()
                .map(crate::runtime::WorkflowPolicy::admission),
            frozen_keys: None,
            gated: None,
            shed: None,
            mint: effects.mint,
            superseded: Fire::All(&effects),
            metrics: effects.metrics,
        };
        let outcome = start_in_tx(
            &tx,
            dag_name,
            Some(&workflow_id),
            input,
            WorkflowIdReusePolicy::RejectDuplicate,
            StartMatrix::Plain,
            fresh,
        )?;
        // The run records the `manual_trigger` origin and no slot, as the
        // Postgres trigger does. The origin filter of the run history reads it.
        if scheduled.is_some() {
            store::set_schedule_run(
                &tx,
                outcome.exec_id,
                dag_name,
                schedule::ORIGIN_MANUAL_TRIGGER,
                None,
            )?;
        }
        tx.commit()?;
        Ok(outcome.exec_id)
    }

    /// Merge `patch` over the operator override of the DAG `dag_name`, and
    /// return the effective schedule, as the Postgres `update_dag_override`
    /// does.
    ///
    /// The merge is the shared [`ScheduleOverridePatch::merge`]. An absent
    /// field keeps its value, `Some(None)` returns it to the code value, and a
    /// value sets it. The check runs on the merged value before any write, so
    /// a bad value writes nothing. The override of an on-demand DAG needs its
    /// `Manual` row, so the call writes that row first.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::UnknownDag`] when no DAG of the name is
    /// registered, and [`SqliteError::InvalidSchedule`] for a merged value
    /// that the checks refuse.
    pub fn set_dag_override(
        &mut self,
        dag_name: &str,
        patch: &ScheduleOverridePatch,
        actor: &str,
        reason: Option<&str>,
    ) -> SqliteResult<WorkflowSchedule> {
        let now = (self.now_fn)().as_millisecond();
        self.ensure_dag_schedule(dag_name, now)?;
        let edit = |stored| with_dag_fields(stored, patch);
        schedule::replace_override(&self.conn, dag_name, edit, (actor, reason), now)
    }

    /// Delete the operator override of the DAG `dag_name`, so its schedule
    /// takes the code value again. Returns whether an override existed.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::UnknownDag`] when no DAG of the name is
    /// registered.
    pub fn clear_dag_override(&mut self, dag_name: &str) -> SqliteResult<bool> {
        let now = (self.now_fn)().as_millisecond();
        self.ensure_dag_schedule(dag_name, now)?;
        schedule::clear_override(&self.conn, dag_name, now)
    }

    /// Pause or resume the schedule of the DAG `dag_name`, as the `paused`
    /// field of the Postgres DAG patch does.
    ///
    /// A registered DAG gets its `Manual` row first, so an on-demand DAG can
    /// be paused before its first trigger. A resume counts the next slot
    /// from now, as [`resume_schedule`](Self::resume_schedule) does.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ScheduleNotFound`] when the DAG has no
    /// schedule row.
    pub fn set_dag_paused(&mut self, dag_name: &str, paused: bool) -> SqliteResult<()> {
        let now = (self.now_fn)().as_millisecond();
        if self.dags.contains_key(dag_name) {
            self.ensure_dag_schedule(dag_name, now)?;
        }
        schedule::set_paused(&self.conn, dag_name, paused, None, now)
    }

    /// Keep the `Manual` schedule row of an on-demand DAG in step with the code.
    ///
    /// An on-demand `#[dag]` declares `max_active_runs` but no schedule. The
    /// trigger reads the limit and the overlap policy from the row, so the
    /// row must exist. The row is `Manual`, so it never fires.
    ///
    /// A trigger never installs the cadence of a scheduled DAG. Only an
    /// explicit upsert does. A tenant file then gets no recurring runs from a
    /// trigger. A row whose code value has a cadence is left as it is.
    ///
    /// A `Manual` row is written again when its code value differs, so a new
    /// limit binds after a restart. The upsert keeps the pause state and the
    /// operator override of the row. One writer runs this and the trigger in
    /// turn, so no race can add a second row.
    fn ensure_dag_schedule(&self, dag_name: &str, now: i64) -> SqliteResult<()> {
        let Some(dag) = self.dags.get(dag_name) else {
            return Err(SqliteError::UnknownDag(dag_name.to_string()));
        };
        let row = manual_row(dag);
        match schedule::stored_code(&self.conn, dag_name)? {
            StoredCode::Missing => schedule::upsert(&self.conn, &row, now),
            StoredCode::Code(code)
                if matches!(code.schedule, Schedule::Manual) && !same_code(&code, &row)? =>
            {
                schedule::upsert(&self.conn, &row, now)
            }
            StoredCode::Code(_) | StoredCode::Legacy => Ok(()),
        }
    }

    /// Refuse a DAG schedule whose DAG is not registered.
    ///
    /// A `WorkflowSchedule` with a `dag_name` fires the shadow workflow of
    /// that DAG, so its `workflow_name` is the DAG name. A schedule whose two
    /// names differ passes here. `schedule::check_supported` then refuses it
    /// by its field name.
    pub(super) fn check_dag_schedule(&self, schedule: &WorkflowSchedule) -> SqliteResult<()> {
        match schedule.dag_name.as_deref() {
            Some(name) if name == schedule.workflow_name && !self.dags.contains_key(name) => {
                Err(SqliteError::UnknownDag(name.to_string()))
            }
            _ => Ok(()),
        }
    }

    /// Refuse a local activity that a registered DAG dispatches.
    ///
    /// # Panics
    ///
    /// Panics at setup when a registered DAG names `activity`.
    pub(super) fn check_local_activity_in_dags(&self, activity: &str) {
        for dag in self.dags.values() {
            assert!(
                local_node(dag, |name| name == activity).is_none(),
                "DAG `{}` dispatches the local activity `{activity}`. A DAG node \
                 runs as a durable activity, as on Postgres. Register a durable \
                 activity for it.",
                dag.name
            );
        }
    }
}

/// The first node or compensator of `dag` that names a local activity.
///
/// It mirrors `validate_dags_do_not_use_local_activities` of the Postgres
/// builder. A signal gate stores its signal name in `activity_name`, so a
/// gate is never a local activity.
fn local_node(dag: &DagInfo, is_local: impl Fn(&str) -> bool) -> Option<String> {
    let definition = dag.build_definition().ok()?;
    definition.tasks().iter().find_map(|task| {
        if task.signal.is_some() {
            return None;
        }
        if is_local(&task.activity_name) {
            return Some(task.activity_name.clone());
        }
        task.compensate
            .as_ref()
            .filter(|name| is_local(name))
            .cloned()
    })
}

/// The stored override `stored` with the DAG fields of `patch` merged in.
///
/// A DAG override holds only the fields of [`ScheduleOverrideFields`]. The
/// other fields of `stored` stay as they are.
fn with_dag_fields(
    mut stored: WorkflowSchedulePatch,
    patch: &ScheduleOverridePatch,
) -> WorkflowSchedulePatch {
    let base = ScheduleOverrideFields {
        schedule: stored.schedule.take(),
        catchup: stored.catchup.take(),
        max_active_runs: stored.max_active_runs.take(),
        jitter: stored.jitter.take(),
        overlap_policy: stored.overlap_policy.take(),
        buffer_all_max: stored.buffer_all_max.take(),
    };
    let merged = patch.merge(&base);
    stored.schedule = merged.schedule;
    stored.catchup = merged.catchup;
    stored.max_active_runs = merged.max_active_runs;
    stored.jitter = merged.jitter;
    stored.overlap_policy = merged.overlap_policy;
    stored.buffer_all_max = merged.buffer_all_max;
    stored
}

/// The `Manual` schedule row of `dag`.
///
/// A trigger honors only two overlap policies. `AllowAll` skips the run
/// limit, and each other policy applies it, as on Postgres. So the row
/// stores `Skip` for each policy except `AllowAll`.
///
/// The row takes the declared queue of the DAG, else `default`, as the
/// Postgres `lowered_schedule` does. An operator cadence keeps that queue.
/// So a slot, a backfill slot and a trigger of the DAG face the gates of
/// one queue.
fn manual_row(dag: &DagInfo) -> WorkflowSchedule {
    let mut row = WorkflowSchedule::new(dag.name, Schedule::Manual)
        .with_queue_name(dag.default_queue.unwrap_or(store::DEFAULT_QUEUE));
    row.dag_name = Some(dag.name.to_string());
    row.max_active_runs = dag.max_active_runs;
    row.overlap_policy = match dag.overlap_policy {
        OverlapPolicy::AllowAll => OverlapPolicy::AllowAll,
        _ => OverlapPolicy::Skip,
    };
    row
}

/// Whether two code values store the same JSON.
fn same_code(left: &WorkflowSchedule, right: &WorkflowSchedule) -> SqliteResult<bool> {
    Ok(serde_json::to_value(left)? == serde_json::to_value(right)?)
}
