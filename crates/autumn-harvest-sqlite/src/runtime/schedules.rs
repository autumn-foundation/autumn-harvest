//! Schedule management.

use autumn_harvest::WorkflowIdReusePolicy;
use autumn_harvest::policy::{OverlapPolicy, WorkflowSchedule};
use autumn_harvest::workflow_retry::RetryPolicySource;

use super::completion::Fire;
use crate::error::{SqliteError, SqliteResult};
use crate::schedule::{ScheduleDecision, ScheduleOverride, ScheduleSummary, ScheduleTrigger};
use crate::{schedule, store};

use super::SqliteRuntime;
use super::admission::{self, SlotGate};
use super::checks::{check_depth, check_input_cap};
use super::run_rows::RunFields;
use super::spec::stored_retry_json;
use super::start_tx::{FreshRun, StartMatrix, stamp_schedule_source, start_in_tx};

impl SqliteRuntime {
    /// Insert or update the schedule of `schedule.workflow_name` (issue
    /// #2031).
    ///
    /// The workflow name is the key, as on Postgres. A new schedule fires
    /// first at its first slot after now. An update keeps the stored pause.
    /// An update with the same spec also keeps the next slot. So an app can
    /// upsert its schedules on every open, and a reopen moves no slot. A
    /// stored operator override wins over `schedule` (issue #2390). See
    /// [`set_schedule_override`](Self::set_schedule_override).
    ///
    /// [`poll_once`](Self::poll_once) and [`run_until_idle`](Self::run_until_idle)
    /// fire due schedules. [`run_until_blocked`](Self::run_until_blocked)
    /// drives one run and fires nothing. The tick honors each field that
    /// the Postgres tick honors, in the same order. These include catch-up,
    /// the overlap policies, jitter, calendars and the run bounds.
    /// `execution_timeout` and `chain_execution_timeout` are inert, as on
    /// Postgres.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::UnknownWorkflow`]: the workflow is not registered.
    /// - [`SqliteError::UnknownDag`]: `dag_name` names a DAG that is not
    ///   registered (issue #2934).
    /// - [`SqliteError::PayloadTooLarge`]: the input is over the workflow-input
    ///   cap.
    /// - [`SqliteError::InvalidSchedule`]: the spec does not validate.
    /// - [`SqliteError::Sqlite`]: the write fails.
    pub fn upsert_schedule(&mut self, schedule: &WorkflowSchedule) -> SqliteResult<()> {
        self.check_start(&schedule.workflow_name, &schedule.input)?;
        self.check_dag_schedule(schedule)?;
        let now = (self.now_fn)().as_millisecond();
        schedule::upsert(&self.conn, schedule, now)
    }

    /// The runs of the schedule `schedule`, newest slot first, as the
    /// Postgres run history route lists them.
    ///
    /// The list returns one row past `filter.limit`, so a caller sees a next
    /// page. A DAG schedule names its DAG.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a damaged row, or
    /// [`SqliteError::Sqlite`] if the read fails.
    pub fn schedule_runs(
        &self,
        schedule: &str,
        filter: &crate::ScheduleRunFilter,
    ) -> SqliteResult<Vec<crate::ScheduleRun>> {
        crate::schedule_runs::list(&self.conn, schedule, filter)
    }

    /// The scheduled runs of `schedule` by state, as on Postgres. A backfill
    /// or a manual trigger run is not counted.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the read fails.
    pub fn schedule_run_summary(
        &self,
        schedule: &str,
        since: Option<jiff::Timestamp>,
        until: Option<jiff::Timestamp>,
    ) -> SqliteResult<Vec<crate::ScheduleRunCount>> {
        crate::schedule_runs::summary(&self.conn, schedule, since, until)
    }

    /// Remove the schedule of `workflow_name` (issue #2031). Its runs keep
    /// running.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ScheduleNotFound`] when no schedule exists.
    /// Returns [`SqliteError::Sqlite`] if the write fails.
    pub fn delete_schedule(&mut self, workflow_name: &str) -> SqliteResult<()> {
        schedule::delete(&self.conn, workflow_name)
    }

    /// Pause the schedule of `workflow_name` (issue #2031).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ScheduleNotFound`] when no schedule exists.
    /// Returns [`SqliteError::Sqlite`] if the write fails.
    pub fn pause_schedule(&mut self, workflow_name: &str) -> SqliteResult<()> {
        self.pause_schedule_with_reason(workflow_name, None)
    }

    /// Pause the schedule of `workflow_name`, and store `reason` until the
    /// resume (issue #2471). `ScheduleSummary::pause_reason` reads it.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ScheduleNotFound`] when no schedule exists.
    /// Returns [`SqliteError::Sqlite`] if the write fails.
    pub fn pause_schedule_with_reason(
        &mut self,
        workflow_name: &str,
        reason: Option<&str>,
    ) -> SqliteResult<()> {
        let now = (self.now_fn)().as_millisecond();
        schedule::set_paused(&self.conn, workflow_name, true, reason, now)
    }

    /// Resume the schedule of `workflow_name` (issue #2031). The next slot
    /// counts from now, so the slots missed while paused do not fire.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ScheduleNotFound`] when no schedule exists.
    /// Returns [`SqliteError::Corrupt`] for a stored spec that does not parse,
    /// and [`SqliteError::Sqlite`] if the write fails.
    pub fn resume_schedule(&mut self, workflow_name: &str) -> SqliteResult<()> {
        let now = (self.now_fn)().as_millisecond();
        schedule::set_paused(&self.conn, workflow_name, false, None, now)
    }

    /// Set or change the operator override of the schedule of
    /// `workflow_name` (issue #2390), and return the effective schedule.
    ///
    /// The override wins over the code value of
    /// [`upsert_schedule`](Self::upsert_schedule), and survives a reopen
    /// that upserts new code. `patch` merges over the stored override with
    /// the Postgres rules of issue #2386. A field that `patch` sets wins. A
    /// field that it leaves out keeps the stored value. To return every
    /// field to its code value, call
    /// [`clear_schedule_override`](Self::clear_schedule_override).
    ///
    /// The backend can override each field that a Postgres override sets,
    /// `queue_name` included. A change of cadence counts the next slot from
    /// now. The stored jitter is whole seconds, as on Postgres.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::Unsupported`]: `patch` or the code value has a field
    ///   that this backend cannot honor. The message names the field.
    ///   Nothing is written.
    /// - [`SqliteError::PayloadTooDeep`]: `patch.input` nests past the depth
    ///   cap. This check comes first, and nothing is written.
    /// - [`SqliteError::ScheduleNotFound`]: no schedule exists.
    /// - [`SqliteError::InvalidSchedule`]: the merged value does not validate,
    ///   or the row predates issue #2390 and has no code value yet. Nothing is
    ///   written.
    /// - [`SqliteError::Corrupt`] or [`SqliteError::Sqlite`]: a stored value
    ///   does not parse, or the write fails.
    pub fn set_schedule_override(
        &mut self,
        workflow_name: &str,
        patch: &autumn_harvest::schedule_patch::WorkflowSchedulePatch,
        actor: &str,
        reason: Option<&str>,
    ) -> SqliteResult<WorkflowSchedule> {
        // The merge clones the input, and each fired run stores it.
        if let Some(input) = &patch.input {
            check_depth("workflow_input", input)?;
        }
        let now = (self.now_fn)().as_millisecond();
        schedule::set_override(&self.conn, workflow_name, patch, actor, reason, now)
    }

    /// Delete the operator override of the schedule of `workflow_name`
    /// (issue #2390), so every field takes its code value again. Returns
    /// whether an override existed.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ScheduleNotFound`] when no schedule exists, and
    /// [`SqliteError::Corrupt`] or [`SqliteError::Sqlite`] when a stored value
    /// does not parse or the write fails.
    pub fn clear_schedule_override(&mut self, workflow_name: &str) -> SqliteResult<bool> {
        let now = (self.now_fn)().as_millisecond();
        schedule::clear_override(&self.conn, workflow_name, now)
    }

    /// The stored operator override of the schedule of `workflow_name`, if
    /// any (issue #2390).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a stored override that does not
    /// parse, and [`SqliteError::Sqlite`] if the query fails.
    pub fn schedule_override(&self, workflow_name: &str) -> SqliteResult<Option<ScheduleOverride>> {
        schedule::load_override(&self.conn, workflow_name)
    }

    /// Move the schedule of `workflow_name` off this file, for the slots
    /// `targets`.
    ///
    /// One transaction copies the pause and the override into a handoff
    /// row, and deletes the schedule. So a crash loses no operator state.
    /// [`schedule_handoffs`](Self::schedule_handoffs) reads the row, and
    /// [`take_schedule_handoff`](Self::take_schedule_handoff) applies it on
    /// a slot file. A new move of the name replaces the old row.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ScheduleNotFound`] when no schedule exists,
    /// and [`SqliteError::Sqlite`] when a write fails. Nothing is written
    /// then.
    pub fn hand_off_schedule(
        &mut self,
        workflow_name: &str,
        targets: &[autumn_harvest::types::ShardId],
    ) -> SqliteResult<()> {
        let now = (self.now_fn)().as_millisecond();
        crate::schedule_handoff::hand_off(&self.conn, workflow_name, targets, now)
    }

    /// Move each schedule of `moves` off this file, in one transaction.
    ///
    /// Each move names a workflow and its target slots, as
    /// [`hand_off_schedule`](Self::hand_off_schedule) takes them. A standby
    /// process reads the result with
    /// [`SqliteReader::schedule_handoff_state`](crate::SqliteReader::schedule_handoff_state).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ScheduleNotFound`] when a schedule of `moves`
    /// does not exist, and [`SqliteError::Sqlite`] when a write fails.
    /// Nothing is written then.
    pub fn hand_off_schedules(
        &mut self,
        moves: &[(String, Vec<autumn_harvest::types::ShardId>)],
    ) -> SqliteResult<()> {
        let now = (self.now_fn)().as_millisecond();
        crate::schedule_handoff::hand_off_all(&self.conn, moves, now)
    }

    /// Every schedule that moved off this file, by workflow name.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a stored value that does not
    /// parse, and [`SqliteError::Sqlite`] if the query fails.
    pub fn schedule_handoffs(&self) -> SqliteResult<Vec<crate::ScheduleHandoff>> {
        crate::schedule_handoff::list(&self.conn)
    }

    /// Give the schedule row of `handoff` on this file its carried pause and
    /// override, once.
    ///
    /// One transaction applies the state and records the take. Returns
    /// `false`, and writes nothing, when this file took the handoff before.
    /// So a later operator change on this file stays. An override that no
    /// longer validates is left out with a warning.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ScheduleNotFound`] when this file holds no row
    /// of the name, and [`SqliteError::Sqlite`] when a write fails. Nothing
    /// is written then.
    pub fn take_schedule_handoff(
        &mut self,
        handoff: &crate::ScheduleHandoff,
    ) -> SqliteResult<bool> {
        let now = (self.now_fn)().as_millisecond();
        crate::schedule_handoff::take(&self.conn, handoff, now)
    }

    /// Every stored schedule, by workflow name (issue #2031).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a stored spec that does not parse,
    /// and [`SqliteError::Sqlite`] if the query fails.
    pub fn list_schedules(&self) -> SqliteResult<Vec<ScheduleSummary>> {
        schedule::list(&self.conn)
    }

    /// The plain value of the stored column cell `stored`, decoded by the
    /// installed codecs. A listed schedule input keeps its stored form, so
    /// an edit that writes it back decodes it first.
    ///
    /// # Errors
    ///
    /// Returns the codec error for a cell that does not decode.
    pub fn decode_column(&self, stored: &serde_json::Value) -> SqliteResult<serde_json::Value> {
        crate::codec::decode_value(&self.conn, stored)
    }

    /// The decisions of the schedule tick, newest first, as the Postgres
    /// decision log holds them. `schedule_name` keeps one schedule, or one
    /// DAG for a `dag` decision. `None` keeps every decision.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a damaged detail, or
    /// [`SqliteError::Sqlite`] if the read fails.
    pub fn schedule_decisions(
        &self,
        schedule_name: Option<&str>,
    ) -> SqliteResult<Vec<ScheduleDecision>> {
        let filter = schedule::DecisionFilter {
            schedule_name: schedule_name.map(ToString::to_string),
            ..schedule::DecisionFilter::default()
        };
        schedule::decisions(&self.conn, &filter)
    }

    /// The decisions that `filter` keeps, newest first, as the Postgres
    /// decision routes list them.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a damaged detail, or
    /// [`SqliteError::Sqlite`] if the read fails.
    pub fn list_schedule_decisions(
        &self,
        filter: &schedule::DecisionFilter,
    ) -> SqliteResult<Vec<ScheduleDecision>> {
        schedule::decisions(&self.conn, filter)
    }

    /// Start one run of the schedule of `workflow_name` now (issue #2471).
    ///
    /// The run takes the stored input. It counts as a run of the schedule,
    /// so `skip` counts it against the next slot. The slot does not move.
    ///
    /// - A paused schedule starts no run, unless `force` is `true`. A force
    ///   keeps the pause.
    /// - `overlap` overrides the stored policy for this call. Only under
    ///   `skip` does a schedule at its run limit start no run, as on
    ///   Postgres. A trigger cancels no other run.
    /// - A schedule past its `end_at` or at its `max_runs` starts no run.
    ///   The call returns [`ScheduleTrigger::Exhausted`]. Each other trigger
    ///   spends a slot of `max_runs`, held or not.
    /// - The run takes the retry policy of the schedule, if it has one.
    /// - The start throttle takes a token. With none free, it holds the run
    ///   and the call returns [`ScheduleTrigger::Deferred`].
    ///
    /// # Errors
    ///
    /// - [`SqliteError::ScheduleNotFound`]: no schedule exists.
    /// - [`SqliteError::UnknownWorkflow`]: the workflow is not registered.
    /// - [`SqliteError::AdmissionBlocked`]: an admission gate matches the
    ///   workflow. The call spends no slot of the run budget.
    /// - [`SqliteError::Corrupt`] or [`SqliteError::Sqlite`]: a stored value
    ///   does not parse, or the write fails.
    ///
    /// Each call records `harvest.schedule.manual_trigger` with its outcome,
    /// as the Postgres route does. See [`trigger_outcome`].
    pub fn trigger_schedule(
        &mut self,
        workflow_name: &str,
        force: bool,
        overlap: Option<OverlapPolicy>,
    ) -> SqliteResult<ScheduleTrigger> {
        let result = self.trigger_schedule_once(workflow_name, force, overlap);
        if matches!(result, Ok(ScheduleTrigger::Deferred { .. })) {
            self.metrics.record_start_throttled(workflow_name);
        }
        let throttled = self
            .workflow_policies
            .get(workflow_name)
            .is_some_and(|policy| policy.admission().throttle.is_some());
        if let Some(outcome) = trigger_outcome(&result, throttled) {
            self.metrics
                .record_schedule_manual_trigger(workflow_name, outcome);
        }
        result
    }

    /// The body of [`trigger_schedule`](Self::trigger_schedule), with no
    /// metric.
    fn trigger_schedule_once(
        &mut self,
        workflow_name: &str,
        force: bool,
        overlap: Option<OverlapPolicy>,
    ) -> SqliteResult<ScheduleTrigger> {
        let now = (self.now_fn)().as_millisecond();
        let mut config = self.start_config(workflow_name, now)?;
        let cap = self.input_cap(workflow_name);
        let owner = self.gate_owner(workflow_name);
        let tx = self.conn.transaction()?;
        let Some(manual) = schedule::load_manual(&tx, workflow_name)? else {
            return Err(SqliteError::ScheduleNotFound(workflow_name.to_string()));
        };
        if manual.paused && !force {
            return Ok(ScheduleTrigger::Paused);
        }
        if manual.is_exhausted(now) {
            return Ok(ScheduleTrigger::Exhausted);
        }
        let workflow_id = schedule::manual_workflow_id(workflow_name, now);
        let policy = overlap.unwrap_or(manual.overlap_policy);
        // The gate binds before the overlap check and before the trigger
        // spends a slot of the run budget, as on Postgres. The run takes the
        // queue of the schedule.
        let queue = manual.queue_name.as_str();
        admission::gate::check_in!(self, &tx, workflow_name, queue, owner)?;
        if policy == OverlapPolicy::Skip
            && schedule::active_runs(&tx, workflow_name, now)? >= manual.max_active_runs
        {
            return Ok(ScheduleTrigger::SkippedOverlap { workflow_id });
        }
        // A field borrow, not `check_start`, because `tx` borrows `conn`.
        if !self.workflows.contains_key(workflow_name) {
            return Err(SqliteError::UnknownWorkflow(workflow_name.to_string()));
        }
        check_input_cap(&manual.input, cap)?;
        // The retry policy of the schedule wins over the type policy, and
        // the run takes the queue of the schedule, as on a slot.
        config.queue_name = Some(manual.queue_name.clone());
        if let Some(retry) = &manual.retry_policy {
            config.retry_policy_json = Some(stored_retry_json(
                retry,
                RetryPolicySource::Schedule,
                self.run_ceilings,
            )?);
        }
        // A trigger spends a slot of the run budget before its start. A held
        // trigger keeps the slot, as on Postgres. Otherwise repeated holds
        // pass the budget.
        schedule::reserve_manual_run(&tx, workflow_name)?;
        let policy = self.workflow_policies.get(workflow_name);
        let admission = policy
            .as_ref()
            .map(crate::runtime::WorkflowPolicy::admission);
        // The start throttle paces a trigger as it paces a slot. Without it,
        // a repeated trigger bypasses the declared rate. A failed start rolls
        // back the transaction, and with it the token.
        let gate = admission::gate_slot(
            &tx,
            admission,
            workflow_name,
            &workflow_id,
            &manual.input,
            admission::SlotRun {
                retry: manual.retry_policy.as_ref(),
                origin: schedule::ORIGIN_MANUAL_TRIGGER,
                scheduled_for: None,
                queue: Some(&manual.queue_name),
            },
            now,
        )?;
        if matches!(gate, SlotGate::Held) {
            tx.commit()?;
            return Ok(ScheduleTrigger::Deferred { workflow_id });
        }
        let effects = super::completion::terminal_effects!(self);
        let fresh = FreshRun {
            config: &config,
            started_at: now,
            fields: RunFields::default(),
            input_check: None,
            admission,
            frozen_keys: None,
            gated: None,
            shed: None,
            mint: effects.mint,
            superseded: Fire::All(&effects),
            metrics: effects.metrics,
        };
        let outcome = start_in_tx(
            &tx,
            workflow_name,
            Some(&workflow_id),
            manual.input,
            WorkflowIdReusePolicy::RejectDuplicate,
            StartMatrix::Plain,
            fresh,
        )?;
        store::set_schedule_run(
            &tx,
            outcome.exec_id,
            workflow_name,
            schedule::ORIGIN_MANUAL_TRIGGER,
            None,
        )?;
        stamp_schedule_source(
            &tx,
            outcome.exec_id,
            workflow_name,
            schedule::ORIGIN_MANUAL_TRIGGER,
            effects.mint,
        )?;
        tx.commit()?;
        Ok(ScheduleTrigger::Fired {
            exec_id: outcome.exec_id,
            workflow_id,
        })
    }
}

/// The `outcome` label of a manual trigger that ended with `result`, as the
/// Postgres route names it. `throttled` tells whether the workflow has a
/// start throttle.
///
/// An unknown schedule and an admission gate record no outcome, as on
/// Postgres. A gate records `harvest.admission.blocked` instead. The
/// Postgres route checks the input cap of a throttled trigger itself, as
/// `rejected_oversized_input`. Without a throttle, the start meets the cap,
/// so a refusal is a failed start. Each other error is a failed start too.
const fn trigger_outcome(
    result: &SqliteResult<ScheduleTrigger>,
    throttled: bool,
) -> Option<&'static str> {
    use autumn_harvest::telemetry as t;
    match result {
        Ok(ScheduleTrigger::Fired { .. }) => Some(t::MANUAL_TRIGGER_FIRED),
        Ok(ScheduleTrigger::SkippedOverlap { .. }) => Some(t::MANUAL_TRIGGER_SKIPPED_OVERLAP),
        Ok(ScheduleTrigger::Deferred { .. }) => Some(t::MANUAL_TRIGGER_DEFERRED),
        Ok(ScheduleTrigger::Paused) => Some(t::MANUAL_TRIGGER_REJECTED_PAUSED),
        Ok(ScheduleTrigger::Exhausted) => Some(t::MANUAL_TRIGGER_REJECTED_EXHAUSTED),
        Err(SqliteError::ScheduleNotFound(_) | SqliteError::AdmissionBlocked { .. }) => None,
        Err(SqliteError::PayloadTooLarge { .. }) if throttled => {
            Some(t::MANUAL_TRIGGER_REJECTED_OVERSIZED_INPUT)
        }
        Err(_) => Some(t::MANUAL_TRIGGER_START_FAILED),
    }
}
