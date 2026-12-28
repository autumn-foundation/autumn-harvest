//! The backfill of a schedule.

use autumn_harvest::WorkflowIdReusePolicy;
use autumn_harvest::policy::OverlapPolicy;
use autumn_harvest::workflow_retry::RetryPolicySource;
use jiff::Timestamp;
use rusqlite::Connection;
use serde_json::{Value, json};

use super::completion::{Fire, TerminalEffects};
use crate::error::{SqliteError, SqliteResult};
use crate::schedule::{self, ScheduleSummary};
use crate::schedule_backfill::{
    self, BackfillLog, BackfillReport, BackfillRequest, ORIGIN_BACKFILL,
};
use crate::store;

use super::SqliteRuntime;
use super::admission::{self, AdmissionPolicy, SlotGate};
use super::checks::check_input_cap;
use super::run_rows::RunFields;
use super::spec::stored_retry_json;
use super::start_tx::{FreshRun, StartMatrix, stamp_schedule_source, start_in_tx};

/// The Postgres skip reason of a slot that already has a run.
const ALREADY_EXISTS: &str = "already_exists";
/// The Postgres skip reason of a slot past the run budget.
const MAX_RUNS_EXHAUSTED: &str = "max_runs_exhausted";
/// The Postgres skip reason of a slot past the run limit.
const MAX_ACTIVE_RUNS: &str = "max_active_runs";
/// The Postgres skip reason of a throttled slot over the input cap.
const OVERSIZED_INPUT: &str = "oversized_input";

/// The fixed parts of one backfill dispatch.
struct Dispatch<'a> {
    row: &'a ScheduleSummary,
    /// The input of each run. A DAG run names its source, as on Postgres.
    input: Value,
    /// `true` for a DAG schedule. A DAG start skips the start throttle.
    dag: bool,
    config: &'a store::RunConfig,
    admission: Option<&'a AdmissionPolicy>,
    cap: u64,
    now: i64,
    /// How each run mints its exec id, and how a supersede fires the
    /// completion triggers of a run that it cancels.
    effects: TerminalEffects<'a>,
}

/// What one slot start did.
enum SlotOutcome {
    /// The slot got a run.
    Dispatched,
    /// The start throttle holds the slot. It counts as dispatched.
    Held,
    /// The slot is skipped for this reason.
    Skipped(&'static str),
    /// The start failed.
    Failed(String),
}

impl SqliteRuntime {
    /// Backfill the schedule of `workflow_name` over the planned slots of
    /// `request`, as the Postgres backfill route does.
    ///
    /// The caller plans the slots and checks the pause and the bounds of the
    /// schedule first. Each slot then passes these gates in order:
    ///
    /// - The run budget. The run that reaches `max_runs` ends the schedule.
    /// - The run limit, unless the overlap policy is `AllowAll`.
    /// - A run of the slot in any state, or a held start, skips the slot.
    /// - The start throttle of a workflow schedule. A held start counts as
    ///   dispatched.
    ///
    /// Each run records the `backfill` origin and its slot. A failed start
    /// rolls back its own writes only. One log row records the counts.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::ScheduleNotFound`]: no schedule exists.
    /// - [`SqliteError::UnknownWorkflow`]: the workflow is not registered.
    /// - [`SqliteError::Corrupt`] or [`SqliteError::Sqlite`]: a stored value
    ///   does not parse, or a write fails.
    pub fn backfill_schedule(
        &mut self,
        workflow_name: &str,
        request: &BackfillRequest,
    ) -> SqliteResult<BackfillReport> {
        let started_at = (self.now_fn)();
        let now = started_at.as_millisecond();
        let mut config = self.start_config(workflow_name, now)?;
        let policy = self.workflow_policies.get(workflow_name);
        let cap = self.input_cap(workflow_name);
        let mut tx = self.conn.transaction()?;
        let row = schedule::list(&tx)?
            .into_iter()
            .find(|row| row.workflow_name == workflow_name)
            .ok_or_else(|| SqliteError::ScheduleNotFound(workflow_name.to_string()))?;
        if let Some(retry) = &row.retry_policy {
            config.retry_policy_json = Some(stored_retry_json(
                retry,
                RetryPolicySource::Schedule,
                self.run_ceilings,
            )?);
        }
        // A backfill run takes the queue of the schedule, as a slot does.
        config.queue_name = Some(row.config.queue_name.clone());
        let dag = row.dag_name.is_some();
        let dispatch = Dispatch {
            row: &row,
            // The list keeps the stored form, as the Postgres operator read
            // does. The engine decodes it before a run starts.
            input: if dag {
                json!({"_harvest_run_source": "backfill"})
            } else {
                crate::codec::decode_value(&tx, &row.input)?
            },
            dag,
            config: &config,
            admission: policy
                .as_ref()
                .map(crate::runtime::WorkflowPolicy::admission),
            cap,
            now,
            effects: super::completion::terminal_effects!(self),
        };
        if !request.dry_run && !self.workflows.contains_key(workflow_name) {
            return Err(SqliteError::UnknownWorkflow(workflow_name.to_string()));
        }
        let (report, held) = if request.dry_run {
            let key = schedule::schedule_key(workflow_name, dispatch.effects.mint.schedule_slot());
            (dry_run(&tx, &row, &key, request, now)?, 0)
        } else {
            dispatch_slots(&mut tx, &dispatch, request)?
        };
        let completed_at = (self.now_fn)();
        schedule_backfill::record(
            &tx,
            workflow_name,
            request,
            &report,
            started_at,
            completed_at,
        )?;
        tx.commit()?;
        // Each held slot counts once, after the commit, as the Postgres
        // backfill counts each deferred slot.
        for _ in 0..held {
            self.metrics.record_start_throttled(workflow_name);
        }
        Ok(report)
    }

    /// The newest backfill log row of each schedule, by schedule name.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for a damaged row, or
    /// [`SqliteError::Sqlite`] if the read fails.
    pub fn last_backfills(&self) -> SqliteResult<Vec<BackfillLog>> {
        schedule_backfill::last_backfills(&self.conn)
    }
}

/// The run cap of `row`. `AllowAll` has none, as on Postgres.
fn max_active(row: &ScheduleSummary) -> i64 {
    if row.overlap_policy == OverlapPolicy::AllowAll {
        i64::MAX
    } else {
        i64::from(row.max_active_runs)
    }
}

/// The budget left of `row`, or `None` when it has none.
fn budget_left(row: &ScheduleSummary) -> Option<usize> {
    row.max_runs
        .filter(|max| *max > 0)
        .map(|max| usize::try_from(max.saturating_sub(row.runs_started)).unwrap_or(usize::MAX))
}

/// Project the counts of a backfill, as the Postgres dry run does.
///
/// `key` is the schedule key of the file. See [`schedule::schedule_key`].
fn dry_run(
    conn: &Connection,
    row: &ScheduleSummary,
    key: &str,
    request: &BackfillRequest,
    now: i64,
) -> SqliteResult<BackfillReport> {
    let name = &row.workflow_name;
    let mut existing = 0usize;
    for (slot, _) in &request.slots {
        let id = schedule::slot_workflow_id(key, slot.as_millisecond());
        let runs = schedule_backfill::slot_runs(conn, name, &id)?;
        existing += usize::try_from(runs).unwrap_or(0);
    }
    let total = request.slots.len();
    let running = schedule::active_runs(conn, name, now)?;
    let available = usize::try_from(max_active(row).saturating_sub(running).max(0)).unwrap_or(0);
    let remaining = total.saturating_sub(existing);
    let budget_passed = budget_left(row).map_or(remaining, |left| remaining.min(left));
    let dispatched = budget_passed.min(available);
    let mut report = BackfillReport {
        status: "dry_run".to_owned(),
        total,
        dispatched,
        ..BackfillReport::default()
    };
    for (reason, skipped) in [
        (ALREADY_EXISTS, existing),
        (MAX_RUNS_EXHAUSTED, remaining - budget_passed),
        (MAX_ACTIVE_RUNS, budget_passed - dispatched),
    ] {
        if skipped > 0 {
            report.skipped += skipped;
            report.skipped_reasons.insert(reason.to_owned(), skipped);
        }
    }
    Ok(report)
}

/// Start each slot of `request` through the gates, in the Postgres order.
fn dispatch_slots(
    tx: &mut rusqlite::Transaction<'_>,
    dispatch: &Dispatch<'_>,
    request: &BackfillRequest,
) -> SqliteResult<(BackfillReport, usize)> {
    let row = dispatch.row;
    let name = &row.workflow_name;
    let key = schedule::schedule_key(name, dispatch.effects.mint.schedule_slot());
    let cap = max_active(row);
    let running = if cap == i64::MAX {
        0
    } else {
        schedule::active_runs(tx, name, dispatch.now)?
    };
    let mut report = BackfillReport {
        total: request.slots.len(),
        ..BackfillReport::default()
    };
    let mut dispatched: i64 = 0;
    let mut held = 0;
    for (slot, _) in &request.slots {
        let started = i64::from(row.runs_started).saturating_add(dispatched);
        if row
            .max_runs
            .is_some_and(|max| max > 0 && started >= i64::from(max))
        {
            report.skip(MAX_RUNS_EXHAUSTED);
            continue;
        }
        if running.saturating_add(dispatched) >= cap {
            report.skip(MAX_ACTIVE_RUNS);
            continue;
        }
        let id = schedule::slot_workflow_id(&key, slot.as_millisecond());
        if schedule_backfill::slot_runs(tx, name, &id)? > 0
            || admission::slot_is_held(tx, name, &id, dispatch.now)?
        {
            report.skip(ALREADY_EXISTS);
            continue;
        }
        let savepoint = tx.savepoint()?;
        match start_one(&savepoint, dispatch, &id, *slot) {
            Ok(outcome @ (SlotOutcome::Dispatched | SlotOutcome::Held)) => {
                schedule_backfill::count_run(&savepoint, name, row.max_runs, dispatch.now)?;
                savepoint.commit()?;
                report.dispatched += 1;
                dispatched += 1;
                held += usize::from(matches!(outcome, SlotOutcome::Held));
            }
            Ok(SlotOutcome::Skipped(reason)) => report.skip(reason),
            Ok(SlotOutcome::Failed(reason)) => report.fail(reason),
            Err(error) => report.fail(error.to_string()),
        }
    }
    let status = if report.failed == 0 {
        "complete"
    } else {
        "partial"
    };
    status.clone_into(&mut report.status);
    Ok((report, held))
}

/// Start the run of `slot` inside the savepoint `conn`. A skip or a failure
/// writes nothing that the caller keeps.
fn start_one(
    conn: &Connection,
    dispatch: &Dispatch<'_>,
    workflow_id: &str,
    slot: Timestamp,
) -> SqliteResult<SlotOutcome> {
    let name = &dispatch.row.workflow_name;
    // A matching gate fails the slot, as on Postgres. The caller reports
    // the error text as the failure of the slot. The slot runs on the queue
    // of the schedule.
    admission::gate::check(
        conn,
        dispatch.effects.gates,
        dispatch.effects.metrics,
        admission::gate::NewRun {
            workflow_name: name,
            queue: &dispatch.row.config.queue_name,
            owner: dispatch.admission.and_then(|p| p.owner),
        },
    )?;
    let throttled = !dispatch.dag && admission::is_throttled(dispatch.admission, &dispatch.input);
    if let Err(error) = check_input_cap(&dispatch.input, dispatch.cap) {
        return Ok(if throttled {
            SlotOutcome::Skipped(OVERSIZED_INPUT)
        } else {
            SlotOutcome::Failed(error.to_string())
        });
    }
    let scheduled_for = Some(slot.as_microsecond());
    let bucket = if throttled {
        let gate = admission::gate_slot(
            conn,
            dispatch.admission,
            name,
            workflow_id,
            &dispatch.input,
            admission::SlotRun {
                retry: dispatch.row.retry_policy.as_ref(),
                origin: ORIGIN_BACKFILL,
                scheduled_for,
                queue: Some(&dispatch.row.config.queue_name),
            },
            dispatch.now,
        )?;
        match gate {
            SlotGate::Held => return Ok(SlotOutcome::Held),
            SlotGate::Open(bucket) => bucket,
        }
    } else {
        None
    };
    let fresh = FreshRun {
        config: dispatch.config,
        started_at: dispatch.now,
        fields: RunFields::default(),
        input_check: None,
        admission: dispatch.admission,
        frozen_keys: None,
        gated: None,
        shed: None,
        mint: dispatch.effects.mint,
        superseded: Fire::All(&dispatch.effects),
        metrics: dispatch.effects.metrics,
    };
    let outcome = start_in_tx(
        conn,
        name,
        Some(workflow_id),
        dispatch.input.clone(),
        WorkflowIdReusePolicy::RejectDuplicate,
        StartMatrix::Plain,
        fresh,
    );
    match outcome {
        Ok(outcome) if outcome.created => {
            store::set_schedule_run(conn, outcome.exec_id, name, ORIGIN_BACKFILL, scheduled_for)?;
            stamp_schedule_source(
                conn,
                outcome.exec_id,
                name,
                ORIGIN_BACKFILL,
                dispatch.effects.mint,
            )?;
            Ok(SlotOutcome::Dispatched)
        }
        Ok(_) | Err(SqliteError::AlreadyExists { .. }) => {
            if let Some(bucket) = bucket {
                admission::give_back_slot(conn, &bucket, dispatch.now)?;
            }
            Ok(SlotOutcome::Skipped(ALREADY_EXISTS))
        }
        Err(error) => Ok(SlotOutcome::Failed(error.to_string())),
    }
}
