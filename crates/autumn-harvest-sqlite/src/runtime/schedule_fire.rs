//! The schedule fire loop.
//!
//! Each pass drains the buffered fire times first, then fires each due
//! schedule, as the Postgres tick does. [`crate::schedule_tick`] decides.
//! This module applies each verdict inside one transaction per schedule. So
//! a crash cannot start a slot twice or lose it.

use std::collections::HashMap;

use autumn_harvest::ExecutionId;
use autumn_harvest::policy::OverlapPolicy;
use autumn_harvest::schedule_plan::next_fire_after;
use autumn_harvest::schedule_plan::overlap::ALLOW_ALL_MAX_STARTS_PER_TICK;
use autumn_harvest::telemetry::{FIRE_ATTEMPT_CLAIMED, MetricsRecorder, WorkflowStatus};
use autumn_harvest::workflow_retry::RetryPolicySource;
use jiff::Timestamp;
use rusqlite::Connection;
use serde_json::json;

use crate::error::{SqliteError, SqliteResult};
use crate::pause::PAUSED_STATE;
use crate::schedule::{self, Decision, Due, Fired};
use crate::schedule_tick::{self, Begin, Dispatch, Overlap, Run, Step, Tick};
use crate::store;

use super::SqliteRuntime;
use super::admission::{self, AdmissionPolicy, SlotGate};
use super::cancel_seal::{
    CANCELLED_STATE, TERMINATED_STATE, fail_dropped_tasks, seal_with_cancel_event,
};
use super::completion::{Fire, TerminalEffects};
use super::run_rows::RunFields;
use super::spec::{ActivitySpec, stored_retry_json};
use super::start_tx::{FreshRun, SlotStart, start_slot};

/// The reason that a `CancelOther` cleanup gives, as on Postgres.
const CANCEL_OTHER_REASON: &str = "overlap policy CancelOther: new firing";
/// The reason that a `TerminateOther` cleanup gives, as on Postgres.
const TERMINATE_OTHER_REASON: &str = "overlap policy TerminateOther: new firing";

/// An epoch-millisecond time.
fn at(millis: i64) -> Timestamp {
    autumn_harvest::time::from_millisecond_clamped(millis)
}

/// Each run that an overlap cleanup sealed, with its terminal outcome.
type Closed = Vec<(ExecutionId, WorkflowStatus)>;

/// What one fire or drain did.
#[derive(Default)]
struct Outcome {
    /// `true` when it created a run.
    created: bool,
    /// The number of runs that it created. The recorder counts each one.
    runs: u32,
    /// The skip reason that the recorder counts, if the fire skipped its slot.
    skipped: Option<&'static str>,
    /// The number of slots that the start throttle held. The recorder
    /// counts each one as a throttled start.
    held: u32,
    /// Each run that an overlap cleanup sealed, with its terminal outcome.
    /// The caches drop each one, and the runtime records its terminal after
    /// the commit.
    closed: Closed,
}

impl Outcome {
    /// A fire that skipped its slot for `reason`.
    fn skipped(reason: &'static str) -> Self {
        Self {
            skipped: Some(reason),
            ..Self::default()
        }
    }
}

/// The runs that a fire starts: the start options and the throttle.
struct Launcher<'a> {
    config: &'a store::RunConfig,
    admission: Option<&'a AdmissionPolicy>,
    now: i64,
    /// How each run mints its exec id, and how an overlap cleanup fires
    /// the completion triggers of a run that it seals.
    effects: TerminalEffects<'a>,
}

/// What a start of one slot did.
enum Started {
    /// The throttle holds the slot. A held start fires it later.
    Held,
    /// The slot has its run.
    Run(SlotStart),
}

impl Launcher<'_> {
    /// Start the slot `slot` of `due`, through the start throttle.
    fn start(&self, tx: &Connection, due: &Due, slot: i64) -> SqliteResult<Started> {
        let name = &due.workflow_name;
        let key = schedule::schedule_key(name, self.effects.mint.schedule_slot());
        let slot_id = schedule::slot_workflow_id(&key, slot);
        let gate = admission::gate_slot(
            tx,
            self.admission,
            name,
            &slot_id,
            &due.cfg.input,
            admission::SlotRun {
                retry: due.cfg.retry_policy.as_ref(),
                origin: schedule::ORIGIN_SCHEDULED,
                scheduled_for: Some(slot.saturating_mul(1000)),
                queue: Some(&due.cfg.queue_name),
            },
            self.now,
        )?;
        let SlotGate::Open(bucket) = gate else {
            return Ok(Started::Held);
        };
        let fresh = FreshRun {
            config: self.config,
            started_at: self.now,
            fields: RunFields::default(),
            input_check: None,
            admission: self.admission,
            frozen_keys: None,
            gated: None,
            shed: None,
            mint: self.effects.mint,
            superseded: Fire::All(&self.effects),
            metrics: self.effects.metrics,
        };
        let started = start_slot(tx, name, slot, &due.cfg.input, fresh)?;
        if !started.created
            && let Some(bucket) = bucket
        {
            admission::give_back_slot(tx, &bucket, self.now)?;
        }
        Ok(Started::Run(started))
    }
}

/// Record a `workflow` decision of `due`.
fn decide(
    tx: &Connection,
    due: &Due,
    decision: &'static str,
    reason_code: &'static str,
    detail: serde_json::Value,
    occurred_at: i64,
    next_fire_at: i64,
) {
    schedule::record_decision(
        tx,
        &Decision {
            schedule_name: &due.workflow_name,
            target_kind: "workflow",
            outcome: decision,
            reason_code,
            detail: Some(detail),
            occurred_at,
            next_fire_at,
        },
    );
}

/// Record the `fired_ok` decision of the slot run `run`. A drained slot
/// carries `"buffered": true`, as on Postgres.
fn record_fired(
    tx: &Connection,
    due: &Due,
    run: &SlotStart,
    buffered: bool,
    now: i64,
    next_fire_at: i64,
) {
    let mut detail = json!({
        "execution_id": run.exec_id,
        "state": run.state,
        "created": run.created,
    });
    if buffered {
        detail["buffered"] = json!(true);
    }
    decide(tx, due, "fired", "fired_ok", detail, now, next_fire_at);
}

/// Cancel or terminate up to `limit` of the oldest runs of `due`. Returns
/// the runs that no longer count, and each run that a seal closed.
///
/// A `RUNNING` run gets a cancel request. Its next drive ends it, and the
/// active count skips it at once. A `PAUSED` run runs no cycle, so a cancel
/// seals it now, as a direct cancel does. A terminate seals each run now.
/// A failed cleanup of one run skips it, as on Postgres.
fn clean_up(
    tx: &Connection,
    due: &Due,
    limit: u32,
    terminate: bool,
    activities: &HashMap<String, ActivitySpec>,
    (now, fire): (i64, Fire<'_>),
) -> SqliteResult<(i64, Closed)> {
    let mut freed = 0;
    let mut closed = Vec::new();
    for (exec, state) in schedule::cleanup_targets(tx, &due.workflow_name, limit)? {
        let (done, status) = if terminate {
            let done = seal_with_cancel_event(
                tx,
                exec,
                TERMINATED_STATE,
                TERMINATE_OTHER_REASON,
                now,
                fire,
            );
            (done, Some(WorkflowStatus::Terminated))
        } else if state == PAUSED_STATE {
            let done = fail_dropped_tasks(tx, exec, activities).and_then(|()| {
                seal_with_cancel_event(tx, exec, CANCELLED_STATE, CANCEL_OTHER_REASON, now, fire)
            });
            (done, Some(WorkflowStatus::Cancelled))
        } else {
            // The next cycle of the run ends it and records its terminal.
            (store::request_cancel(tx, exec, CANCEL_OTHER_REASON), None)
        };
        match done {
            Ok(()) => {
                freed += 1;
                closed.extend(status.map(|status| (exec, status)));
            }
            Err(error) => tracing::warn!(
                schedule = %due.workflow_name,
                %exec,
                %error,
                "an overlap cleanup skipped a run"
            ),
        }
    }
    Ok((freed, closed))
}

/// The epoch milliseconds of `at`, or `None`.
fn millis(at: Option<Timestamp>) -> Option<i64> {
    at.map(Timestamp::as_millisecond)
}

impl SqliteRuntime {
    /// Drain the buffered fire times, then fire each schedule due at `now`
    /// (issue #2031). Returns `true` when a fire started a run.
    ///
    /// One schedule's error does not stop the others. Its slot stays due.
    ///
    /// - An unregistered workflow or a damaged row only logs a warning. It
    ///   does not fail the pass, so one stale schedule cannot stop the
    ///   fleet. The slot of an unregistered workflow fires once the app
    ///   registers it.
    /// - A quota refusal only logs a warning. The slot stays due, so a later
    ///   pass tries it again, as a later Postgres tick does.
    /// - A stored input that does not decode only logs a warning, as on
    ///   Postgres. The slot stays due, so a restored key fires it.
    /// - Any other error, such as a failed write, goes to `first_error`, as
    ///   a run's error does. So the caller sees that a due slot did not fire.
    pub(super) fn fire_due_schedules(
        &mut self,
        now: i64,
        first_error: &mut Option<SqliteError>,
    ) -> SqliteResult<bool> {
        let mut started = false;
        let drains = schedule::buffered_names(&self.conn)?
            .into_iter()
            .map(|name| (name, true));
        let fires = schedule::due_names(&self.conn, now)?
            .into_iter()
            .map(|name| (name, false));
        for (name, drain) in drains.collect::<Vec<_>>().into_iter().chain(fires) {
            let result = if drain {
                self.drain_buffered(&name, now)
            } else {
                self.fire_schedule(&name, now)
            };
            match result {
                Ok(outcome) => {
                    if !outcome.closed.is_empty() {
                        // No cycle ends a sealed run, so the fire records
                        // its terminal, as the Postgres cancel and
                        // terminate routes do for the tick.
                        for &(exec, status) in &outcome.closed {
                            self.record_call_seal(exec, status);
                        }
                        self.forget_sealed_strikes()?;
                    }
                    started |= outcome.created;
                }
                Err(err) => {
                    tracing::warn!(schedule = %name, error = %err, "a due schedule did not fire");
                    if !matches!(
                        err,
                        SqliteError::UnknownWorkflow(_)
                            | SqliteError::Corrupt(_)
                            | SqliteError::Json(_)
                            | SqliteError::QuotaExceeded { .. }
                    ) && !self.schedule_input_undecodable(&name)
                    {
                        first_error.get_or_insert(err);
                    }
                }
            }
        }
        Ok(started)
    }

    /// Whether the stored input of the schedule `name` does not decode. Such
    /// a row only logs a warning, as on Postgres. Its slot stays due, so a
    /// restored key fires it.
    fn schedule_input_undecodable(&self, name: &str) -> bool {
        schedule::stored_input(&self.conn, name)
            .ok()
            .flatten()
            .is_some_and(|cell| self.payload_codecs.decode_column(&cell).is_err())
    }

    /// The start options of a run of the schedule `due`. The retry policy
    /// of the schedule wins over the type policy, and the run takes the
    /// queue of the schedule, as on Postgres.
    fn slot_config(&self, due: &Due, now: i64) -> SqliteResult<store::RunConfig> {
        let mut config = self.start_config(&due.workflow_name, now)?;
        config.queue_name = Some(due.cfg.queue_name.clone());
        if let Some(retry) = &due.cfg.retry_policy {
            config.retry_policy_json = Some(stored_retry_json(
                retry,
                RetryPolicySource::Schedule,
                self.run_ceilings,
            )?);
        }
        Ok(config)
    }

    /// Fire the schedule `name` if it is still due at `now`, in the order of
    /// the Postgres tick.
    ///
    /// The run of a slot has a fixed `workflow_id` and starts under
    /// `RejectDuplicate`, as on Postgres. A slot that already has its run is
    /// dispatched. It starts no second run.
    fn fire_schedule(&mut self, name: &str, now: i64) -> SqliteResult<Outcome> {
        let Some(due) = schedule::load_due(&self.conn, name, now)? else {
            return Ok(Outcome::default());
        };
        // A schedule of an unregistered DAG parks, as on Postgres.
        if let Some(dag) = due.cfg.dag_name.as_deref()
            && !self.dags.contains_key(dag)
        {
            self.park_dag_schedule(&due, dag, now)?;
            return Ok(Outcome::default());
        }
        self.check_registered(name)?;
        let config = self.slot_config(&due, now)?;
        let policy = self.workflow_policies.get(name);
        let admission = policy.as_ref().map(super::WorkflowPolicy::admission);
        let launcher = Launcher {
            config: &config,
            admission,
            now,
            effects: super::completion::terminal_effects!(self),
        };
        let tx = self.conn.transaction()?;
        // Read the row again inside the transaction, so the slot cannot fire
        // twice.
        let Some(due) = claim_due(self.metrics.as_ref(), &tx, name, now)? else {
            return Ok(Outcome::default());
        };
        // A matching gate skips the slot before the tick, as on Postgres.
        // The skip records its decision, counts the block and moves the
        // schedule to its next slot after `now`.
        let (owner, queue) = (admission.and_then(|p| p.owner), &*due.cfg.queue_name);
        if let Some(gate) = admission::gate::due_gate!(self, &tx, name, queue, owner)? {
            let detail = json!({ "gate_id": gate.id.to_string(), "reason": gate.reason.as_str() });
            decide(&tx, &due, "skipped", "admission_blocked", detail, now, now);
            let next = next_fire_after(&due.cfg.schedule, at(now));
            schedule::set_next(&tx, name, &due.cfg, millis(next))?;
            tx.commit()?;
            self.record_gate_skip(name, &gate);
            return Ok(Outcome::default());
        }
        let calendar = due
            .cfg
            .calendar
            .as_deref()
            .map(|calendar| schedule::calendar(&tx, calendar))
            .transpose()?;
        let tick = Tick {
            id: schedule::schedule_id(name),
            cfg: &due.cfg,
            logical: at(due.slot),
            runs_started: due.runs_started,
            failure_count: due.failure_count,
            calendar: calendar.as_ref(),
            now: at(now),
        };
        let outcome = match schedule_tick::begin(&tick) {
            Begin::Wait { until } => {
                schedule::set_due_at(&tx, name, schedule::ceil_millis(until))?;
                Outcome::default()
            }
            Begin::CalendarSkip {
                next,
                detail,
                dropped,
            } => {
                schedule::record_catchup_drops(&tx, &due, dropped, now)?;
                let next = millis(next);
                decide(
                    &tx,
                    &due,
                    "skipped",
                    "calendar",
                    detail,
                    now,
                    next.unwrap_or(now),
                );
                schedule::set_next(&tx, name, &due.cfg, next)?;
                Outcome::skipped("calendar")
            }
            Begin::AutoPause => {
                schedule::set_auto_paused(&tx, name, now)?;
                Outcome::default()
            }
            Begin::Exhaust { reason, detail } => {
                decide(&tx, &due, "skipped", reason, detail, now, now);
                schedule::exhaust(&tx, name, reason, now)?;
                Outcome::default()
            }
            Begin::Empty {
                next,
                exhausted,
                dropped,
            } => {
                schedule::record_catchup_drops(&tx, &due, dropped, now)?;
                if let Some(detail) = exhausted {
                    decide(&tx, &due, "skipped", "end_at_reached", detail, now, now);
                    schedule::exhaust(&tx, name, "end_at_reached", now)?;
                } else {
                    schedule::set_next(&tx, name, &due.cfg, millis(next))?;
                }
                Outcome::default()
            }
            Begin::Run(run) => fire_run(&tx, &tick, &due, &run, &launcher, &self.activities)?,
        };
        tx.commit()?;
        self.record_fire(name, &outcome);
        Ok(outcome)
    }

    /// Record the skip of a slot that `gate` blocks: the skip metric and
    /// one `harvest.admission.blocked`, as on Postgres.
    fn record_gate_skip(&self, name: &str, gate: &autumn_harvest::admission_gate::AdmissionGate) {
        self.record_fire(name, &Outcome::skipped("admission_blocked"));
        admission::gate::count_block(&*self.metrics, gate);
    }

    /// Count the runs, the held starts and the skip of one committed fire
    /// or drain, as the Postgres tick does.
    fn record_fire(&self, name: &str, outcome: &Outcome) {
        for _ in 0..outcome.runs {
            self.metrics.record_schedule_run("workflow", name);
        }
        for _ in 0..outcome.held {
            self.metrics.record_start_throttled(name);
        }
        if let Some(reason) = outcome.skipped {
            self.metrics
                .record_schedule_skipped("workflow", name, reason);
        }
    }

    /// Park the schedule `due` of the unregistered DAG `dag`. It records a
    /// `dag_not_registered` decision and clears the next fire time.
    fn park_dag_schedule(&mut self, due: &Due, dag: &str, now: i64) -> SqliteResult<()> {
        let tx = self.conn.transaction()?;
        schedule::record_decision(
            &tx,
            &Decision {
                schedule_name: dag,
                target_kind: "dag",
                outcome: "skipped",
                reason_code: "dag_not_registered",
                detail: Some(json!({"workflow_name": due.workflow_name})),
                occurred_at: now,
                next_fire_at: now,
            },
        );
        schedule::set_next(&tx, &due.workflow_name, &due.cfg, None)?;
        tx.commit()?;
        Ok(())
    }

    /// Start the buffered fire times of `name` while it has room, as the
    /// Postgres buffered drain does.
    ///
    /// The drain applies no jitter and no calendar: each buffered time
    /// passed both when the tick kept it. A time at or past `end_at` clears
    /// the buffer.
    fn drain_buffered(&mut self, name: &str, now: i64) -> SqliteResult<Outcome> {
        let Some(due) = schedule::load_buffered(&self.conn, name)? else {
            return Ok(Outcome::default());
        };
        // A removed DAG must not start its stale buffered slots.
        if due
            .cfg
            .dag_name
            .as_deref()
            .is_some_and(|dag| !self.dags.contains_key(dag))
        {
            return Ok(Outcome::default());
        }
        self.check_registered(name)?;
        let config = self.slot_config(&due, now)?;
        let policy = self.workflow_policies.get(name);
        let admission = policy.as_ref().map(super::WorkflowPolicy::admission);
        let tx = self.conn.transaction()?;
        let Some(due) = schedule::load_buffered(&tx, name)? else {
            return Ok(Outcome::default());
        };
        // A matching gate keeps the buffer for a later pass, as the Postgres
        // drain does. Each held pass counts one `harvest.admission.blocked`,
        // as on Postgres.
        let owner = admission.and_then(|p| p.owner);
        let queue = due.cfg.queue_name.as_str();
        if let Some(gate) = admission::gate::due_gate!(self, &tx, name, queue, owner)? {
            admission::gate::count_block(&*self.metrics, &gate);
            return Ok(Outcome::default());
        }
        let room = if due.cfg.overlap_policy == OverlapPolicy::AllowAll {
            i64::from(ALLOW_ALL_MAX_STARTS_PER_TICK)
        } else {
            i64::from(due.cfg.max_active_runs) - schedule::active_runs(&tx, name, now)?
        };
        if room <= 0 {
            return Ok(Outcome::default());
        }
        let launcher = Launcher {
            config: &config,
            admission,
            now,
            effects: super::completion::terminal_effects!(self),
        };
        let mut buffered = due.buffered.clone();
        let mut dispatched: u32 = 0;
        let mut created = false;
        let mut runs: u32 = 0;
        let mut held: u32 = 0;
        let mut all_past_end = false;
        while i64::from(dispatched) < room && !buffered.is_empty() {
            let slot = buffered[0];
            if due.cfg.end_at.is_some_and(|end| slot >= end) {
                buffered.clear();
                all_past_end = true;
                break;
            }
            if due
                .cfg
                .max_runs
                .is_some_and(|max| max > 0 && due.runs_started.saturating_add(dispatched) >= max)
            {
                break;
            }
            buffered.remove(0);
            let started = match launcher.start(&tx, &due, slot.as_millisecond()) {
                Ok(started) => started,
                // A quota refusal keeps the slot for a later pass.
                Err(SqliteError::QuotaExceeded { .. }) => {
                    buffered.insert(0, slot);
                    break;
                }
                Err(error) => return Err(error),
            };
            dispatched += 1;
            match started {
                Started::Run(run) => {
                    created |= run.created;
                    runs += u32::from(run.created);
                    record_fired(&tx, &due, &run, true, now, due.next_run_at.unwrap_or(now));
                }
                Started::Held => held += 1,
            }
        }
        let runs_started = due.runs_started.saturating_add(dispatched);
        let exhausted = drain_exhaustion(&due, &buffered, runs_started, dispatched, all_past_end);
        schedule::finish_drain(&tx, &due, &buffered, runs_started, exhausted, now)?;
        tx.commit()?;
        let outcome = Outcome {
            created,
            runs,
            held,
            ..Outcome::default()
        };
        self.record_fire(name, &outcome);
        Ok(outcome)
    }
}

/// Read the due row of `name` inside the fire transaction `tx`.
///
/// The transaction is the claim of the slot, so a due row records
/// `harvest.schedule.fire_attempts` with the outcome `claimed`. The Postgres
/// tick counts its claim before the gate and the tick too. One writer owns
/// the file, so no tick here loses a race.
fn claim_due(
    metrics: &dyn MetricsRecorder,
    tx: &Connection,
    name: &str,
    now: i64,
) -> SqliteResult<Option<Due>> {
    let due = schedule::load_due(tx, name, now)?;
    if let Some(due) = &due {
        metrics.record_schedule_fire_attempt(&due.workflow_name, FIRE_ATTEMPT_CLAIMED);
    }
    Ok(due)
}

/// Apply the overlap verdict `verdict` of `run`. Returns `None` when the
/// slot does not fire now. Otherwise it returns the freed runs and each run
/// that a seal closed.
fn apply_overlap(
    tx: &Connection,
    due: &Due,
    run: &Run,
    verdict: Overlap,
    activities: &HashMap<String, ActivitySpec>,
    (now, fire): (i64, Fire<'_>),
) -> SqliteResult<Option<(i64, Closed)>> {
    let name = &due.workflow_name;
    match verdict {
        Overlap::Proceed => Ok(Some((0, Vec::new()))),
        Overlap::Drop {
            reason,
            next,
            detail,
        } => {
            schedule::record_catchup_drops(tx, due, run.dropped, now)?;
            let next = millis(next);
            decide(tx, due, "skipped", reason, detail, now, next.unwrap_or(now));
            schedule::set_next(tx, name, &due.cfg, next)?;
            Ok(None)
        }
        Overlap::Buffer {
            buffered,
            next,
            detail,
        } => {
            schedule::record_catchup_drops(tx, due, run.dropped, now)?;
            let next = millis(next);
            let next_fire_at = next.unwrap_or(now);
            decide(
                tx,
                due,
                "skipped",
                "overlap_buffered",
                detail,
                now,
                next_fire_at,
            );
            schedule::set_buffer(tx, due, &buffered, next)?;
            Ok(None)
        }
        Overlap::Cancel(limit) => {
            clean_up(tx, due, limit, false, activities, (now, fire)).map(Some)
        }
        Overlap::Terminate(limit) => {
            clean_up(tx, due, limit, true, activities, (now, fire)).map(Some)
        }
    }
}

/// The exhaustion reason of a drain, as the Postgres drain decides it.
///
/// A drain that meets `max_runs` exhausts the budget. A drain that clears a
/// buffer past `end_at` exhausts the window when no live slot is left. So
/// does a buffer whose every time is at or past `end_at`.
fn drain_exhaustion(
    due: &Due,
    buffered: &[Timestamp],
    runs_started: u32,
    dispatched: u32,
    all_past_end: bool,
) -> Option<&'static str> {
    let budget_hit = dispatched > 0
        && due
            .cfg
            .max_runs
            .is_some_and(|max| max > 0 && runs_started >= max);
    let end_hit = due.cfg.end_at.is_some_and(|end| {
        if all_past_end {
            due.next_run_at.is_none_or(|next| at(next) >= end)
        } else {
            !buffered.is_empty() && buffered.iter().all(|&slot| slot >= end)
        }
    });
    if budget_hit {
        Some("max_runs_exhausted")
    } else if end_hit {
        Some("end_at_reached")
    } else {
        None
    }
}

/// Apply the overlap policy, then dispatch the planned slots of `run`.
fn fire_run(
    tx: &Connection,
    tick: &Tick<'_>,
    due: &Due,
    run: &Run,
    launcher: &Launcher<'_>,
    activities: &HashMap<String, ActivitySpec>,
) -> SqliteResult<Outcome> {
    let now = launcher.now;
    let name = &due.workflow_name;
    let allow_all = due.cfg.overlap_policy == OverlapPolicy::AllowAll;
    let mut running = if allow_all {
        0
    } else {
        schedule::active_runs(tx, name, now)?
    };
    let mut outcome = Outcome::default();
    let verdict = schedule_tick::overlap(tick, run, running, &due.buffered);
    let Some((freed, closed)) = apply_overlap(
        tx,
        due,
        run,
        verdict,
        activities,
        (now, Fire::All(&launcher.effects)),
    )?
    else {
        return Ok(outcome);
    };
    running -= freed;
    outcome.closed = closed;

    let mut dispatched: u32 = 0;
    let mut last_run_at = None;
    let mut last_fired = None;
    let mut deferred = None;
    let mut wait_until = None;
    for &original in &run.slots {
        let counts = Dispatch {
            running,
            dispatched,
            runs_started: due.runs_started,
        };
        let effective = match schedule_tick::step(tick, original, counts) {
            Step::Skip => continue,
            Step::Stop {
                deferred: stays,
                wait_until: until,
                decision,
            } => {
                deferred = stays;
                wait_until = until.map(schedule::ceil_millis);
                if let Some((reason, detail)) = decision {
                    let slot = original.as_millisecond();
                    decide(tx, due, "skipped", reason, detail, now, slot);
                }
                break;
            }
            Step::Fire { effective } => effective,
        };
        let started = launcher.start(tx, due, original.as_millisecond())?;
        dispatched += 1;
        last_run_at = Some(effective.as_millisecond());
        last_fired = Some(original);
        match started {
            Started::Run(slot_run) => {
                outcome.created |= slot_run.created;
                outcome.runs += u32::from(slot_run.created);
                let next_slot = next_fire_after(&due.cfg.schedule, original)
                    .map_or(now, Timestamp::as_millisecond);
                record_fired(tx, due, &slot_run, false, now, next_slot);
            }
            Started::Held => outcome.held += 1,
        }
    }

    let done = schedule_tick::finish(tick, run, deferred, last_fired, dispatched);
    if let Some((reason, detail)) = &done.exhausted {
        decide(tx, due, "skipped", reason, detail.clone(), now, now);
    }
    schedule::record_catchup_drops(tx, due, run.dropped, now)?;
    schedule::finish_fire(
        tx,
        due,
        &Fired {
            next: millis(done.next),
            wait_until: wait_until.filter(|_| done.exhausted.is_none()),
            runs_started: done.runs_started,
            exhausted: done.exhausted.as_ref().map(|(reason, _)| *reason),
            last_run_at,
        },
        now,
    )?;
    Ok(outcome)
}
