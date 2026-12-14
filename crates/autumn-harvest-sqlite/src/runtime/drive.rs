//! The public drivers.

use std::collections::{HashMap, HashSet};

use autumn_harvest::ExecutionId;
use jiff::Timestamp;

use crate::error::{SqliteError, SqliteResult};
use crate::{schedule, store};

use super::SqliteRuntime;
use super::admission::{self, SlotGate};
use super::outcome::{MAX_ITERATIONS, PassReport, RunState};
use super::start_tx::start_slot;
use super::support::record_fleet_error;

impl SqliteRuntime {
    /// Drive `exec` to a terminal state or an external-input block.
    ///
    /// The real wall clock decides which timers are due. The driver re-reads it
    /// once **per decision cycle**, not once for the whole call. This anchors a
    /// timer armed after a real-time activity to its true arm instant. So a
    /// `timer(1s)` after a 2s activity waits ~1s from its arm time instead of
    /// firing immediately (issue #1069).
    ///
    /// This call also drives each `RUNNING` child or await target that the run
    /// waits on (issue #2026). When every such target blocks, this returns
    /// [`RunState::WaitingWorkflow`] naming one of them.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns
    /// [`SqliteError::Stuck`] if the run makes no progress and cannot be
    /// classified. An error from a waited-on run also returns here, unless
    /// that run is now terminal. Such an error can name another run, or no
    /// run, so it does not always concern `exec`. Returns
    /// [`SqliteError::Unsupported`] for an unsupported
    /// command, after it seals the run `FAILED` (issue #1834). Returns
    /// [`SqliteError::UnknownWorkflow`] for an unregistered workflow.
    /// Returns [`SqliteError::UnregisteredActivity`] for an unregistered activity.
    /// Returns [`SqliteError::NonDeterministic`] on replay divergence and
    /// [`SqliteError::WorkflowPanicked`] for a contained panic. Returns
    /// [`SqliteError::TaskFailed`] when a cycle deadlocks (issue #1797).
    /// Otherwise returns a persistence error.
    pub async fn run_until_blocked(&mut self, exec: ExecutionId) -> SqliteResult<RunState> {
        // Re-read the wall clock at the START of EACH cycle (issue #1069), NOT
        // once for the whole call. A cycle can consume real time, e.g. a 2s
        // activity body runs before the next cycle arms a timer. A stale,
        // call-start `now` would anchor that timer's deadline to the call start.
        // A `timer(1s)` after a 2s activity would then fire at once, not ~1s after
        // its arm time. The `_as_of` seam keeps a caller-fixed `now` for
        // deterministic tests; only this public wall-clock wrapper refreshes.
        // The activity-finalize clock seam (issue #1069): a retry's backoff
        // anchors to the instant the body actually failed. The wall-clock driver
        // re-reads `now_fn`. It is a cheap `Arc` clone captured once, so it does
        // not borrow `self` across the `&mut self` cycle call.
        let now_fn = self.now_fn.clone();
        let failure_now = move || now_fn().as_millisecond();
        let now_fn = self.now_fn.clone();
        let cycle_now = move || now_fn().as_millisecond();
        self.drive_until_blocked(exec, &cycle_now, &failure_now)
            .await
    }

    /// Like [`run_until_blocked`](Self::run_until_blocked) but with an injected
    /// "as-of" time, so tests can arm a durable timer, restart, and fire it past
    /// its absolute deadline without sleeping. The runtime stores each timer's
    /// deadline as an absolute epoch millisecond (`now + duration`, issue #1069)
    /// at arm time. So this is monotonic across restarts, with no virtual clock
    /// to persist or reset. It never fires before the true sub-second deadline.
    ///
    /// A deterministic-simulation seam. Timers store an absolute epoch deadline,
    /// so an adversarial `now` only changes due-ness (fires early/late). It can
    /// never corrupt stored state. But do **not** mix `_as_of` and wall-clock
    /// drivers for the *same* execution. A timer armed under an injected `now`
    /// anchors its deadline to that test epoch, so a later wall-clock fire is
    /// surprising.
    ///
    /// # Errors
    ///
    /// See [`run_until_blocked`](Self::run_until_blocked).
    #[doc(hidden)]
    pub async fn run_until_blocked_as_of(
        &mut self,
        exec: ExecutionId,
        now: Timestamp,
    ) -> SqliteResult<RunState> {
        // Millisecond precision (issue #1069). A whole-second floor would arm a
        // timer up to ~1s early. It could flip an on-time signal-vs-deadline race
        // near a second boundary. Every internal epoch value (`fire_at`,
        // `received_at`, `run_at`) is a relative epoch-MILLISECOND. So the whole
        // comparison stays self-consistent, with no DDL change (the columns are
        // `INTEGER`).
        let now = now.as_millisecond();
        // `_as_of` simulation keeps `failure_now() == now` (the caller-fixed epoch).
        // So a policy retry's backoff anchor is byte-identical to a wall-clock
        // cycle with an instant body: deterministic and sleep-free (issue #1069).
        let failure_now = move || now;
        self.drive_until_blocked(exec, &failure_now, &failure_now)
            .await
    }

    /// Drive `root` until it is terminal or blocked, and drive in the same call
    /// each run it waits on (issue #2026).
    ///
    /// A cycle that parks on a `RUNNING` child or await target returns
    /// [`RunState::WaitingWorkflow`]. That run is local work, not an external
    /// input, so it goes on a stack and is driven next. When it ends, its
    /// waiter is driven again and sees the result.
    ///
    /// A waited-on run that blocks is marked and popped. Its waiter is driven
    /// again and picks another unmarked run, so a sibling that needs no input
    /// still runs. A waiter whose every waited-on run is blocked is blocked
    /// too. Progress clears the marks, because it can unblock a run. A run on
    /// the stack is never pushed again, so a mutual wait blocks instead of
    /// spinning.
    ///
    /// Each run gets its own budget of [`MAX_ITERATIONS`] cycles. A run that
    /// spends it returns [`SqliteError::Stuck`] naming that run.
    ///
    /// An error from the root returns at once. An error from a waited-on run
    /// returns too, unless that run is now terminal. A sealed run is terminal,
    /// and its waiter records the typed failure, so the drive goes on.
    async fn drive_until_blocked(
        &mut self,
        root: ExecutionId,
        cycle_now: &(dyn Fn() -> i64 + Send + Sync),
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<RunState> {
        self.drive_blocked.clear();
        let result = self.drive_stack(root, cycle_now, failure_now).await;
        self.drive_blocked.clear();
        result
    }

    /// The loop of [`drive_until_blocked`](Self::drive_until_blocked).
    async fn drive_stack(
        &mut self,
        root: ExecutionId,
        cycle_now: &(dyn Fn() -> i64 + Send + Sync),
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<RunState> {
        let mut stack = vec![root];
        let mut cycles: HashMap<ExecutionId, usize> = HashMap::new();
        while let Some(&exec) = stack.last() {
            let spent = cycles.entry(exec).or_insert(0);
            *spent += 1;
            if *spent > MAX_ITERATIONS {
                return Err(SqliteError::Stuck(exec));
            }
            let is_root = stack.len() == 1;
            let result = self.drive_one_cycle(exec, cycle_now(), failure_now).await;
            match result {
                Ok(RunState::InProgress) => self.drive_blocked.clear(),
                Ok(RunState::WaitingWorkflow(target))
                    if !stack.contains(&target) && !self.drive_blocked.contains(&target) =>
                {
                    stack.push(target);
                }
                Ok(
                    state @ (RunState::Completed(_)
                    | RunState::Failed(_)
                    | RunState::Cancelled(_)
                    | RunState::Terminated(_)
                    | RunState::ContinuedAsNew(_)),
                ) => {
                    if is_root {
                        return Ok(state);
                    }
                    stack.pop();
                    self.drive_blocked.clear();
                }
                Ok(blocked) => {
                    if is_root {
                        return Ok(blocked);
                    }
                    self.drive_blocked.insert(exec);
                    stack.pop();
                }
                Err(err) => {
                    let state = store::execution_state(&self.conn, exec)?;
                    if is_root || !autumn_harvest::erase::is_terminal_state(&state) {
                        return Err(err);
                    }
                    tracing::warn!(
                        execution_id = %exec,
                        error = %err,
                        "a waited-on run ended with an error; its waiter records the failure"
                    );
                    stack.pop();
                    self.drive_blocked.clear();
                }
            }
        }
        Err(SqliteError::Stuck(root))
    }

    /// Drive every non-terminal execution one cycle, using the real wall clock
    /// (re-read per driven cycle, issue #1069). Returns `true` if any execution
    /// made durable progress this pass.
    ///
    /// One execution's error (issue #1530) does NOT stop this pass. This pass
    /// still drives every other execution.
    ///
    /// [`run_until_blocked`](Self::run_until_blocked) targets ONE execution
    /// the caller already knows, plus each run it waits on, so it stays
    /// fail-fast on error. This call drives many UNRELATED executions, so one failure must not silently
    /// starve the rest.
    ///
    /// The pass first fires each due schedule (issue #2031). A fire that
    /// starts a run is progress. A schedule that cannot fire keeps its slot
    /// due. An unregistered workflow or a damaged row only logs a warning.
    /// Any other fire error, such as a failed write, is returned like a
    /// run's error, after the pass drives the fleet.
    ///
    /// # Errors
    ///
    /// Returns the FIRST execution's error, in `ExecutionId` order, if any.
    /// Every other error in the same pass is logged (`tracing::warn!`), not
    /// dropped. See [`run_until_blocked`](Self::run_until_blocked) for the
    /// error variants a single execution can produce. A fleet pass never
    /// returns `ExecutionNotFound`, because it drives only stored executions.
    pub async fn poll_once(&mut self) -> SqliteResult<bool> {
        let report = self.poll_once_reporting().await?;
        report.error.map_or(Ok(report.progressed), Err)
    }

    /// One drive pass, as [`poll_once`](Self::poll_once). It reports the
    /// progress and the first error of one run apart.
    ///
    /// A pass can move a healthy run while another run fails. `poll_once`
    /// then returns the error alone. A driver that waits for an idle pass
    /// reads the progress here, so a failing run never hides due work.
    ///
    /// # Errors
    ///
    /// Returns an error only when the pass cannot run at all, such as a
    /// failed read of the running runs. The error of one run goes in
    /// [`PassReport::error`].
    pub async fn poll_once_reporting(&mut self) -> SqliteResult<PassReport> {
        let mut skip = HashSet::new();
        let (progressed, error) = self.poll_once_pass(&mut skip, true).await?;
        Ok(PassReport { progressed, error })
    }

    /// One fleet-wide driving pass, shared by [`poll_once`](Self::poll_once)
    /// and [`run_until_idle`](Self::run_until_idle).
    ///
    /// Returns progress and the first error SEPARATELY (issue #1555).
    /// `poll_once` collapses both into its public `Result<bool>`, which
    /// loses whether the pass still made progress on an `Err`.
    /// `run_until_idle` needs that separate signal. It keeps converging the
    /// rest of the fleet past a persistently-broken execution, instead of
    /// stopping after one pass.
    ///
    /// `skip` names executions to leave alone this pass. A NEWLY-erroring
    /// execution is added to it before this call returns (issue #1555).
    ///
    /// `poll_once` passes a fresh, empty set every call. This is a no-op
    /// change for it: it still drives every execution exactly once.
    /// `run_until_idle` reuses ONE set across all its internal passes. A
    /// broken execution is then driven AT MOST ONCE per external call, even
    /// across many internal passes.
    ///
    /// Re-driving it on every pass would keep striking
    /// [`contain_workflow_panic`](Self::contain_workflow_panic)'s bounded
    /// panic budget. That seals a panicking workflow `FAILED` within one
    /// call, instead of leaving each strike visible between calls.
    async fn poll_once_pass(
        &mut self,
        skip: &mut HashSet<ExecutionId>,
        fire: bool,
    ) -> SqliteResult<(bool, Option<SqliteError>)> {
        // Re-read the wall clock per driven cycle (issue #1069). See the
        // rationale on `run_until_blocked`. The `_as_of` variant keeps a fixed
        // caller `now` for deterministic simulation.
        // Activity-finalize clock seam (issue #1069): re-reads `now_fn` per
        // finalize. It is cloned once so it does not borrow `self`.
        let now_fn = self.now_fn.clone();
        let failure_now = move || now_fn().as_millisecond();
        let mut first_error = None;
        let now = (self.now_fn)().as_millisecond();
        // A held start is due work, as a timer is. The scheduler switch does
        // not gate it, and each pass fires it. One scan takes a bounded batch,
        // so a later pass drains the rest. Each fire removes its row, so the
        // loop still ends.
        let mut progress = self.fire_due_admissions(now, &mut first_error)?;
        progress |= self.auto_resume_expired(now)?;
        // Each open batch job dispatches one bounded chunk per pass.
        progress |= self.drive_batch_jobs()?;
        let fire = fire && self.schedules_enabled;
        progress |= fire && self.fire_due_schedules(now, &mut first_error)?;
        for exec in store::running_executions(&self.conn)? {
            if skip.contains(&exec) {
                continue;
            }
            let now = (self.now_fn)().as_millisecond();
            match self.drive_one_cycle(exec, now, &failure_now).await {
                Ok(
                    RunState::WaitingSignal(_)
                    | RunState::WaitingTimer
                    | RunState::WaitingExternal(_)
                    | RunState::WaitingWorkflow(_)
                    | RunState::WaitingMutex(_)
                    | RunState::Paused,
                ) => {}
                Ok(_) => progress = true,
                Err(err) => {
                    // The error path can still seal the run, as for an
                    // unsupported command. A sealed run changed state and
                    // can wake its parent, so the pass made progress.
                    if store::execution_state(&self.conn, exec)? != "RUNNING" {
                        progress = true;
                    }
                    skip.insert(exec);
                    record_fleet_error(exec, err, &mut first_error);
                }
            }
        }
        Ok((progress, first_error))
    }

    /// Like [`poll_once`](Self::poll_once) but with an injected "as-of" time. A
    /// deterministic-simulation seam — see the caveat on
    /// [`run_until_blocked_as_of`](Self::run_until_blocked_as_of) about not mixing
    /// `_as_of` and wall-clock drivers for the same execution.
    ///
    /// # Errors
    ///
    /// See [`poll_once`](Self::poll_once) — one execution's error does not stop
    /// this pass from driving the rest of the fleet (issue #1530).
    #[doc(hidden)]
    pub async fn poll_once_as_of(&mut self, now: Timestamp) -> SqliteResult<bool> {
        // Millisecond precision — see `run_until_blocked_as_of` (issue #1069).
        let now = now.as_millisecond();
        // `_as_of` simulation: `failure_now() == now` (deterministic, sleep-free).
        let failure_now = move || now;
        let mut first_error = None;
        let mut progress = self.fire_due_admissions(now, &mut first_error)?;
        progress |= self.auto_resume_expired(now)?;
        progress |= self.drive_batch_jobs()?;
        progress |= self.schedules_enabled && self.fire_due_schedules(now, &mut first_error)?;
        for exec in store::running_executions(&self.conn)? {
            match self.drive_one_cycle(exec, now, &failure_now).await {
                Ok(
                    RunState::WaitingSignal(_)
                    | RunState::WaitingTimer
                    | RunState::WaitingExternal(_)
                    | RunState::WaitingWorkflow(_)
                    | RunState::WaitingMutex(_)
                    | RunState::Paused,
                ) => {}
                Ok(_) => progress = true,
                Err(err) => record_fleet_error(exec, err, &mut first_error),
            }
        }
        first_error.map_or_else(|| Ok(progress), Err)
    }

    /// Repeatedly drive one fleet-wide pass until the fleet is quiescent.
    /// Quiescent means no execution makes progress: every remaining run is
    /// terminal or blocked on an external input.
    ///
    /// A pass with a per-execution error still counts as progress if any
    /// OTHER execution advanced (issue #1555). This loop keeps calling
    /// passes past such an error. One [`poll_once`](Self::poll_once) pass
    /// already drives every other execution past a broken one, the same way
    /// (issue #1530).
    ///
    /// The first error seen across ALL passes is deferred. It returns once
    /// the fleet actually quiesces, not the first time any pass errors. One
    /// external call now converges the whole fleet. It no longer stalls at
    /// one decision cycle per persistently-broken execution.
    ///
    /// An execution that errors is driven AT MOST ONCE for the rest of this
    /// call (issue #1555). Without that, a
    /// long-running call could re-drive the SAME broken execution on every
    /// internal pass. For a panicking workflow, that burns through its
    /// bounded panic budget. It seals `FAILED` within one call, instead of
    /// one strike per call. A fresh external call re-attempts it.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Runaway`] if the fleet never quiesces within
    /// the [`MAX_ITERATIONS`] safety bound and no per-execution error ever
    /// occurred. This is surfaced honestly, mirroring
    /// [`run_until_blocked`](Self::run_until_blocked)'s
    /// [`SqliteError::Stuck`]. A clean `Ok(())` here would be
    /// indistinguishable from genuine quiescence. Otherwise this returns the
    /// first per-execution error, once quiescent or at the safety bound.
    pub async fn run_until_idle(&mut self) -> SqliteResult<()> {
        let mut first_error = None;
        let mut skip = HashSet::new();
        for pass in 0..MAX_ITERATIONS {
            // Only the first pass fires schedules (issue #2031). A later pass
            // could meet a new slot on a slow clock, and the call would never
            // quiesce. The next call fires that slot.
            let (progress, err) = self.poll_once_pass(&mut skip, pass == 0).await?;
            if let Some(err) = err {
                first_error.get_or_insert(err);
            }
            if !progress {
                return first_error.map_or(Ok(()), Err);
            }
        }
        Err(first_error.unwrap_or(SqliteError::Runaway))
    }

    /// Fire each schedule due at `now` (issue #2031). Returns `true` when a
    /// fire started a run.
    ///
    /// One schedule's error does not stop the others. Its slot stays due.
    ///
    /// - An unregistered workflow or a damaged row only logs a warning. It
    ///   does not fail the pass, so one stale schedule cannot stop the
    ///   fleet. The slot of an unregistered workflow fires once the app
    ///   registers it.
    /// - A quota refusal only logs a warning. The slot stays due, so a later
    ///   pass tries it again, as a later Postgres tick does.
    /// - Any other error, such as a failed write, goes to `first_error`, as
    ///   a run's error does. So the caller sees that a due slot did not fire.
    fn fire_due_schedules(
        &mut self,
        now: i64,
        first_error: &mut Option<SqliteError>,
    ) -> SqliteResult<bool> {
        let mut started = false;
        for name in schedule::due_names(&self.conn, now)? {
            match self.fire_schedule(&name, now) {
                Ok(fired) => started |= fired,
                Err(err) => {
                    tracing::warn!(schedule = %name, error = %err, "a due schedule did not fire");
                    if !matches!(
                        err,
                        SqliteError::UnknownWorkflow(_)
                            | SqliteError::Corrupt(_)
                            | SqliteError::Json(_)
                            | SqliteError::QuotaExceeded { .. }
                    ) {
                        first_error.get_or_insert(err);
                    }
                }
            }
        }
        Ok(started)
    }

    /// Fire the schedule `name` if it is still due at `now`. Returns `true`
    /// when the fire started a run.
    ///
    /// The overlap check, the start and the move to the next slot share one
    /// transaction. So a crash cannot start a slot twice or lose it.
    ///
    /// Under `skip`, a schedule at its run limit drops the slot. A run past
    /// its deadline, or with a pending cancel, does not count. Postgres has
    /// already ended such a run.
    ///
    /// The run of a slot has a fixed `workflow_id` and starts under
    /// `RejectDuplicate`, as on Postgres. A slot that already has its run is
    /// dispatched, so it becomes `last_run_at`. It starts no second run.
    fn fire_schedule(&mut self, name: &str, now: i64) -> SqliteResult<bool> {
        self.check_registered(name)?;
        let config = self.start_config(name, now)?;
        let tx = self.conn.transaction()?;
        let Some(due) = schedule::load_due(&tx, name, now)? else {
            return Ok(false);
        };
        let full = !due.allow_all && schedule::active_runs(&tx, name, now)? >= due.max_active_runs;
        let admission = self.workflow_policies.get(name).map(|p| &p.admission);
        let created = if full {
            tracing::info!(schedule = %name, "a schedule slot is dropped: its run limit is reached");
            false
        } else {
            // The start throttle paces a slot, as on Postgres. A held slot
            // starts at a later fire.
            let slot_id = schedule::slot_workflow_id(name, due.slot);
            match admission::gate_slot(&tx, admission, name, &slot_id, &due.input, now)? {
                SlotGate::Held => false,
                SlotGate::Open(bucket) => {
                    let created = start_slot(&tx, &due, &config, admission, now)?;
                    if !created && let Some(bucket) = bucket {
                        admission::give_back_slot(&tx, &bucket, now)?;
                    }
                    created
                }
            }
        };
        schedule::advance(&tx, &due, now, !full)?;
        tx.commit()?;
        Ok(created)
    }
}
