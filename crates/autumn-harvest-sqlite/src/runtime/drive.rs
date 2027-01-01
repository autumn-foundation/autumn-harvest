//! The public drivers.

use std::collections::{HashMap, HashSet};

use autumn_harvest::ExecutionId;
use jiff::Timestamp;

use crate::error::{SqliteError, SqliteResult};
use crate::store;

use super::SqliteRuntime;
use super::outcome::{MAX_ITERATIONS, PassReport, RunState};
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
    /// [`SqliteError::WorkflowTaskTimedOut`] for a decision past the workflow
    /// task budget, under the strike threshold (issue #494). Returns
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
        self.refresh_own_run_defaults();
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
        self.refresh_own_run_defaults();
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
        // A deferred trigger start is due work too. One scan relays a
        // bounded batch, and a refused row backs off.
        progress |= self.relay_completion_trigger_outbox(now)?;
        progress |= self.auto_resume_expired(now)?;
        // Each open batch job dispatches one bounded chunk per pass.
        progress |= self.drive_batch_jobs()?;
        let fire = fire && self.schedules_enabled;
        progress |= fire && self.fire_due_schedules(now, &mut first_error)?;
        let mut order = self.drive_order(now)?;
        while let Some((exec, queue, key)) = order.next() {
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
                    | RunState::WaitingDelivery
                    | RunState::WaitingMutex(_)
                    | RunState::Paused
                    | RunState::QueueHeld(_),
                ) => self.note_claims(&mut order)?,
                Ok(_) => {
                    progress = true;
                    self.note_charge(&mut order, &queue, &key, now)?;
                }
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
        self.scan_sla_breaches((self.now_fn)().as_microsecond())?;
        // The gate gauge refreshes at most once a second, as the Postgres
        // gate refresh does. It is no progress.
        self.refresh_gates_active((self.now_fn)().as_millisecond());
        // The dead-letter depth samples once per gauge interval, as the
        // Postgres sampler does. It is no progress either.
        let end = (self.now_fn)().as_millisecond();
        self.sample_dlq_depth(end);
        self.sample_rate_limits(end);
        // An idle pass counts the tasks that wait for a token, as an idle
        // Postgres poll does.
        if !progress {
            self.record_idle_throttles(end);
        }
        Ok((progress, first_error))
    }

    /// The drive order of one pass: by priority, then by fair lag when the
    /// fair claim is on.
    ///
    /// A queue with no `PENDING` task first loses its fair claim state. See
    /// [`crate::drive_order`].
    fn drive_order(&self, now_ms: i64) -> SqliteResult<crate::drive_order::DriveOrder> {
        let rows = store::drive_rows(&self.conn, now_ms)?;
        if !self.fair_claims {
            return Ok(crate::drive_order::DriveOrder::by_priority(rows));
        }
        crate::fairness::reset_idle_fair_state(&self.conn)?;
        Ok(crate::drive_order::DriveOrder::new(
            rows,
            crate::fairness::fair_state_rows(&self.conn)?,
        ))
    }

    /// Give `order` the stored state of `key` in `queue` after a drive that
    /// made progress.
    ///
    /// A claim in the drive charges the queue of its task. A run with no
    /// task yet has the lane of its own queue. A drive with no claim on the
    /// lane charges the lane once. A Postgres workflow task claim on that
    /// queue does the same. The lane then takes its turn also when the
    /// activities of the run go to another queue.
    fn note_charge(
        &self,
        order: &mut crate::drive_order::DriveOrder,
        queue: &str,
        key: &str,
        now_ms: i64,
    ) -> SqliteResult<()> {
        if !self.fair_claims {
            return Ok(());
        }
        let mut stored = crate::fairness::fair_state_of(&self.conn, queue, key)?;
        if stored.is_none() || stored == order.pass_of(queue, key) {
            let named = (!key.is_empty()).then_some(key);
            crate::fairness::charge_key(&self.conn, queue, named, now_ms.saturating_mul(1_000))?;
            stored = crate::fairness::fair_state_of(&self.conn, queue, key)?;
        }
        if let Some(pass) = stored {
            order.charged(queue, key, pass);
        }
        // A claim of the drive can charge another queue too.
        self.note_claims(order)
    }

    /// Give `order` the stored state of each key after a drive that made no
    /// decision.
    ///
    /// A run on a held queue, or a run that waits, can still claim tasks of
    /// another queue in its drive. Those claims charge their keys. The order
    /// reads the charges and adds none of its own.
    fn note_claims(&self, order: &mut crate::drive_order::DriveOrder) -> SqliteResult<()> {
        if !self.fair_claims {
            return Ok(());
        }
        for state in crate::fairness::fair_state_rows(&self.conn)? {
            order.charged(&state.queue_name, &state.fairness_key, state.pass);
        }
        Ok(())
    }

    /// Flag each run past its SLA deadline, after the runs of a pass.
    ///
    /// A run that closes late in the pass is then flagged in the same pass.
    /// A breach is no progress: it changes no run, so it never keeps an idle
    /// loop going.
    fn scan_sla_breaches(&self, now_us: i64) -> SqliteResult<()> {
        crate::sla::enforce_breaches(&self.conn, now_us, self.metrics.as_ref()).map(drop)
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
        self.refresh_own_run_defaults();
        let now_us = now.as_microsecond();
        // Millisecond precision — see `run_until_blocked_as_of` (issue #1069).
        let now = now.as_millisecond();
        // `_as_of` simulation: `failure_now() == now` (deterministic, sleep-free).
        let failure_now = move || now;
        let mut first_error = None;
        let mut progress = self.fire_due_admissions(now, &mut first_error)?;
        progress |= self.relay_completion_trigger_outbox(now)?;
        progress |= self.auto_resume_expired(now)?;
        progress |= self.drive_batch_jobs()?;
        progress |= self.schedules_enabled && self.fire_due_schedules(now, &mut first_error)?;
        let mut order = self.drive_order(now)?;
        while let Some((exec, queue, key)) = order.next() {
            match self.drive_one_cycle(exec, now, &failure_now).await {
                Ok(
                    RunState::WaitingSignal(_)
                    | RunState::WaitingTimer
                    | RunState::WaitingExternal(_)
                    | RunState::WaitingWorkflow(_)
                    | RunState::WaitingDelivery
                    | RunState::WaitingMutex(_)
                    | RunState::Paused
                    | RunState::QueueHeld(_),
                ) => self.note_claims(&mut order)?,
                Ok(_) => {
                    progress = true;
                    self.note_charge(&mut order, &queue, &key, now)?;
                }
                Err(err) => record_fleet_error(exec, err, &mut first_error),
            }
        }
        self.scan_sla_breaches(now_us)?;
        // The dead-letter depth and the rate-limit gauges sample on the
        // clock of this pass.
        self.sample_dlq_depth(now);
        self.sample_rate_limits(now);
        if !progress {
            self.record_idle_throttles(now);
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
}
