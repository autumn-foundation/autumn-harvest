//! The catalogue metrics of the runtime.
//!
//! The Postgres worker records each one at a durable step. These steps are
//! the first dispatch of a run, the end of a run and each activity attempt.
//! Each armed timer and each schedule slot that starts a run are steps too.
//! So are each delivered signal and each update result. This runtime
//! records the same calls at the same steps, on the recorder of
//! [`SqliteRuntime::set_metrics`]. Each workflow call names the queue of its
//! run, as the Postgres worker names the queue of its workflow task.

use std::time::Duration;

use autumn_harvest::builder::DEFAULT_GAUGE_SAMPLE_INTERVAL;
use autumn_harvest::canary::{is_canary_workflow, probe_queue};
use autumn_harvest::telemetry::{
    UpdateResultMetric, WorkflowStatus, emit_update_result_metrics, emit_workflow_terminal,
    report_unfinished_update_handlers,
};
use autumn_harvest::timeout_rules::TimeoutKind;
use autumn_harvest::{ExecutionId, WorkflowEvent};

use crate::commit_sync::Relaxed;
use crate::error::SqliteResult;
use crate::store;

use super::SqliteRuntime;
use super::outcome::RunState;

/// The `queue` label of a canary metric whose workflow name holds no probe
/// queue: the Postgres column default.
const CANARY_FALLBACK_QUEUE: &str = "default";

/// The terminal outcome of `state`, or `None` when the run goes on.
const fn terminal_status(state: &RunState) -> Option<WorkflowStatus> {
    match state {
        RunState::Completed(_) => Some(WorkflowStatus::Completed),
        RunState::Failed(_) => Some(WorkflowStatus::Failed),
        RunState::Cancelled(_) => Some(WorkflowStatus::Cancelled),
        RunState::Terminated(_) => Some(WorkflowStatus::Terminated),
        RunState::TimedOut(_) => Some(WorkflowStatus::TimedOut),
        RunState::ContinuedAsNew(_) => Some(WorkflowStatus::ContinuedAsNew),
        _ => None,
    }
}

impl SqliteRuntime {
    /// Record `harvest.workflow.started` at the first cycle of a run.
    ///
    /// Each start path writes the start marker on the run row. A fork, a
    /// reset and an update-with-start write more than one event before the
    /// first cycle. So the history length does not show a first cycle, and
    /// the marker does.
    ///
    /// The first cycle clears the marker in its own write, before the body
    /// runs. So a cycle that rolls back, and a reopen of the file, do not
    /// count the run again. Postgres commits the attempt of its first claim
    /// before it records the start, for the same reason.
    ///
    /// A cancel in the retry backoff and a passed deadline can seal a run
    /// before its first cycle. That seal records a terminal, so it records
    /// the start first. Each run then has one start for its terminal.
    ///
    /// The write shares the sync of the next commit. A power loss that drops
    /// it also drops the process that counted the run.
    ///
    /// A canary probe clears its marker and counts nothing, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns an error if the write of the marker fails.
    pub(super) fn record_first_cycle(
        &mut self,
        exec: ExecutionId,
        workflow_name: &str,
        start_pending: bool,
    ) -> SqliteResult<()> {
        if !start_pending {
            return Ok(());
        }
        let relaxed = self.commit_sync.relax(&mut self.conn, Relaxed::Result)?;
        let taken = store::take_start_pending(relaxed.conn, exec);
        relaxed.restore()?;
        self.count_start(workflow_name, taken?);
        Ok(())
    }

    /// Record the start of a run that is sealed before its first cycle, as
    /// [`record_first_cycle`](Self::record_first_cycle) does.
    ///
    /// A command can seal a run outside a drive, so this write is synced.
    ///
    /// # Errors
    ///
    /// Returns an error if the write of the marker fails.
    pub(super) fn record_sealed_start(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
    ) -> SqliteResult<()> {
        let taken = store::take_start_pending(&self.conn, exec)?;
        self.count_start(workflow_name, taken);
        Ok(())
    }

    /// Count the start of a run whose marker gave the queue `taken`.
    fn count_start(&self, workflow_name: &str, taken: Option<String>) {
        if let Some(queue) = taken
            && !is_canary_workflow(workflow_name)
        {
            self.metrics.record_workflow_started(workflow_name, &queue);
        }
    }

    /// Record the timeout counter of a run that a deadline of `kind` ended.
    ///
    /// The seal of the timeout calls it once, after its commit. A chain
    /// timeout records `harvest.workflow.chain_timeout`, and a run timeout
    /// records `harvest.workflow.timeout`, as the Postgres scan does. Both
    /// end the run `TimedOut`.
    ///
    /// A canary probe records neither counter. A probe past its deadline is
    /// a failed probe, so it records `harvest.canary.failure` instead, as the
    /// Postgres scan does.
    pub(super) fn record_timeout(&self, workflow_name: &str, queue: &str, kind: TimeoutKind) {
        if is_canary_workflow(workflow_name) {
            self.metrics
                .record_canary_failure(canary_queue(workflow_name), CANARY_SHARD);
            return;
        }
        match kind {
            TimeoutKind::Chain => {
                self.metrics
                    .record_workflow_chain_timeout(workflow_name, queue);
            }
            TimeoutKind::Run => self.metrics.record_workflow_timeout(workflow_name, queue),
        }
    }

    /// Record the terminal of a run that a deadline ended outside a cycle.
    ///
    /// A late signal, update, cancel or start can seal an overdue run. No
    /// cycle ends that run, so [`Self::record_cycle_end`] never sees it. A
    /// later drive reads the stored outcome and records nothing. So the seal
    /// records `harvest.workflow.terminal` here, as the Postgres scan does.
    /// The scan records no duration, so this call records none. It reports
    /// the unfinished update handlers of the run, as the scan does.
    ///
    /// A canary probe records no terminal, as on Postgres. Its seal records
    /// its failure in [`Self::record_timeout`].
    pub(super) fn record_sealed_terminal(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
        queue: &str,
    ) {
        self.record_closed(exec, workflow_name, queue, WorkflowStatus::TimedOut);
    }

    /// Record the end of a run, when the cycle of an open run ends it.
    ///
    /// The cycle records the terminal counter once. A decision that
    /// completes, fails or continues the run also records
    /// `harvest.workflow.duration`, with the wall time of the cycle. A
    /// continue-as-new also records `harvest.workflow.continue_as_new`.
    /// Postgres records the duration of each decision. This runtime drives a
    /// waiting run on each pass, so it records only the cycle that ends the
    /// run.
    ///
    /// A timeout seal, a cancel seal and a terminate record the terminal
    /// counter and no duration. The Postgres timeout scan, cancel route and
    /// terminate route close such a run outside a decision, and they record
    /// no duration. Each call names `queue`, the queue of the run.
    ///
    /// A completed, failed or continued run also records
    /// `harvest.workflow.history_size`, as the Postgres worker does for each
    /// decision that ends a run. A timeout seal and a cancel seal record no
    /// size. The Postgres timeout scan and cancel seal such a run outside a
    /// decision, and they record none.
    ///
    /// A canary probe records only `harvest.canary.*`, as on Postgres. A
    /// completed probe records its success and its round trip. A failed
    /// probe records a failure. A timed-out probe records its failure at the
    /// seal, in [`Self::record_timeout`]. A cancelled or terminated probe
    /// records nothing.
    pub(super) fn record_cycle_end(
        &self,
        exec: ExecutionId,
        (workflow_name, queue): (&str, &str),
        end: &CycleEnd,
        result: &SqliteResult<RunState>,
    ) {
        let Some(status) = result.as_ref().ok().and_then(terminal_status) else {
            return;
        };
        if is_canary_workflow(workflow_name) {
            let queue = canary_queue(workflow_name);
            match status {
                WorkflowStatus::Completed => {
                    self.metrics.record_canary_success(queue, CANARY_SHARD);
                    self.metrics
                        .record_canary_roundtrip(queue, CANARY_SHARD, end.roundtrip_secs());
                }
                WorkflowStatus::Failed => self.metrics.record_canary_failure(queue, CANARY_SHARD),
                _ => {}
            }
            return;
        }
        if ends_in_a_decision(status) && !end.quarantined {
            self.metrics.record_workflow_completed(
                workflow_name,
                queue,
                end.elapsed.as_secs_f64(),
                status,
            );
            self.record_history_size(exec, workflow_name);
        }
        // A continue-as-new also counts on its own counter, as the Postgres
        // worker counts it beside the duration.
        if matches!(status, WorkflowStatus::ContinuedAsNew) {
            self.metrics.record_workflow_continue_as_new(workflow_name);
        }
        emit_workflow_terminal(self.metrics.as_ref(), workflow_name, queue, status);
    }

    /// Record the end of the settle of a remote verdict, as
    /// [`Self::record_cycle_end`] records the end of an inline cycle.
    ///
    /// A verdict that ends its run records the same metrics as an inline
    /// cycle that ends it. The duration is the wall time of the settle,
    /// because the driver does not run the body. `run` is the workflow type
    /// and the queue of the run.
    pub(super) fn record_settle_end(
        &self,
        exec: ExecutionId,
        run: (&str, &str),
        elapsed: Duration,
        result: &SqliteResult<RunState>,
    ) {
        if result.as_ref().ok().and_then(terminal_status).is_none() {
            return;
        }
        let started_at = store::cycle_row(&self.conn, exec)
            .ok()
            .and_then(|row| row.started_at);
        let end = CycleEnd {
            elapsed,
            started_at,
            ended_at_ms: (self.now_fn)().as_millisecond(),
            quarantined: false,
        };
        self.record_cycle_end(exec, run, &end, result);
    }

    /// Record the terminal counter of a run that a call sealed outside a
    /// cycle with `status`, after its commit.
    ///
    /// No cycle ends such a run, and a later drive reads the stored outcome.
    /// So the call records the terminal here. These calls seal a run:
    ///
    /// - A terminate, and a cancel of a paused run. The Postgres terminate
    ///   and cancel routes record the same terminal.
    /// - A schedule overlap cleanup. The Postgres tick cancels or terminates
    ///   the run through the same routes.
    /// - A write that reaches a history cap. The Postgres history ceiling
    ///   scan ends such a run outside a decision.
    /// - A start that replaces its live prior. The Postgres start records
    ///   the prior `cancelled`.
    /// - A quarantine of a remote task. The Postgres poison-pill reclaimer
    ///   fails the run outside a decision too.
    ///
    /// None of these Postgres closes records a duration or a history size.
    /// Each one reports the unfinished update handlers of the run. A canary
    /// probe records no terminal, as on Postgres.
    ///
    /// A run that no cycle drove still holds its start marker. The call
    /// clears it and records the start first, so each terminal has its
    /// start, as for a seal at a passed deadline.
    ///
    /// A failed read logs a warning and records nothing, because a metric
    /// never fails a call that committed.
    pub(super) fn record_call_seal(&self, exec: ExecutionId, status: WorkflowStatus) {
        if let Some((workflow_name, queue)) = self.record_seal_start(exec) {
            self.record_closed(exec, &workflow_name, &queue, status);
        }
    }

    /// Record the start and the terminal counter of a run that a seal after
    /// a failed cycle ended with `status`.
    ///
    /// A pending cancel ends a run that no drive can advance. The failed
    /// cycle records no terminal, so the seal records it here. The Postgres
    /// cancel route records the same terminal and no duration. An acquire
    /// input that is not a session id fails the run. The Postgres worker
    /// records the `failed` terminal for it, and no duration. The watch of
    /// the cycle reports the unfinished update handlers of the run, so this
    /// call reports none.
    pub(super) fn record_seal_after_error(&self, exec: ExecutionId, status: WorkflowStatus) {
        if let Some((workflow_name, queue)) = self.record_seal_start(exec) {
            emit_workflow_terminal(self.metrics.as_ref(), &workflow_name, &queue, status);
        }
    }

    /// Record the terminal counter of a detached child that a parent-close
    /// cascade closed, and report its unfinished update handlers.
    ///
    /// Postgres records both after the commit of the cascade. A child that no
    /// cycle drove records its start first, as [`Self::record_call_seal`]
    /// does.
    pub(super) fn record_cascade_closed(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
        queue: &str,
        status: WorkflowStatus,
    ) {
        if let Err(error) = self.record_sealed_start(exec, workflow_name) {
            tracing::warn!(%exec, %error, "the start marker of a cascaded child could not be cleared");
        }
        self.record_closed(exec, workflow_name, queue, status);
    }

    /// Clear the start marker of a sealed run, and record its start if no
    /// cycle recorded it. Returns the type and the queue of the run.
    ///
    /// A failed read logs a warning and returns `None`.
    fn record_seal_start(&self, exec: ExecutionId) -> Option<(String, String)> {
        match store::name_and_queue_of(&self.conn, exec) {
            Ok((workflow_name, queue)) => {
                if let Err(error) = self.record_sealed_start(exec, &workflow_name) {
                    tracing::warn!(%exec, %error, "the start marker of a sealed run could not be cleared");
                }
                Some((workflow_name, queue))
            }
            Err(error) => {
                tracing::warn!(%exec, %error, "the run of a seal could not be read; terminal not recorded");
                None
            }
        }
    }

    /// Record the terminal counter of a run that closed outside a cycle with
    /// `status`, and report its unfinished update handlers.
    ///
    /// Each Postgres close outside a decision does both. It loads the closed
    /// history and reports each admitted update that has no result. A canary
    /// probe records neither, as in [`Self::record_cycle_watch`].
    ///
    /// A failed read of the history logs a warning, as a failed Postgres
    /// check does.
    fn record_closed(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
        queue: &str,
        status: WorkflowStatus,
    ) {
        emit_workflow_terminal(self.metrics.as_ref(), workflow_name, queue, status);
        if is_canary_workflow(workflow_name) {
            return;
        }
        match store::load_history(&self.conn, exec) {
            Ok(history) => {
                report_unfinished_update_handlers(
                    Some(self.metrics.as_ref()),
                    exec,
                    workflow_name,
                    history,
                );
            }
            Err(error) => {
                tracing::warn!(%exec, %error, "could not read the history of a closed run");
            }
        }
    }
}

/// Whether a Postgres decision can end a run with `status`.
///
/// A Postgres decision completes, fails or continues a run. The timeout
/// scan, the cancel and the terminate seal a run outside a decision.
const fn ends_in_a_decision(status: WorkflowStatus) -> bool {
    matches!(
        status,
        WorkflowStatus::Completed | WorkflowStatus::Failed | WorkflowStatus::ContinuedAsNew
    )
}

impl SqliteRuntime {
    /// Record `harvest.workflow.history_size` for a run that a decision ended.
    ///
    /// The size is the count of events in the closed history. The Postgres
    /// worker counts the events that its terminal batch reaches, so the two
    /// values agree. Postgres also adds the decision-boundary reserve of the
    /// shared policy rule. This runtime writes no boundary and keeps the
    /// boundaries of its policy off, so the reserve is 0 here.
    ///
    /// A failed read logs a warning and records nothing, because a metric
    /// never fails a run.
    fn record_history_size(&self, exec: ExecutionId, workflow_name: &str) {
        match store::next_seq(&self.conn, exec) {
            Ok(next) => {
                let events = u64::try_from(next)
                    .unwrap_or(0)
                    .saturating_add(self.history_policy.decision_boundary_reserve(true));
                self.metrics
                    .record_workflow_history_size(workflow_name, events);
            }
            Err(error) => {
                tracing::warn!(%exec, %error, "history size read failed; gauge not recorded");
            }
        }
    }
}

impl SqliteRuntime {
    /// The `shard` label of this file: the slot of its shard identity, or
    /// `0` for a file with no identity.
    pub(super) fn shard_label(&self) -> u16 {
        self.shard_identity
            .as_ref()
            .and_then(|identity| u16::try_from(identity.slot.as_i32()).ok())
            .unwrap_or(0)
    }

    /// Record `harvest.dlq.entries` at most once per gauge interval of the
    /// runtime clock.
    ///
    /// Each pass calls it. The Postgres sampler records the dead-letter
    /// depth of each shard once per interval, and only for a recorder that
    /// is on. This file is one shard. A failed read logs a warning and
    /// records nothing, as a failed Postgres sample does.
    pub(super) fn sample_dlq_depth(&mut self, now_ms: i64) {
        // The interval of the Postgres gauge samplers, in milliseconds.
        let interval = i64::try_from(DEFAULT_GAUGE_SAMPLE_INTERVAL.as_millis()).unwrap_or(i64::MAX);
        if !self.metrics.is_enabled()
            || self
                .dlq_gauge_at
                .is_some_and(|at| now_ms.saturating_sub(at) < interval)
        {
            return;
        }
        self.dlq_gauge_at = Some(now_ms);
        match crate::dead_letter::count(&self.conn) {
            Ok(depth) => self
                .metrics
                .record_dlq_entries(self.shard_label(), u64::try_from(depth).unwrap_or(0)),
            Err(error) => tracing::warn!(%error, "dead-letter depth sample failed"),
        }
    }
}

/// The deliveries of one decision cycle, which the drive records after the
/// cycle ends.
///
/// The Postgres worker records `harvest.signal.received` for each signal
/// that it delivers into a history. It records the update result metrics
/// after the commit of the cycle that persists the results. Here the cycle
/// can end in many transactions, and one can roll back. So the drive reads
/// the rows that the cycle committed, once, through
/// [`store::deliveries_since`]. A rolled-back cycle committed none, so it
/// records nothing. The next cycle delivers the same signals and records
/// them then.
#[derive(Debug)]
pub(super) struct CycleWatch {
    exec: ExecutionId,
    workflow_name: String,
    /// The queue of the run, the `queue` label of each delivery.
    queue: String,
    /// The first `seq` that the cycle can append.
    from_seq: i64,
    /// Whether the signal plan of the cycle holds a signal.
    signals: bool,
    /// The update results of the cycle, from the shared rule.
    updates: Vec<UpdateResultMetric>,
    /// Whether the history before the cycle admits an update. Only such a
    /// run can end with an unfinished update handler, because a cycle never
    /// appends `UpdateAdmitted`.
    admits_updates: bool,
}

impl CycleWatch {
    /// The watch of a cycle of `exec`, a run of `queue`, that appends from
    /// `from_seq` on.
    pub(super) fn new(
        exec: ExecutionId,
        (workflow_name, queue): (&str, &str),
        from_seq: i64,
        history: &[WorkflowEvent],
    ) -> Self {
        Self {
            exec,
            workflow_name: workflow_name.to_owned(),
            queue: queue.to_owned(),
            from_seq,
            signals: false,
            updates: Vec::new(),
            admits_updates: history
                .iter()
                .any(|event| matches!(event, WorkflowEvent::UpdateAdmitted { .. })),
        }
    }
}

impl SqliteRuntime {
    /// Watch the cycle of `exec`, which appends from `from_seq` on.
    pub(super) fn watch_cycle(&mut self, watch: CycleWatch) {
        self.cycle_watch = Some(watch);
    }

    /// Note whether the signal plan of the cycle that runs now holds a
    /// signal.
    pub(super) const fn watch_signals(&mut self, signals: bool) {
        if let Some(watch) = self.cycle_watch.as_mut() {
            watch.signals = signals;
        }
    }

    /// Keep the update results of the cycle that runs now. The drive
    /// records them once their commit is in the history.
    pub(super) fn watch_update_results(&mut self, updates: Vec<UpdateResultMetric>) {
        if let Some(watch) = self.cycle_watch.as_mut() {
            watch.updates = updates;
        }
    }

    /// Record the deliveries of the cycle that ended with `result`.
    ///
    /// Each `SignalReceived` that the cycle committed records
    /// `harvest.signal.received` once. The update results record their
    /// counters and their duration only if the cycle committed them. A run
    /// that the cycle ended reports its unfinished update handlers, as the
    /// Postgres close does.
    ///
    /// A failed read logs a warning and records nothing. A metric never
    /// fails the drive.
    pub(super) fn record_cycle_watch(&mut self, result: &SqliteResult<RunState>, now: i64) {
        let Some(watch) = self.cycle_watch.take() else {
            return;
        };
        if watch.signals || !watch.updates.is_empty() {
            match store::deliveries_since(&self.conn, watch.exec, watch.from_seq) {
                Ok(deliveries) => self.record_deliveries(&watch, deliveries, now),
                Err(error) => {
                    tracing::warn!(exec = %watch.exec, %error, "could not read the deliveries of a cycle");
                }
            }
        }
        let ended = result.as_ref().ok().and_then(terminal_status).is_some();
        if ended && watch.admits_updates && !is_canary_workflow(&watch.workflow_name) {
            match store::load_history(&self.conn, watch.exec) {
                Ok(history) => {
                    report_unfinished_update_handlers(
                        Some(self.metrics.as_ref()),
                        watch.exec,
                        &watch.workflow_name,
                        history,
                    );
                }
                Err(error) => {
                    tracing::warn!(exec = %watch.exec, %error, "could not read the history of a closed run");
                }
            }
        }
    }

    /// Record the committed deliveries of one cycle.
    fn record_deliveries(&self, watch: &CycleWatch, deliveries: store::Deliveries, now: i64) {
        for _ in 0..deliveries.signals {
            self.metrics
                .record_signal_received(&watch.workflow_name, &watch.queue);
        }
        // Only the cycle appends an update result, so a count below the
        // watched results means that the cycle rolled them back.
        let committed = u64::try_from(watch.updates.len()).unwrap_or(u64::MAX);
        if !watch.updates.is_empty() && deliveries.update_results >= committed {
            let at =
                jiff::Timestamp::from_millisecond(now).unwrap_or_else(|_| jiff::Timestamp::now());
            emit_update_result_metrics(
                self.metrics.as_ref(),
                &watch.workflow_name,
                &watch.queue,
                &watch.updates,
                at,
            );
        }
    }
}

/// The shard label of every canary metric. One writer serves the file, so
/// the file is shard `0`, as `GET /admin/canary` reports it.
const CANARY_SHARD: u16 = 0;

/// The `queue` label of a canary metric: the probe queue in the workflow
/// name. The probe run starts on that queue, so the label names it.
fn canary_queue(workflow_name: &str) -> &str {
    probe_queue(workflow_name).unwrap_or(CANARY_FALLBACK_QUEUE)
}

/// The clocks of a cycle that may end a run.
#[derive(Debug, Clone, Copy)]
pub(super) struct CycleEnd {
    /// The wall time of the cycle.
    pub elapsed: Duration,
    /// The `WorkflowStarted` time of the run, in epoch microseconds.
    pub started_at: Option<i64>,
    /// The end of the cycle on the runtime clock, in epoch milliseconds.
    pub ended_at_ms: i64,
    /// The cycle failed its run for its cut decisions. A Postgres
    /// quarantine records the terminal of the run, and no duration and no
    /// history size.
    pub quarantined: bool,
}

impl CycleEnd {
    /// The time from the start of the run to the end of this cycle.
    ///
    /// Postgres measures the round trip of a probe from its start to its
    /// completion. A clock skew that gives a negative time records zero,
    /// as on Postgres. A run with no start time records zero too.
    fn roundtrip_secs(&self) -> f64 {
        let Some(started) = self.started_at else {
            return 0.0;
        };
        let micros = self
            .ended_at_ms
            .saturating_mul(1_000)
            .saturating_sub(started)
            .max(0);
        Duration::from_micros(u64::try_from(micros).unwrap_or(0)).as_secs_f64()
    }
}
