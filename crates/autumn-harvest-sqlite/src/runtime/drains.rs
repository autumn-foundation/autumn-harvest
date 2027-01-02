//! The activity half of a decision cycle.
//!
//! A cycle has two halves. The first half decides: it replays the workflow
//! and commits its commands. The second half drains: it runs the ready
//! activity bodies, then reads how the run goes on. An [`OpenDrain`] is a
//! cycle between the halves.
//!
//! A drive of one run does one half after the other. A fleet pass with more
//! than one activity slot first decides several runs, and then drains them
//! together. So their bodies overlap, and their decisions share one sync.
//!
//! # Why a pass may split the cycle
//!
//! No other cycle and no command of a run starts while its drain is open.
//! The pass holds `&mut self` until each open drain ended. So a `RUNNING`
//! task still has exactly one owner, as
//! [`reclaim_running_for_execution`](crate::queue::reclaim_running_for_execution)
//! needs. Only the decision of another run comes between the halves. It can
//! end this run, for example through a parent close. So the drain reads the
//! state of the run again before its first body, and so does the second
//! half.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use autumn_harvest::timeout_rules::TimeoutKind;
use autumn_harvest::{ExecutionId, WorkflowCommand};

use super::SqliteRuntime;
use super::engine_metrics::{CycleEnd, CycleWatch};
use super::outcome::RunState;
use crate::commit_sync::CommitSync;
use crate::eager_start::EagerTask;
use crate::error::SqliteResult;
use crate::{queue, store, worker};

/// Whether the cycle that runs now drains its own run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CycleMode {
    /// The cycle drains at once. Its decision is synced.
    Whole,
    /// The cycle leaves its drain open for the pass. With `relaxed`, the
    /// decision waits for the barrier before the first body.
    Open { relaxed: bool },
}

/// The owned parts behind the [`RunOwner`](worker::RunOwner) of a run.
///
/// The drive borrows the runtime mutably while an owner lives. So these are
/// clones, and most of them are clones of an `Arc`.
pub(super) struct RunParts {
    workflow_id: String,
    workflow_name: String,
    context_headers: HashMap<String, String>,
    tenant: Option<String>,
    fairness_key: Option<String>,
    quota: Option<autumn_harvest::quota::QuotaPolicy>,
    state: autumn_harvest::context::SharedState,
    worker_id: String,
    max_sessions: u32,
    labels: std::sync::Arc<HashMap<String, String>>,
    breakers: std::sync::Arc<autumn_harvest::circuit_breaker::CircuitBreakerRegistry>,
    cost_hold: Option<autumn_harvest::cost_hold::CostHold>,
    offloader: Option<std::sync::Arc<autumn_harvest::payload_store::PayloadOffloader>>,
    codecs: autumn_harvest::payload_codec::PayloadCodecs,
    metrics: std::sync::Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
    activity_defaults: std::sync::Arc<autumn_harvest::run_defaults::RunDefaultsCache>,
    served_queues: Option<String>,
    worker_build: String,
    task_outcomes: Option<std::sync::Arc<autumn_harvest::worker_outlier::TaskOutcomeWindow>>,
    shard_label: u16,
    write_ledger: Option<std::sync::Arc<autumn_harvest::write_ledger::WriteLedgerConfig>>,
    progress: Option<std::sync::Arc<dyn autumn_harvest::activity_progress::ActivityProgressSink>>,
    sync: CommitSync,
}

impl RunParts {
    /// The owner that each body of the run reports.
    pub(super) fn owner(&self) -> worker::RunOwner<'_> {
        worker::RunOwner {
            workflow_id: &self.workflow_id,
            workflow_type: &self.workflow_name,
            tenant: self.tenant.as_deref(),
            context_headers: &self.context_headers,
            state: &self.state,
            codecs: &self.codecs,
            sessions: crate::session::SessionHost {
                worker_id: &self.worker_id,
                max_sessions: self.max_sessions,
            },
            quota: self.quota,
            labels: &self.labels,
            breakers: &self.breakers,
            cost_hold: self.cost_hold.as_ref(),
            result_store: self
                .offloader
                .as_deref()
                .map(|offloader| worker::ResultStore {
                    offloader,
                    codecs: &self.codecs,
                }),
            metrics: &self.metrics,
            activity_defaults: &self.activity_defaults,
            served_queues: self.served_queues.as_deref(),
            worker_build: &self.worker_build,
            task_outcomes: self.task_outcomes.as_deref(),
            shard_label: self.shard_label,
            fairness_key: self.fairness_key.as_deref(),
            write_ledger: self.write_ledger.as_ref(),
            progress: self.progress.clone(),
            sync: &self.sync,
        }
    }
}

/// A cycle that decided and did not drain yet.
pub(super) struct OpenDrain {
    pub(super) exec: ExecutionId,
    pub(super) parts: RunParts,
    /// The start of the cycle. The drain fires the timers due at it.
    pub(super) now: i64,
    /// The task that the cycle transaction started.
    pub(super) eager: Option<Box<EagerTask>>,
    /// Stop at the first terminal event, because an activity race is open.
    pub(super) settle_after_first_terminal: bool,
    /// The timeout settings of the run after the commit of the cycle.
    pub(super) config: store::RunConfig,
    /// How the run goes on once its bodies ended.
    pub(super) after: AfterDrain,
    /// What the end of the cycle records. The pass sets it.
    pub(super) facts: Option<CycleFacts>,
    /// The deliveries of the cycle. The pass sets it.
    pub(super) watch: Option<CycleWatch>,
}

/// The cycles that one pass left open, and the results of the ended ones.
#[derive(Default)]
pub(super) struct OpenPass {
    /// The open cycles, in the order in which they decided.
    open: Vec<OpenDrain>,
    /// The result of each run whose cycle ended.
    results: HashMap<ExecutionId, SqliteResult<RunState>>,
}

/// What the second half of a cycle reads.
pub(super) enum AfterDrain {
    /// The cycle committed a suspension.
    Suspended {
        /// The commit changed the run, so the next cycle runs at once.
        applied: bool,
        /// The commands of the suspension. They name what the run waits for.
        commands: Vec<WorkflowCommand>,
        /// A pending cancel that no open block defers.
        cancel: Option<String>,
    },
    /// The run is on a held queue. It ran no cycle and gives this state.
    Held(RunState),
}

/// What the metrics of a cycle need from its first half.
pub(super) struct CycleFacts {
    pub(super) workflow_name: String,
    pub(super) queue: String,
    /// The `WorkflowStarted` time of the run, in epoch microseconds.
    pub(super) started_at: Option<i64>,
    /// The wall time of the first half.
    pub(super) elapsed: Duration,
}

impl SqliteRuntime {
    /// The owned parts of the owner of a run.
    pub(super) fn run_parts(
        &self,
        workflow_id: String,
        workflow_name: String,
        context_headers: HashMap<String, String>,
        config: &store::RunConfig,
    ) -> RunParts {
        let quota = self
            .workflow_policies
            .get(&workflow_name)
            .and_then(|policy| policy.admission().quota);
        RunParts {
            workflow_id,
            workflow_name,
            context_headers,
            tenant: config.tenant.clone(),
            fairness_key: config.fairness_key.clone(),
            quota,
            state: self.shared_state.clone(),
            worker_id: self.worker_id.clone(),
            max_sessions: self.max_sessions,
            labels: std::sync::Arc::clone(&self.worker_labels),
            breakers: std::sync::Arc::clone(&self.breakers),
            cost_hold: self.cost_hold.clone(),
            offloader: self.payload_offloader.clone(),
            codecs: self.payload_codecs.clone(),
            metrics: std::sync::Arc::clone(&self.metrics),
            activity_defaults: std::sync::Arc::clone(self.run_defaults()),
            served_queues: self.served_queues.clone(),
            worker_build: self.worker_build.clone(),
            task_outcomes: self.task_outcomes.clone(),
            shard_label: self.shard_label(),
            write_ledger: self.write_ledger.clone(),
            progress: self.activity_progress_sink(),
            sync: self.commit_sync.clone(),
        }
    }

    /// The most activity bodies that one drive runs at once.
    #[must_use]
    pub const fn max_concurrent_activities(&self) -> usize {
        self.activity_slots
    }

    /// Set the most activity bodies that one drive runs at once. `0` counts
    /// as 1. The default is 1, so bodies run one by one.
    ///
    /// Postgres has the same cap per worker, as
    /// `WorkerConfig::max_concurrent_activities`. The SQLite plugin sets it
    /// from that option.
    ///
    /// Bodies of one fan-out and bodies of different runs overlap while they
    /// await. They all run on the task that awaits the drive. So a body that
    /// blocks its thread still blocks each other body. The branches of an
    /// open activity race and the members of a session run one by one. So
    /// does each body of an `_as_of` drive.
    ///
    /// The cap does not change what a run records. It changes the order in
    /// which results land, as on Postgres.
    ///
    /// ```rust,ignore
    /// let mut rt = SqliteRuntime::open(&path)?;
    /// rt.set_max_concurrent_activities(50);
    /// rt.run_until_idle().await?; // up to 50 HTTP calls at once
    /// ```
    pub const fn set_max_concurrent_activities(&mut self, slots: usize) {
        // A semaphore holds the slots, and it has an upper limit.
        let most = tokio::sync::Semaphore::MAX_PERMITS;
        self.activity_slots = match slots {
            0 => 1,
            slots if slots > most => most,
            slots => slots,
        };
    }

    /// Run the drain that a cycle left open, unless the pass runs it later.
    /// `result` is the state of the first half.
    pub(super) async fn drain_whole_cycle(
        &mut self,
        result: SqliteResult<RunState>,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<RunState> {
        if self.cycle_mode != CycleMode::Whole {
            return result;
        }
        let Some(open) = self.open_drain.take() else {
            return result;
        };
        let mut ended = self.drain_open(vec![*open], failure_now).await?;
        match ended.pop() {
            Some((open, drained)) => self.after_drain(open, drained.end, failure_now),
            None => result,
        }
    }

    /// Run the bodies of each open cycle in `open`, and give each one back
    /// with the end of its drain.
    async fn drain_open(
        &mut self,
        mut open: Vec<OpenDrain>,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<Vec<(OpenDrain, worker::Drained)>> {
        let recheck = open.len() > 1;
        let eager = open
            .iter_mut()
            .map(|cycle| cycle.eager.take())
            .collect::<Vec<_>>();
        let owners = open
            .iter()
            .map(|cycle| cycle.parts.owner())
            .collect::<Vec<_>>();
        let runs = open
            .iter()
            .zip(&owners)
            .zip(eager)
            .map(|((cycle, owner), eager)| worker::RunDrain {
                exec_id: cycle.exec,
                owner,
                now: cycle.now,
                settle_after_first_terminal: cycle.settle_after_first_terminal,
                eager,
                deadline_at: cycle.config.earliest_deadline().map(|(at, _)| at),
                recheck,
            })
            .collect();
        let setup = worker::DrainSetup {
            failure_now,
            activities: &self.activities,
            claim_sync: self.claim_sync,
            slots: self.drive_slots,
            sync: &self.commit_sync,
        };
        let drained = worker::drain_runs(&mut self.conn, setup, runs).await?;
        drop(owners);
        Ok(open.into_iter().zip(drained).collect())
    }

    /// The second half of a cycle: fire the due timers, and read how the run
    /// goes on.
    fn after_drain(
        &mut self,
        open: OpenDrain,
        end: worker::DrainEnd,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<RunState> {
        let OpenDrain {
            exec,
            now,
            config,
            after,
            ..
        } = open;
        let produced = match end {
            worker::DrainEnd::Ended(produced) => produced?,
            // A body past the bound is dropped, as a dropped drive drops it
            // (issue #2024). The seal then removes its `RUNNING` task.
            worker::DrainEnd::PastDeadline => {
                let (at, kind) = config
                    .earliest_deadline()
                    .unwrap_or((now, TimeoutKind::Run));
                let now = failure_now().max(at);
                let fired = config.fired_timeout(now).unwrap_or((at, kind));
                return self.seal_timed_out(exec, fired, now);
            }
        };
        match after {
            // The timers of a held run wait for the resume, because a timer
            // wakes the cycle.
            AfterDrain::Held(state) => Ok(state),
            AfterDrain::Suspended {
                applied,
                commands,
                cancel,
            } => {
                let fired = worker::fire_due_timers(&mut self.conn, exec, now, &self.commit_sync)?;
                if applied || produced || fired {
                    return Ok(RunState::InProgress);
                }
                // Issue #1984: an open non-cancellable block defers the seal,
                // as it defers a cancel on Postgres. The block may wait on a
                // signal or a timer.
                if let Some(reason) = cancel
                    && !queue::has_pending_activity(&self.conn, exec)?
                {
                    // The drain can take time, so read the clock again for
                    // the close.
                    return self.seal_cancelled(exec, &reason, None, failure_now());
                }
                self.classify_block(exec, &commands)
            }
        }
    }

    /// Drive each run of `runs` one cycle, with up to
    /// [`max_concurrent_activities`](Self::max_concurrent_activities) bodies
    /// at once. Returns the result of each run, in the order of `runs`.
    ///
    /// The pass decides runs until one open cycle with a ready task exists
    /// for each slot. It then drains those cycles together. A run with no
    /// ready task ends its cycle at once, so an idle run takes no slot.
    ///
    /// # Errors
    ///
    /// Returns an error when a sync fails. The error of one run is in its
    /// result.
    pub(super) async fn drive_runs(
        &mut self,
        runs: &[ExecutionId],
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<Vec<(ExecutionId, SqliteResult<RunState>)>> {
        // A dropped pass can leave its cycles here. The next cycle of each run
        // puts their tasks back.
        self.open_pass = OpenPass::default();
        for (index, &exec) in runs.iter().enumerate() {
            let now = (self.now_fn)().as_millisecond();
            // The last decision is synced, and its sync covers the others.
            let relaxed = index + 1 < runs.len();
            let result = boxed_open(self, exec, now, failure_now, relaxed).await;
            let ended = match self.open_drain.take().filter(|_| result.is_ok()) {
                None => Some(result),
                Some(cycle) => match self.has_ready_task(&cycle) {
                    Ok(true) => {
                        self.open_pass.open.push(*cycle);
                        None
                    }
                    Ok(false) => {
                        let idle = worker::Drained::idle();
                        Some(self.finish_open(*cycle, idle, failure_now))
                    }
                    Err(error) => Some(Err(error)),
                },
            };
            if let Some(ended) = ended {
                self.open_pass.results.insert(exec, ended);
            }
            if self.commit_sync.is_overdue() {
                self.commit_sync.try_barrier(&self.conn)?;
            }
            if self.open_pass.open.len() == self.drive_slots {
                self.drain_batch(failure_now).await?;
            }
        }
        self.drain_batch(failure_now).await?;
        let mut results = std::mem::take(&mut self.open_pass.results);
        Ok(runs
            .iter()
            .filter_map(|exec| results.remove(exec).map(|result| (*exec, result)))
            .collect())
    }

    /// Whether the drain of `cycle` has a body to run.
    fn has_ready_task(&self, cycle: &OpenDrain) -> SqliteResult<bool> {
        if cycle.eager.is_some() {
            return Ok(true);
        }
        let ready = queue::ready_lanes(&self.conn, cycle.exec, cycle.now, 1)?;
        Ok(ready.is_none_or(|ready| ready > 0))
    }

    /// Drain the open cycles of the pass together, and end each one.
    async fn drain_batch(
        &mut self,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<()> {
        let open = std::mem::take(&mut self.open_pass.open);
        if open.is_empty() {
            return Ok(());
        }
        for (cycle, drained) in self.drain_open(open, failure_now).await? {
            let exec = cycle.exec;
            let ended = self.finish_open(cycle, drained, failure_now);
            self.open_pass.results.insert(exec, ended);
        }
        Ok(())
    }

    /// Drain the cycles that the pass opened before the cycle of now. Returns
    /// whether it had one.
    ///
    /// The cycle of now calls it before it waits for a local activity. The
    /// tasks of the other cycles would else wait for that body too, and could
    /// pass their start deadline.
    pub(super) async fn drain_earlier(
        &mut self,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<bool> {
        if self.cycle_mode == CycleMode::Whole || self.open_pass.open.is_empty() {
            return Ok(false);
        }
        // The end of another cycle uses the watch of the runtime.
        let watch = self.cycle_watch.take();
        let drained = self.drain_batch(failure_now).await;
        self.cycle_watch = watch;
        drained.map(|()| true)
    }

    /// End a cycle that a pass left open: the second half, then the metrics
    /// and the seals that end each cycle.
    fn finish_open(
        &mut self,
        mut open: OpenDrain,
        drained: worker::Drained,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<RunState> {
        let (exec, now) = (open.exec, open.now);
        let facts = open.facts.take();
        let held = matches!(open.after, AfterDrain::Held(_));
        self.cycle_watch = open.watch.take();
        let began = Instant::now();
        // The decision of a later run can end this run. Its end is stored
        // then, and the next cycle reports it.
        let result = match store::execution_state(&self.conn, exec) {
            Ok(state) if state == "RUNNING" => self.after_drain(open, drained.end, failure_now),
            // Its eager task ran no body, so it goes back to the queue.
            Ok(_) => {
                queue::reclaim_running_for_execution(&self.conn, exec).map(|_| RunState::InProgress)
            }
            Err(error) => Err(error),
        };
        // The first half cached the history for the next cycle. An ended run
        // has no next cycle, and a failed one replays cold.
        if result.as_ref().map_or(true, RunState::ends_run) {
            self.history_cache.forget(exec);
        }
        // A held run ran no cycle, so its admission stays.
        let result = result.and_then(|state| {
            if !held {
                self.settle_inline_admission(exec, &state)?;
            }
            Ok(state)
        });
        if let Some(facts) = facts {
            let end = CycleEnd {
                elapsed: facts.elapsed + drained.elapsed + began.elapsed(),
                started_at: facts.started_at,
                ended_at_ms: failure_now(),
                quarantined: false,
            };
            self.record_cycle_end(exec, (&facts.workflow_name, &facts.queue), &end, &result);
        }
        self.close_cycle(exec, result, now, failure_now)
    }
}

/// The first half of the cycle of `exec`, on the heap as each cycle is.
fn boxed_open<'a>(
    runtime: &'a mut SqliteRuntime,
    exec: ExecutionId,
    now: i64,
    failure_now: &'a (dyn Fn() -> i64 + Send + Sync),
    relaxed: bool,
) -> std::pin::Pin<Box<dyn Future<Output = SqliteResult<RunState>> + Send + 'a>> {
    autumn_harvest::frame::boxed(move || {
        runtime.drive_cycle(exec, now, failure_now, CycleMode::Open { relaxed })
    })
}
