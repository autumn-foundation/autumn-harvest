//! The DAG catalog, the scheduler monitor and the scheduler runtime task.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use jiff::Timestamp;
use serde::Serialize;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::error::{HarvestError, HarvestResult};
use crate::info::DagInfo;
use crate::policy::{OverlapPolicy, Schedule, WorkflowSchedule};
use crate::prepared_loop::PreparedLoop;
use crate::shard::{ShardRouter, ShardedDbPool};
use crate::worker::{DbPool, HandlerRegistry};

use super::registration_backoff::ScheduleRegistrationBackoff;
use super::tick::tick_once_sharded_with_backoff;

pub(super) const DEFAULT_SCHEDULER_TICK_INTERVAL: Duration = Duration::from_secs(1);

/// The scheduler tick interval (issue #696).
///
/// Re-exported so the overdue-schedule read/sampler callers pass the identical
/// "one tick" grace term the scheduler loop actually sleeps between ticks.
pub const SCHEDULER_TICK_INTERVAL: Duration = DEFAULT_SCHEDULER_TICK_INTERVAL;

/// Represents a fully registered and compiled DAG definition.
#[derive(Debug, Clone)]
pub struct RegisteredDag {
    /// The name of the DAG.
    pub name: String,
    /// The Rust module path where the DAG is defined.
    pub module: String,
    /// Optional schedule for automatic execution.
    pub schedule: Option<Schedule>,
    /// Whether to run missed executions sequentially if the scheduler was down.
    pub catchup: bool,
    /// Maximum number of concurrent executions for this DAG.
    pub max_active_runs: u32,
    /// Default queue declared on the DAG, if any.
    pub default_queue: Option<String>,
    /// True when this DAG is executed through the workflow executor.
    pub is_unified: bool,
    /// The compiled task and dependency definition.
    pub definition: crate::dag::DagDefinition,
    /// Maximum spread window for schedule fires. `Duration::ZERO` disables jitter.
    pub jitter: std::time::Duration,
    /// Overlap policy for this DAG's schedule (issue #241).
    pub overlap_policy: OverlapPolicy,
    /// Maximum buffered slots under `BufferAll` (issue #241).
    pub buffer_all_max: u32,
    /// Team owner metadata (issue #372).
    pub owner: Option<String>,
    /// Linked runbook URL metadata (issue #372).
    pub runbook_url: Option<String>,
    /// Severity level metadata (issue #372).
    pub severity: Option<String>,
}

impl RegisteredDag {
    /// Returns the number of tasks in this DAG.
    #[must_use]
    pub fn task_count(&self) -> usize {
        self.definition.tasks().len()
    }
}

/// A collection of registered DAGs mapped by name.
pub type DagCatalog = HashMap<String, RegisteredDag>;

/// A point-in-time diagnostic snapshot of the scheduler's state.
#[derive(Debug, Clone, Serialize)]
pub struct SchedulerSnapshot {
    /// True if the scheduler loop is currently running.
    pub running: bool,
    /// Number of DAGs registered with the scheduler.
    pub dag_count: usize,
    /// Interval in milliseconds between scheduler ticks.
    pub tick_interval_ms: u64,
    /// UTC timestamp of the last executed tick.
    pub last_tick_at: Option<Timestamp>,
}

/// Provides diagnostic visibility into a running scheduler.
#[derive(Debug, Clone)]
pub struct SchedulerMonitor {
    inner: Arc<Mutex<SchedulerSnapshot>>,
}

impl SchedulerMonitor {
    /// Creates a new monitor initialized for the given number of DAGs.
    #[must_use]
    pub fn new(dag_count: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(SchedulerSnapshot {
                running: true,
                dag_count,
                tick_interval_ms: DEFAULT_SCHEDULER_TICK_INTERVAL
                    .as_millis()
                    .try_into()
                    .unwrap_or(u64::MAX),
                last_tick_at: None,
            })),
        }
    }

    /// Creates a dummy offline monitor for contexts where the scheduler is not running.
    #[must_use]
    pub fn offline() -> Self {
        Self {
            inner: Arc::new(Mutex::new(SchedulerSnapshot {
                running: false,
                dag_count: 0,
                tick_interval_ms: DEFAULT_SCHEDULER_TICK_INTERVAL
                    .as_millis()
                    .try_into()
                    .unwrap_or(u64::MAX),
                last_tick_at: None,
            })),
        }
    }

    /// Snapshot the current scheduler heartbeat state.
    #[must_use]
    pub fn snapshot(&self) -> SchedulerSnapshot {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(super) fn mark_tick(&self, dag_count: usize) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.running = true;
        guard.dag_count = dag_count;
        guard.last_tick_at = Some(Timestamp::now());
    }

    fn mark_stopped(&self, dag_count: usize) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.running = false;
        guard.dag_count = dag_count;
    }
}

/// How long a stopping scheduler waits for each notify sender to drain
/// (issue #1796).
const NOTIFY_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// A scheduler loop that is built but not yet running.
///
/// [`SchedulerRuntime::prepare_sharded`] builds it.
#[derive(Debug)]
#[must_use = "a prepared scheduler does nothing until it runs"]
pub struct PreparedScheduler {
    task: PreparedLoop,
    monitor: SchedulerMonitor,
}

impl PreparedScheduler {
    /// The monitor of this scheduler. It reads `running` once the loop ticks.
    #[must_use]
    pub fn monitor(&self) -> SchedulerMonitor {
        self.monitor.clone()
    }

    /// Run the loop in the current task until `host` is cancelled.
    ///
    /// The loop then finishes its tick, flushes its notifications and
    /// returns. See [`PreparedLoop::run`].
    pub async fn run(self, host: CancellationToken) {
        self.task.run(host).await;
    }

    /// Spawn the loop on a new Tokio task.
    #[must_use]
    pub fn spawn(self) -> SchedulerRuntime {
        let (shutdown, handle) = self.task.spawn();
        SchedulerRuntime {
            shutdown,
            handle,
            monitor: self.monitor,
        }
    }
}

/// The background runtime that drives DAG and workflow scheduling.
pub struct SchedulerRuntime {
    shutdown: CancellationToken,
    handle: JoinHandle<()>,
    monitor: SchedulerMonitor,
}

impl SchedulerRuntime {
    /// Spawns the scheduler loop on a new Tokio task.
    ///
    /// It wakes up at a fixed interval to evaluate schedules and trigger runs.
    #[must_use]
    pub fn spawn(
        pool: DbPool,
        registry: Arc<HandlerRegistry>,
        dags: Arc<DagCatalog>,
        workflow_schedules: Arc<Vec<WorkflowSchedule>>,
    ) -> Self {
        Self::spawn_sharded(
            ShardedDbPool::single(pool),
            ShardRouter::single(),
            registry,
            dags,
            workflow_schedules,
        )
    }

    /// Spawns the scheduler loop for a sharded deployment.
    ///
    /// DAG-backed workflow schedules are registered and ticked on the shard
    /// selected by [`ShardRouter::pick_for_dag`]. Workflow-only schedules remain
    /// on the router's default shard for backward compatibility.
    ///
    /// # Panics
    ///
    /// Panics when the scheduler is built without `unified-dag-execution` and
    /// the DAG catalog contains classic DAGs. No supported tick path executes
    /// those schedule rows.
    #[must_use]
    pub fn spawn_sharded(
        pool: ShardedDbPool,
        router: ShardRouter,
        registry: Arc<HandlerRegistry>,
        dags: Arc<DagCatalog>,
        workflow_schedules: Arc<Vec<WorkflowSchedule>>,
    ) -> Self {
        Self::prepare_sharded(pool, router, registry, dags, workflow_schedules).spawn()
    }

    /// Build the scheduler loop of [`Self::spawn_sharded`], but do not spawn
    /// it.
    ///
    /// The caller runs it with [`PreparedScheduler::run`], or spawns it with
    /// [`PreparedScheduler::spawn`].
    ///
    /// # Panics
    ///
    /// As [`Self::spawn_sharded`].
    pub fn prepare_sharded(
        pool: ShardedDbPool,
        router: ShardRouter,
        registry: Arc<HandlerRegistry>,
        dags: Arc<DagCatalog>,
        workflow_schedules: Arc<Vec<WorkflowSchedule>>,
    ) -> PreparedScheduler {
        #[cfg(not(feature = "unified-dag-execution"))]
        {
            if let Err(error) = reject_classic_dags_without_unified_execution(dags.as_ref()) {
                panic!("{error}");
            }
        }

        // Start the post-commit notify sender for each pool, so schedule
        // fires send their wakes after commit (issue #1796).
        for (_, shard_pool) in pool.iter_shards() {
            crate::notify::register_pool(shard_pool);
        }

        let shutdown = CancellationToken::new();
        let shutdown_for_task = shutdown.clone();
        let total = dags.len() + workflow_schedules.len();
        let monitor = SchedulerMonitor::new(total);
        let monitor_for_task = monitor.clone();
        // Issue #1157, defect 2: per-schedule registration backoff state must
        // span ticks, so the loop owns it rather than the (stateless) tick fn.
        let backoff = ScheduleRegistrationBackoff::new();
        let scanner_metrics = Arc::clone(&registry.telemetry().metrics);
        let task = async move {
            // Issue #797: declare the loop before its first iteration so the
            // `scanner_liveness` check expects it and grants it boot grace.
            // Unlike the other loops, the schedule ticker sleeps AFTER its
            // first pass, so it normally ticks almost immediately. The loop
            // declares itself when it starts. A prepared loop that never runs
            // then leaves no entry behind.
            let owner = crate::scanner_health::register_scanner(
                scanner_metrics.as_ref(),
                crate::scanner_health::Scanner::Schedule,
                DEFAULT_SCHEDULER_TICK_INTERVAL,
            );
            while !shutdown_for_task.is_cancelled() {
                if let Err(error) = tick_once_sharded_with_backoff(
                    pool.clone(),
                    router.clone(),
                    Arc::clone(&registry),
                    Arc::clone(&dags),
                    Arc::clone(&workflow_schedules),
                    monitor_for_task.clone(),
                    &backoff,
                )
                .await
                {
                    tracing::warn!(error = %error, "harvest scheduler tick failed");
                }

                // Issue #797: unconditional end-of-pass liveness tick. A tick
                // that fired nothing (the common case) still proves the ticker
                // is alive. The work-only `harvest.schedule.fire_attempts`
                // counter cannot prove that.
                crate::scanner_health::record_scanner_tick(scanner_metrics.as_ref(), owner);

                tokio::select! {
                    () = shutdown_for_task.cancelled() => break,
                    () = tokio::time::sleep(DEFAULT_SCHEDULER_TICK_INTERVAL) => {}
                }
            }

            // Issue #797: a graceful stop retires this loop from the expected
            // scanner set. A panic unwinds past here, so a panicked loop stays
            // registered and correctly ages into `Wedged`.
            crate::scanner_health::deregister_scanner(owner);

            let total = dags.len() + workflow_schedules.len();
            monitor_for_task.mark_stopped(total);

            // Send the wakes of the last fires before the runtime can stop
            // the notify senders (issue #1796).
            for (_, shard_pool) in pool.iter_shards() {
                crate::notify::register_pool(shard_pool)
                    .flush(NOTIFY_FLUSH_TIMEOUT)
                    .await;
            }
        };

        PreparedScheduler {
            task: PreparedLoop::new(shutdown, task),
            monitor,
        }
    }

    /// Returns a diagnostic monitor for the scheduler.
    #[must_use]
    pub fn monitor(&self) -> SchedulerMonitor {
        self.monitor.clone()
    }

    /// Requests that the background scheduler loop shut down gracefully.
    pub fn shutdown(&self) {
        self.shutdown.cancel();
    }

    /// Wait for the background scheduler task to stop.
    ///
    /// # Errors
    ///
    /// Returns the Tokio join error if the scheduler task panicked.
    pub async fn join(self) -> Result<(), tokio::task::JoinError> {
        self.handle.await
    }
}

/// Compile the registered DAG metadata into a runtime catalog keyed by name.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] if a DAG name is registered more than once
/// or its definition fails to compile.
pub fn compile_dag_catalog(dags: Vec<DagInfo>) -> HarvestResult<DagCatalog> {
    let mut catalog = DagCatalog::new();

    for dag in dags {
        let name = dag.name.to_string();
        if catalog.contains_key(&name) {
            return Err(HarvestError::Config(format!(
                "duplicate dag registration for '{}'",
                dag.name
            )));
        }

        let definition = dag
            .build_definition()
            .map_err(|error| HarvestError::Config(error.to_string()))?;
        catalog.insert(
            name.clone(),
            RegisteredDag {
                name,
                module: dag.module.to_string(),
                schedule: dag.schedule.clone(),
                catchup: dag.catchup,
                max_active_runs: dag.max_active_runs,
                default_queue: dag.default_queue.map(ToOwned::to_owned),
                is_unified: dag.workflow_handler.is_some(),
                definition,
                jitter: dag.jitter,
                overlap_policy: dag.overlap_policy,
                buffer_all_max: dag.buffer_all_max,
                owner: dag.owner.map(ToString::to_string),
                runbook_url: dag.runbook_url.map(ToString::to_string),
                severity: dag.severity.map(ToString::to_string),
            },
        );
    }

    Ok(catalog)
}

#[cfg(not(feature = "unified-dag-execution"))]
pub(super) fn reject_classic_dags_without_unified_execution(
    dags: &DagCatalog,
) -> HarvestResult<()> {
    let classic_dag_names = dags
        .values()
        .filter(|dag| !dag.is_unified)
        .map(|dag| dag.name.as_str())
        .collect::<Vec<_>>();
    if !classic_dag_names.is_empty() {
        return Err(HarvestError::Config(format!(
            "classic DAG execution is not supported by the scheduler without \
             autumn-harvest/unified-dag-execution; rebuild with unified DAG execution \
             or remove classic DAGs: {}",
            classic_dag_names.join(", ")
        )));
    }
    Ok(())
}
