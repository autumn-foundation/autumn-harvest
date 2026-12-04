//! DAG scheduler and runtime execution.

use crate::schema::{harvest_schedules_ext, harvest_workflow_executions_ext};
use crate::table_split::SetExt;
use jiff_diesel::ToDiesel;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel::{BoolExpressionMethods, ExpressionMethods};
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use serde::Serialize;
use serde_json::Value;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::error::{HarvestError, HarvestResult};
use crate::execution::{StartWorkflowParams, StartedWorkflowExecution};
use crate::info::DagInfo;
use crate::models::{HarvestSchedule, NewHarvestSchedule};
use crate::policy::{OverlapPolicy, Schedule, WorkflowSchedule, compute_jitter_offset};
use crate::prepared_loop::PreparedLoop;
use crate::schema::{harvest_schedules, harvest_workflow_executions};
use crate::shard::{ShardRouter, ShardedDbPool};
use crate::types::{ExecutionId, ShardId, WorkflowIdReusePolicy};
use crate::worker::{DbPool, DispatchDeadline, HandlerRegistry};

const DEFAULT_SCHEDULER_TICK_INTERVAL: Duration = Duration::from_secs(1);

/// Delay applied after a schedule's first failed registration (issue #1157).
const REGISTRATION_BACKOFF_BASE: Duration = Duration::from_secs(2);

/// Ceiling on the per-schedule registration backoff (issue #1157).
///
/// A schedule that cannot converge is retried at most this often instead of
/// re-issuing the identical failing write on every 1 Hz tick. Kept modest so an
/// operator repair is picked up promptly; a success clears the penalty outright.
const REGISTRATION_BACKOFF_CAP: Duration = Duration::from_secs(300);

/// The advisory-lock key guarding a schedule-registration pass (issue #1157).
///
/// Advisory locks are database-scoped and each shard is its own database, so a
/// single constant naturally yields one reconciler per shard per fleet.
pub const REGISTRATION_LOCK_KEY: &str = "harvest:schedule_registration:v1";

/// The statement taking the registration advisory lock.
///
/// Exposed so a test can hold the lock from a peer connection and observe the
/// pass skip. Uses the **one-argument** `hashtext` form: the two-argument
/// keyspace is reserved to `queue_pause` by a guard test in that module.
#[must_use]
pub const fn registration_lock_stmt() -> &'static str {
    "SELECT pg_try_advisory_xact_lock(hashtext($1)::int8) AS acquired"
}

/// Delay before a schedule that has failed registration `failures` times in a
/// row is retried. Capped exponential; `0` failures means "no penalty".
fn registration_backoff_delay(failures: u32) -> Duration {
    if failures == 0 {
        return Duration::ZERO;
    }
    // 2^(failures-1), saturating well before the shift would overflow.
    let shift = failures.saturating_sub(1).min(32);
    let multiplier = 1_u64.checked_shl(shift).unwrap_or(u64::MAX);
    REGISTRATION_BACKOFF_BASE
        .saturating_mul(u32::try_from(multiplier).unwrap_or(u32::MAX))
        .min(REGISTRATION_BACKOFF_CAP)
}

#[derive(Debug, Clone, Copy)]
struct RegistrationBackoffEntry {
    failures: u32,
    retry_at: Timestamp,
}

/// Per-schedule registration backoff (issue #1157, defect 2).
///
/// The reconciler used to re-issue an identical failing write once per second
/// forever, with no memory of the previous failure. This holds, per schedule
/// key, the count of consecutive registration failures and the next attempt
/// time. An unconvergeable schedule quiesces to one attempt per
/// [`REGISTRATION_BACKOFF_CAP`] instead of 3600/hour. Every other schedule
/// keeps reconciling at full rate.
///
/// Owned by [`SchedulerRuntime`] so the state spans ticks. One-shot callers of
/// [`tick_once_sharded`] get a fresh instance, which is behaviourally identical
/// to the pre-#1157 "always attempt" path.
///
/// # Contract
///
/// Two properties operators need, neither of which this type provides:
///
/// - **Not durable.** The state is an in-process map. A restart or redeploy
///   resets every penalty, so a permanently-broken schedule resumes at full
///   1 Hz until it fails enough times again. Backoff bounds a *running*
///   process's write volume; it is not a persistent circuit breaker.
/// - **Per-process, not fleet-wide.** N scheduler replicas each keep their own
///   registry, so the fleet-wide *attempt* rate for a broken schedule is
///   N/[`REGISTRATION_BACKOFF_CAP`]. (The registration advisory lock bounds
///   concurrent *writes*, not attempts — `should_attempt` is consulted before
///   the lock is ever taken.)
///
/// Not part of the stable public API: exposed only so a test in another crate
/// can own a registry across ticks, mirroring the `claim_and_fire_workflow_schedule`
/// seam.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct ScheduleRegistrationBackoff {
    entries: Mutex<HashMap<String, RegistrationBackoffEntry>>,
}

impl ScheduleRegistrationBackoff {
    /// A backoff registry with no recorded failures.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, RegistrationBackoffEntry>> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether `key` may be attempted at `now`.
    #[must_use]
    pub fn should_attempt(&self, key: &str, now: Timestamp) -> bool {
        self.lock()
            .get(key)
            .is_none_or(|entry| now >= entry.retry_at)
    }

    /// Record a failed registration for `key`, escalating its delay.
    pub fn record_failure(&self, key: &str, now: Timestamp) {
        let mut entries = self.lock();
        let entry = entries
            .entry(key.to_string())
            .or_insert(RegistrationBackoffEntry {
                failures: 0,
                retry_at: now,
            });
        entry.failures = entry.failures.saturating_add(1);
        let delay = jiff::SignedDuration::try_from(registration_backoff_delay(entry.failures))
            .unwrap_or_else(|_| jiff::SignedDuration::from_secs(300));
        entry.retry_at = now.checked_add(delay).unwrap_or(jiff::Timestamp::MAX);
        drop(entries);
    }

    /// Clear any penalty on `key` — the schedule converged.
    pub fn record_success(&self, key: &str) {
        self.lock().remove(key);
    }

    /// Number of consecutive failures recorded for `key`.
    #[must_use]
    pub fn failure_count(&self, key: &str) -> u32 {
        self.lock().get(key).map_or(0, |entry| entry.failures)
    }
}

/// The scheduler tick interval (issue #696).
///
/// Re-exported so the overdue-schedule read/sampler callers pass the identical
/// "one tick" grace term the scheduler loop actually sleeps between ticks.
pub const SCHEDULER_TICK_INTERVAL: Duration = DEFAULT_SCHEDULER_TICK_INTERVAL;

/// Default upper bound on the number of timestamps a single backfill request may plan.
///
/// Chosen to cover a 7-day hourly window (168 slots) with comfortable headroom.
pub const DEFAULT_BACKFILL_MAX_COUNT: usize = 1_000;

/// Errors returned when backfill planning cannot complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackfillPlanError {
    /// The window contains more timestamps than the caller-supplied limit.
    LimitExceeded { limit: usize },
}

impl std::fmt::Display for BackfillPlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LimitExceeded { limit } => {
                write!(f, "backfill would exceed the {limit}-timestamp limit")
            }
        }
    }
}

/// Compute the timestamps a schedule would fire between `from` (inclusive) and `to` (inclusive).
///
/// - For `Cron` schedules the first occurrence at or after `from` is included; subsequent
///   occurrences are stepped through until they exceed `to`.
/// - For `Interval` schedules `from` is treated as the first backfill timestamp and slots are
///   spaced by the interval duration. The plan stops at the last date that jiff holds.
/// - `Manual` schedules and `None` return an empty list (no automatic firing times).
///
/// # Errors
///
/// Returns `Err(BackfillPlanError::LimitExceeded)` if the number of planned timestamps
/// would exceed `max_count` before the window is fully enumerated.  Callers should pass
/// [`DEFAULT_BACKFILL_MAX_COUNT`] unless a tighter bound is required.
pub fn plan_backfill_timestamps(
    schedule: Option<&Schedule>,
    from: Timestamp,
    to: Timestamp,
    max_count: usize,
) -> Result<Vec<Timestamp>, BackfillPlanError> {
    if to < from {
        return Ok(vec![]);
    }

    match schedule {
        None | Some(Schedule::Manual) => Ok(vec![]),
        Some(Schedule::Cron(_) | Schedule::CronInTimezone { .. }) => {
            // Search from 1 ms before `from` to include an occurrence at `from`.
            // Cron fires on whole-second boundaries, so 1 ms is a safe undercut.
            let reference = from - jiff::SignedDuration::from_millis(1);
            let walker = slot_walker(schedule);
            let next_slot = |at| walker.as_ref().and_then(|w| w.next_after(at));
            let Some(mut cursor) = next_slot(reference) else {
                return Ok(vec![]);
            };
            let mut timestamps = Vec::new();
            loop {
                if cursor > to {
                    break;
                }
                if timestamps.len() >= max_count {
                    return Err(BackfillPlanError::LimitExceeded { limit: max_count });
                }
                timestamps.push(cursor);
                let Some(next) = next_slot(cursor) else {
                    break;
                };
                cursor = next;
            }
            Ok(timestamps)
        }
        Some(Schedule::Interval(interval)) => {
            let dur =
                jiff::SignedDuration::try_from(*interval).unwrap_or(jiff::SignedDuration::MAX);
            let mut timestamps = Vec::new();
            let mut cursor = from;
            loop {
                if cursor > to {
                    break;
                }
                if timestamps.len() >= max_count {
                    return Err(BackfillPlanError::LimitExceeded { limit: max_count });
                }
                timestamps.push(cursor);
                // Stop when the next slot passes the last date that jiff holds (issue #2048).
                let Some(next) = cursor.checked_add(dur).ok() else {
                    break;
                };
                cursor = next;
            }
            Ok(timestamps)
        }
    }
}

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

    fn mark_tick(&self, dag_count: usize) {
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
fn reject_classic_dags_without_unified_execution(dags: &DagCatalog) -> HarvestResult<()> {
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

/// Upsert the durable schedule rows for the provided DAG catalog.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the schedule rows cannot be read or
/// written.
pub async fn register_schedules(
    conn: &mut AsyncPgConnection,
    dags: &DagCatalog,
) -> HarvestResult<()> {
    #[cfg(not(feature = "unified-dag-execution"))]
    reject_classic_dags_without_unified_execution(dags)?;
    for dag in dags.values() {
        if let Some(schedule) = &dag.schedule {
            crate::policy::validate_schedule(schedule)
                .map_err(crate::error::HarvestError::Config)?;
        }
        upsert_schedule(conn, dag).await?;
    }
    Ok(())
}

/// Try to take the fleet-wide schedule-registration advisory lock on `conn`
/// (issue #1157, defect 4).
///
/// Every process running with `scheduler_enabled` reconciles. N processes
/// against one database issued N× the registration writes and could race on
/// the same rows. This transaction-scoped `try_` lock lets exactly one process
/// reconcile a shard at a time. A process that does not get it skips, because
/// its peer does the work, and retries on the next tick.
///
/// Must be called inside a transaction — a `pg_*_advisory_xact_lock` taken in
/// autocommit mode is released the instant the statement ends.
async fn try_take_registration_lock(conn: &mut AsyncPgConnection) -> HarvestResult<bool> {
    #[derive(diesel::QueryableByName)]
    struct AcquiredRow {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        acquired: bool,
    }

    let row: AcquiredRow = diesel::sql_query(registration_lock_stmt())
        .bind::<diesel::sql_types::Text, _>(REGISTRATION_LOCK_KEY)
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(row.acquired)
}

/// Whether the overrides still match the snapshot of this pass (issue #2386).
///
/// Call it after [`try_take_registration_lock`]. An override write takes the
/// same lock before it commits, so no write lands between this check and the
/// upsert. `None` is a caller with no snapshot, and always passes.
async fn overrides_unchanged(
    conn: &mut AsyncPgConnection,
    fence: Option<&str>,
) -> HarvestResult<bool> {
    let Some(fence) = fence else {
        return Ok(true);
    };
    Ok(crate::schedule_override::override_fingerprint(conn).await? == fence)
}

/// Take the registration lock and wait for it (issue #2386).
///
/// An override write calls this inside its transaction. A scheduler pass that
/// holds the lock then finishes its write first. A pass that starts later
/// sees a new fingerprint and skips its write.
pub(crate) async fn wait_for_registration_lock(conn: &mut AsyncPgConnection) -> HarvestResult<()> {
    diesel::sql_query("SELECT pg_advisory_xact_lock(hashtext($1)::int8)")
        .bind::<diesel::sql_types::Text, _>(REGISTRATION_LOCK_KEY)
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(())
}

/// Log a per-schedule registration failure once, naming the schedule.
///
/// Issue #1157, defect 2: the pre-fix reconciler propagated the first error
/// with `?`. A tick raised exactly one error however many schedules were
/// broken, and re-issued the identical failing write every second. Each failing
/// schedule now gets its own WARN, emitted only on an attempt the backoff
/// permitted.
fn warn_registration_failure(kind: &str, name: &str, shard: ShardId, error: &HarvestError) {
    tracing::warn!(
        error = %error,
        schedule_kind = kind,
        schedule_name = name,
        shard_id = shard.as_i32(),
        "harvest: schedule registration failed; backing off this schedule \
         (other schedules are unaffected)"
    );
}

async fn register_schedules_for_shard(
    conn: &mut AsyncPgConnection,
    dags: &DagCatalog,
    router: &ShardRouter,
    shard: ShardId,
    backoff: &ScheduleRegistrationBackoff,
    fence: Option<&str>,
) -> HarvestResult<()> {
    #[cfg(not(feature = "unified-dag-execution"))]
    reject_classic_dags_without_unified_execution(dags)?;
    let now = Timestamp::now();
    for dag in dags.values() {
        if router.pick_for_dag(&dag.name) != shard {
            continue;
        }
        let key = registration_backoff_key("dag", &dag.name, shard);
        if !backoff.should_attempt(&key, now) {
            continue;
        }
        // Collect rather than `?`: one unconvergeable DAG must not prevent
        // every DAG after it in the iteration order from being registered.
        let outcome = register_one_dag_schedule(conn, dag, fence).await;
        record_registration_outcome(backoff, &key, "dag", &dag.name, shard, outcome, now);
    }
    Ok(())
}

/// The backoff key for one schedule on one shard.
///
/// Not part of the stable public API. The format is an internal detail,
/// exposed only so a cross-crate test can look up a schedule in its own
/// registry. `kind` is `"dag"` or `"workflow"`.
#[doc(hidden)]
#[must_use]
pub fn registration_backoff_key(kind: &str, name: &str, shard: ShardId) -> String {
    format!("{}:{kind}:{name}", shard.as_i32())
}

/// What one schedule's registration attempt actually did.
///
/// The `Skipped` case is why this is not a bare `Result`. A process that loses
/// the fleet-wide registration lock did **not** reconcile anything. Treating
/// it as a success calls [`ScheduleRegistrationBackoff::record_success`] and
/// *clears* the schedule's accumulated penalty. The lock exists for a
/// multi-process fleet. There, a permanently-broken schedule then alternates
/// lose-lock (penalty reset) and win-lock (fail, penalty = 1). It never
/// escalates past the first backoff step. The write storm then persists at
/// roughly full rate, spread across processes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RegistrationOutcome {
    /// The row was reconciled, or was already converged. Clears any penalty.
    Settled,
    /// A peer held the registration lock. Leaves any penalty untouched.
    Skipped,
}

/// Fold one attempt's outcome into the backoff registry.
fn record_registration_outcome(
    backoff: &ScheduleRegistrationBackoff,
    key: &str,
    kind: &str,
    name: &str,
    shard: ShardId,
    outcome: HarvestResult<RegistrationOutcome>,
    now: Timestamp,
) {
    match outcome {
        Ok(RegistrationOutcome::Settled) => backoff.record_success(key),
        // Deliberately neither success nor failure: nothing was attempted.
        Ok(RegistrationOutcome::Skipped) => {}
        Err(error) => {
            warn_registration_failure(kind, name, shard, &error);
            backoff.record_failure(key, now);
        }
    }
}

/// Validate + upsert a single classic DAG schedule row on the tick path.
///
/// Issue #1157 (defects 3 + 4): a converged row short-circuits before any
/// transaction or lock. A row that *does* need a write is written under the
/// fleet-wide registration lock. N scheduler processes then perform 1× the
/// write volume rather than N×.
async fn register_one_dag_schedule(
    conn: &mut AsyncPgConnection,
    dag: &RegisteredDag,
    fence: Option<&str>,
) -> HarvestResult<RegistrationOutcome> {
    if let Some(schedule) = &dag.schedule {
        crate::policy::validate_schedule(schedule).map_err(crate::error::HarvestError::Config)?;
    }
    if dag_registration_is_converged(conn, dag).await? {
        return Ok(RegistrationOutcome::Settled);
    }
    // READ COMMITTED is pinned rather than inherited, as in `queue.rs`'s claim
    // transaction. An operator can set REPEATABLE READ on the database or role
    // through `default_transaction_isolation`. Every concurrent row touch (the
    // fire-claim UPDATE, the PATCH route) then becomes a 40001 serialization
    // abort. This path misreads that as a registration failure and backs the
    // healthy schedule off for up to five minutes.
    let mut tx = conn.build_transaction().read_committed();
    Box::pin(tx.run(async |c| {
        if !try_take_registration_lock(c).await? {
            // A peer scheduler process is reconciling right now. Skipping is
            // not a failure -- and, critically, not a success either: see
            // `RegistrationOutcome::Skipped`.
            return Ok(RegistrationOutcome::Skipped);
        }
        // A PATCH replaced the overrides of this pass. The next pass applies them.
        if !overrides_unchanged(c, fence).await? {
            return Ok(RegistrationOutcome::Skipped);
        }
        upsert_schedule(c, dag).await?;
        Ok(RegistrationOutcome::Settled)
    }))
    .await
}

/// Validate + upsert a single workflow schedule row on the tick path.
///
/// See [`register_one_dag_schedule`] for the converged-fast-path / advisory-lock
/// contract (issue #1157).
async fn register_one_workflow_schedule_locked(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
    fence: Option<&str>,
    rows: &mut RegisteredRows<'_>,
) -> HarvestResult<RegistrationOutcome> {
    crate::policy::validate_schedule(&ws.schedule).map_err(crate::error::HarvestError::Config)?;
    if workflow_registration_is_converged(conn, ws, codecs, rows).await? {
        return Ok(RegistrationOutcome::Settled);
    }
    // The write path below can change any row of the pass.
    rows.invalidate();
    // See `register_one_dag_schedule` for why the isolation level is pinned.
    let mut tx = conn.build_transaction().read_committed();
    Box::pin(tx.run(async |c| {
        if !try_take_registration_lock(c).await? || !overrides_unchanged(c, fence).await? {
            return Ok(RegistrationOutcome::Skipped);
        }
        upsert_workflow_schedule(c, ws, codecs).await?;
        Ok(RegistrationOutcome::Settled)
    }))
    .await
}

/// Read-only probe: is this DAG's schedule row already exactly what
/// registration would write? (issue #1157, defect 3.)
///
/// Deliberately conservative. Any shape that is not plain and fully converged
/// returns `false`: a missing row, a foreign holder of the name, any drifted
/// column. That shape falls through to the full reconciling path, so skipping
/// a write never costs self-healing.
async fn dag_registration_is_converged(
    conn: &mut AsyncPgConnection,
    dag: &RegisteredDag,
) -> HarvestResult<bool> {
    use crate::schema::harvest_schedules::dsl;

    let existing = dsl::harvest_schedules
        .filter(dsl::dag_name.eq(&dag.name))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    let Some(existing) = existing else {
        return Ok(false);
    };

    // A legacy workflow-only row for the same name still needs merging.
    let legacy_holder: Option<uuid::Uuid> = dsl::harvest_schedules
        .filter(dsl::workflow_name.eq(&dag.name))
        .filter(dsl::dag_name.is_null())
        .select(dsl::id)
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    if legacy_holder.is_some() {
        return Ok(false);
    }

    Ok(dag_schedule_row_is_converged(
        &existing,
        dag,
        Timestamp::now(),
    ))
}

/// Read-only probe: is this workflow schedule's row already exactly what
/// registration would write? (issue #1157, defect 3.)
///
/// Conservative in the same way as [`dag_registration_is_converged`].
async fn workflow_registration_is_converged(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
    rows: &mut RegisteredRows<'_>,
) -> HarvestResult<bool> {
    let rows = rows.get(conn, ws).await?;
    Ok(converged_workflow_row(rows, ws, codecs, Timestamp::now()).is_some())
}

/// The row registration would land on, when it is already converged
/// (issue #2043).
///
/// The read needs no encode. A caller that finds the row can skip the write
/// and the encode, so an encoder that is down fails no idempotent request.
async fn find_converged_workflow_schedule(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<HarvestSchedule>> {
    let rows = load_registered_rows(conn, &[ws]).await?;
    Ok(converged_workflow_row(&rows, ws, codecs, Timestamp::now()).cloned())
}

/// Read the stored rows that a registration check of `schedules` needs.
///
/// The result holds each row whose `workflow_name` or `dag_name` names one of
/// `schedules`. Each lookup of [`converged_workflow_row`] is keyed by one of
/// those names, so a row outside the result cannot change its answer. One
/// statement serves any number of schedules.
async fn load_registered_rows(
    conn: &mut AsyncPgConnection,
    schedules: &[&WorkflowSchedule],
) -> HarvestResult<Vec<HarvestSchedule>> {
    use crate::schema::harvest_schedules::dsl;

    let workflow_names: Vec<&str> = schedules
        .iter()
        .map(|ws| ws.workflow_name.as_str())
        .collect();
    let dag_names: Vec<&str> = schedules
        .iter()
        .filter_map(|ws| ws.dag_name.as_deref())
        .collect();
    dsl::harvest_schedules
        .filter(
            dsl::workflow_name
                .eq_any(workflow_names)
                .or(dsl::dag_name.eq_any(dag_names)),
        )
        .select(HarvestSchedule::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

/// The row of `rows` that registration of `ws` would land on, when that row
/// is already converged (issue #2043).
///
/// The target row is the row of the DAG of `ws`, or else the row of its
/// workflow name. Any other row that holds the workflow name is a legacy
/// workflow-only row or an issue #1157 squatter. That is reconciliation
/// work, not convergence. `dag_name` and `workflow_name` are each unique, so
/// each lookup finds one row at most.
fn converged_workflow_row<'r>(
    rows: &'r [HarvestSchedule],
    ws: &WorkflowSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
    now: Timestamp,
) -> Option<&'r HarvestSchedule> {
    let holds_name =
        |row: &&HarvestSchedule| row.workflow_name.as_deref() == Some(ws.workflow_name.as_str());
    let existing = ws.dag_name.as_deref().map_or_else(
        || rows.iter().find(holds_name),
        |dag_name| {
            rows.iter()
                .find(|row| row.dag_name.as_deref() == Some(dag_name))
        },
    )?;
    if rows.iter().find(holds_name).map(|row| row.id) != Some(existing.id) {
        return None;
    }
    workflow_schedule_row_is_converged_with(existing, ws, now, |stored| {
        stored_schedule_input_matches(stored, existing.id, &ws.input, codecs)
    })
    .then_some(existing)
}

/// The stored rows of the schedules of one registration pass.
///
/// A converged pass reads them with one statement, not two for each
/// schedule. A write in the pass drops the snapshot for the rest of the
/// pass. Each later check then reads the rows of its own schedule only, so
/// it sees each earlier write. A pass with many writes thus reads each row a
/// bounded number of times, not once for each write.
struct RegisteredRows<'a> {
    schedules: Vec<&'a WorkflowSchedule>,
    snapshot: Snapshot,
}

/// The state of a [`RegisteredRows`].
enum Snapshot {
    /// Nothing is read yet.
    Unread,
    /// The rows of every schedule of the pass, read with one statement.
    Batch(Vec<HarvestSchedule>),
    /// A write happened. Each check reads the rows of its own schedule.
    PerSchedule(Vec<HarvestSchedule>),
}

impl<'a> RegisteredRows<'a> {
    const fn new(schedules: Vec<&'a WorkflowSchedule>) -> Self {
        Self {
            schedules,
            snapshot: Snapshot::Unread,
        }
    }

    /// The rows that the check of `ws` needs.
    async fn get(
        &mut self,
        conn: &mut AsyncPgConnection,
        ws: &WorkflowSchedule,
    ) -> HarvestResult<&[HarvestSchedule]> {
        match self.snapshot {
            Snapshot::Unread => {
                self.snapshot = Snapshot::Batch(load_registered_rows(conn, &self.schedules).await?);
            }
            Snapshot::PerSchedule(_) => {
                self.snapshot = Snapshot::PerSchedule(load_registered_rows(conn, &[ws]).await?);
            }
            Snapshot::Batch(_) => {}
        }
        match &self.snapshot {
            Snapshot::Batch(rows) | Snapshot::PerSchedule(rows) => Ok(rows),
            Snapshot::Unread => Ok(&[]),
        }
    }

    fn invalidate(&mut self) {
        self.snapshot = Snapshot::PerSchedule(Vec::new());
    }
}

/// Upsert the durable schedule rows for the provided workflow schedules.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the schedule rows cannot be read or
/// written.
pub async fn register_workflow_schedules(
    conn: &mut AsyncPgConnection,
    schedules: &[WorkflowSchedule],
) -> HarvestResult<()> {
    register_workflow_schedules_with_codecs(conn, schedules, &crate::store::DEFAULT_PAYLOAD_CODECS)
        .await
}

/// [`register_workflow_schedules`], storing each schedule input through
/// `codecs` (issue #2043).
///
/// # Errors
///
/// As [`register_workflow_schedules`]. Also fails when the input does not
/// encode.
pub async fn register_workflow_schedules_with_codecs(
    conn: &mut AsyncPgConnection,
    schedules: &[WorkflowSchedule],
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    for ws in schedules {
        crate::policy::validate_schedule(&ws.schedule)
            .map_err(crate::error::HarvestError::Config)?;
        upsert_workflow_schedule(conn, ws, codecs).await?;
    }
    Ok(())
}

/// Whether a shard may fire schedules after its registration pass.
///
/// Issue #1157: both firing passes, `tick_workflow_schedules` and
/// `drain_buffered_schedule_runs`, select due rows with *no* target-shard
/// predicate. Each fires whatever is in its own shard's database. That is
/// sound only when the registration pass has collected every row that a
/// routing change stranded on a non-owning shard. If a stale row survives the
/// pass, this shard and the row's new owner both hold a due copy and both fire
/// it. That is the duplicate-run storm this issue reports.
///
/// Not part of the stable public API — exposed only so the integration suite can
/// assert the decision a registration pass reaches.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardFiringDecision {
    /// No uncollected stale rows remain; firing is sound.
    Allowed,
    /// At least one stale row could not be collected. Firing is suppressed for
    /// this shard's tick only — every other shard is unaffected, and the row's
    /// owning shard still fires it exactly once.
    SuppressedUncollectedStaleRows,
}

/// Reconcile this shard's workflow-schedule rows and report whether firing is
/// sound afterwards.
///
/// Not part of the stable public API — exposed only so the integration suite can
/// drive one registration pass directly.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the shard's rows cannot be read.
/// Per-schedule failures are collected rather than propagated; see the body.
#[doc(hidden)]
pub async fn register_workflow_schedules_for_shard(
    conn: &mut AsyncPgConnection,
    schedules: &[WorkflowSchedule],
    router: &ShardRouter,
    shard: ShardId,
    backoff: &ScheduleRegistrationBackoff,
) -> HarvestResult<ShardFiringDecision> {
    register_workflow_schedules_for_shard_with_codecs(
        conn,
        schedules,
        router,
        shard,
        backoff,
        &crate::store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`register_workflow_schedules_for_shard`], storing each input through
/// `codecs` (issue #2043).
///
/// # Errors
///
/// As [`register_workflow_schedules_for_shard`].
#[doc(hidden)]
pub async fn register_workflow_schedules_for_shard_with_codecs(
    conn: &mut AsyncPgConnection,
    schedules: &[WorkflowSchedule],
    router: &ShardRouter,
    shard: ShardId,
    backoff: &ScheduleRegistrationBackoff,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<ShardFiringDecision> {
    register_workflow_schedules_fenced(conn, schedules, router, shard, &[], backoff, codecs, None)
        .await
}

/// [`register_workflow_schedules_for_shard_with_codecs`] under the override
/// fence of one scheduler pass (issue #2386).
///
/// `pool_peers` are the other shards on the pool of `shard` (issue #2405).
#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one input of the pass"
)]
async fn register_workflow_schedules_fenced(
    conn: &mut AsyncPgConnection,
    schedules: &[WorkflowSchedule],
    router: &ShardRouter,
    shard: ShardId,
    pool_peers: &[ShardId],
    backoff: &ScheduleRegistrationBackoff,
    codecs: &crate::payload_codec::PayloadCodecs,
    fence: Option<&str>,
) -> HarvestResult<ShardFiringDecision> {
    let now = Timestamp::now();
    let mut decision = ShardFiringDecision::Allowed;
    let mut rows = RegisteredRows::new(
        schedules
            .iter()
            .filter(|ws| schedule_targets_shard(ws, router, shard))
            .collect(),
    );
    for ws in schedules {
        if schedule_targets_shard(ws, router, shard) {
            let key = registration_backoff_key("workflow", &ws.workflow_name, shard);
            if !backoff.should_attempt(&key, now) {
                continue;
            }
            // Collect rather than `?`. Pre-#1157 the first failing schedule
            // aborted the whole pass. A tick raised exactly one error however
            // many schedules were broken. No schedule after it in iteration
            // order was registered at all. A failed *upsert* costs a missed fire
            // on the owning shard, never a duplicate. The row's previous owner
            // still collects its stale copy. So the upsert is backed off and
            // the pass keeps going.
            let outcome =
                register_one_workflow_schedule_locked(conn, ws, codecs, fence, &mut rows).await;
            record_registration_outcome(
                backoff,
                &key,
                "workflow",
                &ws.workflow_name,
                shard,
                outcome,
                now,
            );
        } else if ws.dag_name.is_some() && !pool_peer_owns(ws, router, pool_peers) {
            // Deliberately *not* backoff-gated, unlike the upsert above, and
            // not collected into one either. A failed collection leaves a due
            // row on a shard that no longer owns it. Unlike a failed upsert, it
            // costs a duplicate run rather than a missed one. Firing must stand
            // down until it succeeds.
            //
            // Backing it off defeats that. A skipped attempt never fails, so
            // the shard reads as clean and resumes firing the stale row for the
            // whole backoff window. The probe inside makes the converged case a
            // single cheap indexed read. Re-attempting every tick costs nothing
            // until something is wrong.
            // The collection can delete a row, so a later check reads again.
            rows.invalidate();
            if let Err(error) = collect_stale_dag_workflow_schedule(conn, ws).await {
                warn_registration_failure("workflow-cleanup", &ws.workflow_name, shard, &error);
                decision = ShardFiringDecision::SuppressedUncollectedStaleRows;
            }
        }
    }
    Ok(decision)
}

/// Whether a shard on the same pool owns `schedule` (issue #2405).
///
/// Shards on one pool share one `harvest_schedules` table. The row of the
/// owner is then also in this shard's table. It is not stale, so this shard
/// must not delete it. Otherwise the row is gone at the end of the pass, or
/// the owner inserts it again on each tick with a new `next_run_at`. The
/// firing pass of this shard skips the row too. See [`peer_owned_dags`].
fn pool_peer_owns(
    schedule: &WorkflowSchedule,
    router: &ShardRouter,
    pool_peers: &[ShardId],
) -> bool {
    pool_peers
        .iter()
        .any(|&peer| schedule_targets_shard(schedule, router, peer))
}

/// The DAGs that a pool peer owns and `shard` does not (issue #2405).
///
/// Their rows are in the shared table of `shard`. The firing pass of `shard`
/// skips them, so the owner fires each one with its own shard id.
///
/// The catalog is also read. A DAG with no schedule can still have a due row
/// until its owner registers it again.
fn peer_owned_dags(
    schedules: &[WorkflowSchedule],
    dags: &DagCatalog,
    router: &ShardRouter,
    shard: ShardId,
    pool_peers: &[ShardId],
) -> BTreeSet<String> {
    let from_schedules = schedules
        .iter()
        .filter(|ws| {
            !schedule_targets_shard(ws, router, shard) && pool_peer_owns(ws, router, pool_peers)
        })
        .filter_map(|ws| ws.dag_name.clone());
    let from_catalog = dags
        .keys()
        .filter(|name| {
            let owner = router.pick_for_dag(name);
            owner != shard && pool_peers.contains(&owner)
        })
        .cloned();
    from_schedules.chain(from_catalog).collect()
}

/// Whether the firing pass skips a row of `dag_name` (issue #2405).
fn fired_by_a_peer(dag_name: Option<&String>, peer_dags: &BTreeSet<String>) -> bool {
    dag_name.is_some_and(|name| peer_dags.contains(name))
}

/// The other shards on the pool of `shard` (issue #2405).
fn pool_peers(pool: &ShardedDbPool, shard: ShardId) -> Vec<ShardId> {
    pool.shard_ids()
        .into_iter()
        .filter(|&peer| peer != shard && pool.same_physical_pool(peer, shard))
        .collect()
}

/// The rows a non-owning shard considers stale for `ws`.
///
/// Single-sourced so the convergence probe and the `DELETE` cannot drift. A
/// probe narrower than the delete leaves stale rows uncollected. A wider one
/// takes the registration lock for a delete that removes nothing.
///
/// `SqlType` is `Nullable<Bool>` because both columns are nullable. Postgres
/// treats a `NULL` predicate as false in a `WHERE` clause. This alias keeps
/// those pre-existing inline semantics.
type StaleDagRowFilter<'a> = Box<
    dyn diesel::BoxableExpression<
            crate::schema::harvest_schedules::table,
            diesel::pg::Pg,
            SqlType = diesel::sql_types::Nullable<diesel::sql_types::Bool>,
        > + 'a,
>;

fn stale_dag_row_filter<'a>(workflow_name: &'a str, dag_name: &'a str) -> StaleDagRowFilter<'a> {
    use crate::schema::harvest_schedules::dsl;

    Box::new(
        dsl::workflow_name
            .eq(workflow_name)
            .or(dsl::workflow_name.is_null())
            .and(dsl::dag_name.eq(dag_name).or(dsl::dag_name.is_null())),
    )
}

/// Does this shard actually hold a stale row for `ws`?
///
/// The convergence probe for the non-owning-shard cleanup path (issue #1157,
/// defect 3). Without it the tick issued an unconditional `DELETE` once per
/// second per DAG on **every** non-owning shard, forever. That is the storm of
/// replica-scaled write statements and table locks on a converged fleet that
/// this change removes.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the probe cannot be executed.
async fn stale_dag_rows_exist(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
) -> HarvestResult<bool> {
    use crate::schema::harvest_schedules::dsl;

    let Some(dag_name) = ws.dag_name.as_deref() else {
        return Ok(false);
    };

    let stale: i64 = dsl::harvest_schedules
        .filter(stale_dag_row_filter(&ws.workflow_name, dag_name))
        .count()
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(stale > 0)
}

/// Drop this shard's stale rows for `ws`. Returns whether a `DELETE` was issued.
///
/// The probe is the write-volume fix (issue #1157, defect 3). A converged
/// shard performs one cheap `SELECT` instead of a `DELETE` statement and its
/// table lock, once per second per DAG, forever.
///
/// **Deliberately *not* behind the fleet-wide registration lock**, unlike its
/// upsert sibling. The asymmetry is load-bearing.
/// The lock stops N replicas issuing N copies of the *same converging write*.
/// Skipping is safe there because the peer holding the lock writes that very
/// row. Here it is not. A peer holds the lock while it reconciles its *own*
/// schedules, so a skip means **nobody** collects the row this tick.
/// `tick_once_sharded` then runs `tick_workflow_schedules` against the same
/// shard in the same pass, and that due query has no target-shard filter. A
/// surviving stale row then claims and fires on the shard that no longer owns
/// the schedule. It duplicates the execution the owning shard creates. So a
/// deferred delete is a correctness bug, and a deferred upsert is not.
///
/// Dropping the lock loses nothing. A duplicate `DELETE` is idempotent. With
/// the probe, a converged shard issues none at all, so the steady-state write
/// volume is zero either way. The only cost: the first tick after a routing
/// change can issue the delete once per replica assigned to the shard. That
/// happens once, not once per second.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the probe or the delete fails.
#[doc(hidden)]
pub async fn collect_stale_dag_workflow_schedule(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
) -> HarvestResult<bool> {
    if !stale_dag_rows_exist(conn, ws).await? {
        return Ok(false);
    }
    delete_stale_dag_workflow_schedule(conn, ws).await?;
    Ok(true)
}

async fn delete_stale_dag_workflow_schedule(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
) -> HarvestResult<()> {
    use crate::schema::harvest_schedules::dsl;

    let Some(dag_name) = ws.dag_name.as_deref() else {
        return Ok(());
    };

    diesel::delete(
        dsl::harvest_schedules.filter(stale_dag_row_filter(&ws.workflow_name, dag_name)),
    )
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;
    Ok(())
}

fn workflow_schedule_shard(schedule: &WorkflowSchedule, router: &ShardRouter) -> ShardId {
    schedule.dag_name.as_deref().map_or_else(
        || router.default_shard(),
        |dag_name| router.pick_for_dag(dag_name),
    )
}

/// Decide whether `schedule` should be registered (upserted) on `shard`
/// (issue #796).
///
/// Default (`all_writable_shards == false`): the schedule owns exactly one
/// shard. That is [`router.default_shard()`](ShardRouter::default_shard) for a
/// non-DAG schedule, and its rendezvous shard for a DAG. This returns `true`
/// only for that shard, **byte-identical** to the pre-#796
/// `workflow_schedule_shard(..) == shard` gate.
///
/// Opt-in (`all_writable_shards == true`): the schedule is registered on
/// **every writable shard**. A single dead/write-blocked shard then surfaces
/// as a failing/stale probe for that shard. That is the synthetic liveness
/// canary's per-writable-shard coverage (AC4). Distinct from the #512 replay
/// canary.
fn schedule_targets_shard(
    schedule: &WorkflowSchedule,
    router: &ShardRouter,
    shard: ShardId,
) -> bool {
    if schedule.all_writable_shards {
        router.writable_shards().contains(&shard)
    } else {
        workflow_schedule_shard(schedule, router) == shard
    }
}

/// Decide whether a scheduled fire mints a **shard-encoded** id (issue #796).
///
/// The alternative is the default [`ExecutionId::new`], which resolves to the
/// router's default shard. The encoded one is [`ExecutionId::new_for_shard`].
///
/// The fire path sees only the persisted `harvest_schedules` row. That row
/// carries no `all_writable_shards` flag, which is a registration-time signal.
/// Issue #796 ships **no migration**. So a per-writable-shard schedule's fire
/// is recognised the same two ways the row can be:
///
/// - `is_dag` — a DAG schedule already encodes its shard (unchanged, pre-#796).
/// - [`canary::is_canary_workflow`](crate::canary::is_canary_workflow) — the
///   built-in synthetic liveness canary is registered on every writable shard.
///   Each shard's fire must land an execution ON that shard, so a
///   dead/write-blocked shard surfaces as a failing/stale probe for it (AC4).
///
/// Every other schedule keeps minting `ExecutionId::new()` (UNENCODED → default
/// shard), byte-identical to pre-#796 behaviour. A general (non-canary)
/// `all_writable_shards` schedule needs a persisted marker (a future migration)
/// for its fire to encode the shard. The canary works today because its
/// reserved name is recognised. Distinct from the #512 replay canary.
fn scheduled_fire_encodes_shard(wf_name: &str, is_dag: bool) -> bool {
    is_dag || crate::canary::is_canary_workflow(wf_name)
}

/// Mint the `ExecutionId` for one scheduled fire on `current_shard`.
///
/// The **single** decision point for whether a fire's execution id encodes its
/// home shard (issue #961, AC4). The main dispatch loop and the
/// buffered-overlap drain (`drain_claimed_buffered_schedule`) both call this.
/// Thus the two cannot drift.
///
/// They drifted before. The drain gated on `schedule.dag_name.is_some()` alone.
/// A **canary** schedule is a non-DAG whose fire must land ON the shard it
/// probes. The drain put its buffered slot on the *default* shard instead.
/// That silently un-pinned the shard-coverage signal.
fn scheduled_fire_exec_id(wf_name: &str, is_dag: bool, current_shard: ShardId) -> ExecutionId {
    if scheduled_fire_encodes_shard(wf_name, is_dag) {
        ExecutionId::new_for_shard(current_shard)
    } else {
        ExecutionId::new()
    }
}

/// Run one scheduler tick: dispatch due workflow-schedule runs.
///
/// The `_dags` parameter is retained for API compatibility.
/// `unified-dag-execution` is the default, so all DAGs are registered as
/// workflow schedules and `_dags` is always an empty catalog.
///
/// # Errors
///
/// Returns [`HarvestError`] if Postgres cannot be reached.
pub async fn tick_once(
    pool: DbPool,
    registry: Arc<HandlerRegistry>,
    dags: Arc<DagCatalog>,
    workflow_schedules: Arc<Vec<WorkflowSchedule>>,
    monitor: SchedulerMonitor,
) -> HarvestResult<()> {
    tick_once_sharded(
        ShardedDbPool::single(pool),
        ShardRouter::single(),
        registry,
        dags,
        workflow_schedules,
        monitor,
    )
    .await
}

/// Run one scheduler tick across every configured shard.
///
/// Classic DAG schedules are registered only on their owning DAG shard.
/// Unified DAG workflow schedules follow the same DAG shard so automatic runs
/// remain visible to the DAG APIs and carry an encoded shard id.
///
/// # Errors
///
/// Returns [`HarvestError`] if a shard connection cannot be acquired, or if
/// firing a due schedule fails.
///
/// **A per-schedule registration failure is NOT returned** (changed in #1157).
/// One unconvergeable schedule used to abort the whole pass with `?`. That
/// hid every other schedule's registration and re-issued the identical
/// failing write every tick. Such a failure is now logged at `WARN` naming the
/// schedule and backed off per-schedule. The tick still reports `Ok`. Drive
/// alerting off those logs rather than off this return value.
pub async fn tick_once_sharded(
    pool: ShardedDbPool,
    router: ShardRouter,
    registry: Arc<HandlerRegistry>,
    dags: Arc<DagCatalog>,
    workflow_schedules: Arc<Vec<WorkflowSchedule>>,
    monitor: SchedulerMonitor,
) -> HarvestResult<()> {
    // A fresh backoff registry: one-shot callers get the pre-#1157 "always
    // attempt" behaviour. The long-running loop passes its own instance so the
    // per-schedule penalty spans ticks.
    tick_once_sharded_with_backoff(
        pool,
        router,
        registry,
        dags,
        workflow_schedules,
        monitor,
        &ScheduleRegistrationBackoff::new(),
    )
    .await
}

/// The fence a scheduler shard pass holds (issue #1823).
#[cfg(feature = "db")]
type PassFence = Vec<crate::replication::FencePassGuard>;
#[cfg(not(feature = "db"))]
type PassFence = ();

/// Run one shard pass under its fence barrier (issue #1823), or `None` when
/// the barrier is lost first. The pass then stops before its next write.
/// The guard already logged the lost session. The pool discards a
/// connection that the pass left in a transaction, so the server rolls the
/// transaction back.
#[cfg(feature = "db")]
async fn under_pass_fence<T>(
    fence: &PassFence,
    pass: impl std::future::Future<Output = T>,
) -> Option<T> {
    crate::replication::run_fenced_pass(fence, pass).await.ok()
}
#[cfg(not(feature = "db"))]
async fn under_pass_fence<T>(
    _fence: &PassFence,
    pass: impl std::future::Future<Output = T>,
) -> Option<T> {
    Some(pass.await)
}

/// The fence key of one scheduler shard pass (issue #1823). A single pool
/// names its shard through the default pin.
const fn scheduler_fence_key(shard: ShardId, single_pool: bool) -> ShardId {
    if single_pool {
        ShardId::UNENCODED
    } else {
        shard
    }
}

/// Open the fence for one scheduler shard pass, or `None` to skip the shard
/// (issue #1823).
///
/// A single pool names its shard through the default pin. A held shard may
/// be an unpromoted standby, so it is skipped. A fenced shard belongs to
/// another region, so it is skipped and logged. Otherwise the returned
/// guard holds a commit-order barrier until the pass ends: a bump cannot
/// commit while the pass writes. See [`crate::replication::FencePassGuard`].
async fn scheduler_fence(pool: &DbPool, shard: ShardId, single_pool: bool) -> Option<PassFence> {
    let fence_key = scheduler_fence_key(shard, single_pool);
    if crate::replication::shard_writes_held(Some(fence_key)) {
        return None;
    }
    #[cfg(feature = "db")]
    {
        // The firing pass is not filtered by shard, so the pass guards every
        // pinned shard colocated on this database too.
        match crate::replication::begin_fenced_group(pool, fence_key).await {
            Ok(guards) => Some(guards),
            Err(error) => {
                tracing::error!(
                    shard_id = shard.as_i32(),
                    error = %error,
                    "scheduler skips a fenced shard; restart this process against the region \
                     that holds authority"
                );
                None
            }
        }
    }
    #[cfg(not(feature = "db"))]
    {
        let _ = pool;
        Some(())
    }
}

/// [`tick_once_sharded`], with a caller-owned per-schedule registration backoff
/// (issue #1157, defect 2).
///
/// Not part of the stable public API — exposed only so the long-running loop
/// and a cross-crate test can carry a registry across ticks. Use
/// [`tick_once_sharded`].
///
/// # Errors
///
/// Same contract as [`tick_once_sharded`]: a shard connection or a due-schedule
/// fire can fail; a per-schedule *registration* failure is logged and backed
/// off, not returned.
#[doc(hidden)]
pub async fn tick_once_sharded_with_backoff(
    pool: ShardedDbPool,
    router: ShardRouter,
    registry: Arc<HandlerRegistry>,
    dags: Arc<DagCatalog>,
    workflow_schedules: Arc<Vec<WorkflowSchedule>>,
    monitor: SchedulerMonitor,
    backoff: &ScheduleRegistrationBackoff,
) -> HarvestResult<()> {
    #[cfg(not(feature = "unified-dag-execution"))]
    reject_classic_dags_without_unified_execution(dags.as_ref())?;

    let total = dags.len() + workflow_schedules.len();
    monitor.mark_tick(total);

    let metrics = Arc::clone(&registry.telemetry().metrics);

    // issue #377: load active gates ONCE from the central gate store (default
    // pool) before iterating shards. `harvest_admission_gates` is a
    // single-shard table stored on the default shard; reading it through a
    // per-shard connection would find an empty table on every shard 1+.
    // Fail-closed on error: skip the entire tick so gates are never bypassed
    // by a DB hiccup.
    #[cfg(feature = "db")]
    let active_gates: Vec<crate::admission_gate::AdmissionGate> = {
        match pool.pool_for_execution(ExecutionId::new()).get().await {
            Ok(mut gate_conn) => {
                // Issue #2387: run-default overrides live on the same shard.
                // A failed refresh keeps the last snapshot, so it does not skip the tick.
                if let Err(e) = registry
                    .run_defaults()
                    .refresh_if_stale(&mut gate_conn)
                    .await
                {
                    tracing::warn!(
                        error = %e,
                        "harvest: could not refresh run-default overrides; \
                         keeping the last snapshot"
                    );
                }
                match crate::admission_gate::db::load_active_gates(&mut gate_conn).await {
                    Ok(gates) => gates,
                    Err(e) => {
                        tracing::warn!(
                            error = %e,
                            "harvest: could not load admission gates; \
                             skipping scheduler tick (fail-closed)"
                        );
                        return Ok(());
                    }
                }
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "harvest: could not acquire gate-store connection; \
                     skipping scheduler tick (fail-closed)"
                );
                return Ok(());
            }
        }
    };
    // When the `db` feature is absent the gate table does not exist; use an
    // empty slice so the downstream functions compile without gates.
    #[cfg(not(feature = "db"))]
    let active_gates: Vec<crate::admission_gate::AdmissionGate> = Vec::new();

    let single_pool = pool.len() == 1;
    for (shard, shard_pool) in pool.iter_shards() {
        // Issue #1823: a held shard is skipped before it takes a connection.
        // It can be an unreachable standby, so a checkout could wait on it.
        if crate::replication::shard_writes_held(Some(scheduler_fence_key(shard, single_pool))) {
            continue;
        }
        let mut conn = crate::replication::fenced_checkout(shard_pool)
            .await
            .map_err(|error| HarvestError::Database(error.to_string()))?;
        // Held until this shard's pass ends. See `scheduler_fence`. It opens
        // only after the checkout, so pool pressure cannot block a bump.
        let Some(fence) = scheduler_fence(shard_pool, shard, single_pool).await else {
            continue;
        };
        let peers = pool_peers(&pool, shard);

        // The whole pass runs under the barrier. A lost barrier stops it.
        let pass = async {
            // Issue #1823: the connection predates the pass, so it joins it.
            // A lost guard then ends its backend.
            #[cfg(feature = "db")]
            let _member = crate::replication::join_fenced_pass(shard_pool, &mut conn).await;
            let pass = register_shard_pass(
                &mut conn,
                shard,
                &peers,
                dags.as_ref(),
                workflow_schedules.as_ref(),
                &router,
                backoff,
                registry.as_ref(),
            )
            .await?;
            if let Some(dags) = pass.dags {
                fire_shard_schedules(
                    &mut conn,
                    shard,
                    dags.as_ref(),
                    &pass.peer_dags,
                    registry.as_ref(),
                    &metrics,
                    &active_gates,
                )
                .await;
            }
            Ok::<Vec<String>, HarvestError>(pass.misplaced)
        };
        // Boxed: the pass is large, and inline it would bloat this future.
        let misplaced = match under_pass_fence(&fence, Box::pin(pass)).await {
            Some(result) => result?,
            None => Vec::new(),
        };
        // The move checks out a connection to another shard, then fences
        // both shards itself. The barrier drops first. So a wait on that pool
        // cannot hold off a bump, and the move never opens a guard while it
        // holds one.
        #[cfg(feature = "db")]
        drop(fence);
        if !single_pool {
            let source = (shard, shard_pool);
            carry_misplaced_overrides(&mut conn, source, &misplaced, &pool, &router).await;
        }
    }

    Ok(())
}

/// The result of [`register_shard_pass`].
struct ShardPass<'a> {
    /// The effective DAG catalog for the firing pass. `None` when the shard
    /// must not fire this tick.
    dags: Option<std::borrow::Cow<'a, DagCatalog>>,
    /// The DAG overrides that this shard holds for another shard (issue #2389).
    misplaced: Vec<String>,
    /// The DAGs that a pool peer fires (issue #2405).
    peer_dags: BTreeSet<String>,
}

impl ShardPass<'_> {
    const fn skipped() -> Self {
        Self {
            dags: None,
            misplaced: Vec::new(),
            peer_dags: BTreeSet::new(),
        }
    }
}

/// Move each DAG override that this shard holds for another shard to its new
/// owner (issue #2389). A floor of such a DAG moves too, also with no row
/// (issue #2602).
///
/// A routing change moves a DAG's schedule row to a new shard. Its override
/// must move too, or the new owner reconciles the row to the code value. The
/// move runs after this shard's pass, so an owner later in shard order
/// applies the override in the same tick. An owner earlier in shard order
/// applies it on the next tick.
///
/// `source` is this shard and its pool, and `conn` is a connection of that
/// pool. The DAGs move in one group per owner. Each group runs under the DR
/// fence of both shards. See [`carry_to_owner`]. A group whose pass stops
/// ends the backend of `conn`, so the remaining groups wait for the next
/// tick. A lock wait that times out stops its group too.
///
/// A failure is logged, and the next tick retries the move. Two shards of one
/// pool share one table, so nothing moves between them.
async fn carry_misplaced_overrides(
    conn: &mut AsyncPgConnection,
    source: (ShardId, &DbPool),
    misplaced: &[String],
    pool: &ShardedDbPool,
    router: &ShardRouter,
) {
    let (shard, _) = source;
    // Issue #2602: a floor moves to the owner too, also with no row.
    let mut names: BTreeSet<String> = misplaced.iter().cloned().collect();
    match crate::schedule_override::dag_floor_names(conn).await {
        Ok(floors) => names.extend(
            floors
                .into_iter()
                .filter(|dag_name| router.pick_for_dag(dag_name) != shard),
        ),
        Err(error) => tracing::warn!(
            error = %error,
            shard_id = shard.as_i32(),
            "harvest: could not read the override floors; the next tick retries"
        ),
    }
    let mut by_owner: BTreeMap<ShardId, Vec<&str>> = BTreeMap::new();
    for dag_name in &names {
        by_owner
            .entry(router.pick_for_dag(dag_name))
            .or_default()
            .push(dag_name);
    }
    for (owner, dag_names) in by_owner {
        if pool.same_physical_pool(shard, owner)
            || crate::replication::shard_writes_held(Some(owner))
        {
            continue;
        }
        let Some(owner_pool) = pool.exact_pool_for(owner) else {
            continue;
        };
        if !carry_to_owner(conn, source, (owner, owner_pool), &dag_names).await {
            break;
        }
    }
}

/// Move the overrides of `dag_names` from `source` to `owner`, under the DR
/// fence of both shards.
///
/// Both connections come first: `conn` is already held, and the function
/// then checks out the owner connection. Then one operation opens the guards of
/// both shards. So a wait on a pool never holds off a bump. A fenced or held
/// shard skips the group, and the next tick tries again.
///
/// Both connections join the pass. A lost guard then ends their backends, so
/// a statement in flight cannot commit after a bump. Each carry transaction
/// also asserts the fence of its own shard.
///
/// Returns `false` when the pass stopped. `conn` then has no live backend,
/// so the caller must not use it again.
async fn carry_to_owner(
    conn: &mut AsyncPgConnection,
    source: (ShardId, &DbPool),
    owner: (ShardId, &DbPool),
    dag_names: &[&str],
) -> bool {
    let ((from_shard, from_pool), (to_shard, to_pool)) = (source, owner);
    let mut to = match crate::replication::fenced_checkout(to_pool).await {
        Ok(to) => to,
        Err(error) => {
            warn_carry_skipped(from_shard, to_shard, &error);
            return true;
        }
    };
    let fence = match crate::replication::begin_fenced_groups(&[
        (from_pool, from_shard),
        (to_pool, to_shard),
    ])
    .await
    {
        Ok(guards) => guards,
        Err(error) => {
            warn_carry_skipped(from_shard, to_shard, &error);
            return true;
        }
    };
    let pass = async {
        let _from = crate::replication::join_fenced_pass(from_pool, conn).await;
        let _to = crate::replication::join_fenced_pass(to_pool, &mut to).await;
        for dag_name in dag_names {
            let moved = crate::schedule_override::carry_dag_override(
                conn, &mut to, from_shard, to_shard, dag_name,
            )
            .await;
            // A lock wait that timed out stops the group. So the guards hold
            // off a bump for one carry at most.
            let timed_out = matches!(
                &moved,
                Err(error) if crate::partition::is_lock_timeout(&error.to_string())
            );
            log_carry(dag_name, from_shard, to_shard, moved);
            if timed_out {
                break;
            }
        }
    };
    match crate::replication::run_fenced_pass(&fence, Box::pin(pass)).await {
        Ok(()) => true,
        Err(error) => {
            warn_carry_skipped(from_shard, to_shard, &error);
            false
        }
    }
}

/// Log the result of the move of one DAG override.
fn log_carry(dag_name: &str, from_shard: ShardId, to_shard: ShardId, moved: HarvestResult<bool>) {
    match moved {
        Ok(true) => tracing::info!(
            dag_name,
            from_shard = from_shard.as_i32(),
            to_shard = to_shard.as_i32(),
            "harvest: moved a DAG schedule override to the shard that now owns the DAG"
        ),
        Ok(false) => {}
        Err(error) => tracing::warn!(
            error = %error,
            dag_name,
            from_shard = from_shard.as_i32(),
            to_shard = to_shard.as_i32(),
            "harvest: could not move a DAG schedule override to its new shard; \
             the next tick retries"
        ),
    }
}

/// Log a group of override moves that did not run or did not finish.
fn warn_carry_skipped(from_shard: ShardId, to_shard: ShardId, error: &HarvestError) {
    tracing::warn!(
        error = %error,
        from_shard = from_shard.as_i32(),
        to_shard = to_shard.as_i32(),
        "harvest: DAG schedule overrides did not move to their new shard; \
         the next tick retries"
    );
}

/// Register the schedules of one shard for one pass.
///
/// `pool_peers` are the other shards on the pool of `shard` (issue #2405).
#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one input of the pass"
)]
async fn register_shard_pass<'a>(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    pool_peers: &[ShardId],
    dags: &'a DagCatalog,
    workflow_schedules: &[WorkflowSchedule],
    router: &ShardRouter,
    backoff: &ScheduleRegistrationBackoff,
    registry: &HandlerRegistry,
) -> HarvestResult<ShardPass<'a>> {
    // Issue #1157: on a converged shard this pass is read-only. It takes no
    // transaction, no advisory lock and no UPDATE. Only a schedule that needs
    // a write opens a transaction and contends for the registration lock.
    // A per-schedule failure is collected and backed off. It does not abort
    // the rest of the pass.
    // Issue #2385: operator overrides win over code. Both registration
    // passes and the firing pass read the same effective values, or the
    // two registration passes would rewrite the same DAG row each tick.
    let Some((overrides, override_fence)) =
        load_shard_overrides(conn, shard, registry.payload_codecs()).await
    else {
        return Ok(ShardPass::skipped());
    };
    let misplaced = overrides
        .dag_names()
        .filter(|dag_name| router.pick_for_dag(dag_name) != shard)
        .map(str::to_owned)
        .collect();
    // `apply_to_workflow_schedules` reads the code catalog, so it runs
    // before the catalog is shadowed.
    let workflow_schedules = overrides.apply_to_workflow_schedules(workflow_schedules, dags);
    let dags = overrides.apply_to_catalog(dags);
    let fence = Some(override_fence.as_str());
    register_schedules_for_shard(conn, dags.as_ref(), router, shard, backoff, fence).await?;
    let firing = register_workflow_schedules_fenced(
        conn,
        workflow_schedules.as_ref(),
        router,
        shard,
        pool_peers,
        backoff,
        registry.payload_codecs(),
        fence,
    )
    .await?;

    // Issue #1157: neither firing pass below filters by target shard. A stale
    // row this pass could not collect fires here *and* on its new owner.
    // Stand this shard down for the tick rather than duplicate the run. The
    // owning shard still fires it exactly once. The next tick re-attempts the
    // collection.
    if firing == ShardFiringDecision::SuppressedUncollectedStaleRows {
        tracing::warn!(
            shard_id = shard.as_i32(),
            "harvest: suppressing schedule firing on this shard for this tick; \
             stale schedule rows left behind by a routing change could not be \
             collected, and firing them here would duplicate the owning shard's run"
        );
        return Ok(ShardPass {
            dags: None,
            misplaced,
            peer_dags: BTreeSet::new(),
        });
    }
    let peer_dags = peer_owned_dags(
        workflow_schedules.as_ref(),
        dags.as_ref(),
        router,
        shard,
        pool_peers,
    );
    Ok(ShardPass {
        dags: Some(dags),
        misplaced,
        peer_dags,
    })
}

/// Load the operator overrides of one shard for a scheduler pass (issue #2385).
///
/// Returns `None` when the overrides cannot be read, and the pass then skips
/// the shard. Registration with code values would undo every override for one
/// tick. Each undo recomputes `next_run_at`, so the schedule would move twice.
async fn load_shard_overrides(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> Option<(crate::schedule_override::ScheduleOverrides, String)> {
    // The fingerprint is read first. A write between the two reads then only
    // makes the snapshot newer than its fence, and the pass skips its writes.
    let loaded = match crate::schedule_override::override_fingerprint(conn).await {
        Ok(fence) => crate::schedule_override::load_overrides(conn, codecs)
            .await
            .map(|overrides| (overrides, fence)),
        Err(error) => Err(error),
    };
    match loaded {
        Ok(loaded) => {
            // No payload text: the name and the shard only.
            for workflow_name in loaded.0.unreadable_inputs() {
                tracing::warn!(
                    shard_id = shard.as_i32(),
                    workflow_name,
                    "harvest: a schedule override input does not decode; this pass leaves \
                     that schedule as it is. Restore the codec key or clear the override"
                );
            }
            Some(loaded)
        }
        Err(error) => {
            tracing::warn!(
                error = %error,
                shard_id = shard.as_i32(),
                "harvest: could not read schedule overrides; skipping this shard's \
                 scheduler pass (fail-closed)"
            );
            None
        }
    }
}

/// Fire one shard's due schedules: drain buffered slots, then tick.
///
/// Each step logs its own error, so one failure does not stop the other.
async fn fire_shard_schedules(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    dags: &DagCatalog,
    peer_dags: &BTreeSet<String>,
    registry: &HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    active_gates: &[crate::admission_gate::AdmissionGate],
) {
    // Drain buffered slots BEFORE newly-due firings. Capacity freed by a
    // just-completed run then goes to the oldest pending slot, not to the
    // freshest next_run_at firing.
    #[cfg(feature = "db")]
    if let Err(error) = drain_buffered_schedule_runs(
        conn,
        shard,
        dags,
        peer_dags,
        registry,
        metrics,
        active_gates,
    )
    .await
    {
        tracing::warn!(
            error = %error,
            shard_id = shard.as_i32(),
            "harvest: buffered schedule drain error"
        );
    }

    if let Err(error) = tick_workflow_schedules(
        conn,
        shard,
        dags,
        peer_dags,
        registry,
        metrics,
        active_gates,
    )
    .await
    {
        tracing::warn!(
            error = %error,
            shard_id = shard.as_i32(),
            "harvest workflow-schedule tick error"
        );
    }
}

/// Trigger a DAG run as a workflow execution (issue #256 Step 5).
///
/// All DAGs run on the unified workflow execution path. This starts a workflow
/// execution for the named DAG using `start_or_load_workflow_execution`.
///
/// # Errors
///
/// Returns [`HarvestError`] if the DB pool is exhausted or the workflow start
/// transaction fails.
#[allow(clippy::too_many_arguments)]
// Issue #617 added three chain-cap fields to the StartWorkflowParams literal here.
#[allow(clippy::too_many_lines)]
pub async fn trigger_unified_dag(
    pool: DbPool,
    dag_name: &str,
    run_conf: Option<Value>,
    shard: crate::types::ShardId,
    default_queue: &str,
    owner: Option<&str>,
    runbook_url: Option<&str>,
    severity: Option<&str>,
    // Issue #743 (PR #1141): a manual/MCP trigger threads the DAG's declared
    // `execution_timeout`/`sla` and the fleet-wide
    // `max_workflow_execution_timeout` ceiling. It does so the SAME way as the
    // scheduler tick's main dispatch path. Both resolve from the DAG's own
    // shadow `WorkflowInfo`. `DagInfo::as_workflow_info()` registers it under
    // `dag_name` in `registry.workflows`.
    registry: &crate::worker::HandlerRegistry,
    // Workflow-start provenance for this DAG run (issue #740). The caller
    // decides: a manual HTTP/UI trigger passes `Schedule`, a scheduler tick
    // `Schedule`, a backfill `Backfill`. `started_by` carries the operator
    // actor when the trigger is human-initiated.
    start_source: crate::types::StartSource,
    started_by: Option<&str>,
) -> HarvestResult<StartedWorkflowExecution> {
    use diesel_async::AsyncConnection;

    let mut db = crate::replication::fenced_checkout(&pool)
        .await
        .map_err(|error| HarvestError::Database(error.to_string()))?;

    let exec_id = ExecutionId::new_for_shard(shard);
    // Use the exec_id UUID as the deduplication key so back-to-back manual
    // triggers always produce distinct workflow IDs regardless of clock resolution.
    let workflow_id = format!("{dag_name}-{exec_id}");

    // Resolve the DAG schedule row by its DAG marker first. Some upgrade paths
    // can still have workflow-only rows, so use those as a fallback until
    // registration merges them.
    //
    // The pause and `max_active_runs` checks and the start run in one
    // transaction, under a lock on the schedule rows. Two concurrent manual
    // triggers once read the same count, and both started, so the DAG ran
    // over its limit. The lock makes the second trigger count the first run.
    let (collected, hints) = Box::pin(crate::dispatch::buffered(Box::pin(db.transaction::<_, HarvestError, _>(async |conn| {
    let schedule = {
        use crate::schema::harvest_schedules::dsl;
        let rows = dsl::harvest_schedules
            .filter(
                dsl::dag_name
                    .eq(dag_name)
                    .or(dsl::workflow_name.eq(dag_name)),
            )
            .order(dsl::id)
            .select(HarvestSchedule::as_select())
            .for_update()
            .load::<HarvestSchedule>(conn)
            .await
            .map_err(crate::error::database_error)?;
        rows.iter()
            .find(|row| row.dag_name.as_deref() == Some(dag_name))
            .cloned()
            .or_else(|| rows.into_iter().next())
    };

    if let Some(schedule) = schedule.as_ref() {
        if schedule.is_paused {
            return Err(HarvestError::UpdateRejected {
                reason: format!(
                    "DAG '{dag_name}' is paused; manual trigger is deferred until the schedule is resumed"
                ),
            });
        }

        // Tick-exact basis (issue #1160): this also counts a cross-type
        // continue-as-new successor of this schedule. A manual trigger must not
        // double-dispatch a schedule whose active run changed type mid-chain.
        // `AllowAll` ignores `max_active_runs` here too (issue #1985). It skips
        // the count, so a failed count query cannot block its trigger.
        let allow_all =
            OverlapPolicy::from_db(&schedule.overlap_policy) == OverlapPolicy::AllowAll;
        if !allow_all {
            let running: i64 = schedule_running_basis(conn, dag_name, schedule.id).await?;
            if running >= i64::from(schedule.max_active_runs) {
                return Err(HarvestError::UpdateRejected {
                    reason: format!(
                        "DAG '{dag_name}' max_active_runs reached ({running}/{}); manual trigger is deferred",
                        schedule.max_active_runs
                    ),
                });
            }
        }
    }

    let queue_name = schedule
        .as_ref()
        .and_then(|schedule| schedule.queue_name.clone())
        .unwrap_or_else(|| default_queue.to_string());
    let input = run_conf.unwrap_or(Value::Null);

    // Provenance ref is the triggering schedule id when this DAG is
    // schedule-associated (issue #740).
    let schedule_ref = schedule.as_ref().map(|s| s.id.to_string());

    // Issue #1412: resolve the DAG's declared execution_timeout/sla/ceiling
    // from its shadow WorkflowInfo. `tick_one_workflow_schedule`'s main
    // dispatch path performs the SAME lookup. A manual/MCP trigger then
    // gets the same deadline enforcement as a scheduled tick or a manual
    // HTTP `/workflows/{name}/start`.
    let DispatchDeadline {
        execution_timeout,
        sla,
        max_execution_timeout_ceiling,
    } = registry.resolve_dispatch_deadline(dag_name);

    crate::execution::start_or_load_workflow_execution_collect_with_codecs(
        conn,
        StartWorkflowParams {
            execution_timeout,
            max_execution_timeout_ceiling,
            owner,
            runbook_url,
            severity,
            sla,
            // Attribute the manual API trigger to the schedule so it appears in
            // GET /admin/schedules/{id}/runs with origin='manual_trigger'.
            // scheduled_for stays None so resolve_carryover (issue #488) still
            // short-circuits — NULL slot comparisons are false.
            schedule_id: schedule.as_ref().map(|s| s.id),
            origin: schedule
                .as_ref()
                .map(|_| crate::execution::ORIGIN_MANUAL_TRIGGER),
            start_source,
            start_source_ref: schedule_ref.as_deref(),
            started_by,
            ..StartWorkflowParams::new(dag_name, &workflow_id, exec_id, input, &queue_name)
        },
        /* in_outer_transaction = */ true,
        /* reject_fresh_if_debounced = */ false,
        None,
        None,
        registry.payload_codecs(),
    )
    .await
    })))).await;
    let (started, deferred_starts, deferred_checks, _cancel_metrics) = collected?;
    // Side effects run only after the commit, so a rollback starts nothing.
    crate::dispatch::publish_now(hints).await;
    for start in deferred_starts {
        start.spawn();
    }
    for (check_id, check_name) in deferred_checks {
        let _ = crate::execution::check_and_report_unfinished_handlers(
            &mut db,
            check_id,
            &check_name,
            None,
        )
        .await;
    }
    Ok(started)
}

/// Upsert the durable schedule row for one registered DAG.
///
/// This is used by management API paths that need pause metadata even before
/// the background scheduler has run its registration tick.
///
/// `dag` is the code value. The row converges to the effective value: the
/// code value with the operator override of the DAG (issue #2385). A
/// convergence to the code value would undo the override until the next
/// tick, and recompute `next_run_at` twice.
///
/// `conn` must be a connection to the shard that owns the DAG.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the schedule row cannot be read or
/// written, and [`HarvestError::Config`] if the stored override does not
/// decode.
pub async fn ensure_dag_schedule(
    conn: &mut AsyncPgConnection,
    dag: &RegisteredDag,
) -> HarvestResult<HarvestSchedule> {
    let effective = crate::schedule_override::effective_dag_from_db(conn, dag).await?;
    upsert_schedule(conn, &effective).await
}

async fn merge_pause_metadata_into_schedule(
    conn: &mut AsyncPgConnection,
    target: &HarvestSchedule,
    source: &HarvestSchedule,
) -> HarvestResult<HarvestSchedule> {
    use crate::schema::harvest_schedules::dsl;

    let paused_at_value = target.paused_at.or(source.paused_at);
    let paused_by_value = target
        .paused_by
        .clone()
        .or_else(|| source.paused_by.clone());
    let pause_reason_value = target
        .pause_reason
        .clone()
        .or_else(|| source.pause_reason.clone());

    diesel::update(dsl::harvest_schedules.find(target.id))
        .set((
            dsl::is_paused.eq(target.is_paused || source.is_paused),
            dsl::paused_at.eq(paused_at_value.to_diesel()),
            dsl::paused_by.eq(paused_by_value.as_deref()),
            dsl::pause_reason.eq(pause_reason_value.as_deref()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

    dsl::harvest_schedules
        .find(target.id)
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .map_err(crate::error::database_error)
}

async fn find_reusable_dag_schedule(
    conn: &mut AsyncPgConnection,
    dag_name: &str,
) -> HarvestResult<Option<HarvestSchedule>> {
    use crate::schema::harvest_schedules::dsl;

    let dag_row = dsl::harvest_schedules
        .filter(dsl::dag_name.eq(dag_name))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    let workflow_only_row = dsl::harvest_schedules
        .filter(dsl::workflow_name.eq(dag_name))
        .filter(dsl::dag_name.is_null())
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    match (dag_row, workflow_only_row) {
        (Some(dag_row), Some(workflow_only_row)) if dag_row.id != workflow_only_row.id => {
            let merged =
                merge_pause_metadata_into_schedule(conn, &dag_row, &workflow_only_row).await?;
            diesel::delete(dsl::harvest_schedules.find(workflow_only_row.id))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
            Ok(Some(merged))
        }
        (Some(dag_row), _) => Ok(Some(dag_row)),
        (None, Some(workflow_only_row)) => Ok(Some(workflow_only_row)),
        (None, None) => Ok(None),
    }
}

#[allow(clippy::too_many_lines)]
async fn upsert_schedule(
    conn: &mut AsyncPgConnection,
    dag: &RegisteredDag,
) -> HarvestResult<HarvestSchedule> {
    use crate::schema::harvest_schedules::dsl;

    let existing = find_reusable_dag_schedule(conn, &dag.name).await?;
    let now = Timestamp::now();
    let expr = schedule_expr(dag.schedule.as_ref());

    if let Some(existing) = existing {
        // Issue #1157, defect 3: skip the write when the row already matches.
        if dag_schedule_row_is_converged(&existing, dag, Timestamp::now()) {
            return Ok(existing);
        }
        let schedule_changed = existing.schedule_expr != expr;
        let next_run_at = if schedule_changed {
            next_run_after(dag.schedule.as_ref(), now)
        } else {
            existing
                .next_run_at
                .or_else(|| next_run_after(dag.schedule.as_ref(), now))
        };
        // Clear buffered slots when the cadence changes or the operator leaves
        // a buffering policy. Stale firings must not dispatch under a
        // configuration that never produced them. Also trim to the new cap
        // when tightening the policy or buffer_all_max.
        let is_buffering_policy = matches!(
            dag.overlap_policy,
            OverlapPolicy::BufferOne | OverlapPolicy::BufferAll
        );
        let new_buffered_runs = if is_buffering_policy && !schedule_changed {
            let cap = if dag.overlap_policy == OverlapPolicy::BufferOne {
                1usize
            } else {
                usize::try_from(dag.buffer_all_max.max(1)).unwrap_or(usize::MAX)
            };
            let mut existing_buffered = parse_buffered_runs(&existing.buffered_runs);
            existing_buffered.truncate(cap);
            buffered_runs_to_json(&existing_buffered)
        } else {
            serde_json::json!([])
        };
        let tz = dag.schedule.as_ref().map_or("UTC", Schedule::timezone_str);
        diesel::update(dsl::harvest_schedules.find(existing.id))
            .set((
                dsl::schedule_expr.eq(expr.clone()),
                dsl::timezone.eq(tz),
                dsl::catchup.eq(dag.catchup),
                // DAGs use the legacy `catchup` bool, not the bounded-catchup
                // policy columns. This registration can reuse a former workflow
                // schedule row with a `most_recent` / `window` policy. Clear the
                // stale policy columns. Otherwise `CatchupPolicy::from_db`, where
                // the policy takes precedence, keeps driving ticks off the old
                // bounded policy and ignores the DAG's `catchup` setting
                // (issue #484 / #1552).
                SetExt(harvest_schedules_ext::catchup_policy.eq(Option::<String>::None)),
                SetExt(harvest_schedules_ext::catchup_window_secs.eq(Option::<i64>::None)),
                dsl::max_active_runs.eq(i32::try_from(dag.max_active_runs).unwrap_or(i32::MAX)),
                dsl::dag_name.eq(Some(dag.name.as_str())),
                dsl::updated_at.eq(now.to_diesel()),
                dsl::next_run_at.eq(next_run_at.to_diesel()),
                dsl::jitter_secs.eq(i64::try_from(dag.jitter.as_secs()).unwrap_or(i64::MAX)),
                dsl::overlap_policy.eq(dag.overlap_policy.as_str()),
                dsl::buffer_all_max.eq(i32::try_from(dag.buffer_all_max).unwrap_or(i32::MAX)),
                dsl::buffered_runs.eq(new_buffered_runs),
                // calendar_name and skip_policy are not set by DAG registration;
                // they are operator-managed via the CRUD API.
            ))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;

        dsl::harvest_schedules
            .find(existing.id)
            .select(HarvestSchedule::as_select())
            .first(conn)
            .await
            .map_err(crate::error::database_error)
    } else {
        let row = NewHarvestSchedule {
            id: uuid::Uuid::new_v4(),
            dag_name: Some(&dag.name),
            schedule_expr: expr.as_deref(),
            timezone: dag.schedule.as_ref().map_or("UTC", Schedule::timezone_str),
            catchup: dag.catchup,
            max_active_runs: i32::try_from(dag.max_active_runs).unwrap_or(i32::MAX),
            is_paused: false,
            workflow_name: None,
            workflow_input: None,
            queue_name: None,
            jitter_secs: i64::try_from(dag.jitter.as_secs()).unwrap_or(i64::MAX),
            overlap_policy: dag.overlap_policy.as_str(),
            buffered_runs: serde_json::json!([]),
            buffer_all_max: i32::try_from(dag.buffer_all_max).unwrap_or(i32::MAX),
            calendar_name: None,
            skip_policy: crate::policy::SkipPolicy::Skip.as_str(),
        };
        // A manual trigger and the scheduler can register the same DAG at the
        // same time. Both find no row, and both insert. The second insert
        // uses the committed row and does not fail on the unique key (#1959).
        let inserted_rows = diesel::insert_into(harvest_schedules::table)
            .values(&row)
            .on_conflict(dsl::dag_name)
            .do_nothing()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;

        let inserted = dsl::harvest_schedules
            .filter(dsl::dag_name.eq(&dag.name))
            .select(HarvestSchedule::as_select())
            .first(conn)
            .await
            .map_err(crate::error::database_error)?;
        if inserted_rows == 0 {
            // The other writer owns this row and sets its `next_run_at`.
            // A later registration tick reconciles the row.
            return Ok(inserted);
        }
        let initial_next_run = next_run_after(dag.schedule.as_ref(), now);
        diesel::update(dsl::harvest_schedules.find(inserted.id))
            .set(dsl::next_run_at.eq(initial_next_run.to_diesel()))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;

        dsl::harvest_schedules
            .find(inserted.id)
            .select(HarvestSchedule::as_select())
            .first(conn)
            .await
            .map_err(crate::error::database_error)
    }
}

/// What the row currently holding a `workflow_name` means for the registration
/// that wants to claim it (issue #1157, defect 1/1b).
///
/// The reconciler used to look for a holder only among rows with
/// `dag_name IS NULL`. A holder with a non-NULL, non-matching `dag_name`
/// matched nothing. The resolver then handed back the `dag_name = D` row. The
/// next `UPDATE ... SET workflow_name = D` ran while another row still held
/// `D`. That `harvest_schedules_workflow_name_unique` violation re-issued
/// once per second, forever.
///
/// The classification turns on *who owns the contested name by right*, not on
/// whether a row's two names happen to differ.
/// [`DagInfo::as_workflow_schedule`](crate::info::DagInfo::as_workflow_schedule)
/// always sets `workflow_name == dag_name`. So a DAG registering under its own
/// name has a first claim to it. A row that squats that name while it answers
/// to a different `dag_name` is the shape issue #1157 reported, and it yields.
/// A row whose two names merely differ is **not** presumed corrupt (see
/// [`Self::Conflict`]). `WorkflowSchedule` has always exposed the two as
/// independent public fields, and earlier versions persisted them that way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkflowNameHolder {
    /// Nothing holds the name — the write is unobstructed.
    Vacant,
    /// A legacy workflow-only row (`dag_name IS NULL`). This is the documented
    /// upgrade shape. Merge its pause metadata into the DAG row and drop it.
    /// Or adopt it outright when no DAG row exists yet. Behaviour predates #1157.
    WorkflowOnly,
    /// An internally inconsistent row: non-NULL `dag_name` that differs from
    /// the `workflow_name` it holds. Registration cannot produce it, so it is
    /// corrupt. Release the name it squats. The row keeps its own identity,
    /// pause state and counters, and its rightful owner re-stamps it.
    Squatter,
    /// Another row holds the name and the registrant has no claim to it.
    /// Either a well-formed row answers to it, or the registrant does not own
    /// the name by right of its own `dag_name` (then *any* foreign holder).
    /// Refuse to write rather than flap the name between them at 1 Hz. Report
    /// both sides so an operator can rename one.
    Conflict,
}

/// The `dag_name` of the row currently holding a `workflow_name`, if any.
///
/// The caller resolves "the holder *is* the row we are about to write" by id
/// before classifying, so [`Self::OwnedBy`]/[`Self::Unowned`] here always
/// describe a *different* row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NameHolder<'a> {
    /// No row holds the name.
    Absent,
    /// A row holds it with `dag_name IS NULL` (a legacy workflow-only row).
    Unowned,
    /// A row holds it and carries this non-NULL `dag_name`.
    OwnedBy(&'a str),
}

/// Classify the row holding `registering_workflow`, if any.
///
/// The gate on [`WorkflowNameHolder::Squatter`] is the load-bearing part.
/// `dag_name != workflow_name` is **not** by itself proof of corruption.
/// `WorkflowSchedule` exposes the two as independent public fields.
/// `validate_workflow_schedules` has never required them to agree. Earlier
/// versions persisted such rows, so an upgrading deployment can legitimately
/// hold them. The distinguisher is narrower: **does the registrant
/// own this `workflow_name` by right of its own `dag_name`?** Only then does a
/// foreign holder demonstrably squat a name that is not its own. That is
/// issue #1157's reported repro. A registrant that does not own the name by
/// right reconciles a free one. It reports a foreign holder as a named
/// [`WorkflowNameHolder::Conflict`]. So the repair path never manufactures a
/// victim by stripping a row it has no claim against.
const fn classify_workflow_name_holder(
    registering_dag: &str,
    registering_workflow: &str,
    holder: NameHolder<'_>,
) -> WorkflowNameHolder {
    let owns_name_by_right = const_str_eq(registering_dag, registering_workflow);

    match holder {
        NameHolder::Absent => WorkflowNameHolder::Vacant,
        NameHolder::Unowned => WorkflowNameHolder::WorkflowOnly,
        // We own this name by right of our own `dag_name`, and the holder's own
        // `dag_name` disagrees with the name it holds: corrupt, release it.
        NameHolder::OwnedBy(dag)
            if owns_name_by_right && !const_str_eq(dag, registering_workflow) =>
        {
            WorkflowNameHolder::Squatter
        }
        // Either a well-formed row that legitimately answers to this name, or a
        // holder we have no claim against. Genuine collision either way.
        NameHolder::OwnedBy(_) => WorkflowNameHolder::Conflict,
    }
}

/// `const`-callable string equality (`str::eq` is not `const` on this MSRV).
const fn const_str_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// Release a corrupt row's squat on `workflow_name` (issue #1157).
///
/// Sets `workflow_name = NULL` rather than deleting the row. The row's
/// identity is its `dag_name`. Nulling keeps its pause state, buffered runs,
/// `runs_started` and `next_run_at`, and its rightful owner's registration
/// re-stamps it in the same pass. `harvest_schedules_kind_check` still holds
/// because the row's `dag_name` is non-NULL by construction here.
///
/// **This is a compare-and-swap, not an id-keyed write, and that is
/// load-bearing.** The `WHERE` clause re-asserts the exact squatter condition.
/// The row still holds `contested_name`, and its own `dag_name` still is not
/// that name. `dag_name <> $1` also excludes a NULL
/// `dag_name`, which is the [`WorkflowNameHolder::WorkflowOnly`] shape and a
/// different arm entirely.
///
/// The public registration path deliberately takes no advisory lock (see
/// [`REGISTRATION_LOCK_KEY`]). A peer can correct the holder between the
/// resolver's read and this write. An id-only `UPDATE` then nulls a
/// `workflow_name` the holder has just legitimately claimed. The due list
/// requires `workflow_name IS NOT NULL`, so that schedule stops firing
/// *silently and permanently*. That trades a loud storm for a quiet outage,
/// the failure this change set exists to avoid. Returns whether the release
/// applied. `false` means the row changed underneath, and the caller must not
/// proceed as though the name were freed.
#[doc(hidden)]
pub async fn release_squatted_workflow_name(
    conn: &mut AsyncPgConnection,
    row: &HarvestSchedule,
    contested_name: &str,
) -> HarvestResult<bool> {
    use crate::schema::harvest_schedules::dsl;

    let released = diesel::update(dsl::harvest_schedules.find(row.id))
        .filter(
            dsl::workflow_name
                .eq(contested_name)
                .and(dsl::dag_name.ne(contested_name)),
        )
        .set((
            dsl::workflow_name.eq(Option::<String>::None),
            dsl::updated_at.eq(Timestamp::now().to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?
        == 1;

    if released {
        tracing::warn!(
            schedule_id = %row.id,
            dag_name = ?row.dag_name,
            workflow_name = ?row.workflow_name,
            "harvest: releasing a workflow_name squatted by a schedule row whose \
             dag_name disagrees with it; the row keeps its own identity"
        );
    }
    Ok(released)
}

/// Upsert a `harvest_schedules` row for a [`WorkflowSchedule`].
///
/// Unified DAG schedules first reuse any existing classic DAG row keyed by
/// `dag_name`, then write `workflow_name` onto that row. Workflow-only schedules
/// use `ON CONFLICT (workflow_name) DO NOTHING` so concurrent scheduler instances
/// cannot produce duplicate rows. A subsequent `UPDATE` refreshes all mutable
/// fields, preserving `is_paused` (managed independently via pause/resume).
///
/// The `workflow_name` holder is looked up **without** a `dag_name` predicate
/// (issue #1157). The `dag_name IS NULL` restriction hid a third row shape, a
/// non-NULL, non-matching `dag_name`. The resulting write was a permanent
/// unique violation. See [`WorkflowNameHolder`].
async fn find_reusable_dag_workflow_schedule(
    conn: &mut AsyncPgConnection,
    dag_name: &str,
    workflow_name: &str,
) -> HarvestResult<Option<HarvestSchedule>> {
    use crate::schema::harvest_schedules::dsl;

    let dag_row = dsl::harvest_schedules
        .filter(dsl::dag_name.eq(dag_name))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    let name_row = dsl::harvest_schedules
        .filter(dsl::workflow_name.eq(workflow_name))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    // The holder being the DAG row itself is not a conflict at all.
    let foreign_holder = match (&dag_row, &name_row) {
        (Some(dag), Some(holder)) if dag.id == holder.id => None,
        _ => name_row.as_ref(),
    };

    let holder_shape = foreign_holder.map_or(NameHolder::Absent, |row| {
        row.dag_name
            .as_deref()
            .map_or(NameHolder::Unowned, NameHolder::OwnedBy)
    });

    match classify_workflow_name_holder(dag_name, workflow_name, holder_shape) {
        WorkflowNameHolder::Vacant => Ok(dag_row),
        WorkflowNameHolder::WorkflowOnly => {
            #[expect(
                clippy::expect_used,
                reason = "the classifier gives this variant only for a present holder"
            )]
            let workflow_only_row = foreign_holder.expect("classified from a present holder");
            match dag_row {
                Some(dag_row) => {
                    let dag_row =
                        merge_pause_metadata_into_schedule(conn, &dag_row, workflow_only_row)
                            .await?;
                    diesel::delete(dsl::harvest_schedules.find(workflow_only_row.id))
                        .execute(conn)
                        .await
                        .map_err(crate::error::database_error)?;
                    Ok(Some(dag_row))
                }
                None => Ok(Some(workflow_only_row.clone())),
            }
        }
        WorkflowNameHolder::Squatter => {
            #[expect(
                clippy::expect_used,
                reason = "the classifier gives this variant only for a present holder"
            )]
            let squatter = foreign_holder.expect("classified from a present holder");
            if !release_squatted_workflow_name(conn, squatter, workflow_name).await? {
                // The holder stopped matching the classified squat between the
                // read above and the write. The public registration path takes
                // no advisory lock, so a peer can legitimately re-stamp that
                // row's `workflow_name` in that window. Nulling it anyway drops a
                // valid schedule off the due list, silently and permanently.
                // Refuse instead. The next pass (tick backoff, or the caller on
                // the public path) re-resolves from scratch against the row.
                return Err(HarvestError::Config(format!(
                    "schedule registration raced a concurrent pass: the holder of \
                     workflow_name '{workflow_name}' (schedule {}) changed while \
                     dag '{dag_name}' was reclaiming it; retrying will re-resolve it",
                    squatter.id
                )));
            }
            // `dag_row` may be None; the caller then inserts, now unobstructed.
            Ok(dag_row)
        }
        WorkflowNameHolder::Conflict => {
            #[expect(
                clippy::expect_used,
                reason = "the classifier gives this variant only for a present holder"
            )]
            let holder = foreign_holder.expect("classified from a present holder");
            Err(HarvestError::Config(format!(
                "schedule registration conflict: workflow_name '{workflow_name}' requested by \
                 dag '{dag_name}' is already owned by schedule {} (dag_name {:?}); \
                 refusing to reassign it. Rename one of the two schedules.",
                holder.id, holder.dag_name
            )))
        }
    }
}

async fn insert_dag_workflow_schedule_if_missing(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    dag_name: &str,
    expr: Option<&str>,
) -> HarvestResult<HarvestSchedule> {
    use crate::schema::harvest_schedules::dsl;

    let row = NewHarvestSchedule {
        id: uuid::Uuid::new_v4(),
        dag_name: Some(dag_name),
        schedule_expr: expr,
        timezone: ws.schedule.timezone_str(),
        catchup: ws.catchup,
        max_active_runs: i32::try_from(ws.max_active_runs).unwrap_or(i32::MAX),
        is_paused: ws.paused,
        workflow_name: Some(&ws.workflow_name),
        workflow_input: Some(ws.input.clone()),
        queue_name: Some(ws.queue_name.as_str()),
        jitter_secs: i64::try_from(ws.jitter.as_secs()).unwrap_or(i64::MAX),
        overlap_policy: ws.overlap_policy.as_str(),
        buffered_runs: serde_json::json!([]),
        buffer_all_max: i32::try_from(ws.buffer_all_max).unwrap_or(i32::MAX),
        calendar_name: ws.calendar.as_deref(),
        skip_policy: ws.skip_policy.as_str(),
    };
    // Issue #1157, defect 1b: this row carries BOTH `dag_name` and
    // `workflow_name`, so an `ON CONFLICT (dag_name)` arbiter offers no
    // protection against `harvest_schedules_workflow_name_unique`. The bare
    // (arbiter-less) `DO NOTHING` covers every unique index on the table, so a
    // concurrent writer that claimed either key is absorbed instead of raising.
    // `find_reusable_dag_workflow_schedule` has already released any *corrupt*
    // squatter, so reaching a suppressed insert here means a genuine race.
    diesel::insert_into(harvest_schedules::table)
        .values(&row)
        .on_conflict_do_nothing()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

    dsl::harvest_schedules
        .filter(dsl::dag_name.eq(dag_name))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .ok_or_else(|| {
            // The insert was suppressed and no `dag_name` row exists: another
            // writer holds `workflow_name` right now. Surface it as a named
            // configuration error rather than an opaque unique violation; the
            // per-schedule backoff quiesces the retry.
            HarvestError::Config(format!(
                "schedule registration for dag '{dag_name}' could not insert its row: \
                 workflow_name '{}' is concurrently held by another schedule",
                ws.workflow_name
            ))
        })
}

async fn insert_workflow_schedule_if_missing(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    expr: Option<&str>,
) -> HarvestResult<HarvestSchedule> {
    use crate::schema::harvest_schedules::dsl;

    let row = NewHarvestSchedule {
        id: uuid::Uuid::new_v4(),
        dag_name: None,
        schedule_expr: expr,
        timezone: ws.schedule.timezone_str(),
        catchup: ws.catchup,
        max_active_runs: i32::try_from(ws.max_active_runs).unwrap_or(i32::MAX),
        // is_paused is set on initial insert only; subsequent upserts preserve the
        // current value so that pause/resume state is not accidentally overwritten.
        is_paused: ws.paused,
        workflow_name: Some(&ws.workflow_name),
        workflow_input: Some(ws.input.clone()),
        queue_name: Some(ws.queue_name.as_str()),
        jitter_secs: i64::try_from(ws.jitter.as_secs()).unwrap_or(i64::MAX),
        overlap_policy: ws.overlap_policy.as_str(),
        buffered_runs: serde_json::json!([]),
        buffer_all_max: i32::try_from(ws.buffer_all_max).unwrap_or(i32::MAX),
        calendar_name: ws.calendar.as_deref(),
        skip_policy: ws.skip_policy.as_str(),
    };
    diesel::insert_into(harvest_schedules::table)
        .values(&row)
        .on_conflict(dsl::workflow_name)
        .do_nothing()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

    dsl::harvest_schedules
        .filter(dsl::workflow_name.eq(&ws.workflow_name))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .map_err(crate::error::database_error)
}

async fn find_or_insert_workflow_schedule(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    expr: Option<&str>,
) -> HarvestResult<HarvestSchedule> {
    if let Some(dag_name) = ws.dag_name.as_deref() {
        // Unified DAG schedules are keyed by dag_name during upgrade from
        // classic schedule rows. Also reuse the short-lived workflow-only
        // representation keyed by workflow_name so upgraded deployments do not
        // trip harvest_schedules_workflow_name_unique before dag_name conflict
        // handling can run.
        if let Some(existing) =
            find_reusable_dag_workflow_schedule(conn, dag_name, &ws.workflow_name).await?
        {
            Ok(existing)
        } else {
            insert_dag_workflow_schedule_if_missing(conn, ws, dag_name, expr).await
        }
    } else {
        // Attempt an atomic insert. The UNIQUE constraint on workflow_name means a
        // concurrent writer will hit DO NOTHING rather than inserting a duplicate.
        insert_workflow_schedule_if_missing(conn, ws, expr).await
    }
}

/// Would the registration UPDATE for `ws` be a no-op against `existing`?
/// (Issue #1157, defect 3.)
///
/// Compares **every column** [`apply_workflow_schedule_update`] writes against
/// the values that update would compute. That covers the changeset, the
/// post-update exhaustion reconciliation (#478), *and* the post-update
/// auto-pause clear (#360). `updated_at` is excluded: the write itself bumps
/// it, so comparing it makes convergence unreachable and reinstates the 1 Hz
/// storm. `is_paused` and its metadata are excluded because the changeset
/// deliberately never writes them (pause/resume owns them).
///
/// Note the contract is "*would the write be a no-op*", which is **broader than
/// the changeset**: the two conditional post-update statements count as writes
/// too. `auto_paused_at` is the one that lives outside the changeset entirely.
///
/// The dangerous direction here is the false positive: a drifted row reported
/// converged is never reconciled again. Every branch therefore fails closed.
/// Anything not provably equal returns `false`. The unit test
/// `every_written_column_is_compared` mutates each column in turn and asserts
/// convergence flips. It catches a column added to the changeset but not here.
#[cfg(test)]
fn workflow_schedule_row_is_converged(
    existing: &HarvestSchedule,
    ws: &WorkflowSchedule,
    now: Timestamp,
) -> bool {
    workflow_schedule_row_is_converged_with(existing, ws, now, |stored| stored == Some(&ws.input))
}

/// [`workflow_schedule_row_is_converged`], with the stored input compared by
/// `input_matches` (issue #2043).
///
/// The stored input is an envelope, and each encode makes a new nonce. The
/// caller decodes it inside `input_matches`. The decode runs last, so a row
/// that already drifted in a cheap field costs no decrypt.
fn workflow_schedule_row_is_converged_with(
    existing: &HarvestSchedule,
    ws: &WorkflowSchedule,
    now: Timestamp,
    input_matches: impl FnOnce(Option<&serde_json::Value>) -> bool,
) -> bool {
    let expr = schedule_expr(Some(&ws.schedule));
    // A cadence change forces a `next_run_at` recompute, which is by definition
    // a write.
    let schedule_changed = existing.schedule_expr != expr;
    if schedule_changed {
        return false;
    }
    // The update writes `existing.next_run_at.or_else(|| next_run_after(..))`,
    // so a NULL column is only a write when the fallback would actually fill
    // it. `Schedule::Manual` (and an unscheduled DAG) yield `None`, so the
    // column stays NULL. With an `is_none()` check alone, those schedules NEVER
    // converge and rewrite on every 1 Hz tick. That is the storm this check
    // stops.
    if existing.next_run_at.is_none() && next_run_after(Some(&ws.schedule), now).is_some() {
        return false;
    }

    // buffered_runs: the update preserves-and-trims under a buffering policy
    // and clears otherwise. `!schedule_changed` mirrors the changeset's own
    // guard verbatim. It is a tautology after the early return above. It keeps
    // the two blocks textually identical if that return is ever relaxed.
    let is_buffering_policy = !schedule_changed
        && matches!(
            ws.overlap_policy,
            OverlapPolicy::BufferOne | OverlapPolicy::BufferAll
        );
    let desired_buffered = if is_buffering_policy {
        let cap = if ws.overlap_policy == OverlapPolicy::BufferOne {
            1usize
        } else {
            usize::try_from(ws.buffer_all_max.max(1)).unwrap_or(usize::MAX)
        };
        let mut existing_buffered = parse_buffered_runs(&existing.buffered_runs);
        existing_buffered.truncate(cap);
        buffered_runs_to_json(&existing_buffered)
    } else {
        serde_json::json!([])
    };
    if existing.buffered_runs != desired_buffered {
        return false;
    }

    // `dag_name` is `ws.dag_name.or(existing.dag_name)`, so a workflow-only
    // registration adopting a row that already carries a dag_name is converged.
    let desired_dag_name = ws.dag_name.as_deref().or(existing.dag_name.as_deref());
    if existing.dag_name.as_deref() != desired_dag_name {
        return false;
    }

    let desired_catchup = ws
        .catchup_policy
        .map_or(ws.catchup, crate::policy::CatchupPolicy::is_catchup_enabled);
    let (desired_catchup_policy, desired_catchup_window) = ws
        .catchup_policy
        .map_or((None, None), |p| (p.to_db_columns().0, p.to_db_columns().1));
    let desired_retry_policy = ws
        .retry_policy
        .as_ref()
        .and_then(|p| serde_json::to_value(p).ok());

    // #360's post-update clear: when the failure limit is disabled, the update
    // NULLs `auto_paused_at`. That statement lives OUTSIDE the changeset, so a
    // changeset-shaped comparison cannot see it. It is the one write whose
    // omission is a genuine false positive. A crash can tear the two
    // autocommit statements on the non-transactional
    // `register_workflow_schedules` path. That leaves a row
    // `(consecutive_failure_limit = NULL, auto_paused_at = Some(_))`, which
    // then reads as converged forever. The auto-pause never lifts, and the
    // schedule stays silently disabled with no log and no metric.
    let limit_disabled = ws.consecutive_failure_limit.is_none_or(|n| n == 0);
    if limit_disabled && existing.auto_paused_at.is_some() {
        return false;
    }

    let converged = existing.timezone == ws.schedule.timezone_str()
        && existing.catchup == desired_catchup
        && existing.max_active_runs == i32::try_from(ws.max_active_runs).unwrap_or(i32::MAX)
        && existing.workflow_name.as_deref() == Some(ws.workflow_name.as_str())
        && existing.queue_name.as_deref() == Some(ws.queue_name.as_str())
        && existing.jitter_secs == i64::try_from(ws.jitter.as_secs()).unwrap_or(i64::MAX)
        && existing.overlap_policy == ws.overlap_policy.as_str()
        && existing.buffer_all_max == i32::try_from(ws.buffer_all_max).unwrap_or(i32::MAX)
        && existing.calendar_name.as_deref() == ws.calendar.as_deref()
        && existing.skip_policy == ws.skip_policy.as_str()
        && existing.consecutive_failure_limit
            == ws
                .consecutive_failure_limit
                .map(|n| i32::try_from(n).unwrap_or(i32::MAX))
        && existing.end_at == ws.end_at
        && existing.max_runs == ws.max_runs.map(|n| i32::try_from(n).unwrap_or(i32::MAX))
        && existing.catchup_policy.as_deref() == desired_catchup_policy
        && existing.catchup_window_secs == desired_catchup_window
        && existing.retry_policy == desired_retry_policy
        && input_matches(existing.workflow_input.as_ref());
    if !converged {
        return false;
    }

    // The registration pass also reconciles #478 exhaustion after the UPDATE.
    // A row still needing that reconciliation is not converged.
    exhaustion_reconciliation_is_noop(existing, ws, now)
}

/// Would the #478 exhaustion reconciliation that follows the registration
/// UPDATE write anything? Mirrors the branch structure of the block in
/// [`apply_workflow_schedule_update`] and errs toward "would write".
fn exhaustion_reconciliation_is_noop(
    existing: &HarvestSchedule,
    ws: &WorkflowSchedule,
    now: Timestamp,
) -> bool {
    if existing.exhausted_at.is_some() {
        let end_at_ok = ws.end_at.is_none_or(|new_end| {
            if matches!(ws.schedule, crate::policy::Schedule::Manual) {
                return now < new_end;
            }
            next_run_after(Some(&ws.schedule), now).is_some_and(|next| next < new_end)
        });
        let max_runs_ok = ws.max_runs.is_none_or(|max| {
            i64::from(existing.runs_started) < i64::from(i32::try_from(max).unwrap_or(i32::MAX))
        });
        // Would clear exhaustion → a write.
        !(end_at_ok && max_runs_ok)
    } else {
        let max_runs_now_violated = ws.max_runs.is_some_and(|max| {
            let max_i32 = i32::try_from(max).unwrap_or(i32::MAX);
            max_i32 > 0 && existing.runs_started >= max_i32
        });
        let end_at_now_violated = ws.end_at.is_some_and(|new_end| {
            if matches!(ws.schedule, crate::policy::Schedule::Manual) {
                return now >= new_end;
            }
            if existing.next_run_at.is_some_and(|t| t < new_end) {
                return false;
            }
            next_run_after(Some(&ws.schedule), now).is_none_or(|next| next >= new_end)
        });
        // Would transition to exhausted → a write.
        !(max_runs_now_violated || end_at_now_violated)
    }
}

/// Would the classic-DAG registration UPDATE be a no-op against `existing`?
/// (Issue #1157, defect 3.)
///
/// Mirrors the changeset in [`upsert_schedule`]. With `unified-dag-execution`
/// on, *both* this pass and the workflow-schedule pass reconcile every DAG.
/// Skipping converged writes here removes half the no-op UPDATE volume.
fn dag_schedule_row_is_converged(
    existing: &HarvestSchedule,
    dag: &RegisteredDag,
    now: Timestamp,
) -> bool {
    let expr = schedule_expr(dag.schedule.as_ref());
    let schedule_changed = existing.schedule_expr != expr;
    if schedule_changed {
        return false;
    }
    // See the sibling note in `workflow_schedule_row_is_converged`. An
    // *unscheduled* DAG (`schedule: None`) has `next_run_at` permanently NULL.
    // `register_schedules_for_shard` iterates every DAG in the catalog. With
    // an `is_none()` guard alone, trigger-only DAGs (often most of a catalog)
    // rewrite on every tick, which guts the fix.
    if existing.next_run_at.is_none() && next_run_after(dag.schedule.as_ref(), now).is_some() {
        return false;
    }

    // `!schedule_changed` mirrors the changeset's guard verbatim; see the
    // sibling note in `workflow_schedule_row_is_converged`.
    let is_buffering_policy = !schedule_changed
        && matches!(
            dag.overlap_policy,
            OverlapPolicy::BufferOne | OverlapPolicy::BufferAll
        );
    let desired_buffered = if is_buffering_policy {
        let cap = if dag.overlap_policy == OverlapPolicy::BufferOne {
            1usize
        } else {
            usize::try_from(dag.buffer_all_max.max(1)).unwrap_or(usize::MAX)
        };
        let mut existing_buffered = parse_buffered_runs(&existing.buffered_runs);
        existing_buffered.truncate(cap);
        buffered_runs_to_json(&existing_buffered)
    } else {
        serde_json::json!([])
    };

    existing.timezone == dag.schedule.as_ref().map_or("UTC", Schedule::timezone_str)
        && existing.catchup == dag.catchup
        && existing.catchup_policy.is_none()
        && existing.catchup_window_secs.is_none()
        && existing.max_active_runs == i32::try_from(dag.max_active_runs).unwrap_or(i32::MAX)
        && existing.dag_name.as_deref() == Some(dag.name.as_str())
        && existing.jitter_secs == i64::try_from(dag.jitter.as_secs()).unwrap_or(i64::MAX)
        && existing.overlap_policy == dag.overlap_policy.as_str()
        && existing.buffer_all_max == i32::try_from(dag.buffer_all_max).unwrap_or(i32::MAX)
        && existing.buffered_runs == desired_buffered
}

/// A copy of `ws` whose input is ready to store (issue #2043).
///
/// Every write of `harvest_schedules.workflow_input` goes through this copy.
fn schedule_for_storage(
    ws: &WorkflowSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<WorkflowSchedule> {
    let mut stored = ws.clone();
    stored.input = codecs.encode_column(&ws.input)?;
    Ok(stored)
}

/// Fail before any destructive step when the stored input cannot decode
/// (issue #2043).
///
/// The overlap policies that cancel or terminate a run do so before the new run
/// starts. A fire whose input does not decode starts nothing, so it must also
/// disturb nothing.
fn ensure_schedule_input_decodes(
    schedule: &HarvestSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    schedule
        .workflow_input
        .as_ref()
        .map_or(Ok(()), |stored| codecs.decode_column(stored).map(drop))
}

/// Whether the stored schedule input equals the configured one (issue #2043).
///
/// Each encode makes a new nonce, so the probe cannot compare stored bytes. It
/// decodes the stored cell and compares the plaintext.
///
/// A cell that does not decode reads as drift. Registration then writes the
/// configured input over it. That heals a row whose key is gone. It also
/// replaces the stored input, so the function logs a warning with no payload
/// text.
///
/// With column encoding on and a codec that encrypts, an input stored in clear
/// reads as drift too. Registration then stores it encoded. The sweep never
/// does that.
fn stored_schedule_input_matches(
    stored: Option<&serde_json::Value>,
    schedule_id: uuid::Uuid,
    configured: &serde_json::Value,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> bool {
    let Some(stored) = stored else {
        return false;
    };
    // The identity codec stores a value in clear, so it never drifts.
    let encrypts = codecs.column_encoding()
        && codecs
            .active_codec_id()
            .is_some_and(|codec_id| codec_id != "identity");
    if encrypts && !crate::payload_codec::is_codec_envelope(stored) {
        return false;
    }
    match codecs.decode_column(stored) {
        Ok(value) => value == *configured,
        Err(error) => {
            tracing::warn!(
                schedule_id = %schedule_id,
                error_kind = crate::codec_rotation::sweep_error_kind(&error),
                "schedule input could not be decoded; registration replaces it"
            );
            false
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn upsert_workflow_schedule(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<HarvestSchedule> {
    let expr = schedule_expr(Some(&ws.schedule));
    // A converged row needs no write and so no encode (issue #2043).
    if let Some(converged) = find_converged_workflow_schedule(conn, ws, codecs).await? {
        return Ok(converged);
    }
    let stored_ws = schedule_for_storage(ws, codecs)?;
    let existing = find_or_insert_workflow_schedule(conn, &stored_ws, expr.as_deref()).await?;
    // Issue #1157, defect 3: a row that already says exactly what registration
    // would write needs no write. This also covers the public/API entry points
    // (`register_workflow_schedules`), not just the tick.
    if workflow_schedule_row_is_converged_with(&existing, ws, Timestamp::now(), |stored| {
        stored_schedule_input_matches(stored, existing.id, &ws.input, codecs)
    }) {
        return Ok(existing);
    }
    match apply_workflow_schedule_update(conn, &stored_ws, &existing, false).await? {
        AppliedScheduleUpdate::Updated(row) => Ok(*row),
        // Unreachable: the unguarded (guard_live_fire_claim = false) path never
        // skips. Kept as an error rather than a panic for defensive robustness.
        AppliedScheduleUpdate::SkippedLiveClaim => Err(crate::error::database_error(
            "schedule upsert unexpectedly skipped by fire-claim guard",
        )),
    }
}

/// Result of [`apply_workflow_schedule_update`].
#[derive(Debug)]
enum AppliedScheduleUpdate {
    /// The row was updated; the re-selected row is returned.
    Updated(Box<HarvestSchedule>),
    /// `guard_live_fire_claim` was set and the row currently holds a live
    /// (unexpired) #350 fire claim — nothing was written.
    SkippedLiveClaim,
}

/// Shared in-place UPDATE body for an existing `harvest_schedules` row.
///
/// Single source of truth for the update semantics of two callers. They are
/// the startup/registration upsert ([`upsert_workflow_schedule`]) and the
/// operator PATCH path ([`update_workflow_schedule`], issue #771). The rules:
///
/// - `next_run_at` recompute on cadence change only.
/// - Buffered-runs preservation/trim rules (#241).
/// - Legacy `catchup` bool mirroring (#484).
/// - Exhaustion reconciliation in both directions (#478).
/// - The `auto_paused_at` clear rule (#360).
///
/// With `guard_live_fire_claim` the main UPDATE also requires
/// `fire_claim_token IS NULL OR fire_claimed_until < NOW()` (issue #350).
/// A scheduler replica can hold a live claim on the row while a fire is in
/// flight. Then nothing is written and `SkippedLiveClaim` is returned, so an
/// edit never races an in-flight fire. The upsert path passes `false`, which
/// keeps its pre-existing unconditional-update behavior.
#[allow(clippy::too_many_lines)]
async fn apply_workflow_schedule_update(
    conn: &mut AsyncPgConnection,
    ws: &WorkflowSchedule,
    existing: &HarvestSchedule,
    guard_live_fire_claim: bool,
) -> HarvestResult<AppliedScheduleUpdate> {
    use crate::schema::harvest_schedules::dsl;

    let now = Timestamp::now();
    let expr = schedule_expr(Some(&ws.schedule));
    let dag_name = ws.dag_name.as_deref().or(existing.dag_name.as_deref());

    // Recalculate next_run_at: reset on schedule-expression change, preserve otherwise.
    let schedule_changed = existing.schedule_expr != expr;
    let next_run_at = if schedule_changed {
        next_run_after(Some(&ws.schedule), now)
    } else {
        existing
            .next_run_at
            .or_else(|| next_run_after(Some(&ws.schedule), now))
    };
    // is_paused is deliberately excluded — it is managed via pause/resume, not here.
    // buffered_runs: preserved only when the policy is still buffering AND the cadence
    // has not changed. Also trim to the new effective cap. Then a tightened policy
    // (BufferAll→BufferOne, or a lower buffer_all_max) never lets the drain
    // dispatch more slots than the updated configuration permits.
    let is_buffering_policy = matches!(
        ws.overlap_policy,
        OverlapPolicy::BufferOne | OverlapPolicy::BufferAll
    );
    let new_buffered_runs = if is_buffering_policy && !schedule_changed {
        let cap = if ws.overlap_policy == OverlapPolicy::BufferOne {
            1usize
        } else {
            usize::try_from(ws.buffer_all_max.max(1)).unwrap_or(usize::MAX)
        };
        let mut existing_buffered = parse_buffered_runs(&existing.buffered_runs);
        existing_buffered.truncate(cap);
        buffered_runs_to_json(&existing_buffered)
    } else {
        serde_json::json!([])
    };
    let changeset = (
        dsl::schedule_expr.eq(expr),
        dsl::timezone.eq(ws.schedule.timezone_str()),
        // Mirror the effective catchup policy into the legacy `catchup` bool.
        // API responses and any rollback/older reader of only that column then
        // see the decision the policy columns encode (issue #484 / #1220).
        // When no policy is set the caller's explicit `catchup` bool is
        // preserved.
        dsl::catchup.eq(ws
            .catchup_policy
            .map_or(ws.catchup, crate::policy::CatchupPolicy::is_catchup_enabled)),
        dsl::max_active_runs.eq(i32::try_from(ws.max_active_runs).unwrap_or(i32::MAX)),
        dsl::dag_name.eq(dag_name),
        dsl::workflow_name.eq(Some(ws.workflow_name.as_str())),
        SetExt(harvest_schedules_ext::workflow_input.eq(Some(ws.input.clone()))),
        dsl::queue_name.eq(Some(ws.queue_name.as_str())),
        dsl::updated_at.eq(now.to_diesel()),
        dsl::next_run_at.eq(next_run_at.to_diesel()),
        dsl::jitter_secs.eq(i64::try_from(ws.jitter.as_secs()).unwrap_or(i64::MAX)),
        dsl::overlap_policy.eq(ws.overlap_policy.as_str()),
        dsl::buffer_all_max.eq(i32::try_from(ws.buffer_all_max).unwrap_or(i32::MAX)),
        dsl::buffered_runs.eq(new_buffered_runs),
        dsl::calendar_name.eq(ws.calendar.as_deref()),
        dsl::skip_policy.eq(ws.skip_policy.as_str()),
        dsl::consecutive_failure_limit.eq(ws
            .consecutive_failure_limit
            .map(|n| i32::try_from(n).unwrap_or(i32::MAX))),
        dsl::end_at.eq(ws.end_at.to_diesel()),
        dsl::max_runs.eq(ws.max_runs.map(|n| i32::try_from(n).unwrap_or(i32::MAX))),
        // Catchup policy columns (issue #484).
        SetExt(
            harvest_schedules_ext::catchup_policy
                .eq(ws.catchup_policy.and_then(|p| p.to_db_columns().0)),
        ),
        SetExt(
            harvest_schedules_ext::catchup_window_secs
                .eq(ws.catchup_policy.and_then(|p| p.to_db_columns().1)),
        ),
        SetExt(
            harvest_schedules_ext::retry_policy.eq(ws
                .retry_policy
                .as_ref()
                .and_then(|p| serde_json::to_value(p).ok())),
        ),
    );
    if guard_live_fire_claim {
        // Anti-race with the scheduler tick (issue #350 / #771 AC7): refuse to
        // rewrite a row whose fire claim is currently live. The tick's claim
        // UPDATE and its finalize both evaluate claim expiry against the DB
        // clock (`NOW()`). So this guard uses `diesel::dsl::now`, not the app
        // clock. A skewed API host must never judge a claim expired that the
        // #350 machinery still considers live (or vice versa).
        //
        // The guard can pass because the claim has *expired*: a crashed or
        // straggling replica left a stale token behind. The token is then also
        // nulled here. A straggler fire's finalize UPDATEs are guarded by
        // `fire_claim_token = $its_token`. Fencing the token makes a late
        // finalize match zero rows, so it never clobbers the edited
        // `next_run_at`/`buffered_runs` with old-spec values. A peer replica's
        // claim-steal performs exactly this fencing.
        let rows_updated = diesel::update(
            dsl::harvest_schedules.find(existing.id).filter(
                dsl::fire_claim_token
                    .is_null()
                    .or(dsl::fire_claimed_until.lt(diesel::dsl::now)),
            ),
        )
        .set((
            changeset,
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        if rows_updated == 0 {
            return Ok(AppliedScheduleUpdate::SkippedLiveClaim);
        }
    } else {
        diesel::update(dsl::harvest_schedules.find(existing.id))
            .set(changeset)
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
    }

    // Clear exhausted state when the operator updates limits so that future runs are
    // again possible (issue #478). A schedule exhausted by end_at is no longer
    // exhausted if end_at is extended or removed; similarly for max_runs.
    // The main UPDATE above already resets next_run_at via the or_else fallback
    // (existing.next_run_at was NULL → fresh next_run_after computation). Only
    // exhausted_at / exhausted_reason need a reset here.
    if existing.exhausted_at.is_some() {
        // For end_at: "limit removed" or "there is a valid next slot strictly before
        // the new end_at". Checking `end_at > now` is not sufficient. A schedule
        // can be legitimately exhausted before the cutoff wall-time when its last
        // valid slot is already dispatched (next_run_after >= end_at). Clear
        // exhaustion only when the schedule expression produces a new firing
        // inside the new window.
        // Special case: Manual schedules have no automatic next slot (next_run_after
        // returns None). So treat them as ok while the wall clock has not reached
        // the cutoff. Manual triggers are still allowed until end_at.
        let end_at_ok = ws.end_at.is_none_or(|new_end| {
            if matches!(ws.schedule, crate::policy::Schedule::Manual) {
                return now < new_end;
            }
            next_run_after(Some(&ws.schedule), now).is_some_and(|next| next < new_end)
        });
        let max_runs_ok = ws.max_runs.is_none_or(|max| {
            i64::from(existing.runs_started) < i64::from(i32::try_from(max).unwrap_or(i32::MAX))
        });
        if end_at_ok && max_runs_ok {
            diesel::update(dsl::harvest_schedules.find(existing.id))
                .set((
                    dsl::exhausted_at.eq(None::<crate::time::sql::SqlTimestamp>),
                    dsl::exhausted_reason.eq(None::<String>),
                    dsl::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
        }
    } else {
        // Active schedule: if the new limits are already violated, transition to
        // exhausted immediately rather than waiting for the next due tick (issue #478).
        // Take a max_runs lowered to the current runs_started, or an end_at moved
        // before next_run_at. Such a schedule must not linger as
        // active-but-never-runnable until the next tick processes it.
        let max_runs_now_violated = ws.max_runs.is_some_and(|max| {
            let max_i32 = i32::try_from(max).unwrap_or(i32::MAX);
            max_i32 > 0 && existing.runs_started >= max_i32
        });
        let end_at_now_violated = ws.end_at.is_some_and(|new_end| {
            // Manual schedules have no automatic next slot; only exhaust when the
            // wall clock has already reached the cutoff so manual triggers remain
            // possible until then.
            if matches!(ws.schedule, crate::policy::Schedule::Manual) {
                return now >= new_end;
            }
            // Preserve any overdue existing next_run_at that is still within the
            // window (e.g. downtime left next_run_at=10:00, end_at=10:30, now=11:00).
            // The scheduler must process that slot before we can declare exhaustion.
            if existing.next_run_at.is_some_and(|t| t < new_end) {
                return false;
            }
            next_run_after(Some(&ws.schedule), now).is_none_or(|next| next >= new_end)
        });
        if max_runs_now_violated || end_at_now_violated {
            let reason: &str = if max_runs_now_violated {
                "max_runs_exhausted"
            } else {
                "end_at_reached"
            };
            diesel::update(
                dsl::harvest_schedules
                    .find(existing.id)
                    .filter(dsl::exhausted_at.is_null()),
            )
            .set((
                dsl::exhausted_at.eq(Some(now).to_diesel()),
                dsl::exhausted_reason.eq(Some(reason)),
                dsl::next_run_at.eq(None::<crate::time::sql::SqlTimestamp>),
                dsl::updated_at.eq(now.to_diesel()),
            ))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
        }
    }

    // Clear auto_paused_at only when disabling the feature (limit = None or Some(0)).
    // A positive limit leaves the DB value untouched. A redeployment upsert then
    // never overwrites a concurrent failure-counter auto-pause, which the worker
    // completion path sets.
    let limit_disabled = ws.consecutive_failure_limit.is_none_or(|n| n == 0);
    if limit_disabled {
        diesel::update(dsl::harvest_schedules.find(existing.id))
            .set(dsl::auto_paused_at.eq(None::<crate::time::sql::SqlTimestamp>))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
    }

    let row = dsl::harvest_schedules
        .find(existing.id)
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(AppliedScheduleUpdate::Updated(Box::new(row)))
}

pub use crate::schedule_patch::WorkflowSchedulePatch;

/// Typed outcome of [`update_workflow_schedule`].
#[derive(Debug)]
pub enum ScheduleUpdateOutcome {
    /// The row was updated in place; the re-selected row is returned
    /// (boxed: the row is much larger than the other variants).
    Updated(Box<HarvestSchedule>),
    /// No `harvest_schedules` row with the given id exists on this shard.
    NotFound,
    /// The row is a DAG schedule (`dag_name IS NOT NULL`) — DAG schedules
    /// are owned by `PATCH /dags/{dag_name}`, not this updater.
    DagSchedule,
    /// A scheduler replica currently holds a live (unexpired) #350 fire
    /// claim on the row — the fire is in flight. Nothing was written; retry
    /// shortly (the claim lease is bounded at ~30 s).
    ClaimLive,
}

/// Merge a [`WorkflowSchedulePatch`] over an existing `harvest_schedules` row
/// into the full [`WorkflowSchedule`] the shared update body consumes.
///
/// Only fields present in the patch change. Everything else round-trips from
/// the stored row. `schedule_expr` is re-parsed with the tick loop's lenient
/// rules, so an unparseable/NULL expression becomes `Schedule::Manual`.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the row has no `workflow_name` (not
/// a workflow schedule). Also returns it when the patch leaves `retry_policy`
/// untouched but the stored JSON does not deserialize as a `RetryPolicy`. The
/// loud error beats a silent drop of the stored policy to NULL on an unrelated
/// edit. Repair the row by explicitly setting or clearing the policy.
///
/// # Jitter
///
/// The default fire jitter applies on create only (issue #1792). The stored
/// row does not record whether its `jitter_secs` came from the default or
/// from an explicit request. The merge therefore never re-derives jitter: a
/// patch that changes `schedule` keeps the stored jitter unless the same
/// patch sets `jitter`. A value equality check against the old cadence's
/// default cannot tell an explicit `jitter_secs: 0` from the interval default.
/// Such a check would turn that opt-out into 10 s on a move to a five-field
/// cron. That breaks the partial-update contract.
fn merge_schedule_patch(
    existing: &HarvestSchedule,
    patch: &WorkflowSchedulePatch,
) -> HarvestResult<WorkflowSchedule> {
    let workflow_name = existing.workflow_name.clone().ok_or_else(|| {
        HarvestError::Config(format!(
            "schedule {} has no workflow_name; not a workflow schedule",
            existing.id
        ))
    })?;
    let existing_schedule = existing
        .schedule_expr
        .as_deref()
        .and_then(parse_schedule_from_expr)
        .unwrap_or(Schedule::Manual);
    // Reconstruct the stored catchup policy without the legacy-bool fallback.
    // A NULL policy column stays None. An unrelated patch then never converts
    // a legacy-bool row into an explicit-policy row.
    let existing_catchup_policy = existing.catchup_policy.as_deref().map(|_| {
        crate::policy::CatchupPolicy::from_db(
            existing.catchup_policy.as_deref(),
            existing.catchup_window_secs,
            existing.catchup,
        )
    });
    // When the patch does not touch `retry_policy`, the stored JSON must
    // round-trip through the typed struct, because the shared update body
    // re-serializes it. A stored value that fails to deserialize is an error.
    // An unrelated patch must not silently drop it to NULL. The operator
    // repairs the row by explicitly setting or clearing `retry_policy`.
    let merged_retry_policy: Option<crate::policy::RetryPolicy> = match patch.retry_policy.as_ref()
    {
        Some(new) => new.clone(),
        None => match existing.retry_policy.as_ref() {
            Some(stored) => Some(serde_json::from_value(stored.clone()).map_err(|e| {
                HarvestError::Config(format!(
                    "stored retry_policy for schedule {} is not a valid RetryPolicy ({e}); \
                         set or clear retry_policy explicitly in the patch to repair it",
                    existing.id
                ))
            })?),
            None => None,
        },
    };

    let jitter = patch
        .jitter
        .unwrap_or_else(|| Duration::from_secs(u64::try_from(existing.jitter_secs).unwrap_or(0)));
    Ok(WorkflowSchedule {
        workflow_name,
        dag_name: None,
        schedule: patch.schedule.clone().unwrap_or(existing_schedule),
        input: patch
            .input
            .clone()
            .or_else(|| existing.workflow_input.clone())
            .unwrap_or(serde_json::Value::Null),
        catchup: patch.catchup.unwrap_or(existing.catchup),
        max_active_runs: patch
            .max_active_runs
            .unwrap_or_else(|| u32::try_from(existing.max_active_runs).unwrap_or(0)),
        // Not consulted by the shared update body (pause state is managed via
        // pause/resume) — carried through for completeness only.
        paused: existing.is_paused,
        queue_name: patch
            .queue_name
            .clone()
            .or_else(|| existing.queue_name.clone())
            .unwrap_or_else(|| "default".to_string()),
        jitter,
        overlap_policy: patch
            .overlap_policy
            .unwrap_or_else(|| OverlapPolicy::from_db(&existing.overlap_policy)),
        buffer_all_max: patch
            .buffer_all_max
            .unwrap_or_else(|| u32::try_from(existing.buffer_all_max).unwrap_or(0)),
        // Not persisted on harvest_schedules; nothing to preserve.
        execution_timeout: None,
        // Not persisted on harvest_schedules; nothing to preserve (issue #617).
        chain_execution_timeout: None,
        calendar: patch
            .calendar
            .as_ref()
            .map_or_else(|| existing.calendar_name.clone(), Clone::clone),
        skip_policy: patch
            .skip_policy
            .unwrap_or_else(|| crate::policy::SkipPolicy::from_db(&existing.skip_policy)),
        consecutive_failure_limit: patch.consecutive_failure_limit.unwrap_or_else(|| {
            existing
                .consecutive_failure_limit
                .map(|n| u32::try_from(n).unwrap_or(0))
        }),
        end_at: patch.end_at.unwrap_or(existing.end_at),
        // Normalize 0 → None on both arms: callers passing max_runs=0 intend
        // "no limit" (mirrors the create path).
        max_runs: patch.max_runs.map_or_else(
            || {
                existing
                    .max_runs
                    .and_then(|n| u32::try_from(n).ok())
                    .filter(|&n| n > 0)
            },
            |new| new.filter(|&n| n > 0),
        ),
        catchup_policy: patch.catchup_policy.unwrap_or(existing_catchup_policy),
        retry_policy: merged_retry_policy,
        // Not persisted on harvest_schedules — it is a registration-time signal
        // consumed by `register_workflow_schedules_for_shard`, re-applied from
        // the builder on every startup. A reloaded/patched row defaults to the
        // single-shard behaviour (issue #796).
        all_writable_shards: false,
    })
}

/// Apply a partial in-place update to an existing workflow schedule row,
/// keyed by its `harvest_schedules.id` (issue #771).
///
/// The row's identity (`schedule_id`) is never changed — #488 carryover
/// lineage, the `sched:{schedule_id}:…` workflow-id namespace, and #534 run
/// history all keep resolving. Pause state, pause metadata, `runs_started`,
/// `last_run_at`, and `consecutive_failure_count` are preserved.
///
/// The merged spec is validated before any write and the whole operation
/// runs in a single transaction, so a rejected patch writes nothing.
/// `next_run_at` is recomputed anchored at now only when the effective
/// schedule expression actually changed (mirroring the registration upsert);
/// otherwise the pending value is preserved.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the merged spec fails validation
/// (invalid cron expression, unknown timezone, zero interval, interval over
/// `MAX_INTERVAL_PERIOD`) and [`HarvestError::Database`] on connection/query failure. Row-state
/// conditions (missing row, DAG row, live fire claim) are reported through
/// [`ScheduleUpdateOutcome`], not errors.
pub async fn update_workflow_schedule(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    patch: &WorkflowSchedulePatch,
) -> HarvestResult<ScheduleUpdateOutcome> {
    update_workflow_schedule_with_codecs(
        conn,
        schedule_id,
        patch,
        &crate::store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`update_workflow_schedule`], storing a patched input through `codecs`
/// (issue #2043).
///
/// An input the patch leaves out keeps its stored form.
///
/// # Errors
///
/// As [`update_workflow_schedule`]. Also fails when the new input does not
/// encode.
pub async fn update_workflow_schedule_with_codecs(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    patch: &WorkflowSchedulePatch,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<ScheduleUpdateOutcome> {
    use crate::schema::harvest_schedules::dsl;
    use diesel_async::AsyncConnection;

    Box::pin(conn.transaction(async |conn| {
        // FOR UPDATE: serialize this PATCH against a concurrent scheduler
        // tick (whose claim/advance/finalize UPDATEs take the row lock)
        // and against peer PATCHes. Without the lock, a full
        // claim→advance→clear-claim cycle can commit between this SELECT and
        // the guarded UPDATE below. The merge then writes back stale values:
        // `next_run_at` (re-arming an already-fired slot → double fire),
        // `buffered_runs`, and the `runs_started` basis for the #478
        // exhaustion reconciliation. Two concurrent PATCHes likewise silently
        // lose one side's fields.
        let existing: Option<HarvestSchedule> = dsl::harvest_schedules
            .find(schedule_id)
            .select(HarvestSchedule::as_select())
            .for_update()
            .first(conn)
            .await
            .optional()
            .map_err(crate::error::database_error)?;
        let Some(existing) = existing else {
            return Ok(ScheduleUpdateOutcome::NotFound);
        };
        if existing.dag_name.is_some() || existing.workflow_name.is_none() {
            return Ok(ScheduleUpdateOutcome::DagSchedule);
        }

        // Encode the new input only now. A missing row and a DAG row return
        // their outcome first, so a down encoder changes neither (issue #2043).
        let mut stored_patch = patch.clone();
        stored_patch.input = codecs.encode_column_opt(patch.input.as_ref())?;

        // Validate the MERGED spec (e.g. new cron + existing timezone)
        // before any write; a Config error rolls the transaction back.
        let merged = merge_schedule_patch(&existing, &stored_patch)?;
        crate::policy::validate_schedule(&merged.schedule).map_err(HarvestError::Config)?;
        // The merge keeps the stored jitter on a cadence change (issue #1792).
        // The new cadence must still hold it.
        crate::policy::validate_jitter(&merged.schedule, merged.jitter)
            .map_err(HarvestError::Config)?;

        match apply_workflow_schedule_update(conn, &merged, &existing, true).await? {
            AppliedScheduleUpdate::Updated(row) => Ok(ScheduleUpdateOutcome::Updated(row)),
            AppliedScheduleUpdate::SkippedLiveClaim => {
                // 0 rows can also mean the row vanished between our SELECT
                // and UPDATE (concurrent delete) — distinguish it.
                let still_exists: bool = diesel::select(diesel::dsl::exists(
                    dsl::harvest_schedules.find(schedule_id),
                ))
                .get_result(conn)
                .await
                .map_err(crate::error::database_error)?;
                if still_exists {
                    Ok(ScheduleUpdateOutcome::ClaimLive)
                } else {
                    Ok(ScheduleUpdateOutcome::NotFound)
                }
            }
        }
    }))
    .await
}

/// A change to the override of one code-declared workflow schedule
/// (issue #2386).
#[derive(Debug, Clone, Copy)]
pub struct WorkflowOverrideRequest<'a> {
    /// The `harvest_schedules.id` of the row.
    pub schedule_id: uuid::Uuid,
    /// The code value of the schedule, as the builder declares it.
    pub code: &'a WorkflowSchedule,
    /// The fields to set. The store encodes `input` with the codecs.
    pub patch: &'a WorkflowSchedulePatch,
    /// Delete the stored override before `patch` merges.
    pub clear: bool,
    /// The actor that makes the change.
    pub actor: &'a str,
    /// The operator's stated reason, if any.
    pub reason: Option<&'a str>,
}

/// The result of [`update_code_declared_workflow_schedule`].
#[derive(Debug)]
pub struct WorkflowOverrideUpdate {
    /// The row outcome, as for [`update_workflow_schedule`].
    pub outcome: ScheduleUpdateOutcome,
    /// The stored override after the call. `None` when no field is left.
    pub stored: Option<crate::schedule_override::WorkflowScheduleOverride>,
}

/// Change the override of a code-declared workflow schedule (issue #2386).
///
/// The tick converges a code-declared row to its code value. So an in-place
/// edit through [`update_workflow_schedule`] lasts one tick. This call stores
/// the change as an override instead, and the tick applies it before it
/// converges the row. The precedence is override, then code.
///
/// The call converges the row in the same transaction, so the returned row
/// shows the effective value. It writes nothing when the merged value fails
/// validation, and nothing when a live fire claim holds the row. The guard
/// and the `next_run_at` rules are those of [`update_workflow_schedule`].
///
/// `codecs` encodes the input of the row and of the override, and decodes
/// the stored override input. So the next fire takes the new input, and the
/// stored input is ciphertext under an active codec.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when the row belongs to another workflow,
/// when the merged value is invalid, or when the stored override input does
/// not decode. A clear never decodes it. Returns [`HarvestError::Database`]
/// on a failed read or write.
pub async fn update_code_declared_workflow_schedule(
    conn: &mut AsyncPgConnection,
    request: &WorkflowOverrideRequest<'_>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<WorkflowOverrideUpdate> {
    use crate::schedule_override as overrides;
    use crate::schema::harvest_schedules::dsl;
    use diesel_async::AsyncConnection;

    let workflow_name = request.code.workflow_name.as_str();
    Box::pin(conn.transaction(async |conn| {
        // A scheduler pass that holds this lock finishes its write first. A
        // later pass sees the new fingerprint and does not undo this change.
        // The pass takes this lock before the row lock, so this call does too.
        wait_for_registration_lock(conn).await?;
        // FOR UPDATE, as in `update_workflow_schedule_with_codecs`: it orders
        // this change against a fire of the same row.
        let existing: Option<HarvestSchedule> = dsl::harvest_schedules
            .find(request.schedule_id)
            .select(HarvestSchedule::as_select())
            .for_update()
            .first(conn)
            .await
            .optional()
            .map_err(crate::error::database_error)?;
        let Some(existing) = existing else {
            return Ok(WorkflowOverrideUpdate {
                outcome: ScheduleUpdateOutcome::NotFound,
                stored: None,
            });
        };
        if existing.dag_name.is_some() || existing.workflow_name.is_none() {
            return Ok(WorkflowOverrideUpdate {
                outcome: ScheduleUpdateOutcome::DagSchedule,
                stored: None,
            });
        }
        if existing.workflow_name.as_deref() != Some(workflow_name) {
            return Err(HarvestError::Config(format!(
                "schedule {} belongs to workflow {:?}, not to '{workflow_name}'",
                existing.id, existing.workflow_name
            )));
        }

        // The row lock above already orders two patches of this schedule.
        // The override lock keeps the read-modify-write sound on its own.
        // A clear never decodes the stored row, so it also removes a row that
        // no longer decodes. A new input never decodes the old one.
        let stored = if request.clear {
            overrides::lock_workflow_override_row(conn, workflow_name).await?;
            None
        } else if request.patch.input.is_some() {
            overrides::lock_workflow_override_without_input(conn, workflow_name).await?
        } else {
            overrides::lock_workflow_override(conn, workflow_name, codecs).await?
        };
        let base = stored
            .as_ref()
            .map(|value| value.fields.clone())
            .unwrap_or_default();
        let merged = overrides::merge_workflow_fields(request.patch, &base);
        let effective = overrides::validate_effective_workflow(request.code, &merged)?;

        // The row update runs first. On a live claim it writes nothing, so
        // the override is not stored either and the caller can retry.
        let stored_ws = schedule_for_storage(&effective, codecs)?;
        match apply_workflow_schedule_update(conn, &stored_ws, &existing, true).await? {
            AppliedScheduleUpdate::Updated(row) => {
                overrides::store_workflow_override(
                    conn,
                    workflow_name,
                    &merged,
                    request.actor,
                    request.reason,
                    codecs,
                )
                .await?;
                let stored = overrides::get_workflow_override(conn, workflow_name, codecs).await?;
                Ok(WorkflowOverrideUpdate {
                    outcome: ScheduleUpdateOutcome::Updated(row),
                    stored,
                })
            }
            AppliedScheduleUpdate::SkippedLiveClaim => Ok(WorkflowOverrideUpdate {
                outcome: ScheduleUpdateOutcome::ClaimLive,
                stored,
            }),
        }
    }))
    .await
}

/// Derive a deterministic, idempotent `workflow_id` for a scheduled run.
///
/// The id is stable across retries. The scheduler can tick twice before it
/// updates `last_run_at`. `RejectDuplicate` then reports the already-created
/// execution, and the scheduler treats that slot as dispatched.
fn scheduled_workflow_id(
    schedule_id: uuid::Uuid,
    workflow_name: &str,
    scheduled_for: Timestamp,
) -> String {
    // The id keeps the `chrono` split: floored seconds and a fraction that is
    // never negative. jiff truncates both parts toward zero before 1970.
    let (seconds, nanos) = crate::time::chrono_split(scheduled_for);
    let micros = nanos / 1_000;
    if micros == 0 {
        format!("sched:{schedule_id}:{workflow_name}:{seconds}")
    } else {
        format!("sched:{schedule_id}:{workflow_name}:{seconds}.{micros:06}")
    }
}

/// Returns the legacy scheduled workflow id, which has no schedule id.
///
/// A backfill precheck uses it to match a run that older code stored. The
/// id keeps the `chrono` split, so it matches those stored ids byte for byte.
#[must_use]
pub fn legacy_scheduled_workflow_id(name: &str, scheduled_for: Timestamp) -> String {
    let (seconds, nanos) = crate::time::chrono_split(scheduled_for);
    let micros = nanos / 1_000;
    if micros == 0 {
        format!("sched:{name}:{seconds}")
    } else {
        format!("sched:{name}:{seconds}.{micros:06}")
    }
}

/// Public re-export of `scheduled_workflow_id` for use in the backfill handler.
#[must_use]
pub fn scheduled_workflow_id_pub(
    schedule_id: uuid::Uuid,
    workflow_name: &str,
    scheduled_for: Timestamp,
) -> String {
    scheduled_workflow_id(schedule_id, workflow_name, scheduled_for)
}

/// Public re-export of `next_run_after` for use in [`crate::calendar`] preview helpers.
#[must_use]
pub fn next_run_after_pub(schedule: Option<&Schedule>, reference: Timestamp) -> Option<Timestamp> {
    next_run_after(schedule, reference)
}

const fn scheduled_workflow_reuse_policy() -> WorkflowIdReusePolicy {
    WorkflowIdReusePolicy::RejectDuplicate
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ScheduledStartOutcome {
    Created { exec_id: ExecutionId, state: String },
    Duplicate { exec_id: ExecutionId, state: String },
}

impl ScheduledStartOutcome {
    const fn created(&self) -> bool {
        matches!(self, Self::Created { .. })
    }

    const fn exec_id(&self) -> ExecutionId {
        match self {
            Self::Created { exec_id, .. } | Self::Duplicate { exec_id, .. } => *exec_id,
        }
    }

    fn state(&self) -> &str {
        match self {
            Self::Created { state, .. } | Self::Duplicate { state, .. } => state,
        }
    }
}

fn scheduled_start_outcome(
    result: HarvestResult<StartedWorkflowExecution>,
) -> HarvestResult<ScheduledStartOutcome> {
    match result {
        Ok(started) if started.created => Ok(ScheduledStartOutcome::Created {
            exec_id: started.exec_id,
            state: started.state,
        }),
        Ok(started) => Ok(ScheduledStartOutcome::Duplicate {
            exec_id: started.exec_id,
            state: started.state,
        }),
        Err(HarvestError::AlreadyExists {
            existing_exec_id,
            existing_state,
        }) => Ok(ScheduledStartOutcome::Duplicate {
            exec_id: existing_exec_id,
            state: existing_state,
        }),
        Err(error) => Err(error),
    }
}

/// Process due workflow-schedule rows and dispatch workflow starts.
/// Parse a stored `schedule_expr` string back into a [`Schedule`] variant.
///
/// The format written by `schedule_expr` is `"cron:<expr>"`, `"interval:<secs>"`,
/// or `"manual"`. Unrecognised strings return `None` and the row is treated as
/// `Schedule::Manual` (no automatic `next_run_at`).
#[must_use]
pub fn parse_schedule_from_expr_pub(expr: &str) -> Option<Schedule> {
    parse_schedule_from_expr(expr)
}

fn parse_schedule_from_expr(expr: &str) -> Option<Schedule> {
    if let Some(rest) = expr.strip_prefix("cron_tz:") {
        // Format: "cron_tz:<tz>:<expr>" where <tz> is an IANA name that may
        // contain one colon (e.g. nothing — IANA names use '/'). We split on
        // the first colon after the prefix to separate tz from the cron expr.
        let (tz, cron_expr) = rest.split_once(':')?;
        return Some(Schedule::CronInTimezone {
            expr: cron_expr.to_string(),
            tz: tz.to_string(),
        });
    }
    expr.strip_prefix("cron:").map_or_else(
        || {
            expr.strip_prefix("interval:")
                .and_then(|s| s.parse::<u64>().ok())
                .map(|secs| Schedule::Interval(Duration::from_secs(secs)))
        },
        |cron| Some(Schedule::Cron(cron.to_string())),
    )
}

/// The workflow schedules due at `now`, oldest slot first.
///
/// The tick fires each of them through
/// [`claim_and_fire_workflow_schedule`]. The world simulation of issue #2002
/// reads the due list with this function too, so its scan cannot drift
/// from the tick.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the read fails.
#[doc(hidden)]
pub async fn due_workflow_schedules(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
) -> HarvestResult<Vec<HarvestSchedule>> {
    use crate::schema::harvest_schedules::dsl;

    dsl::harvest_schedules
        .filter(dsl::workflow_name.is_not_null())
        .filter(dsl::is_paused.eq(false))
        // Auto-paused schedules (issue #360) are excluded from the due list.
        .filter(dsl::auto_paused_at.is_null())
        // Exhausted schedules (issue #478) are permanently terminal — never re-fire.
        .filter(dsl::exhausted_at.is_null())
        .filter(dsl::next_run_at.is_not_null())
        .filter(dsl::next_run_at.le(now.to_diesel()))
        .order(dsl::next_run_at.asc())
        .select(HarvestSchedule::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

#[allow(clippy::too_many_lines)]
async fn tick_workflow_schedules(
    conn: &mut AsyncPgConnection,
    current_shard: ShardId,
    registered_dags: &DagCatalog,
    peer_dags: &BTreeSet<String>,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    active_gates: &[crate::admission_gate::AdmissionGate],
) -> HarvestResult<()> {
    use crate::schema::harvest_schedules::dsl;

    let now = Timestamp::now();

    let due = due_workflow_schedules(conn, now).await?;

    for schedule in due {
        let Some(ref wf_name) = schedule.workflow_name else {
            continue;
        };
        if fired_by_a_peer(schedule.dag_name.as_ref(), peer_dags) {
            continue;
        }

        if let Some(ref dag_name) = schedule.dag_name
            && !registered_dags.contains_key(dag_name)
        {
            tracing::info!(
                workflow_name = %wf_name,
                dag_name = %dag_name,
                "harvest DAG workflow schedule skipped: DAG is no longer registered"
            );
            metrics.record_schedule_skipped("dag", dag_name, "dag_not_registered");
            crate::schedule_decision::record_decision_graceful(
                conn,
                Some(&**metrics),
                Some(schedule.id),
                dag_name,
                "dag",
                "skipped",
                "dag_not_registered",
                Some(serde_json::json!({
                    "workflow_name": wf_name,
                })),
                now,
                now,
                i16::try_from(current_shard.as_i32()).unwrap_or(0),
            )
            .await;
            diesel::update(dsl::harvest_schedules.find(schedule.id))
                .set((
                    dsl::next_run_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
                    dsl::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
            continue;
        }

        claim_and_fire_workflow_schedule(
            conn,
            &schedule,
            now,
            current_shard,
            registered_dags,
            registry,
            metrics,
            active_gates,
        )
        .await?;
    }

    Ok(())
}

/// Claim one due workflow-schedule slot (issue #350 HA claim) and fire it from
/// a **fresh post-claim read** of the row (issue #771 AC7).
///
/// `snapshot` is the row as loaded by the caller's due-list SELECT. It can be
/// stale by the time the claim is attempted. An in-place edit
/// (`PATCH /admin/schedules/{id}`, issue #771) that does not rewrite
/// `next_run_at` is an input/queue/policy-only edit. It can commit between the
/// due-list SELECT and the claim UPDATE without invalidating the claim's
/// `next_run_at` guard. A fire from the pre-claim snapshot then dispatches
/// the slot with the pre-edit input/queue/policies. So after it wins the claim,
/// this function re-reads the row. It re-derives everything the fire consumes
/// from the fresh row: input, queue, parsed schedule expression, and the
/// catchup/overlap/retry policies. The PATCH's own live-claim guard
/// (`ClaimLive` → 409) fences edits that arrive *after* the claim. So the
/// fresh row is authoritative for the whole fire. Cadence edits (which rewrite
/// `next_run_at`) were already fenced by the claim's `next_run_at` guard.
///
/// This mirrors the pre-existing fresh re-read of `consecutive_failure_count`
/// / `auto_paused_at` inside `tick_one_workflow_schedule`. That re-read exists
/// for exactly this stale-snapshot bug class (issue #360 / #1928).
///
/// Exposed `#[doc(hidden)] pub` so integration tests can drive the
/// stale-snapshot race deterministically. A test hands in a stale snapshot
/// while the DB row already carries the edited values.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the claim UPDATE or the post-claim
/// re-read fails. A `tick_one_workflow_schedule` failure is logged and the
/// claim released, not propagated. That matches the caller's pre-existing
/// continue-to-next-schedule semantics.
#[doc(hidden)]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub async fn claim_and_fire_workflow_schedule(
    conn: &mut AsyncPgConnection,
    snapshot: &HarvestSchedule,
    now: Timestamp,
    current_shard: ShardId,
    registered_dags: &DagCatalog,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    active_gates: &[crate::admission_gate::AdmissionGate],
) -> HarvestResult<()> {
    use crate::schema::harvest_schedules::dsl;

    let Some(snapshot_wf_name) = snapshot.workflow_name.as_deref() else {
        return Ok(());
    };
    let Some(logical_date) = snapshot.next_run_at else {
        return Ok(());
    };

    // ── HA claim (issue #350) ─────────────────────────────────────────────
    // Atomically claim this due slot so concurrent replicas in a multi-
    // replica deployment never double-fire the same schedule.
    //
    // The UPDATE guards on both the claim expiry (fire_claim_token IS NULL
    // OR fire_claimed_until < NOW()) AND the logical slot (next_run_at =
    // logical_date). The next_run_at guard prevents a stale-snapshot race.
    // If a peer has already fired this slot and advanced next_run_at, this
    // claim UPDATE matches zero rows and the tick skips cleanly.
    //
    // The token is generated client-side so the error cleanup path can
    // reference it. A slow late-running tick then cannot clear a successor
    // replica's live claim after the 30 s TTL expires.
    //
    // Crash-recovery window: if this replica crashes after the claim but
    // before it advances next_run_at, the claim expires after 30 s. Any
    // healthy peer then retries the slot on its next tick.
    let my_claim_token = uuid::Uuid::new_v4();
    let claim_rows_affected: usize = diesel::sql_query(
        "UPDATE harvest_schedules \
         SET fire_claim_token = $1, \
             fire_claimed_until = NOW() + INTERVAL '30 seconds' \
         WHERE id = $2 \
           AND next_run_at = $3 \
           AND (fire_claim_token IS NULL OR fire_claimed_until < NOW())",
    )
    .bind::<diesel::sql_types::Uuid, _>(my_claim_token)
    .bind::<diesel::sql_types::Uuid, _>(snapshot.id)
    .bind::<diesel::sql_types::Timestamptz, _>(logical_date.to_diesel())
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;

    if claim_rows_affected == 0 {
        metrics.record_schedule_fire_attempt(snapshot_wf_name, "lost_race");
        tracing::debug!(
            schedule_id = %snapshot.id,
            workflow_name = %snapshot_wf_name,
            "harvest: schedule slot claim lost to peer replica; skipping this tick"
        );
        return Ok(());
    }
    metrics.record_schedule_fire_attempt(snapshot_wf_name, "claimed");

    // Chaos: kill/delay after the HA claim UPDATE commits but before the fire —
    // the #350 window where the claiming replica crashes mid-fire. The 30 s
    // claim TTL must expire and a healthy peer must re-fire the slot exactly
    // once (AC4).
    crate::chaos_point!(SCHED_AFTER_CLAIM);

    // ── Post-claim refresh (issue #771 AC7) ───────────────────────────────
    // Never fire from the pre-claim snapshot. Re-read the row now that the
    // claim is held. A non-cadence edit that committed between the due-list
    // SELECT and the claim then reaches this very fire.
    let fresh: Option<HarvestSchedule> = dsl::harvest_schedules
        .find(snapshot.id)
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    let Some(schedule) = fresh else {
        // The row was deleted between the claim and the re-read; the claim
        // died with the row and there is nothing to fire or release.
        return Ok(());
    };
    let schedule = &schedule;
    let Some(ref wf_name) = schedule.workflow_name else {
        // Defensive only: workflow_name is immutable through every mutation
        // path (the PATCH route rejects it as not editable).
        return Ok(());
    };
    // Parse the schedule expression stored in the DB row. This covers both
    // in-process registered schedules and schedules created via the API
    // (which are DB-only and do not appear in the in-memory list).
    let parsed_schedule = schedule
        .schedule_expr
        .as_deref()
        .and_then(parse_schedule_from_expr);
    let catchup_policy = crate::policy::CatchupPolicy::from_db(
        schedule.catchup_policy.as_deref(),
        schedule.catchup_window_secs,
        schedule.catchup,
    );

    // issue #377: the gate check runs AFTER the HA claim. Otherwise every
    // replica records a skip metric and advances next_run_at for the same
    // slot. Only the replica that wins the claim skips or fires the slot.
    {
        let queue_name = schedule.queue_name.as_deref().unwrap_or("default");
        // Look up DAG metadata by dag_name, not wf_name. An owner-scoped gate
        // then matches even when the workflow name differs from the DAG name
        // (e.g. unified DAG aliases).
        let dag_lookup_key = schedule.dag_name.as_deref().unwrap_or(wf_name.as_str());
        let owner = registry
            .workflows
            .get(wf_name.as_str())
            .and_then(|i| i.owner)
            .or_else(|| {
                registered_dags
                    .get(dag_lookup_key)
                    .and_then(|d| d.owner.as_deref())
            });
        if let Some(gate) = crate::admission_gate::check_admission(
            active_gates,
            wf_name,
            queue_name,
            current_shard.as_i32(),
            owner,
        ) {
            let gate_id_str = gate.id.to_string();
            tracing::info!(
                workflow_name = %wf_name,
                gate_id = %gate_id_str,
                reason = %gate.reason,
                "harvest: schedule fire skipped due to admission gate"
            );
            metrics.record_schedule_skipped("workflow", wf_name, "admission_blocked");
            // issue #618: the scheduler is a *gated* producer. A schedule fire
            // blocked by an active gate must ALSO appear in
            // harvest.admission.blocked (the "zero-uncounted gated producer"
            // contract), besides the schedule_skipped signal above. Pass the
            // matched gate's scope kind + reason, as every other gated producer's
            // block-count call does.
            metrics.record_admission_blocked(gate.scope.kind_str(), &gate.reason);
            crate::schedule_decision::record_decision_graceful(
                conn,
                Some(&**metrics),
                Some(schedule.id),
                wf_name,
                "workflow",
                "skipped",
                "admission_blocked",
                Some(serde_json::json!({
                    "gate_id": gate_id_str,
                    "reason": gate.reason,
                })),
                now,
                now,
                i16::try_from(current_shard.as_i32()).unwrap_or(0),
            )
            .await;
            // Advance next_run_at and clear the claim token so the next
            // tick can re-claim this schedule immediately. Without clearing
            // the token, the claim would block other replicas for up to the
            // full 30 s TTL before they could re-examine the slot.
            let next_run = next_run_after(parsed_schedule.as_ref(), now);
            let _ = diesel::sql_query(
                "UPDATE harvest_schedules \
                 SET next_run_at = $1, \
                     updated_at = $2, \
                     fire_claim_token = NULL, \
                     fire_claimed_until = NULL \
                 WHERE id = $3 AND fire_claim_token = $4",
            )
            .bind::<diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>, _>(
                next_run.to_diesel(),
            )
            .bind::<diesel::sql_types::Timestamptz, _>(now.to_diesel())
            .bind::<diesel::sql_types::Uuid, _>(schedule.id)
            .bind::<diesel::sql_types::Uuid, _>(my_claim_token)
            .execute(conn)
            .await;
            return Ok(());
        }
    }

    if let Err(error) = tick_one_workflow_schedule(
        conn,
        wf_name,
        catchup_policy,
        parsed_schedule.as_ref(),
        schedule,
        logical_date,
        now,
        current_shard,
        my_claim_token,
        registered_dags,
        registry,
        metrics,
    )
    .await
    {
        tracing::warn!(
            error = %error, workflow_name = %wf_name,
            "harvest: workflow schedule tick failed; continuing to next schedule"
        );
        // Release this tick's claim on error, so a peer can retry promptly.
        release_fire_claim(conn, schedule.id, my_claim_token).await;
    }

    Ok(())
}

/// Clear a fire claim, but only while `claim_token` still holds it.
///
/// The token fence stops a late caller from clearing a peer's claim after the
/// 30 s TTL. This is best effort: a claim that is not cleared expires.
async fn release_fire_claim(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    claim_token: uuid::Uuid,
) {
    if let Err(error) = diesel::sql_query(
        "UPDATE harvest_schedules \
         SET fire_claim_token = NULL, fire_claimed_until = NULL \
         WHERE id = $1 AND fire_claim_token = $2",
    )
    .bind::<diesel::sql_types::Uuid, _>(schedule_id)
    .bind::<diesel::sql_types::Uuid, _>(claim_token)
    .execute(conn)
    .await
    {
        tracing::debug!(
            error = %error,
            schedule_id = %schedule_id,
            "harvest: could not release the fire claim; it expires after its TTL"
        );
    }
}

/// Load up to `limit` of the oldest scheduled RUNNING/PAUSED execution ids
/// under `schedule_id`, shared by `cancel_in_flight_runs` and
/// `terminate_in_flight_runs`.
///
/// Filters by `schedule_id` alone -- NOT also by `workflow_name` -- rather than the
/// `sched:` workflow-id prefix. Workflow-retry executions carry a UUID `workflow_id`
/// but link back to the originating schedule via the `schedule_id` FK, so they are
/// included. Operator-triggered manual runs have `schedule_id = NULL`, so they are
/// not targeted. `schedule_id` is unique to one schedule, so it alone is the correct,
/// sufficient scope. A workflow-name filter on top of it is redundant for a
/// same-type schedule. It is wrong for one whose `ctx.continue_as_new_as(...)` (#803)
/// successor carries this `schedule_id` under a DIFFERENT `workflow_name`. That
/// filter silently excludes such a successor from overlap cleanup (issue #1160).
/// Orders by `started_at ASC` (oldest first) and pushes `limit` into the query
/// itself rather than loading every match and truncating in Rust.
#[cfg(feature = "db")]
async fn load_overlap_cleanup_targets(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    limit: u32,
) -> HarvestResult<Vec<uuid::Uuid>> {
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::schedule_id.eq(Some(schedule_id)))
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        // Exclude manual-trigger runs: attributing them to the schedule (issue #534)
        // must not make them targets for automatic overlap-cleanup. Scheduled and
        // backfill runs remain eligible; NULL origin (pre-migration) is included for
        // backward compatibility.
        .filter(harvest_workflow_executions_ext::origin.is_null().or(
            harvest_workflow_executions_ext::origin.ne(crate::execution::ORIGIN_MANUAL_TRIGGER),
        ))
        .order(harvest_workflow_executions::started_at.asc())
        .limit(i64::from(limit))
        .select(harvest_workflow_executions::id)
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Cancel up to `max_to_cancel` of the oldest in-flight runs under `schedule_id`
/// (see [`load_overlap_cleanup_targets`] for selection).
#[cfg(feature = "db")]
async fn cancel_in_flight_runs(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    reason: &str,
    max_to_cancel: u32,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<u32> {
    use crate::execution::cancel_workflow_execution;

    let running_ids = load_overlap_cleanup_targets(conn, schedule_id, max_to_cancel).await?;

    let mut count: u32 = 0;
    for raw_id in running_ids {
        let exec_id = ExecutionId::from_uuid(raw_id);
        match cancel_workflow_execution(conn, exec_id, reason, metrics).await {
            // Issue #1984: a deferred cancel frees no slot until the run's
            // open non-cancellable block closes.
            Ok(cancelled) if cancelled.deferred => {}
            Ok(_) => count += 1,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    exec_id = %exec_id,
                    "harvest: CancelOther could not cancel in-flight execution; skipping"
                );
            }
        }
    }
    Ok(count)
}

/// Terminate up to `max_to_terminate` of the oldest in-flight runs under
/// `schedule_id` (see [`load_overlap_cleanup_targets`] for selection).
#[cfg(feature = "db")]
async fn terminate_in_flight_runs(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    reason: &str,
    max_to_terminate: u32,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<u32> {
    use crate::execution::terminate_workflow_execution;

    let active_ids = load_overlap_cleanup_targets(conn, schedule_id, max_to_terminate).await?;

    let mut count: u32 = 0;
    for raw_id in active_ids {
        let exec_id = ExecutionId::from_uuid(raw_id);
        match terminate_workflow_execution(conn, exec_id, reason, metrics).await {
            Ok(_) => count += 1,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    exec_id = %exec_id,
                    "harvest: TerminateOther could not terminate in-flight execution; skipping"
                );
            }
        }
    }
    Ok(count)
}

/// Emit the bounded-catchup drop audit for a recovery tick that dropped
/// `dropped` missed slots.
///
/// The audit is skip metrics, one aggregated decision row, and the
/// `last_catchup_dropped`/`last_catchup_at` recovery columns.
///
/// Call this **only** on a path that commits an advanced `next_run_at` past the
/// dropped slots (overlap Drop/Buffer early-returns and the dispatch finalize).
/// Never call it before a fallible dispatch. A transient failure can leave
/// `next_run_at` unchanged, and the drops are then re-recorded when the same
/// slots are retried (issue #484 / #2174). No-op when `dropped == 0`, so
/// ordinary (non-recovery) ticks never touch the recovery audit columns.
#[allow(clippy::too_many_arguments)]
async fn record_catchup_drops(
    conn: &mut AsyncPgConnection,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    schedule_id: uuid::Uuid,
    wf_name: &str,
    catchup_policy: crate::policy::CatchupPolicy,
    catchup_window_secs: Option<i64>,
    dropped: u64,
    now: Timestamp,
    current_shard: ShardId,
    claim_token: uuid::Uuid,
) {
    use crate::schema::harvest_schedules::dsl;

    if dropped == 0 {
        return;
    }
    // Count every dropped slot exactly with a single batched increment, not an
    // O(dropped) loop. A large recovery then never stalls the tick, and the
    // counter does not under-report the outage (issue #484 / #1837).
    metrics.record_schedule_skipped_n("workflow", wf_name, "catchup_window_exceeded", dropped);
    crate::schedule_decision::record_decision_graceful(
        conn,
        Some(&**metrics),
        Some(schedule_id),
        wf_name,
        "workflow",
        "skipped",
        "catchup_window_exceeded",
        Some(serde_json::json!({
            "catchup_policy": catchup_policy.as_str(),
            "catchup_window_secs": catchup_window_secs,
            "dropped": dropped,
        })),
        now,
        now,
        i16::try_from(current_shard.as_i32()).unwrap_or(0),
    )
    .await;

    // Persist the catchup-drop summary as a separate, conditional update, NOT
    // part of the main finalize update. Ordinary (zero-drop) ticks then never
    // reset this recovery audit trail back to 0 / NULL. The HA claim token
    // guards it, like the final update. A stale tick that lost its claim then
    // cannot stamp obsolete recovery audit fields over a successor replica's
    // row (issue #484 / #2297).
    let _ = diesel::update(
        dsl::harvest_schedules
            .find(schedule_id)
            .filter(dsl::fire_claim_token.eq(Some(claim_token))),
    )
    .set((
        dsl::last_catchup_dropped.eq(i32::try_from(dropped).unwrap_or(i32::MAX)),
        SetExt(harvest_schedules_ext::last_catchup_at.eq(Some(now).to_diesel())),
    ))
    .execute(conn)
    .await;
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn tick_one_workflow_schedule(
    conn: &mut AsyncPgConnection,
    wf_name: &str,
    catchup_policy: crate::policy::CatchupPolicy,
    parsed_schedule: Option<&Schedule>,
    schedule: &HarvestSchedule,
    logical_date: Timestamp,
    now: Timestamp,
    current_shard: ShardId,
    claim_token: uuid::Uuid,
    registered_dags: &DagCatalog,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
) -> HarvestResult<()> {
    use crate::execution::StartWorkflowParams;
    use crate::schema::harvest_schedules::dsl;

    let catchup = catchup_policy.is_catchup_enabled();

    // Re-read the auto-pause inputs (consecutive_failure_count, auto_paused_at)
    // under the HA claim up front. A concurrent worker completion can reset the
    // failure counter or set auto_paused_at after this tick loaded the row.
    // The pre-plan short-circuit below and the auto-pause guard further down
    // MUST consult the same *fresh* values. Otherwise the short-circuit can
    // empty the plan off a stale "at limit" snapshot. The guard, with the reset
    // count, then declines to auto-pause. The schedule silently stops with
    // next_run_at = NULL (issue #360 / #1928).
    let (db_failure_count, db_auto_paused_at): (i32, Option<crate::time::sql::SqlTimestamp>) =
        dsl::harvest_schedules
            .find(schedule.id)
            .select((dsl::consecutive_failure_count, dsl::auto_paused_at))
            .first(conn)
            .await
            .map_err(crate::error::database_error)?;

    // Compute the bounded catchup plan up front from the *original* oldest
    // overdue slot. Then rebind `logical_date` to the earliest slot the policy
    // intends to fire. The calendar suppression, overlap buffering, jitter
    // window and dispatch logic below then use a policy-approved slot, not the
    // oldest missed one. Issue #484: bounded policies apply *before* those
    // branches, not after.
    //
    // For SkipAll / Unbounded / legacy `catchup` schedules, `run_dates.first()`
    // is exactly the original `logical_date`, so their behavior is unchanged.
    // Only the new MostRecent / Window policies shift the anchor.
    // Skip materializing the full overdue backlog for an Unbounded / legacy
    // `catchup = true` schedule that a guard below exhausts, auto-pauses, or
    // otherwise returns on without firing. Take a high-frequency schedule left
    // down past its cutoff / run budget (end_at / max_runs, issue #478) or its
    // consecutive-failure limit (auto-pause, issue #360). It otherwise
    // allocates one slot per missed interval only to discard every slot
    // (#1829 / #1938). Those guards below still make the authoritative
    // exhaustion / auto-pause decision against a fresh DB read. This only
    // avoids the wasted allocation. The bounded MostRecent / Window policies
    // compute in O(1) (closed-form for interval schedules), so this
    // short-circuit is scoped to the unbounded path.
    let will_exhaust_before_firing =
        matches!(catchup_policy, crate::policy::CatchupPolicy::Unbounded)
            && (schedule.end_at.is_some_and(|end_at| logical_date >= end_at)
                || schedule
                    .max_runs
                    .is_some_and(|max_runs| max_runs > 0 && schedule.runs_started >= max_runs)
                || db_auto_paused_at.is_some()
                || schedule
                    .consecutive_failure_limit
                    .is_some_and(|limit| limit > 0 && db_failure_count >= limit));
    let catchup_plan = if will_exhaust_before_firing {
        // Empty plan: `logical_date` rebinding below keeps the original slot
        // (the `[]` arm). The calendar / jitter / exhaustion branches then see
        // the same `logical_date` as with the full plan.
        CatchupPlan {
            run_dates: Vec::new(),
            next_run_at: None,
            dropped: 0,
        }
    } else {
        catchup_run_plan(
            parsed_schedule,
            logical_date,
            now,
            catchup_policy,
            schedule.end_at,
        )
    };
    // Slice pattern rather than `.first()` to avoid colliding with diesel's
    // `RunQueryDsl::first` brought into scope by the schema `dsl` import.
    let logical_date = match catchup_plan.run_dates.as_slice() {
        [earliest, ..] => *earliest,
        [] => logical_date,
    };

    let jitter_window =
        std::time::Duration::from_secs(u64::try_from(schedule.jitter_secs.max(0)).unwrap_or(0));

    // If jitter for this slot has not yet elapsed, skip the overlap check and any
    // dispatch. The scheduler revisits on the next tick (next_run_at unchanged).
    {
        let jitter_offset = compute_jitter_offset(schedule.id, logical_date, jitter_window);
        let effective_fire_time =
            logical_date + jiff::SignedDuration::try_from(jitter_offset).unwrap_or_default();
        if now < effective_fire_time {
            // Release the HA claim so peers are not blocked for the full 30 s
            // TTL while the jitter window elapses. The next tick re-claims
            // once the effective fire time has passed. Guard by token so a
            // slow late-running tick cannot clear a successor's live claim.
            diesel::update(
                dsl::harvest_schedules
                    .find(schedule.id)
                    .filter(dsl::fire_claim_token.eq(Some(claim_token))),
            )
            .set((
                dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
                dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            ))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
            return Ok(());
        }
    }

    // ── Calendar check ────────────────────────────────────────────────────────
    // If the schedule has a named calendar, load its exclusion dates and apply
    // the skip policy to the logical fire date. Suppressed firings (SkipPolicy::Skip)
    // are recorded as skipped with `reason = "calendar"` and the scheduler advances
    // past this slot. Deferred firings proceed with the adjusted date.
    //
    // `excluded` and `exclude_weekends` are kept for re-use in the dispatch loop
    // below so that individual catchup slots are also calendar-filtered.
    let (calendar_excluded, calendar_exclude_weekends, calendar_skip_policy) = if let Some(
        ref cal_name,
    ) =
        schedule.calendar_name
    {
        let excluded = crate::calendar::load_exclusions_for_calendar(conn, cal_name)
                .await
                .map_err(|e| {
                    tracing::error!(
                        workflow_name = %wf_name,
                        calendar = %cal_name,
                        error = %e,
                        "harvest: failed to load calendar exclusions; aborting tick to preserve calendar guarantees"
                    );
                    e
                })?;
        let exclude_weekends = crate::calendar::calendar_excludes_weekends(cal_name);
        let skip_policy = crate::policy::SkipPolicy::from_db(&schedule.skip_policy);

        let fire_date = crate::calendar::schedule_local_date(logical_date, parsed_schedule);
        match crate::calendar::apply_skip_policy(
            fire_date,
            skip_policy,
            &excluded,
            exclude_weekends,
        ) {
            None if catchup_plan.run_dates.len() <= 1 => {
                // The earliest (and only) planned slot is calendar-excluded, so
                // there is nothing else to fire this tick: suppress and advance.
                // For catchup schedules advance to the next slot after the
                // excluded date so overdue non-excluded slots are not dropped; for
                // non-catchup schedules advance from now.
                //
                // The `None` fall-through arm below handles a *multi-slot* catchup
                // plan (Window, or Unbounded). An abort of the whole tick here
                // strands the later in-window allowed slots. So the per-slot
                // calendar filter in the dispatch loop skips the excluded slot(s)
                // and fires the allowed ones (issue #484 / #1867).
                tracing::info!(
                    workflow_name = %wf_name,
                    calendar = %cal_name,
                    fire_date = %fire_date,
                    "harvest: workflow schedule firing suppressed by calendar"
                );
                metrics.record_schedule_skipped("workflow", wf_name, "calendar");
                // This branch advances next_run_at past the single policy-approved
                // slot. Older slots the bounded policy already dropped are now
                // durably discarded. Record their catchup-drop audit here, on the
                // committing path. Take a MostRecent / single-slot-Window recovery
                // whose kept slot lands on an excluded calendar date. It then still
                // emits the `catchup_window_exceeded` decision + `last_catchup_*`
                // summary (issue #484 / #2012).
                record_catchup_drops(
                    conn,
                    metrics,
                    schedule.id,
                    wf_name,
                    catchup_policy,
                    schedule.catchup_window_secs,
                    catchup_plan.dropped,
                    now,
                    current_shard,
                    claim_token,
                )
                .await;
                let next = if catchup {
                    next_run_after(parsed_schedule, logical_date)
                } else {
                    next_run_after(parsed_schedule, now)
                };
                crate::schedule_decision::record_decision_graceful(
                    conn,
                    Some(&**metrics),
                    Some(schedule.id),
                    wf_name,
                    "workflow",
                    "skipped",
                    "calendar",
                    Some(serde_json::json!({
                        "calendar": cal_name,
                        "fire_date": fire_date,
                    })),
                    now,
                    next.unwrap_or(now),
                    i16::try_from(current_shard.as_i32()).unwrap_or(0),
                )
                .await;
                diesel::update(
                    dsl::harvest_schedules
                        .find(schedule.id)
                        .filter(dsl::fire_claim_token.eq(Some(claim_token))),
                )
                .set((
                    dsl::next_run_at.eq(next.to_diesel()),
                    dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
                    dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
                    dsl::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
                return Ok(());
            }
            None => {
                // Multi-slot catchup plan whose earliest slot is calendar-excluded:
                // do not abort the tick. Fall through so the dispatch loop applies
                // per-slot calendar filtering (skipping excluded slots and firing
                // the later allowed ones in the same bounded window).
            }
            Some(_adjusted) => {
                // Firing proceeds on `_adjusted` day. Do NOT rebase `logical_date`
                // here — `due_run_plan` must start from the original slot so that
                // catchup planning covers the full overdue window. Per-slot
                // adjustment happens in the dispatch loop below for every slot
                // (including this first one) via `effective_scheduled_for`.
            }
        }
        (excluded, exclude_weekends, skip_policy)
    } else {
        (vec![], false, crate::policy::SkipPolicy::Skip)
    };

    // ── Auto-pause check (issue #360) ─────────────────────────────────────────
    // Uses `db_auto_paused_at` / `db_failure_count` read under the HA claim at the
    // top of the tick. The pre-plan short-circuit consulted the same fresh values.
    // A concurrent worker completion that sets auto_paused_at or resets the
    // failure counter cannot make the two disagree (issue #360 / #1928).
    if db_auto_paused_at.is_some() {
        // Already auto-paused by a concurrent worker; release the claim and stop.
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        return Ok(());
    }

    // If the schedule has a non-zero consecutive_failure_limit and the fresh
    // counter has reached (or exceeded) that limit, auto-pause now.
    // A limit of 0 is treated as disabled (same as NULL).
    if let Some(limit) = schedule.consecutive_failure_limit
        && limit > 0
        && db_failure_count >= limit
    {
        tracing::info!(
            workflow_name = %wf_name,
            consecutive_failure_count = db_failure_count,
            consecutive_failure_limit = limit,
            "harvest: auto-pausing schedule after consecutive failures"
        );
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::auto_paused_at.eq(Some(now).to_diesel()),
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        metrics.record_schedule_auto_paused(wf_name);
        return Ok(());
    }

    // ── Bounded-run checks (issue #478) ───────────────────────────────────────
    // Both checks run *after* the HA claim so only one replica records the
    // exhaustion decision and advances next_run_at.

    // Check 1 — absolute end-time cutoff.
    if let Some(end_at) = schedule.end_at
        && logical_date >= end_at
    {
        tracing::info!(
            workflow_name = %wf_name,
            logical_date = %logical_date,
            end_at = %end_at,
            "harvest: schedule end_at reached; transitioning to exhausted"
        );
        crate::schedule_decision::record_decision_graceful(
            conn,
            Some(&**metrics),
            Some(schedule.id),
            wf_name,
            "workflow",
            "skipped",
            "end_at_reached",
            Some(serde_json::json!({
                "end_at": end_at,
                "logical_date": logical_date,
            })),
            now,
            now,
            i16::try_from(current_shard.as_i32()).unwrap_or(0),
        )
        .await;
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::exhausted_at.eq(Some(now).to_diesel()),
            dsl::exhausted_reason.eq(Some("end_at_reached")),
            dsl::next_run_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        return Ok(());
    }

    // Check 2 — max_runs budget exhausted.
    if let Some(max_runs) = schedule.max_runs
        && max_runs > 0
        && schedule.runs_started >= max_runs
    {
        tracing::info!(
            workflow_name = %wf_name,
            runs_started = schedule.runs_started,
            max_runs,
            "harvest: schedule max_runs budget exhausted; transitioning to exhausted"
        );
        crate::schedule_decision::record_decision_graceful(
            conn,
            Some(&**metrics),
            Some(schedule.id),
            wf_name,
            "workflow",
            "skipped",
            "max_runs_exhausted",
            Some(serde_json::json!({
                "runs_started": schedule.runs_started,
                "max_runs": max_runs,
            })),
            now,
            now,
            i16::try_from(current_shard.as_i32()).unwrap_or(0),
        )
        .await;
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::exhausted_at.eq(Some(now).to_diesel()),
            dsl::exhausted_reason.eq(Some("max_runs_exhausted")),
            dsl::next_run_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        return Ok(());
    }

    // Reuse the plan computed at the top of the tick (which also rebound
    // `logical_date`); recomputing here from the rebound anchor would zero the
    // dropped count.
    //
    // The catchup-drop audit (skip metrics + decision row + `last_catchup_*`
    // columns) is NOT emitted here. `record_catchup_drops` emits it only on the
    // paths that *commit* an advanced `next_run_at` past the dropped slots.
    // Those are the overlap Drop/Buffer early-returns (issue #484 / #2297) and
    // the dispatch finalize below. A transient
    // `start_or_load_workflow_execution` failure returns `Err` before the
    // finalize and leaves `next_run_at` unchanged. Those slots are retried on
    // the next tick. An audit here, before the fallible dispatch, produces
    // false or duplicated recovery data for slots that were not durably
    // dropped (issue #484 / #2174).
    let CatchupPlan {
        run_dates,
        next_run_at: next_run_after_plan,
        dropped: catchup_slots_dropped,
    } = catchup_plan;

    // A bounded plan can have nothing to fire, e.g. a Window that dropped every
    // eligible slot. It must still advance next_run_at past the dropped backlog
    // and record the drops exactly once. Otherwise the overlap branch below
    // treats the stale rebound `logical_date` as a runnable slot. The `[]`
    // rebind arm still pins it to the oldest overdue slot. Under Skip +
    // catchup it then retains `next_run_at = logical_date`. It re-audits the
    // same backlog on every tick until capacity opens (issue #484 / #1952).
    if run_dates.is_empty() {
        record_catchup_drops(
            conn,
            metrics,
            schedule.id,
            wf_name,
            catchup_policy,
            schedule.catchup_window_secs,
            catchup_slots_dropped,
            now,
            current_shard,
            claim_token,
        )
        .await;
        // Mirror the dispatch finalize's end_at exhaustion. If the next planned
        // slot is at/after end_at (or there is none), no future fire is legal.
        // Mark the schedule terminal here. Do not leave it active until a due
        // tick that never fires, or indefinitely when next_run_after_plan is
        // None (issue #478 / #2323).
        let exhausted = schedule
            .end_at
            .is_some_and(|end| next_run_after_plan.is_none_or(|next| next >= end));
        if exhausted {
            crate::schedule_decision::record_decision_graceful(
                conn,
                Some(&**metrics),
                Some(schedule.id),
                wf_name,
                "workflow",
                "skipped",
                "end_at_reached",
                Some(serde_json::json!({
                    "end_at": schedule.end_at,
                    "next_run_after_plan": next_run_after_plan,
                    "empty_catchup_plan": true,
                })),
                now,
                now,
                i16::try_from(current_shard.as_i32()).unwrap_or(0),
            )
            .await;
        }
        let (final_next, exhausted_at, exhausted_reason) = if exhausted {
            (None, Some(now), Some("end_at_reached"))
        } else {
            (next_run_after_plan, None, None)
        };
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::next_run_at.eq(final_next.to_diesel()),
            dsl::exhausted_at.eq(exhausted_at.to_diesel()),
            dsl::exhausted_reason.eq(exhausted_reason),
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        return Ok(());
    }

    // Tick-exact running basis (RUNNING/PAUSED count, `schedule_id`-scoped
    // cross-type successors included per issue #1160, plus the #607 pending-
    // throttle backlog) -- see `schedule_running_basis`.
    // `AllowAll` ignores `max_active_runs`, so it skips the count (issue
    // #1985). A failed count query then cannot block its firing.
    let overlap_policy = OverlapPolicy::from_db(&schedule.overlap_policy);
    let allow_all = overlap_policy == OverlapPolicy::AllowAll;
    let mut running: i64 = if allow_all {
        0
    } else {
        schedule_running_basis(conn, wf_name, schedule.id).await?
    };

    if !allow_all && running >= i64::from(schedule.max_active_runs) {
        let mut buffered = parse_buffered_runs(&schedule.buffered_runs);
        let buffer_all_max = usize::try_from(schedule.buffer_all_max.max(1)).unwrap_or(usize::MAX);

        let action = apply_overlap_policy(overlap_policy, logical_date, &buffered, buffer_all_max);

        match action {
            OverlapAction::Drop { reason } => {
                // Committing path: next_run_at advances past the dropped slots,
                // or stays at the policy-approved slot beyond them. So emit the
                // catchup-drop audit here (issue #484 / #2297).
                record_catchup_drops(
                    conn,
                    metrics,
                    schedule.id,
                    wf_name,
                    catchup_policy,
                    schedule.catchup_window_secs,
                    catchup_slots_dropped,
                    now,
                    current_shard,
                    claim_token,
                )
                .await;
                tracing::info!(
                    workflow_name = %wf_name,
                    running,
                    max_active_runs = schedule.max_active_runs,
                    overlap_policy = %overlap_policy.as_str(),
                    reason,
                    "harvest workflow schedule firing skipped due to overlap policy"
                );
                metrics.record_schedule_skipped("workflow", wf_name, reason);
                // For Skip drops (reason = "max_active_runs_reached"), retain
                // logical_date under catchup so the overdue slot fires once
                // capacity opens. A buffer-full drop discards the slot for good.
                // Advance past it so newer catchup slots are not blocked behind
                // the same overdue timestamp on every tick.
                let retain_for_retry = catchup && reason == "max_active_runs_reached";
                let next = if retain_for_retry {
                    Some(logical_date)
                } else {
                    next_run_after(parsed_schedule, now)
                };
                crate::schedule_decision::record_decision_graceful(
                    conn,
                    Some(&**metrics),
                    Some(schedule.id),
                    wf_name,
                    "workflow",
                    "skipped",
                    reason,
                    Some(serde_json::json!({
                        "overlap_policy": overlap_policy.as_str(),
                        "running_runs": running,
                        "max_active_runs": schedule.max_active_runs,
                    })),
                    now,
                    next.unwrap_or(now),
                    i16::try_from(current_shard.as_i32()).unwrap_or(0),
                )
                .await;
                diesel::update(
                    dsl::harvest_schedules
                        .find(schedule.id)
                        .filter(dsl::fire_claim_token.eq(Some(claim_token))),
                )
                .set((
                    dsl::next_run_at.eq(next.to_diesel()),
                    dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
                    dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
                    dsl::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
                return Ok(());
            }
            OverlapAction::Buffer { fire_time } => {
                // Committing path (next_run_at advances past the dropped slots),
                // so emit the catchup-drop audit here (issue #484 / #2297).
                record_catchup_drops(
                    conn,
                    metrics,
                    schedule.id,
                    wf_name,
                    catchup_policy,
                    schedule.catchup_window_secs,
                    catchup_slots_dropped,
                    now,
                    current_shard,
                    claim_token,
                )
                .await;
                buffered.push(fire_time);
                tracing::info!(
                    workflow_name = %wf_name,
                    buffered_count = buffered.len(),
                    overlap_policy = %overlap_policy.as_str(),
                    "harvest: buffering schedule firing for later dispatch"
                );
                // Advance next_run_at past the buffered slot so new firings
                // can be evaluated normally on subsequent ticks.
                let next = if catchup {
                    next_run_after(parsed_schedule, logical_date)
                } else {
                    next_run_after(parsed_schedule, now)
                };
                crate::schedule_decision::record_decision_graceful(
                    conn,
                    Some(&**metrics),
                    Some(schedule.id),
                    wf_name,
                    "workflow",
                    "skipped",
                    "overlap_buffered",
                    Some(serde_json::json!({
                        "overlap_policy": overlap_policy.as_str(),
                        "buffered_runs": buffered.len(),
                        "running_runs": running,
                        "max_active_runs": schedule.max_active_runs,
                    })),
                    now,
                    next.unwrap_or(now),
                    i16::try_from(current_shard.as_i32()).unwrap_or(0),
                )
                .await;
                diesel::update(
                    dsl::harvest_schedules
                        .find(schedule.id)
                        .filter(dsl::fire_claim_token.eq(Some(claim_token))),
                )
                .set((
                    dsl::next_run_at.eq(next.to_diesel()),
                    dsl::buffered_runs.eq(buffered_runs_to_json(&buffered)),
                    dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
                    dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
                    dsl::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
                return Ok(());
            }
            OverlapAction::CancelAndProceed => {
                ensure_schedule_input_decodes(schedule, registry.payload_codecs())?;
                // Cancel only the oldest scheduled runs needed to free one slot,
                // then fall through to dispatch. Subtract the cancelled count so
                // the dispatch loop sees the correct remaining capacity.
                let needed =
                    u32::try_from(running.saturating_sub(i64::from(schedule.max_active_runs)) + 1)
                        .unwrap_or(1);
                let cancelled = cancel_in_flight_runs(
                    conn,
                    schedule.id,
                    "overlap policy CancelOther: new firing",
                    needed,
                    metrics.as_ref(),
                )
                .await?;
                running -= i64::from(cancelled);
            }
            OverlapAction::TerminateAndProceed => {
                ensure_schedule_input_decodes(schedule, registry.payload_codecs())?;
                // Terminate only the minimum needed to free one slot.
                let needed =
                    u32::try_from(running.saturating_sub(i64::from(schedule.max_active_runs)) + 1)
                        .unwrap_or(1);
                let terminated = terminate_in_flight_runs(
                    conn,
                    schedule.id,
                    "overlap policy TerminateOther: new firing",
                    needed,
                    metrics.as_ref(),
                )
                .await?;
                running -= i64::from(terminated);
            }
            // `AllowAll` keeps the in-flight runs. The dispatch loop below
            // also skips its `max_active_runs` check for this policy.
            OverlapAction::Proceed => {}
        }
    }

    let dispatch_queue = schedule.queue_name.as_deref().unwrap_or("default");

    // Re-read runs_started now that the HA claim is held and the overlap handling
    // is done. This captures concurrent manual trigger pre-increments since the
    // outer tick query. The dispatch loop then has a fresh budget baseline. It
    // does not over-dispatch against a budget a manual trigger partly consumed.
    let live_runs_started: i32 = dsl::harvest_schedules
        .find(schedule.id)
        .filter(dsl::fire_claim_token.eq(Some(claim_token)))
        .select(dsl::runs_started)
        .first(conn)
        .await
        .map_err(crate::error::database_error)?;

    let mut dispatched: u32 = 0;
    let mut last_dispatched_at: Option<Timestamp> = None;
    // The pre-rebase original slot of the last dispatched run. It anchors
    // next_run_at when a calendar rebases the fire time forward. The natural
    // next cron slot after the original due slot is then not skipped.
    let mut last_original_slot_dispatched: Option<Timestamp> = None;
    // The first slot not dispatched due to max_active_runs or jitter. If Some,
    // it becomes next_run_at so catchup slots are not silently dropped.
    let mut deferred_next_run_at: Option<Timestamp> = None;
    for original_slot in &run_dates {
        // Apply calendar filtering for every slot (including the first one, since
        // the pre-loop check no longer rebases `logical_date`).
        let effective_scheduled_for = if schedule.calendar_name.is_some() {
            let slot_date = crate::calendar::schedule_local_date(*original_slot, parsed_schedule);
            let Some(adjusted) = crate::calendar::apply_skip_policy(
                slot_date,
                calendar_skip_policy,
                &calendar_excluded,
                calendar_exclude_weekends,
            ) else {
                metrics.record_schedule_skipped("workflow", wf_name, "calendar");
                continue;
            };
            if adjusted == slot_date {
                *original_slot
            } else {
                crate::calendar::rebase_to_date(*original_slot, adjusted, parsed_schedule)
            }
        } else {
            *original_slot
        };
        let scheduled_for = &effective_scheduled_for;

        // `AllowAll` ignores `max_active_runs`. Its own per-tick limit stops
        // one tick from starting every slot of a long outage (issue #1985).
        let (at_limit, limit_reason) = if allow_all {
            (
                dispatched >= ALLOW_ALL_MAX_STARTS_PER_TICK,
                "allow_all_tick_limit",
            )
        } else {
            (
                running + i64::from(dispatched) >= i64::from(schedule.max_active_runs),
                "max_active_runs_reached",
            )
        };
        if at_limit {
            deferred_next_run_at = Some(*original_slot);
            tracing::info!(
                workflow_name = %wf_name,
                max_active_runs = schedule.max_active_runs,
                reason = limit_reason,
                "harvest workflow schedule: start limit reached during catchup; deferring remaining"
            );
            crate::schedule_decision::record_decision_graceful(
                conn,
                Some(&**metrics),
                Some(schedule.id),
                wf_name,
                "workflow",
                "skipped",
                limit_reason,
                Some(serde_json::json!({
                    // `AllowAll` does not count its running runs.
                    "running_runs": (!allow_all).then_some(running),
                    "dispatched_runs": dispatched,
                    "max_active_runs": schedule.max_active_runs,
                    "deferred_slot": original_slot,
                })),
                now,
                *original_slot,
                i16::try_from(current_shard.as_i32()).unwrap_or(0),
            )
            .await;
            break;
        }
        // Per-slot end_at guard (issue #478): compare against the calendar-rebased
        // effective value (effective_scheduled_for), not original_slot. A slot that
        // was originally before end_at but was rebased to a business day at or past
        // end_at must also stop. Defer back to original_slot only when it too is
        // >= end_at. The post-loop end_at_now_exhausted check then sees it and
        // exhausts correctly. When original_slot < end_at, a defer to it creates
        // the same stuck retry loop as the jitter case, so just break.
        if let Some(end_at) = schedule.end_at
            && effective_scheduled_for >= end_at
        {
            if *original_slot >= end_at {
                deferred_next_run_at = Some(*original_slot);
            }
            break;
        }
        // Budget cap (issue #478): use the DB-fresh live_runs_started (re-read after
        // claim, above), not the stale schedule.runs_started. Concurrent manual
        // trigger pre-increments are then visible here and prevent over-dispatch.
        if let Some(max_runs) = schedule.max_runs {
            let already =
                live_runs_started.saturating_add(i32::try_from(dispatched).unwrap_or(i32::MAX));
            if max_runs > 0 && already >= max_runs {
                deferred_next_run_at = Some(*original_slot);
                break;
            }
        }
        // Jitter: stall dispatch until the effective fire time has elapsed.
        // effective_fire_time = scheduled_for + hash(schedule_id, scheduled_for) % jitter_window
        let jitter_offset = compute_jitter_offset(schedule.id, *scheduled_for, jitter_window);
        let jitter = jiff::SignedDuration::try_from(jitter_offset).unwrap_or_else(|_| {
            tracing::warn!(
                schedule_id = %schedule.id,
                jitter_secs = schedule.jitter_secs,
                "harvest: jitter_secs overflows jiff::SignedDuration; falling back to zero jitter"
            );
            jiff::SignedDuration::ZERO
        });
        let effective_fire_time = *scheduled_for + jitter;
        if now < effective_fire_time {
            deferred_next_run_at = Some(*original_slot);
            tracing::debug!(
                workflow_name = %wf_name,
                logical_date = %scheduled_for,
                effective_fire_time = %effective_fire_time,
                "harvest: schedule jitter pending; deferring dispatch"
            );
            break;
        }
        // Secondary end_at guard: jitter may push the effective dispatch time past
        // the cutoff even when the original slot was before it.
        // Do NOT set deferred_next_run_at here. original_slot is still < end_at, so
        // a defer to it makes every tick retry the same slot forever without
        // firing or exhausting. Fall through to the post-loop end_at_now_exhausted
        // check with deferred_next_run_at = None. It then uses next_run_after_plan
        // (which is >= end_at) and correctly marks the schedule exhausted.
        if let Some(end_at) = schedule.end_at
            && effective_fire_time >= end_at
        {
            break;
        }
        // Clone-class note: the concurrency-key resolution and the
        // owner/runbook/severity merge below repeat verbatim in
        // `drain_claimed_buffered_schedule`. Apply any change to either
        // block to both functions.
        //
        // Two instances only. Commit 6b3fb18c (issue #372, PR #550)
        // introduced both copies together. Commit f138c3b0 (issue #811,
        // PR #1196) later updated both copies together again. No
        // missed-fix has occurred on either copy since. The merge bar
        // (rule of three, or a missed-fix) is not met yet, so the
        // duplication stays.
        let workflow_id = scheduled_workflow_id(schedule.id, wf_name, *original_slot);
        let exec_id = scheduled_fire_exec_id(wf_name, schedule.dag_name.is_some(), current_shard);
        // A stored input that does not decode never starts a run. The error
        // leaves the slot unclaimed, so the next tick retries it (issue #2043).
        let input = match schedule.workflow_input.as_ref() {
            Some(stored) => registry.payload_codecs().decode_column(stored)?,
            None => serde_json::Value::Null,
        };
        let wf_info = registry.workflows.get(wf_name);
        // Issue #2407: an operator override wins over the declared limit.
        let (concurrency_key, concurrency_limit, concurrency_on_conflict) =
            registry.concurrency_policy(wf_name).map_or(
                (None, None, crate::concurrency::ConcurrencyOnConflict::Defer),
                |policy| {
                    let key = crate::concurrency::resolve_concurrency_key(policy.key_expr, &input);
                    (key, Some(policy.limit), policy.on_conflict)
                },
            );
        let (owner, runbook_url, severity) = {
            let wf_meta = wf_info.map(|info| (info.owner, info.runbook_url, info.severity));
            let dag_meta = registered_dags.get(wf_name).map(|dag| {
                (
                    dag.owner.as_deref(),
                    dag.runbook_url.as_deref(),
                    dag.severity.as_deref(),
                )
            });
            match (wf_meta, dag_meta) {
                (Some((o, r, s)), Some((dag_owner, dag_runbook, dag_severity))) => {
                    (o.or(dag_owner), r.or(dag_runbook), s.or(dag_severity))
                }
                (Some((o, r, s)), None) => (o, r, s),
                (None, Some((dag_owner, dag_runbook, dag_severity))) => {
                    (dag_owner, dag_runbook, dag_severity)
                }
                (None, None) => (None, None, None),
            }
        };
        // Issue #1412: one shared lookup resolves the declared execution_timeout,
        // sla, and fleet-wide ceiling for this fire. A DAG's own shadow
        // `WorkflowInfo` carries these fields identically to a `#[workflow]`.
        // `DagInfo::as_workflow_info()` registers that shadow entry under the
        // DAG's own name, so this one lookup covers both kinds.
        let DispatchDeadline {
            execution_timeout,
            sla,
            max_execution_timeout_ceiling,
        } = registry.resolve_dispatch_deadline(wf_name);
        tracing::info!(
            workflow_name = %wf_name, workflow_id = %workflow_id,
            scheduled_for = %scheduled_for, "harvest: dispatching scheduled workflow run"
        );

        // Start-throttle admission (issue #607): pace scheduled fires, defer the
        // excess. A deferred fire counts as dispatched, so the slot is consumed
        // and not re-fired. The throttle scanner admits it later. Its
        // schedule_id/scheduled_for/origin are persisted so carryover (#488) and
        // run-history (#534) lineage survive the deferral. On reserve the token
        // is refunded below if the start short-circuits under the reuse policy.
        let mut scheduled_throttle_bucket: Option<String> = None;
        if let Some(throttle_policy) = wf_info.and_then(|info| info.throttle) {
            let throttle_key = throttle_policy.key_expr.map_or_else(
                || Some(String::new()),
                |k| crate::throttle::resolve_throttle_key(k, &input),
            );
            if let Some(resolved_throttle_key) = throttle_key {
                let effective_cap = wf_info
                    .and_then(|info| info.max_input_bytes)
                    .map_or(registry.max_workflow_input_bytes, |per| {
                        per.max(registry.max_workflow_input_bytes)
                    });
                // Fail fast on an oversized input. A persisted pending row would
                // fail at fire time on every scanner tick (issue #607). The error
                // return here, not a fall-through to defer, mirrors the
                // non-throttled path's `return Err(error)` a few lines below.
                // `dispatched`/`last_dispatched_at`/`last_original_slot_dispatched`
                // are never touched, so `last_run_at` is not advanced and the
                // next tick retries the same firing. Skipped when
                // `reserve_or_defer` would resolve via `Bypassed` or an
                // idempotent attach to an already-pending row.
                let skip_cap_check = crate::throttle::skip_size_check(
                    conn,
                    wf_name,
                    &workflow_id,
                    Some("reject_duplicate"),
                )
                .await?;
                if !skip_cap_check && effective_cap > 0 {
                    let observed = serde_json::to_string(&input).map_or(0u64, |s| s.len() as u64);
                    if observed > effective_cap {
                        return Err(crate::error::HarvestError::PayloadTooLarge {
                            kind: crate::error::PayloadKind::WorkflowInput,
                            observed_bytes: observed,
                            cap_bytes: effective_cap,
                            workflow_type: wf_name.to_string(),
                            activity_name: None,
                        });
                    }
                }
                // A schedule policy carries its source (issue #2409).
                let effective_retry = crate::workflow_retry::schedule_retry_value(
                    schedule.retry_policy.as_ref(),
                    wf_info.and_then(|info| info.retry_policy.as_ref()),
                );
                let start_options = crate::debounce::DebounceStartOptions {
                    reuse_policy: Some("reject_duplicate".to_string()),
                    execution_timeout_secs: execution_timeout.map(|d| d.as_secs()),
                    memo: None,
                    search_attrs: None,
                    sla_secs: sla.map(|d| d.as_secs()),
                    context_headers: None,
                    priority: None,
                    concurrency_key: concurrency_key.clone(),
                    concurrency_limit,
                    concurrency_on_conflict: Some(concurrency_on_conflict),
                    owner: owner.map(str::to_string),
                    runbook_url: runbook_url.map(str::to_string),
                    severity: severity.map(str::to_string),
                    // Fleet-wide execution_timeout ceiling (issue #1412): a throttled
                    // scheduled fire must be capped by the same operator-configured
                    // ceiling a manual/HTTP start applies. This is parity with the
                    // chain-cap ceiling right below.
                    max_execution_timeout_ceiling_secs: max_execution_timeout_ceiling
                        .map(|d| d.as_secs()),
                    // Chain-scoped lifetime cap (issue #617): capture the
                    // workflow-type default + fleet-wide ceiling. The ceiling comes
                    // via the registry, since the core scheduler has no api_state.
                    // A throttled scheduled fire then keeps the cap, as the tick's
                    // normal start path does.
                    chain_execution_timeout_secs: registry
                        .chain_execution_timeout(wf_name)
                        .and_then(crate::time::from_std_bounded)
                        .map(|d| d.as_secs()),
                    max_workflow_chain_timeout_ceiling_secs: registry
                        .max_workflow_chain_timeout
                        .and_then(crate::time::from_std_bounded)
                        .map(|d| d.as_secs()),
                    max_workflow_input_bytes: Some(effective_cap),
                    trace_context: None,
                    workflow_retry_policy: effective_retry,
                    max_workflow_attempts_ceiling: registry.max_workflow_attempts_ceiling,
                    completion_callbacks: None,
                    schedule_id: Some(schedule.id),
                    scheduled_for: Some(*original_slot),
                    origin: Some(crate::execution::ORIGIN_SCHEDULED.to_string()),
                    // Scheduled-tick throttle admission (issue #740): provenance
                    // is `schedule`, referencing the triggering schedule id.
                    start_source: Some(crate::types::StartSource::Schedule.as_str().to_string()),
                    start_source_ref: Some(schedule.id.to_string()),
                    started_by: None,
                };
                match crate::throttle::reserve_or_defer_with_codecs(
                    conn,
                    crate::throttle::AdmitThrottleParams {
                        workflow_name: wf_name,
                        throttle_key: &resolved_throttle_key,
                        workflow_id: &workflow_id,
                        queue_name: dispatch_queue,
                        input: input.clone(),
                        start_options,
                        refill_per_sec: throttle_policy.refill_per_sec,
                        burst: throttle_policy.burst,
                        schedule_to_start: throttle_policy.schedule_to_start,
                        shard_id: current_shard.as_i32(),
                    },
                    registry.payload_codecs(),
                )
                .await
                {
                    Ok(crate::throttle::ThrottleAdmission::Deferred(_)) => {
                        metrics.record_start_throttled(wf_name);
                        dispatched += 1;
                        last_dispatched_at = Some(*scheduled_for);
                        last_original_slot_dispatched = Some(*original_slot);
                        continue;
                    }
                    Ok(crate::throttle::ThrottleAdmission::Reserved { bucket_key }) => {
                        scheduled_throttle_bucket = Some(bucket_key);
                    }
                    Ok(crate::throttle::ThrottleAdmission::Bypassed) => {
                        // Active execution already resolves this reuse policy as a
                        // no-op/immediate reject; no token reserved, fall through to
                        // the normal start below.
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        // Provenance ref for a scheduled fire is the triggering schedule id (#740).
        let schedule_id_str = schedule.id.to_string();
        // A schedule policy wins and carries its source (issue #2409).
        let schedule_retry = crate::workflow_retry::schedule_retry_policy(
            schedule.retry_policy.as_ref(),
            wf_info.and_then(|info| info.retry_policy.as_ref()),
        );
        // Latest-wins supersede counters (issue #811): the metrics-less
        // wrapper discards the collected cancellations. A scheduled fire that
        // sheds an incumbent then emitted neither
        // `harvest.concurrency.superseded` nor the cancelled terminal.
        let start_result =
            crate::execution::start_or_load_workflow_execution_with_metrics_and_codecs(
                conn,
                StartWorkflowParams {
                    execution_timeout,
                    reuse_policy: scheduled_workflow_reuse_policy(),
                    // Fleet-wide execution_timeout ceiling (issue #1412): parity with
                    // the throttled branch above and with the chain-cap ceiling right
                    // below.
                    max_execution_timeout_ceiling,
                    // Chain-scoped lifetime cap (issue #617): carry the workflow-type
                    // default AND the fleet-wide chain ceiling-as-default. A whole
                    // scheduled continue-as-new chain is then capped even when the
                    // workflow under-specifies (AC4). The ceiling reaches the core
                    // scheduler via the `HandlerRegistry`, since it has no
                    // `api_state`. The per-run `execution_timeout` ceiling differs:
                    // it is a pure cap, not a fleet-wide default.
                    chain_execution_timeout: registry
                        .chain_execution_timeout(wf_name)
                        .and_then(crate::time::from_std_bounded),
                    max_workflow_chain_timeout_ceiling: registry
                        .max_workflow_chain_timeout
                        .and_then(crate::time::from_std_bounded),
                    concurrency_key,
                    concurrency_limit,
                    concurrency_on_conflict,
                    max_workflow_input_bytes: wf_info
                        .and_then(|info| info.max_input_bytes)
                        .map_or(registry.max_workflow_input_bytes, |per| {
                            per.max(registry.max_workflow_input_bytes)
                        }),
                    owner,
                    runbook_url,
                    severity,
                    sla,
                    schedule_id: Some(schedule.id),
                    // Logical slot = the slot encoded in workflow_id (original_slot), so
                    // carryover ordering and the migration backfill agree (issue #488).
                    scheduled_for: Some(*original_slot),
                    workflow_retry_policy: schedule_retry.0,
                    workflow_retry_source: schedule_retry.1,
                    max_workflow_attempts_ceiling: registry.max_workflow_attempts_ceiling,
                    // Normal scheduler-tick fire — attributed as the schedule's cadence (issue #534).
                    origin: Some(crate::execution::ORIGIN_SCHEDULED),
                    start_source: crate::types::StartSource::Schedule,
                    start_source_ref: Some(schedule_id_str.as_str()),
                    ..StartWorkflowParams::new(
                        wf_name,
                        &workflow_id,
                        exec_id,
                        input,
                        dispatch_queue,
                    )
                },
                Some(metrics.as_ref()),
                None,
                registry.payload_codecs(),
            )
            .await;
        match scheduled_start_outcome(start_result) {
            Ok(outcome) => {
                dispatched += 1;
                last_dispatched_at = Some(*scheduled_for);
                last_original_slot_dispatched = Some(*original_slot);
                if outcome.created() {
                    metrics.record_schedule_run("workflow", wf_name);
                } else if let Some(ref bucket) = scheduled_throttle_bucket {
                    // AC-a: RejectDuplicate returned an existing run — no admission,
                    // refund the reserved throttle token.
                    let _ = crate::queue::refund_rate_limit_token(conn, bucket).await;
                }
                tracing::info!(
                    workflow_name = %wf_name,
                    execution_id = %outcome.exec_id(),
                    state = %outcome.state(),
                    created = outcome.created(),
                    "harvest: scheduled workflow run dispatched"
                );
                let next_slot = next_run_after(parsed_schedule, *original_slot).unwrap_or(now);
                crate::schedule_decision::record_decision_graceful(
                    conn,
                    Some(&**metrics),
                    Some(schedule.id),
                    wf_name,
                    "workflow",
                    "fired",
                    "fired_ok",
                    Some(serde_json::json!({
                        "execution_id": outcome.exec_id(),
                        "state": outcome.state().to_string(),
                        "created": outcome.created(),
                    })),
                    now,
                    next_slot,
                    i16::try_from(current_shard.as_i32()).unwrap_or(0),
                )
                .await;
            }
            Err(error) => {
                // No run admitted — refund the reserved throttle token before
                // propagating.
                if let Some(ref bucket) = scheduled_throttle_bucket {
                    let _ = crate::queue::refund_rate_limit_token(conn, bucket).await;
                }
                // Propagate the error so last_run_at is not advanced — the next
                // tick will retry the same firing rather than silently dropping it.
                tracing::warn!(
                    error = %error, workflow_name = %wf_name, workflow_id = %workflow_id,
                    "harvest: failed to start scheduled workflow run"
                );
                return Err(error);
            }
        }
    }

    // Chaos: kill/delay after this tick's scheduled starts have committed but
    // before next_run_at/last_run_at advance — the #350 crash-after-fire window.
    // A re-fire on recovery must dedupe (reject_duplicate on the sched: id) to
    // exactly one run (AC4). Fire only when this tick committed or deferred at
    // least one start. `dispatched` counts both a throttle defer and a
    // committed/attached start in the loop above. A tick that dispatched
    // nothing (empty due list, jitter not-yet-due, calendar exclusion,
    // max_active_runs cap, or an exhausted budget) reaches here with
    // `dispatched == 0`. It has no crash-after-fire window to model, so the
    // point is skipped, as its name and the #350 reproducer intend.
    if dispatched > 0 {
        crate::chaos_point!(SCHED_AFTER_START_BEFORE_ADVANCE);
    }

    // Deferred catchup slots become next_run_at so the next tick retries them.
    // last_run_at only advances to the last slot actually started.
    let effective_last_run_at = last_dispatched_at.or(schedule.last_run_at);
    // With calendar rebasing, next_run_after_plan is anchored to the original
    // due slot. Its `filter(t > now)` guard can spuriously fail when `now` has
    // advanced past the rebased fire time. The natural next cron slot is then
    // skipped. Re-anchor from the last original (pre-rebase) slot instead.
    // Keep the non-catchup skip-overdue semantics: filter out past successors
    // and fall back to next_run_after_plan. That value already contains the
    // `or_else(next_run_after(now))` fallback.
    let effective_next_run_at = deferred_next_run_at.or_else(|| {
        if schedule.calendar_name.is_some() {
            last_original_slot_dispatched
                .and_then(|slot| next_run_after(parsed_schedule, slot))
                .filter(|&t| t > now)
                .or(next_run_after_plan)
        } else {
            next_run_after_plan
        }
    });

    // ── Budget accounting and exhaustion (issue #478) ────────────────────────
    // Increment runs_started using the DB-fresh live_runs_started baseline (re-read
    // after claim). Manual trigger pre-increments are NOT serialized under the HA
    // claim. So the final UPDATE uses a DB-side expression (runs_started +
    // dispatched), not the in-memory value. The tick and any concurrent manual
    // trigger then each add their own delta without overwriting the other's.
    let new_runs_started =
        live_runs_started.saturating_add(i32::try_from(dispatched).unwrap_or(i32::MAX));
    // Treat the schedule as budget-exhausted when the live count reaches max_runs,
    // even if *this* tick dispatched nothing. A concurrent manual trigger or
    // backfill can consume the last slot after the stale `schedule.runs_started`
    // snapshot but before the `live_runs_started` read.
    let now_budget_exhausted = schedule
        .max_runs
        .is_some_and(|max| max > 0 && new_runs_started >= max);
    // Eagerly exhaust on end_at: if the next valid slot is at or past end_at, mark
    // the schedule exhausted now. Operators then see it as done after the last
    // valid firing, not after the next tick discovers it.
    let end_at_now_exhausted = schedule
        .end_at
        .is_some_and(|end| effective_next_run_at.is_none_or(|next| next >= end));
    if now_budget_exhausted {
        let max = schedule.max_runs.unwrap_or(0);
        tracing::info!(
            workflow_name = %wf_name,
            runs_started = new_runs_started,
            max_runs = max,
            "harvest: schedule max_runs budget exhausted after dispatch; transitioning to exhausted"
        );
        crate::schedule_decision::record_decision_graceful(
            conn,
            Some(&**metrics),
            Some(schedule.id),
            wf_name,
            "workflow",
            "skipped",
            "max_runs_exhausted",
            Some(serde_json::json!({
                "runs_started": new_runs_started,
                "max_runs": max,
                "exhausted_after_dispatch": true,
            })),
            now,
            now,
            i16::try_from(current_shard.as_i32()).unwrap_or(0),
        )
        .await;
    } else if end_at_now_exhausted {
        let end = schedule.end_at.unwrap_or(now);
        tracing::info!(
            workflow_name = %wf_name,
            end_at = %end,
            "harvest: schedule end_at boundary reached after dispatch; transitioning to exhausted"
        );
        crate::schedule_decision::record_decision_graceful(
            conn,
            Some(&**metrics),
            Some(schedule.id),
            wf_name,
            "workflow",
            "skipped",
            "end_at_reached",
            Some(serde_json::json!({
                "end_at": end,
                "effective_next_run_at": effective_next_run_at,
            })),
            now,
            now,
            i16::try_from(current_shard.as_i32()).unwrap_or(0),
        )
        .await;
    }
    let any_exhausted = now_budget_exhausted || end_at_now_exhausted;
    let budget_exhausted_at: Option<Timestamp> = any_exhausted.then_some(now);
    let budget_exhausted_reason: Option<&str> = if now_budget_exhausted {
        Some("max_runs_exhausted")
    } else if end_at_now_exhausted {
        Some("end_at_reached")
    } else {
        None
    };

    // Resolve effective_next_run_at: NULL when the schedule is now exhausted so
    // it never re-appears in the due-list query.
    let final_next_run_at = if any_exhausted {
        None
    } else {
        effective_next_run_at
    };

    // Dispatch reached the commit point without a `start_or_load` error. The
    // dropped slots are now durably past `next_run_at`. So emit the catchup-drop
    // audit here, and only here on the dispatch path. Never emit it before the
    // fallible dispatch loop above (issue #484 / #2174).
    record_catchup_drops(
        conn,
        metrics,
        schedule.id,
        wf_name,
        catchup_policy,
        schedule.catchup_window_secs,
        catchup_slots_dropped,
        now,
        current_shard,
        claim_token,
    )
    .await;

    // Use a DB-side runs_started + dispatched expression. The HA claim does not
    // block concurrent manual trigger pre-increments. This stale in-memory value
    // must not overwrite them (issue #478).
    let dispatched_i32 = i32::try_from(dispatched).unwrap_or(i32::MAX);
    diesel::update(
        dsl::harvest_schedules
            .find(schedule.id)
            .filter(dsl::fire_claim_token.eq(Some(claim_token))),
    )
    .set((
        SetExt(harvest_schedules_ext::last_run_at.eq(effective_last_run_at.to_diesel())),
        dsl::next_run_at.eq(final_next_run_at.to_diesel()),
        dsl::runs_started.eq(dsl::runs_started + dispatched_i32),
        dsl::exhausted_at.eq(budget_exhausted_at.to_diesel()),
        dsl::exhausted_reason.eq(budget_exhausted_reason),
        // Clear the HA claim so the column stays clean after a successful
        // fire. Guarded by token so a slow late tick cannot overwrite a
        // successor replica's live claim if the 30 s TTL expired.
        dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
        dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
        // NOTE: last_catchup_dropped / last_catchup_at are intentionally NOT set
        // here. A separate conditional update persists them in the
        // `catchup_slots_dropped > 0` block above. Ordinary zero-drop ticks then
        // do not wipe the most-recent recovery audit trail (issue #484).
        dsl::updated_at.eq(now.to_diesel()),
    ))
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(())
}

/// Validate a [`Schedule`] at creation time.
///
/// Returns `Err` if the schedule is a `Cron` variant whose expression cannot be
/// parsed by `croner`. `Interval` and `Manual` schedules are always valid.
// Re-exported so callers can reach it via the `scheduler` module path, which
// is where it lived before being moved to `policy` for feature-gate reasons.
pub use crate::policy::validate_schedule;

/// Return the stored form of `schedule`.
///
/// `validate_schedule` rejects a fractional period, so `as_secs` loses nothing
/// (issue #1967).
fn schedule_expr(schedule: Option<&Schedule>) -> Option<String> {
    match schedule {
        Some(Schedule::Cron(expr)) => Some(format!("cron:{expr}")),
        Some(Schedule::CronInTimezone { expr, tz }) => Some(format!("cron_tz:{tz}:{expr}")),
        Some(Schedule::Interval(interval)) => Some(format!("interval:{}", interval.as_secs())),
        Some(Schedule::Manual) => Some("manual".to_string()),
        None => None,
    }
}

/// Prepare `schedule` for a walk of many slots. `None` never fires.
fn slot_walker(schedule: Option<&Schedule>) -> Option<crate::schedule_plan::SlotWalker> {
    schedule.map(crate::schedule_plan::SlotWalker::new)
}

fn next_run_after(schedule: Option<&Schedule>, reference: Timestamp) -> Option<Timestamp> {
    schedule.and_then(|schedule| crate::schedule_plan::next_fire_after(schedule, reference))
}

// ── Overdue-schedule detection (issue #696) ──────────────────────────────────
//
// A read/observability slice over existing `harvest_schedules` columns: no new
// `WorkflowEvent` variant, no migration, no change to how schedules fire. The
// core is the pure `schedule_overdue` predicate (unit-tested without a DB); the
// per-shard `sample_overdue_schedules` sampler emits the
// `harvest.schedule.overdue` gauge (issue #696 AC4/AC5).

/// Verdict of the overdue predicate (issue #696).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OverdueVerdict {
    /// Whether the schedule is overdue to fire relative to its own cadence.
    pub overdue: bool,
    /// How long past its scheduled fire the schedule is (`now − next_run_at`)
    /// in whole seconds, or `None` when it is not overdue.
    pub overdue_by_secs: Option<i64>,
}

impl OverdueVerdict {
    const NOT_OVERDUE: Self = Self {
        overdue: false,
        overdue_by_secs: None,
    };
}

/// The nominal cadence step at `anchor` (the slot that should have fired).
///
/// - `Interval` → the fixed interval.
/// - `Cron`/`CronInTimezone` → the gap to the next occurrence strictly after
///   `anchor`. A DST-variable cron step then reflects the real step after the
///   missed slot, not a fixed assumption.
/// - `Manual`/`None`/unparseable → `None` (no cadence; never overdue).
fn cadence_step(schedule: Option<&Schedule>, anchor: Timestamp) -> Option<jiff::SignedDuration> {
    if let Some(period) = interval_period(schedule) {
        return Some(period);
    }
    match schedule {
        Some(Schedule::Cron(_) | Schedule::CronInTimezone { .. }) => {
            let next = next_run_after(schedule, anchor)?;
            let step = next - anchor;
            (step > jiff::SignedDuration::ZERO).then_some(step)
        }
        // Interval was handled above; Manual/None have no cadence.
        _ => None,
    }
}

/// Inputs to the pure [`schedule_overdue`] predicate (issue #696).
///
/// Grouped into a struct because the exclusions must mirror the scheduler tick's
/// exact semantics, which depend on several raw schedule fields. Both callers
/// build this directly from the schedule row: the gauge sampler from a
/// `HarvestSchedule`, the read from a `ScheduleEntry`/`HarvestSchedule`.
#[derive(Debug, Clone, Copy)]
pub struct OverdueInputs<'a> {
    /// Parsed cadence (from `schedule_expr`). `None`/`Manual` ⇒ never overdue.
    pub schedule: Option<&'a Schedule>,
    /// The pending fire slot. `None` ⇒ never overdue.
    pub next_run_at: Option<Timestamp>,
    /// Reference instant (`Timestamp::now()` at the caller).
    pub now: Timestamp,
    /// Jitter window (`jitter_secs`), a grace term.
    pub jitter: Duration,
    /// Scheduler tick interval, a grace term.
    pub tick_interval: Duration,
    /// `is_paused` (#229) — AC3 exclusion.
    pub is_paused: bool,
    /// `auto_paused_at` (#360) — AC3 exclusion.
    pub auto_paused_at: Option<Timestamp>,
    /// `exhausted_at` (#478/#543) — AC3 exclusion. **Note:** the tick sets it.
    /// So the raw `end_at`/`max_runs`/`runs_started` fields below are also
    /// consulted. They catch a bounded-out schedule whose tick died before it
    /// stamped `exhausted_at`.
    pub exhausted_at: Option<Timestamp>,
    /// `end_at` (#478) hard cutoff.
    pub end_at: Option<Timestamp>,
    /// `max_runs` (#478) budget.
    pub max_runs: Option<i32>,
    /// `runs_started` (#478) consumed budget.
    pub runs_started: i32,
    /// Resolved overlap policy (`OverlapPolicy::from_db(&overlap_policy)`).
    pub overlap_policy: OverlapPolicy,
    /// Resolved catchup-enabled flag
    /// (`CatchupPolicy::from_db(...).is_catchup_enabled()`).
    pub catchup: bool,
    /// Whether the schedule is at/over `max_active_runs` (the tick-exact running
    /// basis: shard-local `RUNNING`/`PAUSED` + #607 pending throttle).
    pub at_capacity: bool,
    /// Calendar-adjusted effective fire time for the pinned `next_run_at` slot
    /// (issue #696). `Some(rebased)` when a calendar skip policy
    /// (`run_next_business_day`/`run_prev_business_day`) has rebased an excluded
    /// slot to a different business day. `None` when there is no calendar
    /// deferral (no calendar, slot not excluded, `SkipPolicy::Skip`-suppressed,
    /// or unparseable cadence).
    ///
    /// The predicate anchors the lag test on `max(next_run_at,
    /// effective_fire_at)`. So a schedule that the tick holds for a *future*
    /// calendar-adjusted fire is not falsely flagged overdue. One wedged
    /// **past** its adjusted fire still is. The caller resolves this, because it
    /// needs the calendar's exclusions. So the predicate stays DB-free (AC2);
    /// see [`resolve_effective_fire_at`].
    pub effective_fire_at: Option<Timestamp>,
}

/// Pure overdue predicate (issue #696, AC2). No database.
///
/// A schedule is **overdue** iff it is *active* AND `now − next_run_at > grace`,
/// where `grace = cadence_step + jitter + tick_interval`. The cadence-step term
/// gives a full extra cadence of slack, so the first missed fire is detected
/// within ~one more cadence step. The jitter term absorbs jitter-deferred
/// dispatch. The tick term absorbs the scheduler's own poll latency. So a
/// healthy schedule caught mid-tick, or deferred by jitter, is never flagged.
///
/// **Bounded-out exclusion, derived from RAW fields.** The tick stamps
/// `exhausted_at`, and the tick is the very thing that may be wedged. So the
/// predicate must also recognise a schedule that the tick *would* exhaust but
/// has not yet. It mirrors `tick_one_workflow_schedule` byte-for-byte
/// (`now_budget_exhausted`/`end_at_now_exhausted`, scheduler.rs): bounded-out =
/// `exhausted_at.is_some()` **or** `max_runs > 0 && runs_started >= max_runs`
/// **or** `next_run_at >= end_at`. A slot with `next_run_at < end_at` that has
/// not fired is a GENUINE missed slot (still overdue). Only
/// `next_run_at >= end_at` is bounded-out.
///
/// **`at_capacity` suppression, gated to the tick's deferring config.**
/// The tick only retains `next_run_at` in the past under
/// `retain_for_retry = catchup && reason == "max_active_runs_reached"`, and only
/// `OverlapPolicy::Skip` produces that reason. Every other config *advances*
/// `next_run_at`: non-catchup Skip drops-and-advances, BufferOne/BufferAll
/// advance, CancelOther/TerminateOther cancel/terminate and proceed.
/// `AllowAll` proceeds too (issue #1985). So the
/// `at_capacity` suppression applies **only** when
/// `overlap_policy == Skip && catchup && at_capacity`. For every other config, a
/// past `next_run_at` at capacity is a GENUINE stall the gauge must flag.
///
/// AC3: intentionally-not-firing states (`is_paused`, `auto_paused_at` set
/// (#360), `Schedule::Manual`, and bounded-out schedules) are never overdue.
#[must_use]
pub fn schedule_overdue(inputs: &OverdueInputs) -> OverdueVerdict {
    // Bounded-out via RAW fields: mirror the tick's exhaustion conditions
    // exactly. A schedule the tick *would* mark exhausted is then not flagged,
    // even when its tick died first and left exhausted_at NULL.
    let max_runs_bounded_out = inputs
        .max_runs
        .is_some_and(|max| max > 0 && inputs.runs_started >= max);
    // The at-capacity suppression applies ONLY under the tick's deferring config:
    // Skip + catchup. For every other policy a stale next_run_at while at
    // capacity is a genuine stall.
    let at_capacity_suppresses =
        inputs.at_capacity && inputs.overlap_policy == OverlapPolicy::Skip && inputs.catchup;

    // AC3 exclusions + the gated §2 guard: never overdue.
    if inputs.is_paused
        || inputs.auto_paused_at.is_some()
        || inputs.exhausted_at.is_some()
        || max_runs_bounded_out
        || at_capacity_suppresses
    {
        return OverdueVerdict::NOT_OVERDUE;
    }
    // No pending fire (Manual, never-scheduled, exhausted-with-nulled-next).
    let Some(next_run_at) = inputs.next_run_at else {
        return OverdueVerdict::NOT_OVERDUE;
    };
    // end_at bounded-out: mirrors `end_at_now_exhausted`. The next slot is
    // at/past the cutoff, so no legal slot is left to fire.
    if inputs.end_at.is_some_and(|end| next_run_at >= end) {
        return OverdueVerdict::NOT_OVERDUE;
    }
    // No cadence (Manual/None/unparseable): nothing to be "overdue" against.
    let Some(step) = cadence_step(inputs.schedule, next_run_at) else {
        return OverdueVerdict::NOT_OVERDUE;
    };
    // A value past `i64::MAX` milliseconds counts as zero, as `chrono` did.
    let jitter = crate::time::from_std_bounded(inputs.jitter).unwrap_or(jiff::SignedDuration::ZERO);
    let tick =
        crate::time::from_std_bounded(inputs.tick_interval).unwrap_or(jiff::SignedDuration::ZERO);
    // `jiff::SignedDuration`'s `+` panics on overflow; a pathological (near-i64-seconds)
    // interval + jitter could overflow. Treat an unrepresentable grace as "no
    // cadence" (never overdue), consistent with how the module treats a
    // non-representable interval elsewhere.
    let Some(grace) = step
        .checked_add(jitter)
        .and_then(|partial| partial.checked_add(tick))
    else {
        return OverdueVerdict::NOT_OVERDUE;
    };
    // Calendar-deferred anchor (issue #696): a calendar skip policy can rebase
    // an excluded slot to a later business day. While that adjusted fire is
    // still in the future, the tick deliberately keeps `next_run_at` pinned to
    // the (now past) original slot. The lag anchors on `max(next_run_at,
    // effective_fire_at)`. So a schedule that waits for a *future* calendar fire
    // is not falsely flagged. A schedule wedged **past** its adjusted fire is
    // still caught, because its `effective_fire_at` is itself in the past. With
    // no calendar, `effective_fire_at` is `None` ⇒ anchor == `next_run_at`
    // (byte-for-byte unchanged). A backward rebase (`run_prev_business_day`, so
    // `effective_fire_at < next_run_at`) also keeps the raw anchor via the `max`,
    // preserving detection.
    let anchor = inputs
        .effective_fire_at
        .filter(|eff| *eff > next_run_at)
        .unwrap_or(next_run_at);
    let lag = inputs.now - anchor;
    if lag > grace {
        OverdueVerdict {
            overdue: true,
            overdue_by_secs: Some(lag.as_secs()),
        }
    } else {
        OverdueVerdict::NOT_OVERDUE
    }
}

/// One schedule's overdue verdict, tagged with its bounded `kind` and `name`
/// (issue #696). Returned by [`overdue_schedule_samples`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OverdueSample {
    /// `"workflow"` or `"dag"`.
    pub kind: String,
    /// The registered workflow or DAG name.
    pub name: String,
    /// Whether this schedule is overdue.
    pub overdue: bool,
    /// `now − next_run_at` in whole seconds when overdue, else `None`.
    pub overdue_by_secs: Option<i64>,
}

/// The scheduler tick's exact at-capacity running basis for a schedule's
/// workflow (or DAG) name on **one shard** connection (issue #696).
///
/// Replicates `tick_one_workflow_schedule`'s own count byte-for-byte: the
/// shard-local `COUNT(state IN ('RUNNING','PAUSED') WHERE workflow_name = name OR
/// schedule_id = schedule_id)` **plus** the #607 pending-throttle backlog
/// (`throttle::pending_throttle_count_for_workflow`) that the tick adds before
/// comparing against `max_active_runs`. A DAG schedule's executions carry
/// `workflow_name == dag_name`, and the DAG tick uses the same two-term basis.
/// So callers pass `dag_name` for a DAG schedule and `workflow_name` for a
/// workflow schedule. The count runs on the schedule's own shard `conn`, so
/// it is shard-local, like the tick's `max_active_runs` check. So
/// `at_capacity` from this basis suppresses `overdue` *exactly* when the tick
/// would deliberately hold `next_run_at` in the past.
///
/// The `schedule_id` disjunct (issue #1160) additively counts a
/// `ctx.continue_as_new_as(...)` (#803) successor. That successor carries this
/// schedule's `schedule_id` under a DIFFERENT `workflow_name`, which a
/// name-only count misses. It is one `COUNT(*)`, so a same-type row matching
/// both clauses is still counted once.
/// See `docs/getting-started/08-dags-and-schedules.md`'s overlap-policy section for
/// the full rationale and the rejected alternative.
///
/// # Errors
///
/// Returns a database error if either count query fails.
pub async fn schedule_running_basis(
    conn: &mut AsyncPgConnection,
    name: &str,
    schedule_id: uuid::Uuid,
) -> HarvestResult<i64> {
    let running: i64 = harvest_workflow_executions::table
        .filter(
            harvest_workflow_executions::workflow_name
                .eq(name)
                .or(harvest_workflow_executions::schedule_id.eq(Some(schedule_id))),
        )
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .count()
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;
    let pending = crate::throttle::pending_throttle_count_for_workflow(conn, name).await?;
    Ok(running.saturating_add(pending))
}

/// Batched form of [`schedule_running_basis`] for many schedules at once.
///
/// One grouped `RUNNING`/`PAUSED` count query plus one grouped
/// pending-throttle query ([`throttle::pending_throttle_counts_for_workflows`]).
/// Both cover every schedule in `schedules`, on **one shard** connection. A
/// loop of `schedule_running_basis` issues two queries *per schedule* instead
/// (Ledger perf pass on `GET /admin/schedules`).
///
/// Returns a map keyed by `schedule_id` rather than by name (issue #1160).
/// With the `schedule_id` disjunct of `schedule_running_basis`, two schedules
/// no longer have independent, name-only bases. So the caller must look up
/// results by the schedule it asked about. A schedule with zero total
/// (same-type + cross-type) running/pending executions is absent from the
/// map. Treat a missing key as `0`, which matches a per-schedule call to
/// `schedule_running_basis`.
///
/// # Errors
///
/// Returns a database error if either grouped count query fails.
pub async fn schedule_running_basis_batch(
    conn: &mut AsyncPgConnection,
    schedules: &[(uuid::Uuid, &str)],
) -> HarvestResult<HashMap<uuid::Uuid, i64>> {
    if schedules.is_empty() {
        return Ok(HashMap::new());
    }
    // Dedupe by schedule id defensively. A duplicate `(id, name)` pair would
    // otherwise double-add the pending-throttle term for that id below.
    // `by_name`/`cross_type_by_schedule` are idempotent under a repeat, but
    // the throttle map is merged with `+=`. No caller passes duplicates today.
    // The contract is cheap to hold unconditionally, not as a caller duty.
    let owner_name: HashMap<uuid::Uuid, &str> =
        schedules.iter().map(|(id, name)| (*id, *name)).collect();
    let ids: Vec<uuid::Uuid> = owner_name.keys().copied().collect();
    let name_set: std::collections::HashSet<&str> = owner_name.values().copied().collect();
    let names: Vec<&str> = name_set.iter().copied().collect();

    // Grouped by (workflow_name, schedule_id): every RUNNING/PAUSED row that
    // matches EITHER this batch's names or its schedule ids, bucketed by its
    // own exact pair. A row lands in one bucket only. So the sum below never
    // double-counts it, even when a bucket's name AND schedule_id both belong
    // to the same schedule in the batch.
    let grouped: Vec<(String, Option<uuid::Uuid>, i64)> = harvest_workflow_executions::table
        .filter(
            harvest_workflow_executions::workflow_name
                .eq_any(&names)
                .or(harvest_workflow_executions::schedule_id.eq_any(&ids)),
        )
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        .group_by((
            harvest_workflow_executions::workflow_name,
            harvest_workflow_executions::schedule_id,
        ))
        .select((
            harvest_workflow_executions::workflow_name,
            harvest_workflow_executions::schedule_id,
            diesel::dsl::count_star(),
        ))
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    // Same-type count per name, as in the pre-#1160 batch. It counts every
    // RUNNING/PAUSED execution of that workflow type, manual runs included,
    // whatever schedule_id it carries, if any.
    let mut by_name: HashMap<String, i64> = HashMap::new();
    // Cross-type successor count per schedule id (issue #1160): rows carrying
    // that schedule's `schedule_id` under a DIFFERENT `workflow_name`. Kept
    // separate from `by_name` so the same row is never added to both.
    let mut cross_type_by_schedule: HashMap<uuid::Uuid, i64> = HashMap::new();
    for (row_name, row_schedule_id, count) in &grouped {
        if name_set.contains(row_name.as_str()) {
            *by_name.entry(row_name.clone()).or_insert(0) += count;
        }
        if let Some(sched_id) = row_schedule_id
            && let Some(own_name) = owner_name.get(sched_id)
            && *own_name != row_name.as_str()
        {
            *cross_type_by_schedule.entry(*sched_id).or_insert(0) += count;
        }
    }

    let pending = crate::throttle::pending_throttle_counts_for_workflows(conn, &names).await?;
    let mut basis: HashMap<uuid::Uuid, i64> = HashMap::new();
    for (sched_id, name) in owner_name {
        let total = by_name.get(name).copied().unwrap_or(0)
            + cross_type_by_schedule.get(&sched_id).copied().unwrap_or(0)
            + pending.get(name).copied().unwrap_or(0);
        if total > 0 {
            basis.insert(sched_id, total);
        }
    }
    Ok(basis)
}

/// Pure (DB-free) core of [`resolve_effective_fire_at`]'s calendar-rebasing logic.
///
/// Parameterized on already-loaded calendar exclusions instead of loading
/// them itself. So a caller that resolves many schedules against a shared pool
/// of calendars ([`crate::calendar::load_exclusions_for_calendars`]) loads
/// each distinct calendar's exclusions once. It reuses them for every
/// schedule that references it, rather than re-querying per schedule.
///
/// Kept as a separate function rather than a shared refactor of
/// `resolve_effective_fire_at` so this addition cannot change behavior for
/// that function's existing (single-schedule) callers.
///
/// `excluded` should be the calendar's exclusion dates. An empty slice is
/// correct only when the calendar has no exclusion rows. It is **never** a
/// stand-in for "the load failed". `exclude_weekends` is a pure name
/// check (`calendar_name == "weekends-off"`) independent of `excluded`. So
/// an empty slice does **not** reliably degrade to "no rebasing". A
/// `weekends-off` calendar still rebases a weekend slot on an empty slice
/// (see `resolve_effective_fire_at_pure_rebases_a_weekend_slot_from_the_weekend_flag_alone_even_with_empty_exclusions`
/// below). That can hide a genuinely overdue wedge. A caller whose
/// exclusions load failed must skip this function and fall back to the raw
/// anchor. It must not pass `&[]` instead. See
/// `load_schedule_overdue_aux_by_shard` in `crates/autumn-harvest-plugin/src/api/schedule_create.rs`
/// for the pattern (`Option<HashMap<..>>`, `None` on failure, short-circuits
/// before this function is ever called).
#[must_use]
pub fn resolve_effective_fire_at_pure(
    excluded: &[jiff::civil::Date],
    exclude_weekends: bool,
    skip_policy_db: &str,
    schedule_expr: Option<&str>,
    next_run_at: Option<Timestamp>,
) -> Option<Timestamp> {
    let (Some(slot), Some(expr)) = (next_run_at, schedule_expr) else {
        return None;
    };
    let parsed = parse_schedule_from_expr(expr)?;
    let skip_policy = crate::policy::SkipPolicy::from_db(skip_policy_db);
    let slot_date = crate::calendar::schedule_local_date(slot, Some(&parsed));
    match crate::calendar::apply_skip_policy(slot_date, skip_policy, excluded, exclude_weekends) {
        // `SkipPolicy::Skip` on an excluded day: no adjusted fire to defer to.
        None => None,
        // Not excluded: no rebasing.
        Some(adjusted) if adjusted == slot_date => None,
        // Rebased to a business day: the effective fire is at the adjusted slot.
        Some(adjusted) => Some(crate::calendar::rebase_to_date(
            slot,
            adjusted,
            Some(&parsed),
        )),
    }
}

/// Resolve the calendar-adjusted effective fire time for a schedule's pinned
/// `next_run_at` slot (issue #696).
///
/// Mirrors the tick's own calendar rebasing and feeds
/// [`OverdueInputs::effective_fire_at`].
///
/// Returns:
/// - `Ok(None)` when there is no calendar deferral — no calendar, no pending
///   slot, unparseable cadence, the slot is not calendar-excluded, or the slot is
///   `SkipPolicy::Skip`-suppressed. In all these cases the overdue predicate
///   anchors on the raw `next_run_at`, so behavior is unchanged for every
///   non-calendar schedule and every `SkipPolicy::Skip` schedule.
/// - `Ok(Some(rebased))` when a `run_next_business_day`/`run_prev_business_day`
///   policy has rebased an excluded slot to a different business day. The predicate
///   then anchors grace on that adjusted fire (via `max(next_run_at, ..)`). A
///   schedule the tick holds for a future business-day fire is then not flagged
///   overdue.
///
/// Reuses the **same** `calendar::apply_skip_policy` + [`crate::calendar::rebase_to_date`]
/// helpers the tick uses (`tick_one_workflow_schedule`'s dispatch loop), so there
/// is no second calendar implementation to drift. The calendar's exclusion set is
/// loaded on `conn` (shard-local), keeping the pure predicate DB-free (AC2).
///
/// # Errors
///
/// Returns a database error if loading the calendar's exclusions fails.
pub async fn resolve_effective_fire_at(
    conn: &mut AsyncPgConnection,
    calendar_name: Option<&str>,
    skip_policy_db: &str,
    schedule_expr: Option<&str>,
    next_run_at: Option<Timestamp>,
) -> HarvestResult<Option<Timestamp>> {
    let (Some(cal_name), Some(slot), Some(expr)) = (calendar_name, next_run_at, schedule_expr)
    else {
        return Ok(None);
    };
    if parse_schedule_from_expr(expr).is_none() {
        return Ok(None);
    }
    let excluded = crate::calendar::load_exclusions_for_calendar(conn, cal_name).await?;
    Ok(resolve_effective_fire_at_pure(
        &excluded,
        crate::calendar::calendar_excludes_weekends(cal_name),
        skip_policy_db,
        Some(expr),
        Some(slot),
    ))
}

/// One shard's overdue sampling pass (issue #696).
///
/// Carries the per-schedule verdicts plus the minimum active cadence step on the
/// shard. The worker sampler uses that step to adapt its poll interval. So a
/// sub-30s schedule is still detected within its cadence-grace window.
#[derive(Debug, Clone)]
pub struct OverdueSamplePass {
    /// Per-schedule verdicts (all schedules, including not-overdue ones).
    pub samples: Vec<OverdueSample>,
    /// Minimum `cadence_step` across *active* (not paused / auto-paused /
    /// exhausted, and cadence-bearing) schedules on this shard. `None` when no
    /// active schedule has a cadence (a Manual-only / dormant fleet).
    pub min_cadence_step: Option<Duration>,
}

/// Calendar names for the batched exclusions query, restricted to
/// schedules that would actually reach the lookup.
///
/// Mirrors `resolve_effective_fire_at`'s original per-schedule
/// short-circuit: a calendar name, a pending slot, and a parseable
/// cadence must all be present. Not every calendar name any schedule
/// carries reaches that check.
///
/// A calendar used only by manual or exhausted schedules
/// (`next_run_at = None`), or by schedules with an unparseable cadence,
/// was never queried by the old per-schedule loop. Including such a name
/// here would let a failure on it abort the whole pass, when before it
/// never surfaced.
fn calendar_names_needing_exclusions(schedules: &[HarvestSchedule]) -> Vec<&str> {
    schedules
        .iter()
        .filter(|s| s.next_run_at.is_some())
        .filter_map(|s| {
            let cal_name = s.calendar_name.as_deref()?;
            let expr = s.schedule_expr.as_deref()?;
            parse_schedule_from_expr(expr)?;
            Some(cal_name)
        })
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Compute the overdue verdict for every schedule on one shard, plus the shard's
/// fastest active cadence (issue #696).
///
/// Loads all schedule rows on `conn`. It computes the tick's exact
/// shard-local running basis via the batched [`schedule_running_basis_batch`]
/// (`RUNNING`/`PAUSED` count + #607 pending-throttle backlog). It computes
/// the calendar-adjusted fire time via [`resolve_effective_fire_at_pure`],
/// fed by [`crate::calendar::load_exclusions_for_calendars`]. Each of those
/// is one grouped query for every schedule on the shard, instead of up to
/// three round trips *per schedule row*. The `at_capacity` suppression
/// therefore fires *exactly* when the tick would hold `next_run_at`. The
/// pure [`schedule_overdue`] predicate then runs against `now`. ALL
/// schedules are returned (including paused/exhausted, which resolve to
/// not-overdue) so the sampler can keep the gauge fresh. In the same pass it
/// tracks the minimum cadence of active schedules. This feeds the adaptive
/// sampler interval (issue #696) and is gathered here to avoid a second
/// schedule load.
///
/// This mirrors the batching that `crates/autumn-harvest-plugin/src/api/schedule_create.rs`'s
/// `load_schedule_overdue_aux_by_shard` applies to the same three lookups
/// for `GET /admin/schedules` (issue #696, Ledger perf pass). That
/// investigation named this sampler as the identical N+1 shape on a
/// periodic background pass, not a per-HTTP-request path. It left this as
/// a follow-up. See `docs/performance-schedule-overdue-aux.md`'s "Known
/// limitations". Unlike that endpoint, a failed batch here propagates as
/// an `Err` (via `?`). This matches the function's pre-existing
/// per-schedule error behavior: the old loop's
/// `schedule_running_basis(..).await?` and
/// `resolve_effective_fire_at(..).await?` calls already failed the whole
/// pass on any query error. So batching does not change error semantics.
///
/// # Errors
///
/// Returns a database error if the schedule load, the batched running-basis
/// query, or the batched calendar-exclusions query fails.
pub async fn overdue_schedule_pass(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
) -> HarvestResult<OverdueSamplePass> {
    let schedules: Vec<HarvestSchedule> = harvest_schedules::table
        .select(HarvestSchedule::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    // Batched, once per shard (see the doc comment above). Replaces what
    // used to be up to three DB round trips *per schedule row*. Now exactly
    // two grouped queries cover every schedule on the shard at once.
    let schedule_names: Vec<(uuid::Uuid, &str)> = schedules
        .iter()
        .map(|s| {
            (
                s.id,
                s.dag_name
                    .as_deref()
                    .or(s.workflow_name.as_deref())
                    .unwrap_or(""),
            )
        })
        .collect();
    let basis = schedule_running_basis_batch(conn, &schedule_names).await?;

    let calendar_names = calendar_names_needing_exclusions(&schedules);
    let exclusions = crate::calendar::load_exclusions_for_calendars(conn, &calendar_names).await?;

    let mut samples = Vec::with_capacity(schedules.len());
    let mut min_cadence_step: Option<Duration> = None;
    for s in schedules {
        let (kind, name) = if let Some(dag_name) = s.dag_name {
            ("dag".to_string(), dag_name)
        } else {
            ("workflow".to_string(), s.workflow_name.unwrap_or_default())
        };
        let schedule = s
            .schedule_expr
            .as_deref()
            .and_then(parse_schedule_from_expr);
        // Track the fastest *active* cadence for the adaptive sampler interval.
        // "Active" = not intentionally dormant (paused / auto-paused /
        // exhausted). A fast, currently-healthy schedule must still be sampled
        // near its cadence, because it could wedge right after a pass.
        // Over-inclusion (e.g. a bounded-out-but-not-yet-exhausted fast schedule)
        // only samples slightly faster. That is correctness-safe, never slower.
        if !s.is_paused
            && s.auto_paused_at.is_none()
            && s.exhausted_at.is_none()
            && let Some(anchor) = s.next_run_at
            && let Some(step) = cadence_step(schedule.as_ref(), anchor)
                .and_then(|d| std::time::Duration::try_from(d).ok())
        {
            min_cadence_step = Some(min_cadence_step.map_or(step, |cur| cur.min(step)));
        }
        let jitter = Duration::from_secs(u64::try_from(s.jitter_secs).unwrap_or(0));
        // Shard-local + throttle-aware basis (matches the tick exactly),
        // read from the batch loaded once above instead of a per-schedule
        // query. A missing key means zero total running/pending executions
        // (`schedule_running_basis_batch`'s documented contract).
        let at_capacity = basis.get(&s.id).copied().unwrap_or(0) >= i64::from(s.max_active_runs);
        // Resolve overlap/catchup exactly as the tick does, so the gated
        // at-capacity suppression matches when the tick retains.
        let overlap_policy = OverlapPolicy::from_db(&s.overlap_policy);
        let catchup = crate::policy::CatchupPolicy::from_db(
            s.catchup_policy.as_deref(),
            s.catchup_window_secs,
            s.catchup,
        )
        .is_catchup_enabled();
        // Calendar-adjusted fire time (issue #696): resolves the tick's own
        // calendar rebasing in memory, against the exclusions batch loaded
        // once above. A calendar-deferred future fire is therefore not
        // flagged.
        let effective_fire_at = s.calendar_name.as_deref().and_then(|cal_name| {
            let empty: Vec<jiff::civil::Date> = Vec::new();
            let excluded = exclusions.get(cal_name).unwrap_or(&empty);
            let exclude_weekends = crate::calendar::calendar_excludes_weekends(cal_name);
            resolve_effective_fire_at_pure(
                excluded,
                exclude_weekends,
                &s.skip_policy,
                s.schedule_expr.as_deref(),
                s.next_run_at,
            )
        });
        let verdict = schedule_overdue(&OverdueInputs {
            schedule: schedule.as_ref(),
            next_run_at: s.next_run_at,
            now,
            jitter,
            tick_interval: SCHEDULER_TICK_INTERVAL,
            is_paused: s.is_paused,
            auto_paused_at: s.auto_paused_at,
            exhausted_at: s.exhausted_at,
            end_at: s.end_at,
            max_runs: s.max_runs,
            runs_started: s.runs_started,
            overlap_policy,
            catchup,
            at_capacity,
            effective_fire_at,
        });
        samples.push(OverdueSample {
            kind,
            name,
            overdue: verdict.overdue,
            overdue_by_secs: verdict.overdue_by_secs,
        });
    }
    Ok(OverdueSamplePass {
        samples,
        min_cadence_step,
    })
}

/// Compute the overdue verdict for every schedule on one shard (issue #696).
///
/// Thin wrapper over [`overdue_schedule_pass`] returning only the verdicts, for
/// callers that do not need the adaptive-interval cadence (the DB tests and
/// [`sample_overdue_schedules`]).
///
/// # Errors
///
/// Returns a database error if any schedule or count query fails.
pub async fn overdue_schedule_samples(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
) -> HarvestResult<Vec<OverdueSample>> {
    Ok(overdue_schedule_pass(conn, now).await?.samples)
}

/// Sample the overdue verdict for every schedule on **one shard** and emit the
/// `harvest.schedule.overdue` gauge (issue #696).
///
/// Verdicts are aggregated per `(kind, name)` within the shard before
/// emitting. The pair is overdue if any same-named schedule is overdue. A
/// healthy same-named schedule then cannot mask an overdue one.
///
/// This is a single-shard convenience (used by the DB integration tests). The
/// worker's fleet sampler instead calls [`overdue_schedule_samples`] per shard.
/// It OR-aggregates across **all** shard pools into one `(kind, name)` map
/// before emitting. A same-named schedule can exist on two shards for a while,
/// e.g. after a `default_shard`/router reconfiguration. A per-pool
/// last-write-wins `.set()` then cannot mask it.
///
/// # Errors
///
/// Returns a database error if loading schedules or execution counts fails.
pub async fn sample_overdue_schedules(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
    metrics: &dyn crate::telemetry::MetricsRecorder,
) -> HarvestResult<()> {
    let samples = overdue_schedule_samples(conn, now).await?;
    // Aggregate per (kind, name): overdue if ANY same-key schedule is overdue.
    let mut by_key: std::collections::BTreeMap<(String, String), bool> =
        std::collections::BTreeMap::new();
    for s in samples {
        let entry = by_key.entry((s.kind, s.name)).or_insert(false);
        *entry = *entry || s.overdue;
    }
    for ((kind, name), overdue) in by_key {
        metrics.record_schedule_overdue(&kind, &name, overdue);
    }
    Ok(())
}

fn due_run_plan(
    schedule: Option<&Schedule>,
    first_due: Timestamp,
    now: Timestamp,
    catchup: bool,
) -> (Vec<Timestamp>, Option<Timestamp>) {
    if !catchup {
        // Anchor the next slot to first_due so jitter-induced latency does
        // not drift the schedule. For interval schedules, next = first_due +
        // period, not now + period. If the slot-anchored next is already past,
        // fall back to next_run_after(now). That keeps the non-catchup
        // skip-overdue-slots semantics for very late dispatchers. The SQLite
        // backend shares this rule (issue #2031).
        let next = schedule.and_then(|schedule| {
            crate::schedule_plan::next_slot_after_fire(schedule, first_due, now)
        });
        return (vec![first_due], next);
    }

    let mut created = Vec::with_capacity(1);
    let mut cursor = first_due;
    let walker = slot_walker(schedule);

    loop {
        if cursor > now {
            return (created, Some(cursor));
        }
        created.push(cursor);
        let Some(next) = walker.as_ref().and_then(|w| w.next_after(cursor)) else {
            return (created, None);
        };
        cursor = next;
    }
}

// ── Bounded catchup planning (issue #484) ────────────────────────────────────

/// Output of [`catchup_run_plan`].
pub(crate) struct CatchupPlan {
    /// Slots to actually dispatch, in chronological order.
    pub run_dates: Vec<Timestamp>,
    /// First slot strictly after `now` (the next scheduled `next_run_at`).
    pub next_run_at: Option<Timestamp>,
    /// Number of missed slots that were dropped by the catchup policy.
    ///
    /// Each dropped slot must be counted towards `harvest.schedule.skipped`
    /// with reason `"catchup_window_exceeded"`.  `SkipAll` and `Unbounded`
    /// never produce drops.
    pub dropped: u64,
}

/// Compute the set of fire slots and the dropped count given a [`CatchupPolicy`].
///
/// This is the policy-aware replacement for the internal `due_run_plan` helper.
/// The old function is preserved as a thin wrapper for backward-compat so that
/// its unit tests continue to serve as regression evidence.
///
/// `end_at` is the schedule's hard cut-off (issue #478). For the bounded
/// policies (`MostRecent`/`Window`) a slot is eligible only if it is strictly
/// before `end_at`. The planner then never selects a slot at/after `end_at`.
/// Such a slot would exhaust the schedule before the newest *valid* missed
/// slot fires (issue #484 / #2861). `SkipAll`/`Unbounded` leave `end_at` enforcement
/// to the dispatch loop, unchanged.
///
/// The bounded policies compute their result **without materializing every
/// missed slot**. Interval schedules use closed-form arithmetic, so a
/// high-frequency schedule down for a long period costs O(1), not O(n). Cron
/// schedules walk but retain only the slots the policy keeps (issue #484 /
/// #2859).
pub(crate) fn catchup_run_plan(
    schedule: Option<&Schedule>,
    first_due: Timestamp,
    now: Timestamp,
    policy: crate::policy::CatchupPolicy,
    end_at: Option<Timestamp>,
) -> CatchupPlan {
    use crate::policy::CatchupPolicy;

    match policy {
        CatchupPolicy::SkipAll => {
            // Identical to due_run_plan(false): fire the first overdue slot,
            // anchor next to it (no drift), no drops recorded.
            let next = next_run_after(schedule, first_due)
                .filter(|&t| t > now)
                .or_else(|| next_run_after(schedule, now));
            CatchupPlan {
                run_dates: vec![first_due],
                next_run_at: next,
                dropped: 0,
            }
        }
        CatchupPolicy::Unbounded => {
            // Identical to due_run_plan(true): enumerate every missed slot.
            let (run_dates, next_run_at) = due_run_plan(schedule, first_due, now, true);
            CatchupPlan {
                run_dates,
                next_run_at,
                dropped: 0,
            }
        }
        CatchupPolicy::MostRecent => {
            let summary = eligible_slot_summary(schedule, first_due, now, end_at);
            let run_dates = summary.last_eligible.into_iter().collect::<Vec<_>>();
            let fired = run_dates.len() as u64;
            CatchupPlan {
                run_dates,
                next_run_at: summary.next_run_at,
                dropped: summary.eligible_count.saturating_sub(fired),
            }
        }
        CatchupPolicy::Window(window) => {
            let cutoff = catchup_window_cutoff(now, window);
            let summary = eligible_slot_summary(schedule, first_due, now, end_at);
            let run_dates = window_eligible_slots(schedule, first_due, now, end_at, cutoff);
            let fired = run_dates.len() as u64;
            // `summary.next_run_at` is the first slot strictly after `now`, for
            // interval (closed-form) and cron (forward walk) schedules alike. So
            // the whole bounded in-window set fires this tick and `next_run_at`
            // advances past `now`.
            CatchupPlan {
                run_dates,
                next_run_at: summary.next_run_at,
                dropped: summary.eligible_count.saturating_sub(fired),
            }
        }
    }
}

/// Returns the oldest slot time that a catch-up `window` still fires.
///
/// A window past the `chrono` range, `i64::MAX` milliseconds, gives `now`, as
/// `chrono::Duration::from_std` failed for it. A cutoff before the jiff range
/// gives `Timestamp::MIN`, so every missed slot is in the window, as in chrono.
fn catchup_window_cutoff(now: Timestamp, window: std::time::Duration) -> Timestamp {
    crate::time::from_std_bounded(window).map_or(now, |window| {
        now.checked_sub(window).unwrap_or(Timestamp::MIN)
    })
}

/// Summary of the eligible missed slots for a bounded catchup policy.
///
/// "Eligible" = a slot `s` with `first_due <= s <= now` and, when `end_at` is
/// set, `s < end_at`.
struct EligibleSummary {
    /// Total number of eligible missed slots.
    eligible_count: u64,
    /// The most recent eligible slot (`None` when there are none).
    last_eligible: Option<Timestamp>,
    /// The first scheduled slot strictly after `now` (the natural next run).
    /// Independent of `end_at`; the dispatch/budget logic handles exhaustion.
    next_run_at: Option<Timestamp>,
}

/// Extract a strictly-positive interval period as a `jiff::SignedDuration`.
fn interval_period(schedule: Option<&Schedule>) -> Option<jiff::SignedDuration> {
    match schedule {
        Some(Schedule::Interval(d)) => {
            let cd = jiff::SignedDuration::try_from(*d).ok()?;
            (cd > jiff::SignedDuration::ZERO).then_some(cd)
        }
        _ => None,
    }
}

/// Largest step index `k >= 0` such that `first_due + k*period` is eligible, i.e.
/// `<= now` and (when set) `< end_at`. Returns `None` when no slot is eligible.
fn last_eligible_step(span_now: i64, period: i64, end_span: Option<i64>) -> Option<i64> {
    if span_now < 0 {
        return None;
    }
    let k_now = span_now / period; // floor; largest k with k*period <= span_now
    let k = match end_span {
        // largest k with k*period < end_span  <=>  k*period <= end_span - 1
        Some(es) if es >= 1 => k_now.min((es - 1) / period),
        Some(_) => return None, // end_at <= first_due: nothing eligible
        None => k_now,
    };
    (k >= 0).then_some(k)
}

/// Compute the eligible-slot summary, using closed-form arithmetic for interval
/// schedules and a bounded walk for cron schedules.
fn eligible_slot_summary(
    schedule: Option<&Schedule>,
    first_due: Timestamp,
    now: Timestamp,
    end_at: Option<Timestamp>,
) -> EligibleSummary {
    if let Some(period) = interval_period(schedule)
        && let (Some(p), Some(span_now)) = (
            crate::time::num_nanoseconds(period),
            crate::time::num_nanoseconds(now - first_due),
        )
    {
        let end_span = end_at.and_then(|e| crate::time::num_nanoseconds(e - first_due));
        // Proceed with arithmetic only when end_at is unset or its offset fits in
        // nanoseconds; otherwise fall through to the walk path (avoids a wrong cap).
        if end_at.is_none() || end_span.is_some() {
            let next_run_at = (span_now >= 0)
                .then(|| first_due + jiff::SignedDuration::from_nanos((span_now / p + 1) * p));
            return last_eligible_step(span_now, p, end_span).map_or(
                EligibleSummary {
                    eligible_count: 0,
                    last_eligible: None,
                    next_run_at,
                },
                |k| EligibleSummary {
                    eligible_count: u64::try_from(k + 1).unwrap_or(0),
                    last_eligible: Some(first_due + jiff::SignedDuration::from_nanos(k * p)),
                    next_run_at,
                },
            );
        }
    }

    // Cron (or sub-second / overflowing interval): walk, retaining only the
    // count and the last eligible slot — never the full slot vector.
    //
    // The walk visits every missed occurrence up to `now`, so its cost is
    // O(missed occurrences), the same as the `Unbounded` policy. Cron
    // `MostRecent` cannot avoid it. `croner` exposes only a forward
    // `find_next_occurrence` (no reverse iterator). So only a forward walk from
    // `first_due` finds the most-recent slot at or before `now` and the exact
    // dropped count. A previous, capped version of this walk fired a *stale*
    // mid-backlog slot instead of the newest one (issue #484 / #3210). That
    // violated the policy contract, and correctness wins.
    // High-frequency schedules that need O(1) recovery planning should use an
    // `Interval` schedule (handled by the closed-form arithmetic above) rather
    // than a sub-minute cron expression.
    let mut cursor = first_due;
    let mut count: u64 = 0;
    let mut last_eligible = None;
    let walker = slot_walker(schedule);
    loop {
        if cursor > now {
            return EligibleSummary {
                eligible_count: count,
                last_eligible,
                next_run_at: Some(cursor),
            };
        }
        if end_at.is_none_or(|e| cursor < e) {
            count += 1;
            last_eligible = Some(cursor);
        }
        let Some(next) = walker.as_ref().and_then(|w| w.next_after(cursor)) else {
            return EligibleSummary {
                eligible_count: count,
                last_eligible,
                next_run_at: None,
            };
        };
        cursor = next;
    }
}

/// Collect the eligible slots within the catchup window `[cutoff, now]`
/// (and `< end_at`). The fired set is bounded by the operator-chosen window, so
/// materializing it is intentional; the dropped count is derived separately by
/// the caller from [`eligible_slot_summary`].
fn window_eligible_slots(
    schedule: Option<&Schedule>,
    first_due: Timestamp,
    now: Timestamp,
    end_at: Option<Timestamp>,
    cutoff: Timestamp,
) -> Vec<Timestamp> {
    if let Some(period) = interval_period(schedule)
        && let (Some(p), Some(span_now)) = (
            crate::time::num_nanoseconds(period),
            crate::time::num_nanoseconds(now - first_due),
        )
    {
        let end_span = end_at.and_then(|e| crate::time::num_nanoseconds(e - first_due));
        if end_at.is_none() || end_span.is_some() {
            let Some(k_hi) = last_eligible_step(span_now, p, end_span) else {
                return vec![];
            };
            // Smallest k with first_due + k*period >= cutoff.
            let k_lo = match crate::time::num_nanoseconds(cutoff - first_due) {
                Some(cs) if cs > 0 => (cs + p - 1) / p, // ceil
                _ => 0,
            };
            if k_lo > k_hi {
                return vec![];
            }
            return (k_lo..=k_hi)
                .map(|k| first_due + jiff::SignedDuration::from_nanos(k * p))
                .collect();
        }
    }

    // Cron fallback: walk and keep only the in-window, eligible slots. Jump
    // straight to the first occurrence at/after the window cutoff. A long
    // pre-window backlog is then not walked one slot at a time (issue #484 /
    // #3069). The operator-chosen window bounds the in-window set, so
    // collecting it is intentional. Using `cutoff - 1ns` makes the
    // jump inclusive of an occurrence landing exactly on the cutoff.
    let walker = slot_walker(schedule);
    let mut cursor = if cutoff > first_due {
        walker
            .as_ref()
            .and_then(|w| w.next_after(cutoff - jiff::SignedDuration::from_nanos(1)))
            .unwrap_or(first_due)
    } else {
        first_due
    };
    let mut slots = Vec::new();
    loop {
        if cursor > now {
            return slots;
        }
        if cursor >= cutoff && end_at.is_none_or(|e| cursor < e) {
            slots.push(cursor);
        }
        let Some(next) = walker.as_ref().and_then(|w| w.next_after(cursor)) else {
            return slots;
        };
        cursor = next;
    }
}

// ── Overlap policy helpers ────────────────────────────────────────────────────

/// The action the scheduler takes when a new firing cannot start immediately
/// because `max_active_runs` is already reached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OverlapAction {
    /// Store this fire time in the schedule's buffer for later dispatch.
    Buffer { fire_time: Timestamp },
    /// Drop this firing, recording a skip metric with the given reason string.
    Drop { reason: &'static str },
    /// Cancel all in-flight runs for this workflow, then start the new firing.
    CancelAndProceed,
    /// Terminate all in-flight runs for this workflow, then start the new firing.
    TerminateAndProceed,
    /// Start the new firing and keep the in-flight runs (`AllowAll`).
    Proceed,
}

/// Most runs that one dispatch phase starts for an
/// [`OverlapPolicy::AllowAll`] schedule (issue #1985).
///
/// `AllowAll` ignores `max_active_runs`. After an outage, an unbounded
/// catch-up can list one slot per missed interval. This limit defers the
/// rest to the next tick, as the `max_active_runs` gate does.
///
/// A tick has two dispatch phases: the buffered drain and the fire. Each
/// phase takes its own fire claim, and each applies this limit. The limit
/// keeps each phase well inside its claim lease.
pub const ALLOW_ALL_MAX_STARTS_PER_TICK: u32 = 100;

/// Decide what to do with a new firing that cannot run immediately.
///
/// `buffered` is the current set of already-buffered fire times.
/// `buffer_all_max` is the cap for [`OverlapPolicy::BufferAll`].
#[allow(clippy::missing_const_for_fn)]
pub(crate) fn apply_overlap_policy(
    policy: OverlapPolicy,
    fire_time: Timestamp,
    buffered: &[Timestamp],
    buffer_all_max: usize,
) -> OverlapAction {
    match policy {
        OverlapPolicy::Skip => OverlapAction::Drop {
            reason: "max_active_runs_reached",
        },
        OverlapPolicy::BufferOne => {
            if buffered.is_empty() {
                OverlapAction::Buffer { fire_time }
            } else {
                OverlapAction::Drop {
                    reason: "buffered_slot_full",
                }
            }
        }
        OverlapPolicy::BufferAll => {
            if buffered.len() < buffer_all_max {
                OverlapAction::Buffer { fire_time }
            } else {
                OverlapAction::Drop {
                    reason: "buffer_full",
                }
            }
        }
        OverlapPolicy::CancelOther => OverlapAction::CancelAndProceed,
        OverlapPolicy::TerminateOther => OverlapAction::TerminateAndProceed,
        OverlapPolicy::AllowAll => OverlapAction::Proceed,
    }
}

/// Deserialize the `buffered_runs` JSONB column into a sorted list of fire times.
///
/// Malformed entries are silently skipped, so a partial JSON corruption cannot
/// permanently wedge a schedule.
pub(crate) fn parse_buffered_runs(value: &serde_json::Value) -> Vec<Timestamp> {
    let Some(arr) = value.as_array() else {
        return vec![];
    };
    let mut times: Vec<Timestamp> = arr
        .iter()
        .filter_map(|v| v.as_str())
        .filter_map(|s| s.parse::<Timestamp>().ok())
        .collect();
    times.sort();
    times
}

/// Public re-export of `parse_buffered_runs` for the plugin API layer.
#[must_use]
pub fn parse_buffered_runs_pub(value: &serde_json::Value) -> Vec<Timestamp> {
    parse_buffered_runs(value)
}

/// Serialize a list of fire times back into the `buffered_runs` JSONB column.
pub(crate) fn buffered_runs_to_json(runs: &[Timestamp]) -> serde_json::Value {
    serde_json::Value::Array(
        runs.iter()
            .map(|t| serde_json::Value::String(crate::time::rfc3339(*t)))
            .collect(),
    )
}

/// Drain buffered runs for all schedules that have pending buffer entries.
///
/// Called on every scheduler tick. For each schedule with a non-empty
/// `buffered_runs` column, dispatches buffered fire times in order until
/// `max_active_runs` is reached, then updates the `buffered_runs` column.
/// [`claim_and_drain_buffered_schedule`] drains each row under its fire claim
/// (issue #1820).
#[cfg(feature = "db")]
async fn drain_buffered_schedule_runs(
    conn: &mut AsyncPgConnection,
    current_shard: ShardId,
    registered_dags: &DagCatalog,
    peer_dags: &BTreeSet<String>,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    active_gates: &[crate::admission_gate::AdmissionGate],
) -> HarvestResult<()> {
    use crate::schema::harvest_schedules::dsl;
    use diesel_async::RunQueryDsl;

    let now = Timestamp::now();

    // Query schedules that have buffered runs and are not paused or exhausted.
    let pending: Vec<HarvestSchedule> = dsl::harvest_schedules
        .filter(dsl::workflow_name.is_not_null())
        .filter(dsl::is_paused.eq(false))
        .filter(dsl::auto_paused_at.is_null())
        // Exhausted schedules (issue #478) must not drain buffered slots — the
        // schedule has reached its terminal state and no further runs should start.
        .filter(dsl::exhausted_at.is_null())
        .filter(diesel::dsl::sql::<diesel::sql_types::Bool>(
            "jsonb_array_length(buffered_runs) > 0",
        ))
        .select(HarvestSchedule::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    for snapshot in pending {
        let Some(ref wf_name) = snapshot.workflow_name else {
            continue;
        };
        if fired_by_a_peer(snapshot.dag_name.as_ref(), peer_dags) {
            continue;
        }

        // Skip DAG-backed schedules whose DAG is no longer registered so that
        // removing a DAG does not cause its stale buffered slots to be dispatched.
        if let Some(ref dag_name) = snapshot.dag_name
            && !registered_dags.contains_key(dag_name)
        {
            tracing::debug!(
                workflow_name = %wf_name,
                dag_name = %dag_name,
                "harvest: skipping buffered drain for unregistered DAG"
            );
            continue;
        }

        // Run the skip checks on the snapshot before the claim. A row that
        // cannot drain then costs no write, and a PATCH meets no claim.
        // A stale result delays the drain by one tick. The claimed pass
        // checks the capacity again.
        if buffered_drain_capacity(conn, &snapshot, wf_name)
            .await?
            .is_none()
            || buffered_drain_gated(
                &snapshot,
                wf_name,
                current_shard,
                registered_dags,
                registry,
                metrics,
                active_gates,
            )
        {
            continue;
        }

        claim_and_drain_buffered_schedule(
            conn,
            snapshot.id,
            now,
            current_shard,
            registered_dags,
            registry,
            metrics,
        )
        .await?;
    }

    Ok(())
}

/// Return the free run slots of a buffered row, or `None` if it cannot drain.
///
/// A row cannot drain when its buffer is empty or it is at `max_active_runs`.
/// An `AllowAll` row always drains.
#[cfg(feature = "db")]
async fn buffered_drain_capacity(
    conn: &mut AsyncPgConnection,
    schedule: &HarvestSchedule,
    wf_name: &str,
) -> HarvestResult<Option<i64>> {
    if parse_buffered_runs(&schedule.buffered_runs).is_empty() {
        return Ok(None);
    }
    // `AllowAll` ignores `max_active_runs` (issue #1985). A policy switch
    // clears the buffer, but a tick that races the switch can still leave a
    // slot in it. Drain it under the per-tick limit.
    if OverlapPolicy::from_db(&schedule.overlap_policy) == OverlapPolicy::AllowAll {
        return Ok(Some(i64::from(ALLOW_ALL_MAX_STARTS_PER_TICK)));
    }
    // Tick-exact running basis (RUNNING/PAUSED count, `schedule_id`-scoped
    // cross-type successors included per issue #1160, plus the #607
    // pending-throttle backlog) -- see `schedule_running_basis`.
    let running: i64 = schedule_running_basis(conn, wf_name, schedule.id).await?;
    let available = i64::from(schedule.max_active_runs).saturating_sub(running);
    Ok((available > 0).then_some(available))
}

/// Return `true` if an active admission gate blocks a buffered drain (#377).
///
/// A block records the skip metrics.
#[cfg(feature = "db")]
fn buffered_drain_gated(
    schedule: &HarvestSchedule,
    wf_name: &str,
    current_shard: ShardId,
    registered_dags: &DagCatalog,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    active_gates: &[crate::admission_gate::AdmissionGate],
) -> bool {
    let dispatch_queue = schedule.queue_name.as_deref().unwrap_or("default");
    let dag_lookup_key = schedule.dag_name.as_deref().unwrap_or(wf_name);
    let owner = registry
        .workflows
        .get(wf_name)
        .and_then(|i| i.owner)
        .or_else(|| {
            registered_dags
                .get(dag_lookup_key)
                .and_then(|d| d.owner.as_deref())
        });
    let Some(gate) = crate::admission_gate::check_admission(
        active_gates,
        wf_name,
        dispatch_queue,
        current_shard.as_i32(),
        owner,
    ) else {
        return false;
    };
    tracing::info!(
        workflow_name = %wf_name,
        gate_id = %gate.id,
        reason = %gate.reason,
        "harvest: buffered drain skipped due to admission gate"
    );
    metrics.record_schedule_skipped("workflow", wf_name, "admission_blocked");
    // issue #618: also count the block in harvest.admission.blocked (see the
    // tick path above). The scheduler's buffered/overlap drain blocks then
    // appear like every other gated producer's.
    metrics.record_admission_blocked(gate.scope.kind_str(), &gate.reason);
    true
}

/// Whether a buffered drain pass cleared its own fire claim.
#[cfg(feature = "db")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainClaim {
    /// The final write cleared the claim, or the row is gone.
    Released,
    /// This pass can still hold the claim. The caller must release it.
    Held,
}

/// Claim one buffered row, drain it, then release the claim (issue #1820).
///
/// The drain takes the same fire claim as the tick fire path. If a peer holds
/// a live claim, this call skips the row. Thus, while a claim is live, no other
/// drain or fire uses that row.
/// Without the claim, two replicas can start the same slot. Both then add it
/// to `runs_started`. `RejectDuplicate` stops the second execution, but not the
/// second count.
///
/// The claim lasts 30 s, and the drain does not renew it. A drain that runs
/// longer can lose the claim to a peer. Its final write then matches no row,
/// so `runs_started` still counts each slot once.
///
/// # Errors
///
/// Returns an error when the claim, the re-read, a start-path call or the
/// final write fails. The call tries to release the claim first.
#[cfg(feature = "db")]
#[allow(clippy::too_many_arguments)]
async fn claim_and_drain_buffered_schedule(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    now: Timestamp,
    current_shard: ShardId,
    registered_dags: &DagCatalog,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
) -> HarvestResult<()> {
    // Same claim SQL as `claim_and_fire_workflow_schedule`, without the
    // `next_run_at` guard. A buffered slot is not the row's next cadence slot.
    let my_claim_token = uuid::Uuid::new_v4();
    let claimed: usize = diesel::sql_query(
        "UPDATE harvest_schedules \
         SET fire_claim_token = $1, \
             fire_claimed_until = NOW() + INTERVAL '30 seconds' \
         WHERE id = $2 \
           AND (fire_claim_token IS NULL OR fire_claimed_until < NOW())",
    )
    .bind::<diesel::sql_types::Uuid, _>(my_claim_token)
    .bind::<diesel::sql_types::Uuid, _>(schedule_id)
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;
    if claimed == 0 {
        tracing::debug!(
            schedule_id = %schedule_id,
            "harvest: buffered drain skipped; a peer holds the fire claim"
        );
        return Ok(());
    }

    let result = drain_claimed_buffered_schedule(
        conn,
        schedule_id,
        my_claim_token,
        now,
        current_shard,
        registered_dags,
        registry,
        metrics,
    )
    .await;
    if !matches!(result, Ok(DrainClaim::Released)) {
        release_fire_claim(conn, schedule_id, my_claim_token).await;
    }
    result.map(|_| ())
}

/// Drain the buffered slots of one row while `claim_token` holds its claim.
///
/// Reads the row again first, so the drain uses the current buffer, budget
/// and capacity. The registered-DAG and admission-gate checks use the
/// pre-claim snapshot.
#[cfg(feature = "db")]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn drain_claimed_buffered_schedule(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    claim_token: uuid::Uuid,
    now: Timestamp,
    current_shard: ShardId,
    registered_dags: &DagCatalog,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
) -> HarvestResult<DrainClaim> {
    use crate::schema::harvest_schedules::dsl;
    use diesel_async::RunQueryDsl;

    let fresh: Option<HarvestSchedule> = dsl::harvest_schedules
        .find(schedule_id)
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    let Some(schedule) = fresh else {
        // The row is gone, and the claim went with it.
        return Ok(DrainClaim::Released);
    };
    // The row can change between the pending SELECT and the claim.
    if schedule.is_paused || schedule.auto_paused_at.is_some() || schedule.exhausted_at.is_some() {
        return Ok(DrainClaim::Held);
    }
    let Some(ref wf_name) = schedule.workflow_name else {
        return Ok(DrainClaim::Held);
    };

    let mut buffered = parse_buffered_runs(&schedule.buffered_runs);
    let Some(available) = buffered_drain_capacity(conn, &schedule, wf_name).await? else {
        return Ok(DrainClaim::Held);
    };
    let dispatch_queue = schedule.queue_name.as_deref().unwrap_or("default");

    let mut dispatched: u32 = 0;
    // Set to true when the whole buffer is cleared because the first slot is already
    // past end_at. Used below to decide whether to exhaust the schedule even though
    // `buffered` is empty after the clear (normal empty-after-drain must not exhaust).
    let mut all_buffered_past_end_at = false;

    while dispatched < u32::try_from(available).unwrap_or(u32::MAX) && !buffered.is_empty() {
        let scheduled_for = buffered[0];

        // Per-slot end_at guard (issue #478): skip buffered slots past the cutoff.
        if let Some(end_at) = schedule.end_at
            && scheduled_for >= end_at
        {
            buffered.clear(); // all remaining buffered slots are also past end_at
            all_buffered_past_end_at = true;
            break;
        }
        // Budget cap (issue #478): buffered drains must not exceed max_runs.
        if let Some(max_runs) = schedule.max_runs {
            let already = schedule
                .runs_started
                .saturating_add(i32::try_from(dispatched).unwrap_or(i32::MAX));
            if max_runs > 0 && already >= max_runs {
                break;
            }
        }

        buffered.remove(0);
        // Clone-class note: the concurrency-key resolution and the
        // owner/runbook/severity merge below repeat verbatim in
        // `tick_one_workflow_schedule`. Apply any change to either
        // block to both functions. Two instances only, so the merge
        // bar is not met yet. See the note in
        // `tick_one_workflow_schedule`.
        let workflow_id = scheduled_workflow_id(schedule.id, wf_name, scheduled_for);
        let exec_id = scheduled_fire_exec_id(wf_name, schedule.dag_name.is_some(), current_shard);
        // A stored input that does not decode never starts a run. The error
        // leaves the slot unclaimed, so the next tick retries it (issue #2043).
        let input = match schedule.workflow_input.as_ref() {
            Some(stored) => registry.payload_codecs().decode_column(stored)?,
            None => serde_json::Value::Null,
        };
        let wf_info = registry.workflows.get(wf_name);
        // Issue #2407: an operator override wins over the declared limit.
        let (concurrency_key, concurrency_limit, concurrency_on_conflict) =
            registry.concurrency_policy(wf_name).map_or(
                (None, None, crate::concurrency::ConcurrencyOnConflict::Defer),
                |policy| {
                    let key = crate::concurrency::resolve_concurrency_key(policy.key_expr, &input);
                    (key, Some(policy.limit), policy.on_conflict)
                },
            );
        let (owner, runbook_url, severity) = {
            let wf_meta = wf_info.map(|info| (info.owner, info.runbook_url, info.severity));
            let dag_meta = registered_dags.get(wf_name).map(|dag| {
                (
                    dag.owner.as_deref(),
                    dag.runbook_url.as_deref(),
                    dag.severity.as_deref(),
                )
            });
            match (wf_meta, dag_meta) {
                (Some((o, r, s)), Some((dag_owner, dag_runbook, dag_severity))) => {
                    (o.or(dag_owner), r.or(dag_runbook), s.or(dag_severity))
                }
                (Some((o, r, s)), None) => (o, r, s),
                (None, Some((dag_owner, dag_runbook, dag_severity))) => {
                    (dag_owner, dag_runbook, dag_severity)
                }
                (None, None) => (None, None, None),
            }
        };
        // Issue #1412: one shared lookup resolves the declared execution_timeout,
        // sla, and fleet-wide ceiling. A buffered/overlap-drained fire then gets
        // the same deadline enforcement as a normal tick dispatch or a manual
        // trigger. A DAG's own shadow `WorkflowInfo` carries these fields
        // identically to a `#[workflow]`. `DagInfo::as_workflow_info()` registers
        // that shadow entry under the DAG's own name, so this covers both kinds.
        let DispatchDeadline {
            execution_timeout,
            sla,
            max_execution_timeout_ceiling,
        } = registry.resolve_dispatch_deadline(wf_name);

        tracing::info!(
            workflow_name = %wf_name,
            workflow_id = %workflow_id,
            buffered_for = %scheduled_for,
            "harvest: dispatching buffered scheduled workflow run"
        );

        // Effective per-workflow input cap (issue #607). This loop previously
        // enforced no cap on either the throttle or the immediate path.
        // `None`/`0` are both "no cap" sentinels to
        // `StartWorkflowParams`/`DebounceStartOptions`. Mirrors the
        // scheduler-tick path's `effective_cap` computation.
        let effective_cap = wf_info
            .and_then(|info| info.max_input_bytes)
            .map_or(registry.max_workflow_input_bytes, |per| {
                per.max(registry.max_workflow_input_bytes)
            });

        // Start-throttle admission (issue #607): pace buffered/backfilled fires,
        // defer the excess. A deferred fire counts as dispatched (advances the
        // slot) and is admitted later by the throttle scanner with its
        // schedule_id/scheduled_for/origin preserved for carryover (#488).
        let mut buffered_throttle_bucket: Option<String> = None;
        if let Some(throttle_policy) = wf_info.and_then(|info| info.throttle) {
            let throttle_key = throttle_policy.key_expr.map_or_else(
                || Some(String::new()),
                |k| crate::throttle::resolve_throttle_key(k, &input),
            );
            if let Some(resolved_throttle_key) = throttle_key {
                // Fail fast on an oversized input rather than persisting a
                // pending row that would fail at fire time on every
                // scanner tick. `break` (not `return Err`) matches this
                // loop's own failure-handling convention below. Drop this
                // and any remaining buffered slots this tick. Do not retry a
                // permanently-failing input forever. Skipped
                // when `reserve_or_defer` would resolve via `Bypassed` or
                // an idempotent attach to an already-pending row.
                let skip_cap_check = crate::throttle::skip_size_check(
                    conn,
                    wf_name,
                    &workflow_id,
                    Some("reject_duplicate"),
                )
                .await?;
                if !skip_cap_check && effective_cap > 0 {
                    let observed = serde_json::to_string(&input).map_or(0u64, |s| s.len() as u64);
                    if observed > effective_cap {
                        tracing::warn!(
                            workflow_name = %wf_name,
                            workflow_id = %workflow_id,
                            buffered_for = %scheduled_for,
                            observed_bytes = observed,
                            cap_bytes = effective_cap,
                            "harvest: buffered scheduled workflow input exceeds cap; dropping slot"
                        );
                        break;
                    }
                }
                // A schedule policy carries its source (issue #2409).
                let effective_retry = crate::workflow_retry::schedule_retry_value(
                    schedule.retry_policy.as_ref(),
                    wf_info.and_then(|info| info.retry_policy.as_ref()),
                );
                let start_options = crate::debounce::DebounceStartOptions {
                    reuse_policy: Some("reject_duplicate".to_string()),
                    // Issue #1412: thread the DAG/workflow's declared
                    // execution_timeout into a throttled buffered-drain fire,
                    // mirroring the normal dispatch path just below.
                    execution_timeout_secs: execution_timeout.map(|d| d.as_secs()),
                    memo: None,
                    search_attrs: None,
                    sla_secs: sla.map(|d| d.as_secs()),
                    context_headers: None,
                    priority: None,
                    concurrency_key: concurrency_key.clone(),
                    concurrency_limit,
                    concurrency_on_conflict: Some(concurrency_on_conflict),
                    owner: owner.map(str::to_string),
                    runbook_url: runbook_url.map(str::to_string),
                    severity: severity.map(str::to_string),
                    // Fleet-wide execution_timeout ceiling (issue #1412): parity
                    // with the chain-cap ceiling right below.
                    max_execution_timeout_ceiling_secs: max_execution_timeout_ceiling
                        .map(|d| d.as_secs()),
                    // Chain-scoped lifetime cap (issue #617): workflow-type
                    // default + fleet-wide ceiling (via registry) so a throttled
                    // buffered-drain fire keeps the cap.
                    chain_execution_timeout_secs: registry
                        .chain_execution_timeout(wf_name)
                        .and_then(crate::time::from_std_bounded)
                        .map(|d| d.as_secs()),
                    max_workflow_chain_timeout_ceiling_secs: registry
                        .max_workflow_chain_timeout
                        .and_then(crate::time::from_std_bounded)
                        .map(|d| d.as_secs()),
                    max_workflow_input_bytes: Some(effective_cap),
                    trace_context: None,
                    workflow_retry_policy: effective_retry,
                    max_workflow_attempts_ceiling: registry.max_workflow_attempts_ceiling,
                    completion_callbacks: None,
                    schedule_id: Some(schedule.id),
                    scheduled_for: Some(scheduled_for),
                    origin: Some(crate::execution::ORIGIN_SCHEDULED.to_string()),
                    // Buffered scheduled fire throttle admission (issue #740):
                    // provenance is `schedule`, referencing the schedule id.
                    start_source: Some(crate::types::StartSource::Schedule.as_str().to_string()),
                    start_source_ref: Some(schedule.id.to_string()),
                    started_by: None,
                };
                match crate::throttle::reserve_or_defer_with_codecs(
                    conn,
                    crate::throttle::AdmitThrottleParams {
                        workflow_name: wf_name,
                        throttle_key: &resolved_throttle_key,
                        workflow_id: &workflow_id,
                        queue_name: dispatch_queue,
                        input: input.clone(),
                        start_options,
                        refill_per_sec: throttle_policy.refill_per_sec,
                        burst: throttle_policy.burst,
                        schedule_to_start: throttle_policy.schedule_to_start,
                        shard_id: current_shard.as_i32(),
                    },
                    registry.payload_codecs(),
                )
                .await
                {
                    Ok(crate::throttle::ThrottleAdmission::Deferred(_)) => {
                        metrics.record_start_throttled(wf_name);
                        dispatched += 1;
                        continue;
                    }
                    Ok(crate::throttle::ThrottleAdmission::Reserved { bucket_key }) => {
                        buffered_throttle_bucket = Some(bucket_key);
                    }
                    Ok(crate::throttle::ThrottleAdmission::Bypassed) => {
                        // Active execution already resolves this reuse policy as a
                        // no-op/immediate reject; no token reserved, fall through to
                        // the normal start below.
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        // Provenance ref for a buffered scheduled fire is the schedule id (#740).
        let schedule_id_str = schedule.id.to_string();
        // A schedule policy wins and carries its source (issue #2409).
        let schedule_retry = crate::workflow_retry::schedule_retry_policy(
            schedule.retry_policy.as_ref(),
            wf_info.and_then(|info| info.retry_policy.as_ref()),
        );
        // Latest-wins supersede counters (issue #811) --
        // the buffered drain shares the tick's gap.
        let start_result =
            crate::execution::start_or_load_workflow_execution_with_metrics_and_codecs(
                conn,
                crate::execution::StartWorkflowParams {
                    // Issue #1412: thread the DAG/workflow's declared
                    // execution_timeout into a buffered-drain fire, mirroring the
                    // normal tick-direct dispatch path above and this site's
                    // throttled sibling.
                    execution_timeout,
                    reuse_policy: scheduled_workflow_reuse_policy(),
                    // Fleet-wide execution_timeout ceiling (issue #1412): parity
                    // with the throttled branch above and with the chain-cap
                    // ceiling right below.
                    max_execution_timeout_ceiling,
                    // Chain-scoped lifetime cap (issue #617): carry the
                    // workflow-type default AND the fleet-wide chain ceiling. The
                    // ceiling comes via the registry, since the core scheduler has
                    // no api_state. A BUFFERED continue-as-new chain is then capped
                    // even when the workflow under-specifies (AC4). This is
                    // IDENTICAL to the tick-direct start path above and to this
                    // site's own throttled sibling.
                    chain_execution_timeout: registry
                        .chain_execution_timeout(wf_name)
                        .and_then(crate::time::from_std_bounded),
                    max_workflow_chain_timeout_ceiling: registry
                        .max_workflow_chain_timeout
                        .and_then(crate::time::from_std_bounded),
                    concurrency_key,
                    concurrency_limit,
                    concurrency_on_conflict,
                    max_workflow_input_bytes: effective_cap,
                    owner,
                    runbook_url,
                    severity,
                    sla,
                    schedule_id: Some(schedule.id),
                    scheduled_for: Some(scheduled_for),
                    workflow_retry_policy: schedule_retry.0,
                    workflow_retry_source: schedule_retry.1,
                    max_workflow_attempts_ceiling: registry.max_workflow_attempts_ceiling,
                    // Normal scheduler-tick fire — attributed as the schedule's cadence (issue #534).
                    origin: Some(crate::execution::ORIGIN_SCHEDULED),
                    start_source: crate::types::StartSource::Schedule,
                    start_source_ref: Some(schedule_id_str.as_str()),
                    ..crate::execution::StartWorkflowParams::new(
                        wf_name,
                        &workflow_id,
                        exec_id,
                        input,
                        dispatch_queue,
                    )
                },
                Some(metrics.as_ref()),
                None,
                registry.payload_codecs(),
            )
            .await;

        match scheduled_start_outcome(start_result) {
            Ok(outcome) => {
                dispatched += 1;
                if outcome.created() {
                    metrics.record_schedule_run("workflow", wf_name);
                } else if let Some(ref bucket) = buffered_throttle_bucket {
                    // AC-a: RejectDuplicate returned an existing run — refund.
                    let _ = crate::queue::refund_rate_limit_token(conn, bucket).await;
                }
                tracing::info!(
                    workflow_name = %wf_name,
                    execution_id = %outcome.exec_id(),
                    state = %outcome.state(),
                    created = outcome.created(),
                    "harvest: buffered scheduled workflow run dispatched"
                );
                crate::schedule_decision::record_decision_graceful(
                    conn,
                    Some(&**metrics),
                    Some(schedule.id),
                    wf_name,
                    "workflow",
                    "fired",
                    "fired_ok",
                    Some(serde_json::json!({
                        "execution_id": outcome.exec_id(),
                        "state": outcome.state().to_string(),
                        "created": outcome.created(),
                        "buffered": true,
                    })),
                    now,
                    schedule.next_run_at.unwrap_or(now),
                    i16::try_from(current_shard.as_i32()).unwrap_or(0),
                )
                .await;
            }
            Err(HarvestError::QuotaExceeded {
                key,
                resource,
                limit,
                current,
                ..
            }) => {
                // issue #946 (Task #7 hardening): a declared per-tenant quota
                // is exhausted. The generic `Err(error)` arm below drops the
                // slot permanently. That is correct for a request that can
                // never succeed, e.g. a deleted workflow or a bad input. This
                // case is TEMPORARY: the tenant's usage frees up as an
                // existing execution completes or is deleted. Re-insert the
                // slot the loop already popped via `buffered.remove(0)` above.
                // The persisted `buffered_runs` then still carries it for the
                // next tick's drain attempt. A buffered fire is not silently
                // discarded forever. Refund the throttle token first, as the
                // generic arm does. Then stop draining this schedule this
                // tick. Every remaining slot for the same workflow is equally
                // likely to hit the same tenant cap, so more attempts this
                // tick only repeat the block.
                //
                // `harvest.quota.rejected` was already recorded by
                // `start_or_load_workflow_execution_with_metrics` itself
                // (it was passed `Some(metrics.as_ref())` above) --
                // mirrors the `Blocked`/`QuotaBlocked` no-double-count
                // precedent in `completion_trigger.rs`.
                if let Some(ref bucket) = buffered_throttle_bucket {
                    let _ = crate::queue::refund_rate_limit_token(conn, bucket).await;
                }
                buffered.insert(0, scheduled_for);
                tracing::debug!(
                    workflow_name = %wf_name,
                    workflow_id = %workflow_id,
                    buffered_for = %scheduled_for,
                    quota_key = %key,
                    resource = %resource,
                    limit,
                    current,
                    "harvest: buffered workflow run blocked by a per-tenant quota; \
                     re-buffered for a later tick"
                );
                break;
            }
            Err(error) => {
                // No run admitted — refund the reserved throttle token.
                if let Some(ref bucket) = buffered_throttle_bucket {
                    let _ = crate::queue::refund_rate_limit_token(conn, bucket).await;
                }
                // Drop the failing slot rather than re-inserting it. Re-queuing a
                // permanently-failing slot (e.g. deleted workflow, bad input) would
                // create an infinite retry loop on every scheduler tick. Transient
                // failures are rare for buffered slots (same path as normal dispatch);
                // if they occur the schedule's regular tick will generate fresh firings.
                tracing::warn!(
                    error = %error,
                    workflow_name = %wf_name,
                    workflow_id = %workflow_id,
                    buffered_for = %scheduled_for,
                    "harvest: failed to dispatch buffered workflow run; dropping slot"
                );
                break;
            }
        }
    }

    // Persist the updated buffer and budget accounting (issue #478).
    let dispatched_i32 = i32::try_from(dispatched).unwrap_or(i32::MAX);
    let new_runs_started = schedule.runs_started.saturating_add(dispatched_i32);
    let budget_exhausted = dispatched > 0
        && schedule
            .max_runs
            .is_some_and(|max| max > 0 && new_runs_started >= max);
    let end_at_exhausted = schedule.end_at.is_some_and(|end| {
        if all_buffered_past_end_at {
            // The entire buffer was cleared because every slot was past end_at.
            // Exhaust only when the schedule's regular next_run_at is also at/past
            // the cutoff (or absent). If next_run_at is still before end_at, the
            // regular tick fires inside the window and the drain must not exhaust.
            schedule.next_run_at.is_none_or(|next| next >= end)
        } else {
            // Only exhaust from the drain when *remaining* buffered slots are all
            // past the cutoff. An empty buffer means capacity opened and the drain
            // completed normally — the regular tick detects end_at on next_run_at.
            !buffered.is_empty() && buffered.iter().all(|&t| t >= end)
        }
    });
    let any_drain_exhausted = budget_exhausted || end_at_exhausted;
    let exhausted_reason: Option<&str> = if budget_exhausted {
        Some("max_runs_exhausted")
    } else if end_at_exhausted {
        Some("end_at_reached")
    } else {
        None
    };
    // Use two separate UPDATE paths, so the non-exhausting path never writes
    // NULL for exhausted_at/exhausted_reason. Such a write silently undoes a
    // concurrent exhaustion set by another HA replica (issue #478).
    // Both paths match only while this drain holds the claim, and both clear it
    // (issue #1820). Thus a drain whose claim expired cannot overwrite a peer.
    let written = if any_drain_exhausted {
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::buffered_runs.eq(buffered_runs_to_json(&buffered)),
            // DB-side increment, so a concurrent manual-trigger increment
            // survives. The claim does not serialize manual triggers.
            dsl::runs_started.eq(dsl::runs_started + dispatched_i32),
            dsl::exhausted_at.eq(Some(now).to_diesel()),
            dsl::exhausted_reason.eq(exhausted_reason),
            dsl::next_run_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?
    } else {
        // Guard on exhausted_at IS NULL so a concurrent exhaustion is never
        // overwritten. The row may have been exhausted by the regular tick or
        // another drain between the SELECT above and this UPDATE.
        // Use a DB-side increment so concurrent manual trigger pre-increments
        // are preserved rather than overwritten by this stale in-memory value.
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::exhausted_at.is_null())
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::buffered_runs.eq(buffered_runs_to_json(&buffered)),
            dsl::runs_started.eq(dsl::runs_started + dispatched_i32),
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?
    };
    if written == 0 {
        // The claim expired and a peer or a PATCH replaced it, or the row is
        // exhausted. The stored buffer still holds the slots this pass started.
        // The next drain starts them again, and `RejectDuplicate` returns the
        // existing runs.
        tracing::warn!(
            schedule_id = %schedule.id,
            workflow_name = %wf_name,
            dispatched,
            "harvest: buffered drain did not persist; it no longer holds the fire claim \
             or the schedule is exhausted"
        );
        return Ok(DrainClaim::Held);
    }

    Ok(DrainClaim::Released)
}

// ── Worker-completion helpers (issue #360) ────────────────────────────────────
//
// These functions are called from the worker completion path (`worker.rs`) after
// a schedule-triggered execution reaches a terminal state. They are best-effort.
// Errors are logged but never propagated back to the task loop. The workflow task
// result is already committed at that point.
//
// Only executions whose `workflow_id` starts with `"sched:"` are considered
// schedule-triggered.  All other executions are ignored.

/// Increment the consecutive failure counter for the schedule associated with
/// `workflow_name` when a schedule-triggered execution reaches `FAILED` or
/// `TIMED_OUT`.  If the counter now equals or exceeds the configured limit,
/// auto-pause the schedule and emit the `harvest.schedule.auto_paused` metric.
///
/// `schedule_id` overrides the `workflow_id`-prefix heuristic when the caller
/// already has the schedule UUID (e.g. retry executions whose `workflow_id` does
/// not start with `"sched:"`).
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)]
pub(crate) async fn maybe_increment_schedule_failure_counter(
    conn: &mut diesel_async::AsyncPgConnection,
    workflow_id: &str,
    workflow_name: &str,
    schedule_id: Option<uuid::Uuid>,
    origin: Option<&str>,
    metrics: &dyn crate::telemetry::MetricsRecorder,
) {
    use crate::schema::harvest_schedules::dsl;

    // Only scheduled-cadence failures count toward the auto-pause threshold.
    // Backfill and manual-trigger runs are deliberately excluded: a backfill
    // storm or an operator ad-hoc fire should not trip the consecutive-failure
    // circuit breaker.  NULL origin is treated as scheduled (legacy rows
    // pre-dating the origin column, or the quarantine path which lacks
    // execution context).
    if matches!(origin, Some(o) if o != crate::execution::ORIGIN_SCHEDULED) {
        return;
    }

    // Retry executions carry an explicit `schedule_id`; original scheduled
    // executions embed the UUID in the `workflow_id` prefix.  Bail out only
    // when neither source provides a schedule reference.
    if schedule_id.is_none() && !workflow_id.starts_with("sched:") {
        return;
    }

    // Extract the schedule UUID from the explicit field or from the
    // `workflow_id` prefix ("sched:{schedule_uuid}:{workflow_name}:{ts}").
    let schedule_uuid: Option<uuid::Uuid> = schedule_id.or_else(|| {
        workflow_id
            .strip_prefix("sched:")
            .and_then(|s| s.split(':').next())
            .and_then(|s| uuid::Uuid::parse_str(s).ok())
    });

    let now = Timestamp::now();

    // Resolve the schedule IDs to update.  When the workflow_id encodes a schedule
    // UUID (new format) we target that row directly.  For legacy workflow_ids we fall
    // back to a workflow_name scan so old in-flight executions are still counted.
    let ids_to_update: Vec<uuid::Uuid> = if let Some(sid) = schedule_uuid {
        vec![sid]
    } else {
        match dsl::harvest_schedules
            .filter(dsl::workflow_name.eq(workflow_name))
            .filter(dsl::consecutive_failure_limit.is_not_null())
            .filter(dsl::consecutive_failure_limit.gt(0))
            .filter(dsl::auto_paused_at.is_null())
            .select(dsl::id)
            .load(conn)
            .await
            .map_err(crate::error::database_error)
        {
            Ok(ids) => ids,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    workflow_name,
                    "harvest: failed to load schedule ids for failure counter increment"
                );
                return;
            }
        }
    };

    for id in ids_to_update {
        // Atomic SQL increment — avoids the read-modify-write race when two scheduled
        // executions for the same schedule fail concurrently.
        let incremented: Option<(i32, Option<i32>)> = diesel::update(
            dsl::harvest_schedules
                .find(id)
                .filter(dsl::consecutive_failure_limit.is_not_null())
                .filter(dsl::consecutive_failure_limit.gt(0))
                .filter(dsl::auto_paused_at.is_null()),
        )
        .set((
            dsl::consecutive_failure_count.eq(dsl::consecutive_failure_count + 1),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .returning((
            dsl::consecutive_failure_count,
            dsl::consecutive_failure_limit,
        ))
        .get_result(conn)
        .await
        .optional()
        .unwrap_or_else(|e| {
            tracing::warn!(
                error = %e,
                workflow_name,
                schedule_id = %id,
                "harvest: failed to increment schedule failure counter"
            );
            None
        });

        let Some((new_count, Some(limit))) = incremented else {
            continue;
        };

        if limit > 0 && new_count >= limit {
            // Transition to auto-paused.  The filter guards against a double-set when
            // two concurrent failures both cross the threshold at the same time.
            let pause_result = diesel::update(
                dsl::harvest_schedules
                    .find(id)
                    .filter(dsl::auto_paused_at.is_null()),
            )
            .set(dsl::auto_paused_at.eq(Some(now).to_diesel()))
            .execute(conn)
            .await;

            match pause_result {
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        workflow_name,
                        schedule_id = %id,
                        "harvest: failed to set auto_paused_at on schedule"
                    );
                }
                Ok(rows_set) if rows_set > 0 => {
                    tracing::info!(
                        workflow_name,
                        schedule_id = %id,
                        consecutive_failure_count = new_count,
                        consecutive_failure_limit = limit,
                        "harvest: schedule auto-paused after consecutive execution failures"
                    );
                    metrics.record_schedule_auto_paused(workflow_name);
                }
                Ok(_) => {}
            }
        }
    }
}

/// Reset the consecutive failure counter to zero for the schedule associated with
/// `workflow_name` when a schedule-triggered execution reaches `COMPLETED`.
/// Also clears `auto_paused_at` so the schedule resumes firing automatically.
///
/// `schedule_id` overrides the `workflow_id`-prefix heuristic when the caller
/// already has the schedule UUID (e.g. retry executions whose `workflow_id` does
/// not start with `"sched:"`).
#[cfg(feature = "db")]
pub(crate) async fn maybe_reset_schedule_failure_counter(
    conn: &mut diesel_async::AsyncPgConnection,
    workflow_id: &str,
    workflow_name: &str,
    schedule_id: Option<uuid::Uuid>,
    origin: Option<&str>,
) {
    use crate::schema::harvest_schedules::dsl;

    // Only reset on scheduled-cadence successes (mirrors the increment guard).
    if matches!(origin, Some(o) if o != crate::execution::ORIGIN_SCHEDULED) {
        return;
    }

    if schedule_id.is_none() && !workflow_id.starts_with("sched:") {
        return;
    }

    let schedule_uuid: Option<uuid::Uuid> = schedule_id.or_else(|| {
        workflow_id
            .strip_prefix("sched:")
            .and_then(|s| s.split(':').next())
            .and_then(|s| uuid::Uuid::parse_str(s).ok())
    });

    let now = Timestamp::now();
    let result = if let Some(sid) = schedule_uuid {
        diesel::update(
            dsl::harvest_schedules.find(sid).filter(
                dsl::consecutive_failure_count
                    .gt(0)
                    .or(dsl::auto_paused_at.is_not_null()),
            ),
        )
        .set((
            dsl::consecutive_failure_count.eq(0),
            dsl::auto_paused_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
    } else {
        diesel::update(
            dsl::harvest_schedules
                .filter(dsl::workflow_name.eq(workflow_name))
                .filter(dsl::consecutive_failure_limit.is_not_null())
                .filter(
                    dsl::consecutive_failure_count
                        .gt(0)
                        .or(dsl::auto_paused_at.is_not_null()),
                ),
        )
        .set((
            dsl::consecutive_failure_count.eq(0),
            dsl::auto_paused_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
    };

    if let Err(e) = result {
        tracing::warn!(
            error = %e,
            workflow_name,
            "harvest: failed to reset schedule failure counter on completion"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;

    #[test]
    fn catchup_window_cutoff_keeps_the_chrono_result_for_huge_windows() {
        let now = Timestamp::constant(1_700_000_000, 0);
        assert_eq!(
            catchup_window_cutoff(now, Duration::from_secs(60)),
            Timestamp::constant(1_699_999_940, 0)
        );
        // A window before year -9999 keeps every missed slot.
        assert_eq!(
            catchup_window_cutoff(now, Duration::from_secs(400_000_000_000)),
            Timestamp::MIN
        );
        // chrono refused a window past `i64::MAX` milliseconds and used zero.
        assert_eq!(
            catchup_window_cutoff(now, Duration::from_secs(i64::MAX as u64)),
            now
        );
    }

    /// Pins a hazard for a failed batched `calendar::load_exclusions_for_calendars`.
    ///
    /// `load_schedule_overdue_aux_by_shard` (in `crates/autumn-harvest-plugin/src/api/schedule_create.rs`)
    /// must avoid it. `exclude_weekends` is a pure name check
    /// (`calendar_name == "weekends-off"`), independent of the exclusions query.
    /// So an EMPTY `excluded` slice is **not** a safe stand-in for "the query
    /// failed". It still lets a "weekends-off" calendar rebase a weekend slot
    /// away from its raw anchor. The caller's failure handling exists to
    /// prevent exactly that wedge-hiding (PR #1314). The caller treats a failed
    /// batch as "skip calendar resolution for this shard" (`exclusions: None`).
    /// It never treats it as "no exclusions" (`exclusions: Some(empty map)`).
    /// This test pins why: with an empty `excluded` slice, the weekend flag
    /// alone triggers a real rebase.
    #[test]
    fn resolve_effective_fire_at_pure_rebases_a_weekend_slot_from_the_weekend_flag_alone_even_with_empty_exclusions()
     {
        // 2026-06-13 is a fixed, independently-verified Saturday (not derived
        // from `Timestamp::now()`, so this test's outcome never depends on what day
        // it happens to run).
        let saturday = crate::time::utc_ymd_hms(2026, 6, 13, 12, 0, 0).unwrap();

        let rebased = resolve_effective_fire_at_pure(
            &[],  // empty exclusions -- what an "unwrap_or_default() on failure" would produce
            true, // exclude_weekends: true, i.e. calendar_name == "weekends-off"
            "run_next_business_day",
            Some("interval:3600"),
            Some(saturday),
        );

        assert!(
            rebased.is_some_and(|r| crate::time::utc_date(r) != crate::time::utc_date(saturday)),
            "empty exclusions + exclude_weekends=true must still rebase a weekend slot -- \
             proving a caller cannot treat a failed exclusions load as 'no exclusions' \
             without risking exactly this silent rebase, got {rebased:?}"
        );
    }

    // Issue #2332: the calendar tests the schedule's local date.
    #[test]
    fn resolve_effective_fire_at_pure_tests_the_schedule_local_date() {
        // Mon 5 Jan 2026 08:00 JST is Sun 4 Jan 23:00 UTC.
        let slot = crate::time::utc_ymd_hms(2026, 1, 4, 23, 0, 0).unwrap();
        let rebased = resolve_effective_fire_at_pure(
            &[],
            true,
            "run_next_business_day",
            Some("cron_tz:Asia/Tokyo:0 8 * * 1-5"),
            Some(slot),
        );
        assert_eq!(rebased, None, "a local weekday must not rebase");
    }

    /// A representative workflow-schedule row for `merge_schedule_patch` unit
    /// tests (no database required).
    fn merge_base_row() -> HarvestSchedule {
        let now = Timestamp::now();
        HarvestSchedule {
            id: uuid::Uuid::new_v4(),
            dag_name: None,
            schedule_expr: Some("interval:3600".to_string()),
            timezone: "UTC".to_string(),
            catchup: false,
            max_active_runs: 2,
            is_paused: false,
            last_run_at: None,
            next_run_at: Some(now + jiff::SignedDuration::from_secs(3600)),
            created_at: now,
            updated_at: now,
            workflow_name: Some("merge_wf".to_string()),
            workflow_input: Some(serde_json::json!({"env": "A"})),
            queue_name: Some("etl".to_string()),
            paused_at: None,
            paused_by: None,
            pause_reason: None,
            jitter_secs: 30,
            overlap_policy: "buffer_one".to_string(),
            buffered_runs: serde_json::json!([]),
            buffer_all_max: 7,
            calendar_name: Some("us-holidays".to_string()),
            skip_policy: "run_next_business_day".to_string(),
            fire_claim_token: None,
            fire_claimed_until: None,
            consecutive_failure_limit: Some(4),
            consecutive_failure_count: 0,
            auto_paused_at: None,
            end_at: Some(now + crate::time::days(30)),
            max_runs: Some(9),
            runs_started: 3,
            exhausted_at: None,
            exhausted_reason: None,
            catchup_policy: None,
            catchup_window_secs: None,
            last_catchup_dropped: 0,
            last_catchup_at: None,
            retry_policy: None,
        }
    }

    /// An empty patch round-trips every stored value (only-provided-fields-
    /// change semantics: nothing provided, nothing changes).
    #[test]
    fn merge_schedule_patch_empty_patch_round_trips() {
        let row = merge_base_row();
        let merged = merge_schedule_patch(&row, &WorkflowSchedulePatch::default()).expect("merge");

        assert_eq!(merged.workflow_name, "merge_wf");
        assert_eq!(
            schedule_expr(Some(&merged.schedule)).as_deref(),
            Some("interval:3600"),
            "the stored expression must round-trip so next_run_at is preserved"
        );
        assert_eq!(merged.input, serde_json::json!({"env": "A"}));
        assert_eq!(merged.queue_name, "etl");
        assert!(!merged.catchup);
        assert_eq!(merged.max_active_runs, 2);
        assert_eq!(merged.jitter, Duration::from_secs(30));
        assert_eq!(merged.overlap_policy, OverlapPolicy::BufferOne);
        assert_eq!(merged.buffer_all_max, 7);
        assert_eq!(merged.calendar.as_deref(), Some("us-holidays"));
        assert_eq!(
            merged.skip_policy,
            crate::policy::SkipPolicy::RunNextBusinessDay
        );
        assert_eq!(merged.consecutive_failure_limit, Some(4));
        assert_eq!(merged.end_at, row.end_at);
        assert_eq!(merged.max_runs, Some(9));
        assert!(
            merged.catchup_policy.is_none(),
            "a NULL-policy row must stay legacy-bool, never converted to an explicit policy"
        );
        assert!(merged.retry_policy.is_none());
    }

    /// Provided fields override; everything else keeps the stored value.
    #[test]
    fn merge_schedule_patch_overrides_only_provided_fields() {
        let row = merge_base_row();
        let patch = WorkflowSchedulePatch {
            schedule: Some(Schedule::Cron("0 3 * * *".to_string())),
            input: Some(serde_json::json!({"env": "B"})),
            max_active_runs: Some(5),
            ..Default::default()
        };
        let merged = merge_schedule_patch(&row, &patch).expect("merge");

        assert_eq!(
            schedule_expr(Some(&merged.schedule)).as_deref(),
            Some("cron:0 3 * * *")
        );
        assert_eq!(merged.input, serde_json::json!({"env": "B"}));
        assert_eq!(merged.max_active_runs, 5);
        // Untouched fields keep the stored values.
        assert_eq!(merged.queue_name, "etl");
        assert_eq!(merged.overlap_policy, OverlapPolicy::BufferOne);
        assert_eq!(merged.calendar.as_deref(), Some("us-holidays"));
    }

    /// An explicit `jitter_secs: 0` on an interval schedule survives a patch
    /// to a five-field cron (issue #1792). The stored row carries no
    /// default-versus-explicit provenance, so the merge must not replace the
    /// opt-out with the new cadence's 10 s default.
    #[test]
    fn merge_schedule_patch_cadence_change_keeps_explicit_zero_jitter() {
        let row = HarvestSchedule {
            schedule_expr: Some("interval:3600".to_string()),
            jitter_secs: 0,
            ..merge_base_row()
        };
        let patch = WorkflowSchedulePatch {
            schedule: Some(Schedule::Cron("0 3 * * *".to_string())),
            ..Default::default()
        };
        let merged = merge_schedule_patch(&row, &patch).expect("merge");
        assert_eq!(merged.jitter, Duration::ZERO);
    }

    /// A stored 10 s jitter on a five-field cron survives a patch to another
    /// five-field cron, to a seconds-field cron and to an interval. The merge
    /// never re-derives jitter from the new cadence (issue #1792).
    #[test]
    fn merge_schedule_patch_cadence_change_keeps_stored_jitter() {
        let row = HarvestSchedule {
            schedule_expr: Some("cron:0 3 * * *".to_string()),
            jitter_secs: 10,
            ..merge_base_row()
        };
        let merge_to = |schedule: Schedule| {
            let patch = WorkflowSchedulePatch {
                schedule: Some(schedule),
                ..Default::default()
            };
            merge_schedule_patch(&row, &patch).expect("merge").jitter
        };
        assert_eq!(
            merge_to(Schedule::Cron("0 4 * * *".to_string())),
            Duration::from_secs(10)
        );
        assert_eq!(
            merge_to(Schedule::Cron("*/5 * * * * *".to_string())),
            Duration::from_secs(10)
        );
        assert_eq!(
            merge_to(Schedule::Interval(Duration::from_secs(3600))),
            Duration::from_secs(10)
        );
    }

    /// A non-default stored jitter also stays across a cadence change.
    #[test]
    fn merge_schedule_patch_cadence_change_keeps_explicit_jitter() {
        let row = merge_base_row();
        let patch = WorkflowSchedulePatch {
            schedule: Some(Schedule::Cron("0 3 * * *".to_string())),
            ..Default::default()
        };
        let merged = merge_schedule_patch(&row, &patch).expect("merge");
        assert_eq!(merged.jitter, Duration::from_secs(30));
    }

    /// A patch that sets both the cadence and `jitter` applies the explicit
    /// value, including an explicit zero (issue #1792).
    #[test]
    fn merge_schedule_patch_cadence_change_with_explicit_jitter_applies_it() {
        let row = HarvestSchedule {
            schedule_expr: Some("cron:0 3 * * *".to_string()),
            jitter_secs: 10,
            ..merge_base_row()
        };
        let merge_with = |schedule: Schedule, jitter: Duration| {
            let patch = WorkflowSchedulePatch {
                schedule: Some(schedule),
                jitter: Some(jitter),
                ..Default::default()
            };
            merge_schedule_patch(&row, &patch).expect("merge").jitter
        };
        assert_eq!(
            merge_with(
                Schedule::Interval(Duration::from_secs(60)),
                Duration::from_secs(5)
            ),
            Duration::from_secs(5)
        );
        assert_eq!(
            merge_with(Schedule::Cron("0 4 * * *".to_string()), Duration::ZERO),
            Duration::ZERO
        );
    }

    /// Tri-state fields: `Some(None)` clears, outer `None` preserves.
    #[test]
    fn merge_schedule_patch_tristate_clear_vs_absent() {
        let row = merge_base_row();
        let patch = WorkflowSchedulePatch {
            calendar: Some(None),
            end_at: Some(None),
            consecutive_failure_limit: Some(None),
            ..Default::default()
        };
        let merged = merge_schedule_patch(&row, &patch).expect("merge");
        assert!(merged.calendar.is_none(), "Some(None) must clear calendar");
        assert!(merged.end_at.is_none(), "Some(None) must clear end_at");
        assert!(merged.consecutive_failure_limit.is_none());
        // Absent tri-state fields are preserved.
        assert_eq!(merged.max_runs, Some(9));
    }

    /// `max_runs = 0` is normalized to "no limit" on both patch arms.
    #[test]
    fn merge_schedule_patch_normalizes_zero_max_runs_to_none() {
        let row = merge_base_row();
        let patch = WorkflowSchedulePatch {
            max_runs: Some(Some(0)),
            ..Default::default()
        };
        let merged = merge_schedule_patch(&row, &patch).expect("merge");
        assert!(merged.max_runs.is_none(), "0 must normalize to None");

        let mut zero_row = merge_base_row();
        zero_row.max_runs = Some(0);
        let merged =
            merge_schedule_patch(&zero_row, &WorkflowSchedulePatch::default()).expect("merge");
        assert!(merged.max_runs.is_none(), "stored 0 must normalize to None");
    }

    /// A stored `"manual"` (or NULL/unparseable) expression merges to
    /// `Schedule::Manual`, matching the tick loop's lenient parse rules.
    #[test]
    fn merge_schedule_patch_manual_and_unparseable_exprs_map_to_manual() {
        let mut row = merge_base_row();
        row.schedule_expr = Some("manual".to_string());
        let merged = merge_schedule_patch(&row, &WorkflowSchedulePatch::default()).expect("merge");
        assert!(matches!(merged.schedule, Schedule::Manual));

        row.schedule_expr = None;
        let merged = merge_schedule_patch(&row, &WorkflowSchedulePatch::default()).expect("merge");
        assert!(matches!(merged.schedule, Schedule::Manual));
    }

    /// A row with an explicit stored catchup policy reconstructs it (window
    /// included); a patch clearing it falls back to the legacy bool.
    #[test]
    fn merge_schedule_patch_reconstructs_and_clears_catchup_policy() {
        let mut row = merge_base_row();
        row.catchup_policy = Some("window".to_string());
        row.catchup_window_secs = Some(7200);
        let merged = merge_schedule_patch(&row, &WorkflowSchedulePatch::default()).expect("merge");
        assert_eq!(
            merged.catchup_policy,
            Some(crate::policy::CatchupPolicy::Window(Duration::from_secs(
                7200
            )))
        );

        let patch = WorkflowSchedulePatch {
            catchup_policy: Some(None),
            ..Default::default()
        };
        let merged = merge_schedule_patch(&row, &patch).expect("merge");
        assert!(merged.catchup_policy.is_none(), "Some(None) must clear");
    }

    /// A row without a `workflow_name` is not a workflow schedule.
    #[test]
    fn merge_schedule_patch_rejects_rows_without_workflow_name() {
        let mut row = merge_base_row();
        row.workflow_name = None;
        let err =
            merge_schedule_patch(&row, &WorkflowSchedulePatch::default()).expect_err("must reject");
        assert!(matches!(err, HarvestError::Config(_)));
    }

    /// A stored `retry_policy` JSON blob that fails to deserialize must fail
    /// an UNRELATED patch loudly. A silent round-trip to NULL destroys the
    /// stored policy as a side effect of, say, an input-only edit.
    #[test]
    fn merge_schedule_patch_corrupt_stored_retry_policy_errors_on_unrelated_patch() {
        let mut row = merge_base_row();
        row.retry_policy = Some(serde_json::json!({"not": "a retry policy"}));
        let patch = WorkflowSchedulePatch {
            input: Some(serde_json::json!({"unrelated": true})),
            ..Default::default()
        };
        let err = merge_schedule_patch(&row, &patch)
            .expect_err("corrupt stored retry_policy must not be silently dropped");
        match err {
            HarvestError::Config(msg) => {
                assert!(
                    msg.contains("retry_policy"),
                    "error must name retry_policy: {msg}"
                );
            }
            other => panic!("expected Config error, got {other:?}"),
        }
    }

    /// The corrupt-row error is repairable: a patch that explicitly sets or
    /// clears `retry_policy` bypasses the stored blob entirely.
    #[test]
    fn merge_schedule_patch_corrupt_stored_retry_policy_repairable_by_set_or_clear() {
        let mut row = merge_base_row();
        row.retry_policy = Some(serde_json::json!({"not": "a retry policy"}));

        let clear = WorkflowSchedulePatch {
            retry_policy: Some(None),
            ..Default::default()
        };
        let merged = merge_schedule_patch(&row, &clear).expect("explicit clear must repair");
        assert!(merged.retry_policy.is_none());

        let replacement =
            crate::policy::RetryPolicy::exponential(3, std::time::Duration::from_secs(1));
        let set = WorkflowSchedulePatch {
            retry_policy: Some(Some(replacement.clone())),
            ..Default::default()
        };
        let merged = merge_schedule_patch(&row, &set).expect("explicit set must repair");
        assert_eq!(
            serde_json::to_value(merged.retry_policy).unwrap(),
            serde_json::to_value(Some(replacement)).unwrap()
        );
    }

    #[cfg(all(feature = "db", not(feature = "unified-dag-execution")))]
    fn test_pool(database_url: &str) -> DbPool {
        let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
            diesel_async::AsyncPgConnection,
        >::new(database_url);
        deadpool::managed::Pool::builder(manager)
            .max_size(1)
            .build()
            .expect("test pool should build")
    }

    #[cfg(all(feature = "db", not(feature = "unified-dag-execution")))]
    fn classic_scheduled_dag_info() -> DagInfo {
        fn build(_dag: &mut crate::dag::DagBuilder) {}

        DagInfo {
            name: "classic_scheduled",
            module: "tests",
            schedule: Some(Schedule::Interval(Duration::from_secs(60))),
            catchup: false,
            max_active_runs: 1,
            default_queue: Some("default"),
            builder: build,
            workflow_handler: None,
            jitter: ::std::time::Duration::ZERO,
            overlap_policy: crate::policy::OverlapPolicy::Skip,
            buffer_all_max: 100,
            owner: None,
            runbook_url: None,
            severity: None,
            mcp: false,
            execution_timeout: None,
            sla: None,
        }
    }

    fn parse_utc(value: &str) -> Timestamp {
        value.parse::<Timestamp>().expect("timestamp should parse")
    }

    #[test]
    fn due_run_plan_without_catchup_keeps_next_live_slot() {
        let schedule = Schedule::Interval(Duration::from_secs(60));
        let first_due = parse_utc("2026-04-06T12:00:00Z");
        let now = parse_utc("2026-04-06T12:05:00Z");

        let (created, next_run_at) = due_run_plan(Some(&schedule), first_due, now, false);

        assert_eq!(created, vec![first_due]);
        assert_eq!(next_run_at, Some(parse_utc("2026-04-06T12:06:00Z")));
    }

    #[test]
    fn due_run_plan_without_catchup_anchors_next_slot_to_first_due() {
        // Now is only slightly past first_due (e.g. jitter delay of 3 min
        // inside a 60-min interval). The next slot must be first_due + period,
        // not now + period. So the schedule does not drift on every fired slot.
        let schedule = Schedule::Interval(Duration::from_secs(3600));
        let first_due = parse_utc("2026-04-06T10:00:00Z");
        let now = parse_utc("2026-04-06T10:03:00Z"); // 3 min jitter delay

        let (created, next_run_at) = due_run_plan(Some(&schedule), first_due, now, false);

        assert_eq!(created, vec![first_due]);
        // Should be 11:00, not 11:03
        assert_eq!(next_run_at, Some(parse_utc("2026-04-06T11:00:00Z")));
    }

    #[test]
    fn due_run_plan_with_catchup_stops_at_first_future_slot() {
        let schedule = Schedule::Interval(Duration::from_secs(60));
        let first_due = parse_utc("2026-04-06T12:00:00Z");
        let now = parse_utc("2026-04-06T12:02:30Z");

        let (created, next_run_at) = due_run_plan(Some(&schedule), first_due, now, true);

        assert_eq!(
            created,
            vec![
                parse_utc("2026-04-06T12:00:00Z"),
                parse_utc("2026-04-06T12:01:00Z"),
                parse_utc("2026-04-06T12:02:00Z")
            ]
        );
        assert_eq!(next_run_at, Some(parse_utc("2026-04-06T12:03:00Z")));
    }

    // ── catchup_run_plan ──────────────────────────────────────────────────────
    // These tests are the red-phase assertions for issue #484.  They compile
    // once `catchup_run_plan` and `CatchupPlan` are added below `due_run_plan`.

    #[test]
    fn catchup_run_plan_skip_all_fires_first_slot_only() {
        use crate::policy::CatchupPolicy;
        let schedule = Schedule::Interval(Duration::from_secs(60));
        let first_due = parse_utc("2026-04-06T12:00:00Z");
        let now = parse_utc("2026-04-06T12:05:00Z"); // 5 missed slots

        let plan = catchup_run_plan(
            Some(&schedule),
            first_due,
            now,
            CatchupPolicy::SkipAll,
            None,
        );

        // Identical to due_run_plan(false): one slot, zero drops. next_run_at
        // is anchored to first_due + period (12:01), but since that is already
        // behind `now` (12:05) it advances to the first future slot (12:06).
        assert_eq!(plan.run_dates, vec![first_due]);
        assert_eq!(plan.dropped, 0, "SkipAll should not record drops");
        assert_eq!(plan.next_run_at, Some(parse_utc("2026-04-06T12:06:00Z")));
    }

    #[test]
    fn catchup_run_plan_unbounded_fires_all_slots() {
        use crate::policy::CatchupPolicy;
        let schedule = Schedule::Interval(Duration::from_secs(60));
        let first_due = parse_utc("2026-04-06T12:00:00Z");
        let now = parse_utc("2026-04-06T12:02:30Z");

        let plan = catchup_run_plan(
            Some(&schedule),
            first_due,
            now,
            CatchupPolicy::Unbounded,
            None,
        );

        assert_eq!(
            plan.run_dates,
            vec![
                parse_utc("2026-04-06T12:00:00Z"),
                parse_utc("2026-04-06T12:01:00Z"),
                parse_utc("2026-04-06T12:02:00Z"),
            ]
        );
        assert_eq!(plan.dropped, 0, "Unbounded should not drop any slots");
        assert_eq!(plan.next_run_at, Some(parse_utc("2026-04-06T12:03:00Z")));
    }

    #[test]
    fn catchup_run_plan_most_recent_fires_exactly_one_newest_slot() {
        use crate::policy::CatchupPolicy;
        let schedule = Schedule::Interval(Duration::from_mins(15)); // 15-min
        let now = parse_utc("2026-04-06T12:00:00Z");
        // Simulate 24-hour outage: first_due = 24h ago.
        let first_due = now - jiff::SignedDuration::from_hours(24);

        let plan = catchup_run_plan(
            Some(&schedule),
            first_due,
            now,
            CatchupPolicy::MostRecent,
            None,
        );

        // 24h / 15m = 96 intervals; the slot at exactly `now` is also due, so
        // 97 total missed slots. Fire exactly 1 (the most recent).
        assert_eq!(plan.run_dates.len(), 1, "MostRecent fires exactly one slot");
        // The fired slot must be the most recent (the one closest to now).
        let fired = plan.run_dates[0];
        let next_after_fired = next_run_after(Some(&schedule), fired).unwrap_or(now);
        assert!(
            next_after_fired > now || (now - fired) < jiff::SignedDuration::from_mins(15),
            "fired slot {fired} should be the most recent: next={next_after_fired} now={now}"
        );
        // 97 slots total, 1 fired, 96 dropped.
        assert_eq!(plan.dropped, 96, "MostRecent should drop 96 of 97 slots");
        assert!(plan.next_run_at.is_some_and(|t| t > now));
    }

    #[test]
    fn catchup_run_plan_most_recent_with_single_slot_has_zero_drops() {
        use crate::policy::CatchupPolicy;
        let schedule = Schedule::Interval(Duration::from_secs(3600));
        let first_due = parse_utc("2026-04-06T12:00:00Z");
        let now = parse_utc("2026-04-06T12:30:00Z"); // only one slot due

        let plan = catchup_run_plan(
            Some(&schedule),
            first_due,
            now,
            CatchupPolicy::MostRecent,
            None,
        );

        assert_eq!(plan.run_dates, vec![first_due]);
        assert_eq!(plan.dropped, 0, "single slot ⇒ no drops");
    }

    #[test]
    fn catchup_run_plan_window_fires_in_window_drops_older() {
        use crate::policy::CatchupPolicy;
        let schedule = Schedule::Interval(Duration::from_mins(15)); // 15-min
        let now = parse_utc("2026-04-06T12:00:00Z");
        let first_due = now - jiff::SignedDuration::from_hours(24); // 96 missed slots

        // 1-hour window: only the ~4 slots in the last hour fire.
        let window = Duration::from_secs(3600);
        let plan = catchup_run_plan(
            Some(&schedule),
            first_due,
            now,
            CatchupPolicy::Window(window),
            None,
        );

        // All fired slots must be >= now - window.
        let cutoff = now - jiff::SignedDuration::from_secs(3600);
        for slot in &plan.run_dates {
            assert!(
                *slot >= cutoff,
                "slot {slot} is before the catchup cutoff {cutoff}"
            );
        }
        // Total missed = 97 (96 intervals + the slot at exactly now). Slots in
        // the 1-hour window (>= 11:00): 11:00, 11:15, 11:30, 11:45, 12:00 = 5.
        // Exactly fired + dropped = 97.
        let total = plan.run_dates.len() as u64 + plan.dropped;
        assert_eq!(total, 97, "fired + dropped must equal total missed slots");
        assert!(
            plan.dropped > 0,
            "Window(1h) should drop the older 92 slots"
        );
        assert!(
            plan.run_dates.len() <= 5,
            "Window(1h) fires at most 5 of 97 slots"
        );
    }

    #[test]
    fn catchup_run_plan_window_zero_fires_only_slot_exactly_at_now() {
        use crate::policy::CatchupPolicy;
        let schedule = Schedule::Interval(Duration::from_secs(3600));
        let first_due = parse_utc("2026-04-06T12:00:00Z");
        let now = parse_utc("2026-04-06T12:00:00Z"); // exactly at first_due

        let plan = catchup_run_plan(
            Some(&schedule),
            first_due,
            now,
            CatchupPolicy::Window(Duration::ZERO),
            None,
        );

        // A zero window fires the slot at exactly `first_due = now`.
        assert!(!plan.run_dates.is_empty(), "slot at now should still fire");
    }

    #[test]
    fn catchup_run_plan_window_cron_jump_starts_at_cutoff() {
        use crate::policy::CatchupPolicy;
        // Hourly cron, down for 7 days. A 2-hour window must fire only the
        // in-window slots. The long pre-window backlog must NOT block the
        // bounded result (issue #484 / #3069). `window_eligible_slots` starts
        // the cron walk at the window cutoff, not at first_due.
        let schedule = Schedule::Cron("0 * * * *".to_string()); // top of every hour
        let now = parse_utc("2026-04-08T00:00:00Z");
        let first_due = now - crate::time::days(7);
        let window = Duration::from_hours(2); // 2 hours

        let plan = catchup_run_plan(
            Some(&schedule),
            first_due,
            now,
            CatchupPolicy::Window(window),
            None,
        );

        // Cutoff = now - 2h = 2026-04-07T22:00:00Z (inclusive): 22:00, 23:00, 00:00.
        assert_eq!(
            plan.run_dates,
            vec![
                parse_utc("2026-04-07T22:00:00Z"),
                parse_utc("2026-04-07T23:00:00Z"),
                parse_utc("2026-04-08T00:00:00Z"),
            ],
            "Window must fire exactly the in-window hourly slots"
        );
        // The whole bounded set fires this tick, so next_run_at advances past now.
        assert_eq!(
            plan.next_run_at,
            Some(parse_utc("2026-04-08T01:00:00Z")),
            "cron Window next_run_at must be the next occurrence strictly after now"
        );
        // 7d hourly + slot at now = 169 eligible; 3 fired ⇒ 166 dropped.
        assert_eq!(plan.dropped, 166, "older out-of-window slots are dropped");
    }

    #[test]
    fn catchup_run_plan_most_recent_high_frequency_is_bounded() {
        use crate::policy::CatchupPolicy;
        // 1-second interval down for 30 days = ~2.6M missed slots. The arithmetic
        // fast-path must return in O(1) without materializing the slot vector.
        let schedule = Schedule::Interval(Duration::from_secs(1));
        let now = parse_utc("2026-04-06T00:00:00Z");
        let first_due = now - crate::time::days(30);

        let plan = catchup_run_plan(
            Some(&schedule),
            first_due,
            now,
            CatchupPolicy::MostRecent,
            None,
        );

        let total = 30 * 24 * 3600_u64; // intervals
        assert_eq!(plan.run_dates.len(), 1, "MostRecent fires exactly one slot");
        assert_eq!(plan.run_dates[0], now, "fires the slot at exactly now");
        // total slots = intervals + 1 (slot at now); dropped = total - 1.
        assert_eq!(plan.dropped, total, "dropped = (intervals + 1) - 1");
        assert_eq!(
            plan.next_run_at,
            Some(now + jiff::SignedDuration::from_secs(1))
        );
    }

    #[test]
    fn catchup_run_plan_most_recent_respects_end_at() {
        use crate::policy::CatchupPolicy;
        // 15-min interval; end_at sits between older slots and the newest slot.
        // MostRecent must pick the newest slot STRICTLY BEFORE end_at, not the
        // newest overdue slot (which is at/after end_at).
        let schedule = Schedule::Interval(Duration::from_mins(15));
        let first_due = parse_utc("2026-04-06T00:00:00Z");
        let now = parse_utc("2026-04-06T02:00:00Z"); // 8 missed slots + slot at now = 9
        // end_at at 01:00: eligible slots are 00:00,00:15,00:30,00:45 (4 slots,
        // since 01:00 itself is == end_at and excluded).
        let end_at = parse_utc("2026-04-06T01:00:00Z");

        let plan = catchup_run_plan(
            Some(&schedule),
            first_due,
            now,
            CatchupPolicy::MostRecent,
            Some(end_at),
        );

        assert_eq!(plan.run_dates.len(), 1, "fires exactly one eligible slot");
        assert_eq!(
            plan.run_dates[0],
            parse_utc("2026-04-06T00:45:00Z"),
            "fires the newest slot strictly before end_at"
        );
        // 4 eligible slots (00:00..00:45), 1 fired, 3 dropped.
        assert_eq!(plan.dropped, 3, "drops the 3 older eligible slots");
        // next_run_at is the natural next slot after now, ignoring end_at.
        assert_eq!(plan.next_run_at, Some(parse_utc("2026-04-06T02:15:00Z")));
    }

    #[test]
    fn catchup_run_plan_most_recent_all_slots_after_end_at_fires_nothing() {
        use crate::policy::CatchupPolicy;
        let schedule = Schedule::Interval(Duration::from_mins(15));
        let first_due = parse_utc("2026-04-06T05:00:00Z");
        let now = parse_utc("2026-04-06T06:00:00Z");
        // end_at before first_due: no eligible slots at all.
        let end_at = parse_utc("2026-04-06T04:00:00Z");

        let plan = catchup_run_plan(
            Some(&schedule),
            first_due,
            now,
            CatchupPolicy::MostRecent,
            Some(end_at),
        );

        assert!(
            plan.run_dates.is_empty(),
            "no slot before end_at => fire nothing"
        );
        assert_eq!(plan.dropped, 0, "no eligible slots => no catchup drops");
    }

    #[test]
    fn catchup_run_plan_window_respects_end_at() {
        use crate::policy::CatchupPolicy;
        let schedule = Schedule::Interval(Duration::from_mins(15));
        let first_due = parse_utc("2026-04-06T00:00:00Z");
        let now = parse_utc("2026-04-06T03:00:00Z");
        // 2-hour window keeps slots >= 01:00; end_at at 02:00 caps the top.
        // Eligible (< 02:00): 00:00..01:45 (8 slots). In-window (>=01:00 and
        // <02:00): 01:00,01:15,01:30,01:45 = 4 fired; dropped = 8 - 4 = 4.
        let end_at = parse_utc("2026-04-06T02:00:00Z");

        let plan = catchup_run_plan(
            Some(&schedule),
            first_due,
            now,
            CatchupPolicy::Window(Duration::from_hours(2)),
            Some(end_at),
        );

        for slot in &plan.run_dates {
            assert!(*slot < end_at, "no slot at/after end_at may fire");
            assert!(
                *slot >= parse_utc("2026-04-06T01:00:00Z"),
                "no slot before the window may fire"
            );
        }
        assert_eq!(plan.run_dates.len(), 4, "4 in-window slots before end_at");
        assert_eq!(
            plan.dropped, 4,
            "4 eligible-but-out-of-window slots dropped"
        );
    }

    #[test]
    fn catchup_run_plan_most_recent_cron_walk_matches_arithmetic() {
        use crate::policy::CatchupPolicy;
        // Exercise the cron walk fallback (non-interval schedule).
        let schedule = Schedule::Cron("0 * * * *".to_string()); // hourly
        let now = parse_utc("2026-04-06T05:00:00Z");
        let first_due = parse_utc("2026-04-06T00:00:00Z"); // 00:00..05:00 = 6 slots

        let plan = catchup_run_plan(
            Some(&schedule),
            first_due,
            now,
            CatchupPolicy::MostRecent,
            None,
        );

        assert_eq!(plan.run_dates.len(), 1, "cron MostRecent fires one slot");
        assert_eq!(plan.run_dates[0], now, "fires the most recent hourly slot");
        assert_eq!(plan.dropped, 5, "6 slots total, 1 fired, 5 dropped");
    }

    #[test]
    fn scheduled_workflow_starts_use_reject_duplicate_policy() {
        assert_eq!(
            scheduled_workflow_reuse_policy(),
            crate::types::WorkflowIdReusePolicy::RejectDuplicate
        );
    }

    #[test]
    fn scheduled_start_already_exists_counts_as_duplicate_slot() {
        let existing_exec_id = ExecutionId::new();

        let outcome = scheduled_start_outcome(Err(HarvestError::AlreadyExists {
            existing_exec_id,
            existing_state: "RUNNING".to_string(),
        }))
        .expect("scheduled duplicate should be treated as an already dispatched slot");

        assert_eq!(
            outcome,
            ScheduledStartOutcome::Duplicate {
                exec_id: existing_exec_id,
                state: "RUNNING".to_string(),
            }
        );
        assert!(!outcome.created());
    }

    // ── plan_backfill_timestamps ──────────────────────────────────────────────

    #[cfg(all(feature = "db", not(feature = "unified-dag-execution")))]
    #[tokio::test]
    async fn scheduler_rejects_classic_dags_when_unified_execution_is_disabled() {
        let dags = Arc::new(
            compile_dag_catalog(vec![classic_scheduled_dag_info()])
                .expect("classic DAG should compile into the catalog"),
        );
        let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));

        let result = tick_once(
            test_pool("postgres://postgres:postgres@127.0.0.1:1/unreachable"),
            registry,
            dags,
            Arc::new(Vec::new()),
            SchedulerMonitor::offline(),
        )
        .await;

        let err = result.expect_err("classic DAG scheduler startup should be rejected");
        assert!(matches!(err, HarvestError::Config(_)));
        assert!(
            err.to_string().contains("classic DAG execution"),
            "error should identify the unsupported classic DAG configuration: {err}"
        );
    }

    #[test]
    fn plan_backfill_timestamps_hourly_cron_inclusive_bounds() {
        let schedule = Schedule::Cron("0 * * * *".to_string()); // fires at :00 every hour
        let from = parse_utc("2026-04-01T10:00:00Z");
        let to = parse_utc("2026-04-01T13:00:00Z");

        let timestamps = plan_backfill_timestamps(Some(&schedule), from, to, 100)
            .expect("hourly cron backfill over 3-hour window should succeed");

        assert_eq!(
            timestamps,
            vec![
                parse_utc("2026-04-01T10:00:00Z"),
                parse_utc("2026-04-01T11:00:00Z"),
                parse_utc("2026-04-01T12:00:00Z"),
                parse_utc("2026-04-01T13:00:00Z"),
            ]
        );
    }

    #[test]
    fn plan_backfill_timestamps_to_before_from_returns_empty() {
        let schedule = Schedule::Cron("0 * * * *".to_string());
        let from = parse_utc("2026-04-08T00:00:00Z");
        let to = parse_utc("2026-04-01T00:00:00Z");

        let timestamps = plan_backfill_timestamps(Some(&schedule), from, to, 100)
            .expect("inverted window should return empty without error");

        assert_eq!(timestamps, [] as [jiff::Timestamp; 0]);
    }

    #[test]
    fn plan_backfill_timestamps_manual_schedule_returns_empty() {
        let from = parse_utc("2026-04-01T00:00:00Z");
        let to = parse_utc("2026-04-08T00:00:00Z");

        let timestamps = plan_backfill_timestamps(None, from, to, 100)
            .expect("unset schedule backfill should succeed with empty plan");

        assert_eq!(timestamps, [] as [jiff::Timestamp; 0]);

        let timestamps = plan_backfill_timestamps(Some(&Schedule::Manual), from, to, 100)
            .expect("manual schedule backfill should succeed with empty plan");

        assert_eq!(timestamps, [] as [jiff::Timestamp; 0]);
    }

    #[test]
    fn plan_backfill_timestamps_enforces_max_count() {
        // Every-minute interval over a 2-hour window = 120 timestamps > limit of 10
        let schedule = Schedule::Interval(Duration::from_secs(60));
        let from = parse_utc("2026-04-01T00:00:00Z");
        let to = parse_utc("2026-04-01T02:00:00Z");

        let result = plan_backfill_timestamps(Some(&schedule), from, to, 10);

        assert_eq!(result, Err(BackfillPlanError::LimitExceeded { limit: 10 }));
    }

    #[test]
    fn plan_backfill_timestamps_interval_from_is_first_slot() {
        let schedule = Schedule::Interval(Duration::from_secs(3600)); // 1-hour interval
        let from = parse_utc("2026-04-01T10:00:00Z");
        let to = parse_utc("2026-04-01T12:00:00Z");

        let timestamps = plan_backfill_timestamps(Some(&schedule), from, to, 100)
            .expect("interval backfill should succeed");

        assert_eq!(
            timestamps,
            vec![
                parse_utc("2026-04-01T10:00:00Z"),
                parse_utc("2026-04-01T11:00:00Z"),
                parse_utc("2026-04-01T12:00:00Z"),
            ]
        );
    }

    #[test]
    fn plan_backfill_timestamps_equal_from_and_to_returns_single_slot() {
        let schedule = Schedule::Interval(Duration::from_secs(3600));
        let ts = parse_utc("2026-04-01T10:00:00Z");

        let timestamps = plan_backfill_timestamps(Some(&schedule), ts, ts, 100)
            .expect("single-point window should succeed");

        assert_eq!(timestamps, vec![ts]);
    }

    #[test]
    fn plan_backfill_timestamps_7_day_hourly_cron_within_default_limit() {
        let schedule = Schedule::Cron("0 * * * *".to_string());
        let from = parse_utc("2026-04-01T00:00:00Z");
        let to = parse_utc("2026-04-08T00:00:00Z");

        let timestamps =
            plan_backfill_timestamps(Some(&schedule), from, to, DEFAULT_BACKFILL_MAX_COUNT)
                .expect("168-timestamp 7-day backfill should succeed under default limit");

        assert_eq!(timestamps.len(), 169); // 0h..168h inclusive = 169 slots
    }

    #[test]
    fn plan_backfill_timestamps_huge_interval_returns_only_the_first_slot() {
        // The second slot is past the last date that jiff holds (issue #2048).
        let from = parse_utc("2026-04-01T00:00:00Z");
        let to = parse_utc("2026-04-08T00:00:00Z");
        for secs in [9_000_000_000_000_000, u64::MAX] {
            let schedule = Schedule::Interval(Duration::from_secs(secs));

            let timestamps = plan_backfill_timestamps(Some(&schedule), from, to, 100)
                .expect("a huge interval must not fail the plan");

            assert_eq!(timestamps, vec![from], "{secs} s");
        }
    }

    #[test]
    fn plan_backfill_timestamps_interval_stops_at_the_end_of_time() {
        let schedule = Schedule::Interval(Duration::from_secs(60));
        let from = Timestamp::MAX - jiff::SignedDuration::from_secs(30);

        let timestamps = plan_backfill_timestamps(Some(&schedule), from, Timestamp::MAX, 100)
            .expect("the end of time must not fail the plan");

        assert_eq!(timestamps, vec![from]);
    }

    // ── apply_overlap_policy ──────────────────────────────────────────────────

    #[test]
    fn overlap_skip_always_returns_drop_with_max_active_runs_reason() {
        let fire = parse_utc("2026-05-01T10:00:00Z");
        let action = apply_overlap_policy(crate::policy::OverlapPolicy::Skip, fire, &[], 100);
        assert_eq!(
            action,
            OverlapAction::Drop {
                reason: "max_active_runs_reached"
            }
        );
        // Even with empty buffer
        let action2 = apply_overlap_policy(
            crate::policy::OverlapPolicy::Skip,
            fire,
            &[parse_utc("2026-05-01T09:00:00Z")],
            100,
        );
        assert_eq!(
            action2,
            OverlapAction::Drop {
                reason: "max_active_runs_reached"
            }
        );
    }

    #[test]
    fn overlap_buffer_one_buffers_when_buffer_is_empty() {
        let fire = parse_utc("2026-05-01T10:00:00Z");
        let action = apply_overlap_policy(crate::policy::OverlapPolicy::BufferOne, fire, &[], 100);
        assert_eq!(action, OverlapAction::Buffer { fire_time: fire });
    }

    #[test]
    fn overlap_buffer_one_drops_when_buffer_has_entry() {
        let fire = parse_utc("2026-05-01T10:00:00Z");
        let existing = [parse_utc("2026-05-01T09:00:00Z")];
        let action = apply_overlap_policy(
            crate::policy::OverlapPolicy::BufferOne,
            fire,
            &existing,
            100,
        );
        assert_eq!(
            action,
            OverlapAction::Drop {
                reason: "buffered_slot_full"
            }
        );
    }

    #[test]
    fn overlap_buffer_all_buffers_within_cap() {
        let fire = parse_utc("2026-05-01T10:00:00Z");
        let existing = [
            parse_utc("2026-05-01T08:00:00Z"),
            parse_utc("2026-05-01T09:00:00Z"),
        ];
        let action =
            apply_overlap_policy(crate::policy::OverlapPolicy::BufferAll, fire, &existing, 5);
        assert_eq!(action, OverlapAction::Buffer { fire_time: fire });
    }

    #[test]
    fn overlap_buffer_all_drops_when_at_cap() {
        let fire = parse_utc("2026-05-01T10:00:00Z");
        let existing = [
            parse_utc("2026-05-01T06:00:00Z"),
            parse_utc("2026-05-01T07:00:00Z"),
            parse_utc("2026-05-01T08:00:00Z"),
        ];
        let action =
            apply_overlap_policy(crate::policy::OverlapPolicy::BufferAll, fire, &existing, 3);
        assert_eq!(
            action,
            OverlapAction::Drop {
                reason: "buffer_full"
            }
        );
    }

    #[test]
    fn overlap_cancel_other_returns_cancel_and_proceed() {
        let fire = parse_utc("2026-05-01T10:00:00Z");
        let action =
            apply_overlap_policy(crate::policy::OverlapPolicy::CancelOther, fire, &[], 100);
        assert_eq!(action, OverlapAction::CancelAndProceed);
    }

    #[test]
    fn overlap_terminate_other_returns_terminate_and_proceed() {
        let fire = parse_utc("2026-05-01T10:00:00Z");
        let action =
            apply_overlap_policy(crate::policy::OverlapPolicy::TerminateOther, fire, &[], 100);
        assert_eq!(action, OverlapAction::TerminateAndProceed);
    }

    #[test]
    fn overlap_allow_all_returns_proceed_even_with_a_full_buffer() {
        let fire = parse_utc("2026-05-01T10:00:00Z");
        let existing = [parse_utc("2026-05-01T09:00:00Z")];
        let action =
            apply_overlap_policy(crate::policy::OverlapPolicy::AllowAll, fire, &existing, 1);
        assert_eq!(action, OverlapAction::Proceed);
    }

    #[test]
    fn parse_buffered_runs_parses_json_array_of_timestamps() {
        let json = serde_json::json!(["2026-05-01T08:00:00Z", "2026-05-01T09:00:00Z",]);
        let parsed = parse_buffered_runs(&json);
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0], parse_utc("2026-05-01T08:00:00Z"));
        assert_eq!(parsed[1], parse_utc("2026-05-01T09:00:00Z"));
    }

    #[test]
    fn parse_buffered_runs_returns_empty_for_null_or_invalid() {
        assert_eq!(
            parse_buffered_runs(&serde_json::Value::Null),
            [] as [jiff::Timestamp; 0]
        );
        assert_eq!(
            parse_buffered_runs(&serde_json::json!([])),
            [] as [jiff::Timestamp; 0]
        );
        assert_eq!(
            parse_buffered_runs(&serde_json::json!("not-an-array")),
            [] as [jiff::Timestamp; 0]
        );
    }

    #[test]
    fn buffered_runs_to_json_serializes_as_iso_strings() {
        let runs = vec![
            parse_utc("2026-05-01T08:00:00Z"),
            parse_utc("2026-05-01T09:00:00Z"),
        ];
        let json = buffered_runs_to_json(&runs);
        let parsed = parse_buffered_runs(&json);
        assert_eq!(parsed, runs);
    }

    // ── Timezone-aware schedule: next_run_after ───────────────────────────────

    #[test]
    fn next_run_after_spring_forward_skips_nonexistent_local_time() {
        // America/Los_Angeles spring-forward 2026: 2026-03-08 at 2:00 AM PST → 3:00 AM PDT.
        // "30 2 * * *" has no valid local instant on 2026-03-08. The scheduler
        // must skip that day and fire at 2026-03-09 02:30 PDT = 09:30 UTC.
        let schedule = Schedule::CronInTimezone {
            expr: "30 2 * * *".to_string(),
            tz: "America/Los_Angeles".to_string(),
        };
        // Reference: 2026-03-08 01:50 AM PST = 09:50 UTC (just before the gap)
        let reference = parse_utc("2026-03-08T09:50:00Z");
        let next =
            next_run_after(Some(&schedule), reference).expect("should produce a next occurrence");
        // Expected: 2026-03-09 02:30 PDT = 09:30 UTC
        let expected = parse_utc("2026-03-09T09:30:00Z");
        assert_eq!(
            next, expected,
            "spring-forward: 02:30 must not fire on Mar 8 (gap), must fire on Mar 9 instead"
        );
    }

    #[test]
    fn next_run_after_fall_back_fires_first_occurrence_only() {
        // America/Los_Angeles fall-back 2026: 2026-11-01 at 2:00 AM PDT → 1:00 AM PST.
        // 01:30 appears twice; the cron "30 1 * * *" must fire on the FIRST 01:30 (PDT = UTC-7).
        let schedule = Schedule::CronInTimezone {
            expr: "30 1 * * *".to_string(),
            tz: "America/Los_Angeles".to_string(),
        };
        // Reference: 2026-11-01 00:50 AM PDT = 07:50 UTC
        let reference = parse_utc("2026-11-01T07:50:00Z");
        let first_next =
            next_run_after(Some(&schedule), reference).expect("should fire on fall-back day");
        // First 01:30 PDT (UTC-7) = 2026-11-01T08:30:00Z
        let expected_first = parse_utc("2026-11-01T08:30:00Z");
        assert_eq!(
            first_next, expected_first,
            "fall-back: 01:30 must fire at first occurrence (PDT)"
        );
        // Calling next_run_after again from that instant must NOT return the
        // same time (no double-fire on the repeated hour).
        let second_next =
            next_run_after(Some(&schedule), first_next).expect("should advance past fall-back");
        assert_ne!(
            second_next, first_next,
            "must not double-fire the repeated fall-back hour"
        );
        // Next occurrence is 2026-11-02 01:30 PST (UTC-8) = 09:30 UTC
        let expected_next_day = parse_utc("2026-11-02T09:30:00Z");
        assert_eq!(
            second_next, expected_next_day,
            "fall-back: after first fire, next must be the following day in PST"
        );
    }

    #[test]
    fn next_run_after_huge_interval_is_none_not_a_panic() {
        // jiff panics on `reference + duration` past year 9999 (issue #2048).
        let now = parse_utc("2026-01-01T00:00:00Z");
        for secs in [8_300_000_000_000, 9_000_000_000_000_000, u64::MAX] {
            let schedule = Schedule::Interval(Duration::from_secs(secs));
            assert_eq!(next_run_after(Some(&schedule), now), None, "{secs} s");
        }
    }

    #[test]
    fn next_run_after_interval_at_the_end_of_time_is_none() {
        let schedule = Schedule::Interval(Duration::from_secs(1));
        assert_eq!(next_run_after(Some(&schedule), Timestamp::MAX), None);
    }

    #[test]
    fn next_run_after_sum_stops_exactly_at_the_last_date() {
        // The sum is valid up to the last date that jiff holds, and no further.
        let now = parse_utc("2026-01-01T00:00:00Z");
        let span = u64::try_from((Timestamp::MAX - now).as_secs()).unwrap();
        let fits = Schedule::Interval(Duration::from_secs(span));
        let over = Schedule::Interval(Duration::from_secs(span + 1));
        assert!(next_run_after(Some(&fits), now).is_some());
        assert_eq!(next_run_after(Some(&over), now), None);

        let one_second = Schedule::Interval(Duration::from_secs(1));
        let last_second = Timestamp::MAX - jiff::SignedDuration::from_secs(1);
        assert_eq!(
            next_run_after(Some(&one_second), last_second),
            Some(Timestamp::MAX)
        );
    }

    #[test]
    fn stored_huge_interval_walks_end() {
        // A row stored before the cap can hold any period, and the parser does
        // not validate. The catchup walks must end on their own (issue #2048).
        let schedule = parse_schedule_from_expr("interval:9000000000000000")
            .expect("a stored interval parses");
        let first_due = parse_utc("2026-01-01T00:00:00Z");
        let now = first_due + jiff::SignedDuration::from_hours(1);

        assert_eq!(next_run_after(Some(&schedule), first_due), None);
        assert_eq!(
            due_run_plan(Some(&schedule), first_due, now, true),
            (vec![first_due], None)
        );
        let summary = eligible_slot_summary(Some(&schedule), first_due, now, None);
        assert_eq!(summary.eligible_count, 1);
        assert_eq!(summary.last_eligible, Some(first_due));
        assert_eq!(summary.next_run_at, None);
    }

    #[test]
    fn next_run_after_gives_a_next_run_up_to_the_interval_cap() {
        // Oracle (issue #2048): an interval that `validate_schedule` accepts
        // has a next run from a current reference.
        let now = parse_utc("2026-01-01T00:00:00Z");
        for secs in [
            1,
            3_600,
            31_536_000,
            crate::policy::MAX_INTERVAL_PERIOD.as_secs(),
        ] {
            let schedule = Schedule::Interval(Duration::from_secs(secs));
            assert!(crate::policy::validate_schedule(&schedule).is_ok());
            let expected = now + jiff::SignedDuration::from_secs(i64::try_from(secs).unwrap());
            assert_eq!(
                next_run_after(Some(&schedule), now),
                Some(expected),
                "{secs} s"
            );
        }
    }

    #[test]
    fn schedule_expr_and_parse_round_trip_cron_in_timezone() {
        let schedule = Schedule::CronInTimezone {
            expr: "0 9 * * 1-5".to_string(),
            tz: "America/Los_Angeles".to_string(),
        };
        let expr_str = schedule_expr(Some(&schedule)).expect("should produce expr string");
        let parsed = parse_schedule_from_expr(&expr_str).expect("should round-trip parse");
        assert!(
            matches!(&parsed, Schedule::CronInTimezone { tz, .. } if tz == "America/Los_Angeles"),
            "round-trip failed: {parsed:?}"
        );
    }

    #[test]
    fn schedule_expr_round_trips_every_valid_interval() {
        // Oracle (issue #1967): parse(write(x)) == x for each valid interval.
        let mut checked = 0;
        for interval in [
            Duration::from_secs(1),
            Duration::from_secs(60),
            crate::policy::MAX_INTERVAL_PERIOD,
            Duration::from_nanos(1),
            Duration::from_millis(500),
            Duration::from_millis(1_500),
        ] {
            let schedule = Schedule::Interval(interval);
            if crate::policy::validate_schedule(&schedule).is_err() {
                continue;
            }
            let expr = schedule_expr(Some(&schedule)).expect("interval has expr");
            let parsed = parse_schedule_from_expr(&expr);
            assert!(
                matches!(parsed, Some(Schedule::Interval(d)) if d == interval),
                "{interval:?} is valid but {expr} reads back as {parsed:?}"
            );
            checked += 1;
        }
        assert_eq!(checked, 3, "the whole-second samples must be valid");
    }

    // ── Overdue-schedule detection (issue #696) ──────────────────────────────
    //
    // Pure predicate table tests (AC2/AC3/AC6). No database. `grace = cadence
    // step + jitter + tick`, so a healthy schedule caught mid-tick, deferred by
    // jitter, or deliberately not firing is never flagged.

    /// Build a fixed UTC instant (avoids `Timestamp::now()` non-determinism).
    fn dt(y: i32, mo: u32, d: u32, h: u32, mi: u32, s: u32) -> Timestamp {
        crate::time::utc_ymd_hms(y, mo, d, h, mi, s).unwrap()
    }

    const TICK: Duration = Duration::from_secs(1);
    const NO_JITTER: Duration = Duration::from_secs(0);

    /// Build a healthy, non-bounded, non-deferring [`OverdueInputs`] (Skip, no
    /// catchup, no bounds). Tests override specific fields via struct-update
    /// syntax (`OverdueInputs { field, ..base(..) }`) since `OverdueInputs` is
    /// `Copy`.
    fn base(
        sched: Option<&Schedule>,
        next_run_at: Option<Timestamp>,
        now: Timestamp,
    ) -> OverdueInputs<'_> {
        OverdueInputs {
            schedule: sched,
            next_run_at,
            now,
            jitter: NO_JITTER,
            tick_interval: TICK,
            is_paused: false,
            auto_paused_at: None,
            exhausted_at: None,
            end_at: None,
            max_runs: None,
            runs_started: 0,
            overlap_policy: OverlapPolicy::Skip,
            catchup: false,
            at_capacity: false,
            effective_fire_at: None,
        }
    }

    #[test]
    fn overdue_interval_flagged_past_grace() {
        let sched = Schedule::Interval(Duration::from_secs(300)); // 5-min cadence
        let now = dt(2026, 1, 1, 0, 10, 0);
        // grace = 300 + 0 + 1 = 301. lag = 400 > 301 => overdue.
        let next_run_at = now - jiff::SignedDuration::from_secs(400);
        let v = schedule_overdue(&base(Some(&sched), Some(next_run_at), now));
        assert!(
            v.overdue,
            "5-min schedule 400s past its slot must be overdue"
        );
        assert_eq!(
            v.overdue_by_secs,
            Some(400),
            "overdue_by_secs is now - next_run_at, not lag - grace"
        );
    }

    #[test]
    fn overdue_interval_not_flagged_within_grace() {
        let sched = Schedule::Interval(Duration::from_secs(300));
        let now = dt(2026, 1, 1, 0, 10, 0);
        // lag = 200 <= 301 grace => not overdue (caught mid-cadence).
        let v = schedule_overdue(&base(
            Some(&sched),
            Some(now - jiff::SignedDuration::from_secs(200)),
            now,
        ));
        assert!(!v.overdue);
        assert_eq!(v.overdue_by_secs, None);
    }

    #[test]
    fn overdue_interval_boundary_exactly_at_grace_is_not_overdue() {
        let sched = Schedule::Interval(Duration::from_secs(300));
        let now = dt(2026, 1, 1, 0, 10, 0);
        // lag == grace (301) => strictly-greater predicate => not overdue.
        let at = schedule_overdue(&base(
            Some(&sched),
            Some(now - jiff::SignedDuration::from_secs(301)),
            now,
        ));
        assert!(!at.overdue, "lag == grace must not flag (strict >)");
        // One second past the boundary flips it.
        let past = schedule_overdue(&base(
            Some(&sched),
            Some(now - jiff::SignedDuration::from_secs(302)),
            now,
        ));
        assert!(past.overdue);
        assert_eq!(past.overdue_by_secs, Some(302));
    }

    // ── Calendar-deferred anchor (issue #696) ─────────────────────────────────

    #[test]
    fn calendar_deferred_future_fire_is_not_overdue() {
        // A daily-cadence schedule whose slot fell on an excluded day. The tick
        // rebased it to a future business day and pinned next_run_at at the
        // original slot, now 2 days past. next_run_at alone is far past grace,
        // but the calendar-adjusted fire is still ahead ⇒ not overdue.
        let sched = Schedule::Interval(Duration::from_hours(24)); // daily
        let now = dt(2026, 1, 5, 12, 0, 0);
        let next_run_at = now - crate::time::days(2); // well past grace
        let v = schedule_overdue(&OverdueInputs {
            effective_fire_at: Some(now + jiff::SignedDuration::from_hours(6)), // future fire
            ..base(Some(&sched), Some(next_run_at), now)
        });
        assert!(
            !v.overdue,
            "a schedule deferred to a FUTURE calendar-adjusted fire must not be overdue"
        );
        assert_eq!(v.overdue_by_secs, None);
    }

    #[test]
    fn calendar_deferred_past_fire_is_still_overdue() {
        // The calendar-adjusted fire is itself now in the past by > grace. The
        // scheduler is wedged past the business-day fire ⇒ still flagged.
        // Detection holds; calendar schedules are not blanket-suppressed.
        let sched = Schedule::Interval(Duration::from_hours(24)); // daily, grace ≈ 1 day
        let now = dt(2026, 1, 5, 12, 0, 0);
        let next_run_at = now - crate::time::days(3);
        let effective = now - crate::time::days(2); // adjusted fire 2 days past
        let v = schedule_overdue(&OverdueInputs {
            effective_fire_at: Some(effective),
            ..base(Some(&sched), Some(next_run_at), now)
        });
        assert!(
            v.overdue,
            "a schedule wedged PAST its calendar-adjusted fire by > grace must still be overdue"
        );
        // Lag is measured from the adjusted fire (anchor), not the raw slot.
        assert_eq!(v.overdue_by_secs, Some((now - effective).as_secs()));
    }

    #[test]
    fn calendar_backward_rebase_keeps_raw_anchor() {
        // A `run_prev_business_day` rebase moves the effective fire EARLIER than
        // next_run_at. `max(next_run_at, effective_fire_at)` keeps the raw slot as
        // the anchor, so a genuinely stale slot is still flagged (never
        // under-detected by a backward rebase).
        let sched = Schedule::Interval(Duration::from_hours(24)); // daily
        let now = dt(2026, 1, 5, 12, 0, 0);
        let next_run_at = now - crate::time::days(2); // past grace
        let v = schedule_overdue(&OverdueInputs {
            effective_fire_at: Some(now - crate::time::days(3)), // earlier
            ..base(Some(&sched), Some(next_run_at), now)
        });
        assert!(
            v.overdue,
            "a backward calendar rebase must not suppress a genuinely stale slot"
        );
        assert_eq!(v.overdue_by_secs, Some((now - next_run_at).as_secs()));
    }

    #[test]
    fn overdue_jitter_absorbed_by_grace() {
        // A schedule deferred for jitter holds next_run_at at the slot until
        // `now >= slot + jitter_offset`; grace's jitter term absorbs it.
        let sched = Schedule::Interval(Duration::from_secs(300));
        let now = dt(2026, 1, 1, 0, 10, 0);
        let jitter = Duration::from_secs(120);
        // lag = 300 + 100 = 400. grace = 300 + 120 + 1 = 421 => not overdue.
        let v = schedule_overdue(&OverdueInputs {
            jitter,
            ..base(
                Some(&sched),
                Some(now - jiff::SignedDuration::from_secs(400)),
                now,
            )
        });
        assert!(!v.overdue, "jitter window must be absorbed by grace");
    }

    #[test]
    fn overdue_cron_hourly_cadence_step() {
        let sched = Schedule::Cron("0 * * * *".to_string()); // top of every hour
        let slot = dt(2026, 1, 1, 0, 0, 0); // a valid occurrence
        // grace = 3600 + 0 + 1 = 3601.
        let just_over = slot + jiff::SignedDuration::from_secs(3700);
        let v = schedule_overdue(&base(Some(&sched), Some(slot), just_over));
        assert!(v.overdue, "hourly cron 3700s past its slot is overdue");
        assert_eq!(v.overdue_by_secs, Some(3700));
        // Within one cadence step => not overdue.
        let within = schedule_overdue(&base(
            Some(&sched),
            Some(slot),
            slot + jiff::SignedDuration::from_secs(3500),
        ));
        assert!(!within.overdue);
    }

    #[test]
    fn overdue_cron_every_five_minutes_cadence_step() {
        let sched = Schedule::Cron("*/5 * * * *".to_string()); // 300s step
        let slot = dt(2026, 1, 1, 0, 0, 0);
        // grace = 300 + 0 + 1 = 301. 400s past => overdue.
        let v = schedule_overdue(&base(
            Some(&sched),
            Some(slot),
            slot + jiff::SignedDuration::from_secs(400),
        ));
        assert!(v.overdue);
        assert_eq!(v.overdue_by_secs, Some(400));
    }

    #[test]
    fn overdue_cron_daily_cadence_step() {
        let sched = Schedule::Cron("0 0 * * *".to_string()); // midnight, 86400s step
        let slot = dt(2026, 1, 1, 0, 0, 0);
        // Just under one day past => not overdue (grace ~= 1 day + 1s).
        let within = schedule_overdue(&base(
            Some(&sched),
            Some(slot),
            slot + jiff::SignedDuration::from_secs(86_000),
        ));
        assert!(
            !within.overdue,
            "daily schedule 86000s late is still within grace"
        );
        // Over a full day + tick => overdue.
        let over = schedule_overdue(&base(
            Some(&sched),
            Some(slot),
            slot + jiff::SignedDuration::from_secs(86_500),
        ));
        assert!(over.overdue);
    }

    #[test]
    fn overdue_cron_weekly_cadence_step() {
        let sched = Schedule::Cron("0 0 * * 0".to_string()); // Sunday midnight
        // 2026-01-04 is a Sunday.
        let slot = dt(2026, 1, 4, 0, 0, 0);
        // 6 days late is still < one weekly step (604800s) => not overdue.
        let within = schedule_overdue(&base(
            Some(&sched),
            Some(slot),
            slot + jiff::SignedDuration::from_secs(6 * 86_400),
        ));
        assert!(!within.overdue, "weekly cadence step must be ~604800s");
        // 8 days late exceeds one weekly step => overdue.
        let over = schedule_overdue(&base(
            Some(&sched),
            Some(slot),
            slot + jiff::SignedDuration::from_secs(8 * 86_400),
        ));
        assert!(over.overdue);
    }

    #[test]
    fn overdue_ac3_exclusions_never_flagged() {
        let sched = Schedule::Interval(Duration::from_secs(300));
        let now = dt(2026, 1, 1, 0, 10, 0);
        // A next_run_at well past grace that WOULD be overdue if active.
        let stale = Some(now - jiff::SignedDuration::from_secs(10_000));
        let b = || base(Some(&sched), stale, now);
        // Sanity: with none of the exclusions it IS overdue.
        assert!(schedule_overdue(&b()).overdue);
        // is_paused (#229).
        assert!(
            !schedule_overdue(&OverdueInputs {
                is_paused: true,
                ..b()
            })
            .overdue
        );
        // auto_paused_at set (#360).
        assert!(
            !schedule_overdue(&OverdueInputs {
                auto_paused_at: Some(now),
                ..b()
            })
            .overdue
        );
        // exhausted_at set (#478/#543).
        assert!(
            !schedule_overdue(&OverdueInputs {
                exhausted_at: Some(now),
                ..b()
            })
            .overdue
        );
        // at_capacity under the tick's DEFERRING config (Skip + catchup): the
        // tick deliberately holds next_run_at in the past — never a wedge.
        assert!(
            !schedule_overdue(&OverdueInputs {
                at_capacity: true,
                overlap_policy: OverlapPolicy::Skip,
                catchup: true,
                ..b()
            })
            .overdue
        );
    }

    #[test]
    fn overdue_manual_and_none_never_flagged() {
        let now = dt(2026, 1, 1, 0, 10, 0);
        let stale = Some(now - jiff::SignedDuration::from_secs(10_000));
        // Manual schedule: no cadence => never overdue.
        assert!(!schedule_overdue(&base(Some(&Schedule::Manual), stale, now)).overdue);
        // Unparseable/absent schedule (None) => never overdue.
        assert!(!schedule_overdue(&base(None, stale, now)).overdue);
    }

    #[test]
    fn overdue_next_run_at_none_never_flagged() {
        let sched = Schedule::Interval(Duration::from_secs(300));
        let now = dt(2026, 1, 1, 0, 10, 0);
        assert!(!schedule_overdue(&base(Some(&sched), None, now)).overdue);
    }

    #[test]
    fn overdue_fleet_of_100_healthy_reports_zero_false_positives() {
        // AC6 companion test: N=100 healthy schedules under varied cadence,
        // jitter, overlap and an at-capacity (backfill/long-running) case must
        // ALL report not-overdue.
        let now = dt(2026, 1, 1, 12, 0, 0);
        let mut flagged = Vec::new();
        for i in 0..100u32 {
            // Vary the cadence across interval and cron shapes.
            let (sched, step_secs): (Schedule, i64) = match i % 4 {
                0 => (Schedule::Interval(Duration::from_secs(300)), 300),
                1 => (Schedule::Interval(Duration::from_secs(3600)), 3600),
                2 => (Schedule::Cron("0 * * * *".to_string()), 3600),
                _ => (Schedule::Cron("*/15 * * * *".to_string()), 900),
            };
            let jitter = Duration::from_secs(u64::from(i % 60)); // 0..59s jitter windows
            // Fresh next_run_at: within [now - 0, now + step] — i.e. either just
            // fired (lag up to jitter+tick) or scheduled slightly ahead. Never
            // more than one cadence past, so grace always absorbs it.
            let lag = i64::from(i % 30); // 0..29s late — well inside grace
            let next_run_at = now - jiff::SignedDuration::from_secs(lag);
            // Every 10th schedule is an overlap=Skip + catchup long-running case
            // at capacity, with next_run_at also held stale — the exact tick
            // retain-at-logical_date deferring scenario. It must still report
            // healthy (the P2-B gated suppression applies for Skip+catchup).
            let at_capacity = i % 10 == 0;
            let next_run_at = if at_capacity {
                now - jiff::SignedDuration::from_secs(step_secs * 5) // deep in the past
            } else {
                next_run_at
            };
            let v = schedule_overdue(&OverdueInputs {
                jitter,
                at_capacity,
                overlap_policy: OverlapPolicy::Skip,
                catchup: at_capacity, // Skip+catchup only for the deferring case
                ..base(Some(&sched), Some(next_run_at), now)
            });
            if v.overdue {
                flagged.push((i, v.overdue_by_secs));
            }
        }
        assert!(
            flagged.is_empty(),
            "healthy fleet must report 0 overdue; false positives: {flagged:?}"
        );
    }

    #[test]
    fn scheduler_tick_interval_reexport_matches_internal() {
        assert_eq!(SCHEDULER_TICK_INTERVAL, DEFAULT_SCHEDULER_TICK_INTERVAL);
    }

    #[test]
    fn overdue_grace_overflow_is_not_overdue() {
        // A pathological interval near the i64 millisecond bound makes a huge
        // `grace = step + jitter + tick`. The predicate must treat it as
        // not-overdue, and a checked add keeps it from a panic.
        let sched = Schedule::Interval(Duration::from_millis(u64::try_from(i64::MAX).unwrap()));
        let now = dt(2026, 1, 1, 0, 0, 0);
        let v = schedule_overdue(&base(
            Some(&sched),
            Some(now - jiff::SignedDuration::from_secs(10_000)),
            now,
        ));
        assert!(
            !v.overdue,
            "an overflowing grace must be treated as not overdue, never a panic"
        );
    }

    // ── Bounded-out from RAW fields (exhausted_at may be NULL) ────

    #[test]
    fn overdue_bounded_out_by_max_runs_with_null_exhausted_at() {
        // The tick would set exhausted_at (runs_started >= max_runs > 0) but its
        // process died first, leaving exhausted_at NULL. The predicate must still
        // treat the schedule as bounded-out (not overdue), mirroring
        // `now_budget_exhausted`.
        let sched = Schedule::Interval(Duration::from_secs(300));
        let now = dt(2026, 1, 1, 0, 10, 0);
        let stale = Some(now - jiff::SignedDuration::from_secs(10_000));
        let v = schedule_overdue(&OverdueInputs {
            max_runs: Some(5),
            runs_started: 5, // budget spent
            exhausted_at: None,
            ..base(Some(&sched), stale, now)
        });
        assert!(
            !v.overdue,
            "budget-exhausted (runs_started >= max_runs) must not be overdue even with NULL exhausted_at"
        );
        // max_runs = 0 is treated as unlimited by the tick (max > 0 guard), so a
        // stale slot IS a genuine miss.
        let unlimited = schedule_overdue(&OverdueInputs {
            max_runs: Some(0),
            runs_started: 5,
            ..base(Some(&sched), stale, now)
        });
        assert!(
            unlimited.overdue,
            "max_runs = 0 is unlimited (tick's `max > 0` guard); a stale slot is overdue"
        );
    }

    #[test]
    fn overdue_bounded_out_by_end_at_with_null_exhausted_at() {
        // next_run_at >= end_at: no legal slot left, bounded-out (mirrors
        // `end_at_now_exhausted`), even with exhausted_at NULL.
        let sched = Schedule::Interval(Duration::from_secs(300));
        let now = dt(2026, 1, 1, 0, 10, 0);
        let next = now - jiff::SignedDuration::from_secs(10_000);
        let v = schedule_overdue(&OverdueInputs {
            end_at: Some(next), // next_run_at == end_at (>= end)
            exhausted_at: None,
            ..base(Some(&sched), Some(next), now)
        });
        assert!(
            !v.overdue,
            "next_run_at >= end_at is bounded-out (no legal slot left) with NULL exhausted_at"
        );
    }

    #[test]
    fn overdue_legal_missed_slot_before_end_at_is_flagged() {
        // Converse: next_run_at < end_at is a GENUINE missed slot — the end_at
        // field must not mask it.
        let sched = Schedule::Interval(Duration::from_secs(300));
        let now = dt(2026, 1, 1, 0, 10, 0);
        let next = now - jiff::SignedDuration::from_secs(10_000);
        let v = schedule_overdue(&OverdueInputs {
            end_at: Some(now + jiff::SignedDuration::from_secs(100_000)), // far future
            exhausted_at: None,
            ..base(Some(&sched), Some(next), now)
        });
        assert!(
            v.overdue,
            "a stale slot with next_run_at < end_at is a legal missed slot => overdue"
        );
    }

    // ── at_capacity suppression gated to the tick's deferring config ─

    #[test]
    fn overdue_at_capacity_skip_catchup_is_suppressed() {
        // The one deferring config the tick retains next_run_at under: Skip +
        // catchup + at capacity. Must be suppressed (the guard's whole reason).
        let sched = Schedule::Interval(Duration::from_secs(300));
        let now = dt(2026, 1, 1, 0, 10, 0);
        let stale = Some(now - jiff::SignedDuration::from_secs(10_000));
        let v = schedule_overdue(&OverdueInputs {
            at_capacity: true,
            overlap_policy: OverlapPolicy::Skip,
            catchup: true,
            ..base(Some(&sched), stale, now)
        });
        assert!(
            !v.overdue,
            "Skip + catchup + at_capacity is the tick's deferring config; must be suppressed"
        );
    }

    #[test]
    fn overdue_at_capacity_non_deferring_policies_are_flagged() {
        // Every NON-deferring config advances next_run_at, so a stale slot while
        // at capacity is a GENUINE stall the gauge must flag.
        let sched = Schedule::Interval(Duration::from_secs(300));
        let now = dt(2026, 1, 1, 0, 10, 0);
        let stale = Some(now - jiff::SignedDuration::from_secs(10_000));
        // (policy, catchup) combos that do NOT retain next_run_at:
        let non_deferring = [
            (OverlapPolicy::Skip, false),       // non-catchup Skip advances
            (OverlapPolicy::CancelOther, true), // cancel + proceed
            (OverlapPolicy::CancelOther, false),
            (OverlapPolicy::TerminateOther, true), // terminate + proceed
            (OverlapPolicy::TerminateOther, false),
            (OverlapPolicy::BufferOne, true), // buffer + advance
            (OverlapPolicy::BufferOne, false),
            (OverlapPolicy::BufferAll, true),
            (OverlapPolicy::BufferAll, false),
            (OverlapPolicy::AllowAll, true), // proceed past the cap
            (OverlapPolicy::AllowAll, false),
        ];
        for (policy, catchup) in non_deferring {
            let v = schedule_overdue(&OverdueInputs {
                at_capacity: true,
                overlap_policy: policy,
                catchup,
                ..base(Some(&sched), stale, now)
            });
            assert!(
                v.overdue,
                "non-deferring config {policy:?} (catchup={catchup}) at capacity with a stale \
                 next_run_at is a genuine stall and must be flagged"
            );
        }
    }

    // ── Per-writable-shard schedule targeting (issue #796, AC4) ───────────

    #[test]
    fn schedule_targets_shard_single_shard_is_identical_flag_on_or_off() {
        // On a single-shard deployment the flag must not change anything:
        // the schedule targets shard 0 whether or not it opts in.
        let router = ShardRouter::single();
        let shard0 = ShardId::new(0);
        let plain = WorkflowSchedule::new("nightly", Schedule::Interval(Duration::from_secs(60)));
        let canary = WorkflowSchedule::new(
            "__harvest_canary_probe__default",
            Schedule::Interval(Duration::from_secs(30)),
        )
        .with_all_writable_shards();
        assert!(schedule_targets_shard(&plain, &router, shard0));
        assert!(schedule_targets_shard(&canary, &router, shard0));
    }

    #[test]
    fn schedule_targets_shard_flag_off_pins_to_default_shard_only() {
        // Two writable shards; a non-DAG schedule without the flag lands ONLY
        // on the default shard (byte-identical to the pre-#796 gate).
        let s0 = ShardId::new(0);
        let s1 = ShardId::new(1);
        let router = ShardRouter::new(vec![s0, s1], vec![s0, s1], s0);
        let plain = WorkflowSchedule::new("nightly", Schedule::Interval(Duration::from_secs(60)));
        assert!(schedule_targets_shard(&plain, &router, s0));
        assert!(!schedule_targets_shard(&plain, &router, s1));
    }

    #[test]
    fn schedule_targets_shard_flag_on_covers_every_writable_shard() {
        // With the flag, the schedule is registered on EVERY writable shard so
        // a single dead shard surfaces as a failing probe for that shard.
        let s0 = ShardId::new(0);
        let s1 = ShardId::new(1);
        let s2 = ShardId::new(2);
        // s2 is readable but NOT writable — the flag targets writable only.
        let router = ShardRouter::new(vec![s0, s1, s2], vec![s0, s1], s0);
        let canary = WorkflowSchedule::new(
            "__harvest_canary_probe__default",
            Schedule::Interval(Duration::from_secs(30)),
        )
        .with_all_writable_shards();
        assert!(schedule_targets_shard(&canary, &router, s0));
        assert!(schedule_targets_shard(&canary, &router, s1));
        assert!(
            !schedule_targets_shard(&canary, &router, s2),
            "a read-only shard is not a fire target"
        );
    }

    // ── Shards on one pool (issue #2405) ──────────────────────────────────

    fn dag_schedule(name: &str) -> WorkflowSchedule {
        let mut ws = WorkflowSchedule::new(name, Schedule::Interval(Duration::from_secs(60)));
        ws.dag_name = Some(name.to_string());
        ws
    }

    #[test]
    fn pool_peer_owns_finds_an_owner_on_the_same_pool() {
        let (s0, s1) = (ShardId::new(0), ShardId::new(1));
        let router = ShardRouter::new(vec![s0, s1], vec![s0], s0);
        let ws = dag_schedule("nightly");
        assert!(pool_peer_owns(&ws, &router, &[s0]), "s0 owns the DAG");
        assert!(!pool_peer_owns(&ws, &router, &[s1]), "s1 does not own it");
    }

    #[test]
    fn pool_peer_owns_is_false_with_no_peers() {
        let s0 = ShardId::new(0);
        let router = ShardRouter::new(vec![s0], vec![s0], s0);
        assert!(!pool_peer_owns(&dag_schedule("nightly"), &router, &[]));
    }

    #[test]
    fn pool_peer_owns_covers_a_schedule_on_every_writable_shard() {
        let (s0, s1, s2) = (ShardId::new(0), ShardId::new(1), ShardId::new(2));
        let router = ShardRouter::new(vec![s0, s1, s2], vec![s0, s1], s0);
        let ws = dag_schedule("probe").with_all_writable_shards();
        assert!(pool_peer_owns(&ws, &router, &[s1]), "s1 is writable");
        assert!(!pool_peer_owns(&ws, &router, &[s2]), "s2 is read-only");
    }

    #[test]
    fn pool_peers_lists_only_the_other_shards_on_the_pool() {
        let (s0, s1, s2) = (ShardId::new(0), ShardId::new(1), ShardId::new(2));
        let pool = ShardedDbPool::from_dsns(
            [
                (s0, "postgres://unused/a".to_string()),
                (s1, "postgres://unused/a".to_string()),
                (s2, "postgres://unused/b".to_string()),
            ],
            s0,
            1,
        )
        .expect("a pool builds without a connection");
        assert_eq!(pool_peers(&pool, s0), vec![s1]);
        assert_eq!(pool_peers(&pool, s1), vec![s0]);
        assert!(pool_peers(&pool, s2).is_empty(), "s2 has its own pool");
    }

    #[test]
    fn peer_owned_dags_lists_only_the_dags_that_a_peer_owns() {
        let (s0, s1) = (ShardId::new(0), ShardId::new(1));
        let router = ShardRouter::new(vec![s0, s1], vec![s0], s0);
        let schedules = vec![
            dag_schedule("nightly"),
            WorkflowSchedule::new("report", Schedule::Interval(Duration::from_secs(60))),
        ];
        let none = DagCatalog::new();
        let on_s1 = peer_owned_dags(&schedules, &none, &router, s1, &[s0]);
        assert_eq!(on_s1, BTreeSet::from(["nightly".to_string()]));
        assert!(peer_owned_dags(&schedules, &none, &router, s0, &[s1]).is_empty());
        assert!(peer_owned_dags(&schedules, &none, &router, s1, &[]).is_empty());
    }

    #[test]
    fn peer_owned_dags_reads_a_catalog_dag_with_no_schedule() {
        let (s0, s1) = (ShardId::new(0), ShardId::new(1));
        let router = ShardRouter::new(vec![s0, s1], vec![s0], s0);
        let mut dags = DagCatalog::new();
        dags.insert("manual".to_string(), dag_with_schedule("manual", None));
        let on_s1 = peer_owned_dags(&[], &dags, &router, s1, &[s0]);
        assert_eq!(on_s1, BTreeSet::from(["manual".to_string()]));
        assert!(peer_owned_dags(&[], &dags, &router, s0, &[s1]).is_empty());
    }

    #[test]
    fn fired_by_a_peer_skips_only_a_peer_dag() {
        let peer_dags = BTreeSet::from(["nightly".to_string()]);
        assert!(fired_by_a_peer(Some(&"nightly".to_string()), &peer_dags));
        assert!(!fired_by_a_peer(Some(&"weekly".to_string()), &peer_dags));
        assert!(!fired_by_a_peer(None, &peer_dags));
    }

    #[test]
    fn scheduled_fire_encodes_shard_selects_dag_and_canary() {
        // DAGs already encode their shard; a canary must too (so each writable
        // shard's fire lands an execution ON that shard, AC4). An ordinary
        // non-DAG schedule keeps the UNENCODED (default-shard) exec id.
        assert!(scheduled_fire_encodes_shard("any_dag", true));
        assert!(scheduled_fire_encodes_shard(
            "__harvest_canary_probe__default",
            false
        ));
        assert!(scheduled_fire_encodes_shard(
            crate::canary::CANARY_WORKFLOW_NAME_PREFIX,
            false
        ));
        assert!(!scheduled_fire_encodes_shard("nightly_report", false));
    }

    /// **AC4 anti-drift guard (issue #961).** Both scheduled-fire paths must
    /// mint their `ExecutionId` through the shared [`scheduled_fire_exec_id`]
    /// decision. A pure-function test on that helper cannot catch a *call site*
    /// that regresses to an inline `ExecutionId::new*`. That is how the two
    /// drifted before. So this reads the two function bodies and asserts the
    /// shared call is the only way either mints an id.
    ///
    /// Source-level guard in the same house style as the dashboard/alert doc
    /// gates, which likewise parse repository files at test time.
    #[test]
    fn both_scheduled_fire_paths_mint_ids_through_the_shared_decision() {
        fn body_of<'a>(source: &'a str, signature: &str) -> &'a str {
            let start = source
                .find(signature)
                .unwrap_or_else(|| panic!("`{signature}` must exist in scheduler.rs"));
            let rest = &source[start..];
            let end = rest
                .find("\n}\n")
                .unwrap_or_else(|| panic!("`{signature}` must have a closing brace"));
            &rest[..end]
        }

        fn check(source: &str) {
            // Normalize line endings first. A Windows checkout
            // (`core.autocrlf`) hands this file over with `\r\n`. The bare
            // `\n}\n` brace probe then finds nothing and the guard panics. Same
            // convention as `sqlite_feasibility_docs.rs`.
            let normalized = source.replace('\r', "");
            let source = normalized.as_str();

            for signature in [
                "async fn tick_one_workflow_schedule(",
                "async fn drain_claimed_buffered_schedule(",
            ] {
                let body = body_of(source, signature);
                assert!(
                    body.contains("scheduled_fire_exec_id("),
                    "`{signature}` must mint its fire's ExecutionId through the \
                     shared scheduled_fire_exec_id decision (issue #961 AC4)",
                );
                assert!(
                    !body.contains("ExecutionId::new"),
                    "`{signature}` mints an ExecutionId inline — the two fire \
                     paths must share scheduled_fire_exec_id or they drift, \
                     silently un-pinning a canary/DAG fire from its home shard \
                     (issue #961 AC4)",
                );
            }
        }

        let raw = include_str!("scheduler.rs");
        check(raw);

        // Run the identical guard over a CRLF copy of the same source. A
        // Windows checkout hands `include_str!` this shape. Without the
        // normalization above, this fails on *every* platform, not only on the
        // Windows CI leg. That leg is how this guard first broke.
        check(&raw.replace("\r\n", "\n").replace('\n', "\r\n"));
    }

    /// AC4 (issue #961): the buffered-overlap drain and the main dispatch path
    /// must mint the fire's `ExecutionId` through **one** shared decision, or
    /// they drift.
    ///
    /// They had: `drain_buffered_schedule_runs` gated on
    /// `schedule.dag_name.is_some()` while the main path used
    /// [`scheduled_fire_encodes_shard`]. A **canary** schedule is a non-DAG
    /// whose fire must land ON its own shard, so a write-blocked shard
    /// surfaces as a failing probe. It drained a buffered slot onto the
    /// *default* shard instead. That silently un-pinned the very signal the
    /// shard-coverage check relies on.
    ///
    /// That drift is not reachable *today*. The built-in canary is registered
    /// with `OverlapPolicy::Skip`, and the drain only visits rows with a
    /// non-empty `buffered_runs`, which `Skip` never produces. It becomes live
    /// once an operator `PATCH`es the canary schedule's overlap policy
    /// (issue #771). So the two sites now share [`scheduled_fire_exec_id`] and
    /// cannot diverge. For DAG and ordinary schedules the change is a strict
    /// no-op.
    #[test]
    fn scheduled_fire_exec_id_encodes_shard_for_dag_and_canary() {
        let shard = crate::types::ShardId::new(2);
        assert_eq!(
            scheduled_fire_exec_id("any_dag", true, shard).shard(),
            shard,
            "a DAG fire must land on its home shard",
        );
        assert_eq!(
            scheduled_fire_exec_id("__harvest_canary_probe__default", false, shard).shard(),
            shard,
            "a canary fire must land on the shard it probes, DAG or not",
        );
        assert_eq!(
            scheduled_fire_exec_id("nightly_report", false, shard).shard(),
            crate::types::ShardId::UNENCODED,
            "an ordinary schedule keeps the pre-#796 UNENCODED (default-shard) id",
        );
    }

    // ── Schedule-registration reconciler (issue #1157) ──────────────────────
    //
    // Pure (no-DB) coverage for the three decision cores the reconciler fix
    // introduces:
    //
    // * `classify_workflow_name_holder` — defect 1/1b: which row legitimately
    //   owns a `workflow_name`, and what to do about a row that does not.
    // * `registration_backoff_delay` / `ScheduleRegistrationBackoff` —
    //   defect 2: per-schedule capped exponential backoff.
    // * `workflow_schedule_row_is_converged` — defect 3: skip the write when
    //   the resolved row already matches the desired state.

    #[test]
    fn holder_classification_truth_table() {
        use WorkflowNameHolder as H;

        // No other row holds the name: nothing to reconcile.
        assert_eq!(
            classify_workflow_name_holder("my_dag", "my_dag", NameHolder::Absent),
            H::Vacant
        );

        // A legacy workflow-only row (dag_name IS NULL) is the pre-existing
        // upgrade shape: merge/adopt, exactly as before this fix.
        assert_eq!(
            classify_workflow_name_holder("my_dag", "my_dag", NameHolder::Unowned),
            H::WorkflowOnly
        );

        // THE ISSUE #1157 SHAPE: a row whose dag_name is non-NULL and differs
        // from the workflow_name it holds. `DagInfo::as_workflow_schedule`
        // always sets workflow_name == dag_name. No registration path reaches
        // this row, so it is corrupt and must release the name it squats.
        assert_eq!(
            classify_workflow_name_holder(
                "my_dag",
                "my_dag",
                NameHolder::OwnedBy("some_other_dag")
            ),
            H::Squatter
        );

        // A CONSISTENT row owned by another DAG is not corrupt: refuse to write
        // rather than flap the name between them.
        //
        // Note this arm is DEFENSIVE — it is unreachable in practice. It needs
        // a foreign holder whose `dag_name` equals the registering name. But
        // `harvest_schedules.dag_name` is UNIQUE, and the caller resolves "the
        // holder is our own dag row" by id first. So the only row that could
        // carry it is already excluded. The arm keeps the classifier total if
        // that constraint is ever relaxed.
        assert_eq!(
            classify_workflow_name_holder("shared", "shared", NameHolder::OwnedBy("shared")),
            H::Conflict
        );

        // A registrant that does NOT own the name by right of its own dag_name
        // still merges the legacy workflow-only shape. That path predates
        // #1157 and is keyed on the holder, not on the registrant...
        assert_eq!(
            classify_workflow_name_holder("my_dag", "other_name", NameHolder::Unowned),
            H::WorkflowOnly
        );
        // ...but it never STRIPS a foreign holder on the strength of a claim it
        // does not have. That is reported as a named collision instead.
        assert_eq!(
            classify_workflow_name_holder("my_dag", "other_name", NameHolder::OwnedBy("third_dag")),
            H::Conflict
        );
    }

    /// A decoupled registration reconciles its own row, and never steals.
    ///
    /// `WorkflowSchedule` exposes `dag_name` and `workflow_name` as independent
    /// public fields. `validate_workflow_schedules` has never required them to
    /// agree. So an upgrading deployment can legitimately hold rows where they
    /// differ. A refusal of every such registration strands them. Their cadence
    /// is never reconciled again, and a row parked by
    /// [`WorkflowNameHolder::Squatter`] never re-stamps its own name.
    ///
    /// The distinguisher is not "do the two names differ". It is **"does the
    /// registrant own this `workflow_name` by right of its own DAG name?"**
    /// Only a registrant whose `dag_name == workflow_name` may strip a foreign
    /// holder. That is exactly issue #1157's repro, and nothing else. A
    /// decoupled registrant reconciles a free name: in practice its own row,
    /// excluded by id before classification. It reports a foreign holder as a
    /// named [`WorkflowNameHolder::Conflict`] instead of stealing from it.
    #[test]
    fn a_decoupled_registration_reconciles_its_own_row_and_never_steals() {
        // Free name (its own row was excluded by id): reconcile in place.
        assert_eq!(
            classify_workflow_name_holder("my_dag", "other_name", NameHolder::Absent),
            WorkflowNameHolder::Vacant,
            "a legacy decoupled row must still be able to reconcile its own cadence"
        );

        // A foreign holder is a named collision to report, never a row to strip.
        // The registrant has no claim on this name by right of its own DAG name.
        assert_eq!(
            classify_workflow_name_holder("my_dag", "other_name", NameHolder::OwnedBy("third_dag")),
            WorkflowNameHolder::Conflict,
            "a decoupled registrant must not strip another row's workflow_name"
        );

        // ...while the #1157 repair is untouched: a registrant that owns the
        // name by right of its own dag_name still releases a squatter.
        assert_eq!(
            classify_workflow_name_holder(
                "my_dag",
                "my_dag",
                NameHolder::OwnedBy("some_other_dag")
            ),
            WorkflowNameHolder::Squatter,
            "issue #1157's reported repro must still repair"
        );

        // The consistent case is untouched: still the plain happy path.
        assert_eq!(
            classify_workflow_name_holder("my_dag", "my_dag", NameHolder::Absent),
            WorkflowNameHolder::Vacant
        );
    }

    #[test]
    fn registration_backoff_delay_grows_and_caps() {
        // First failure waits the base delay; each subsequent failure doubles.
        assert_eq!(registration_backoff_delay(1), REGISTRATION_BACKOFF_BASE);
        assert_eq!(registration_backoff_delay(2), REGISTRATION_BACKOFF_BASE * 2);
        assert_eq!(registration_backoff_delay(3), REGISTRATION_BACKOFF_BASE * 4);
        // Saturates at the cap rather than overflowing.
        assert_eq!(registration_backoff_delay(1_000), REGISTRATION_BACKOFF_CAP);
        assert_eq!(
            registration_backoff_delay(u32::MAX),
            REGISTRATION_BACKOFF_CAP
        );
        // A zero-failure key is not backed off at all.
        assert_eq!(registration_backoff_delay(0), Duration::ZERO);
    }

    #[test]
    fn backoff_suppresses_retries_until_the_delay_elapses() {
        let t0 = Timestamp::now();
        let backoff = ScheduleRegistrationBackoff::new();

        // A never-failed key always attempts.
        assert!(backoff.should_attempt("my_dag", t0));

        backoff.record_failure("my_dag", t0);
        // Immediately after a failure the schedule is suppressed — this is
        // what stops the 1 Hz re-issue of an identical failing write.
        assert!(!backoff.should_attempt("my_dag", t0));
        assert!(!backoff.should_attempt("my_dag", t0 + jiff::SignedDuration::from_millis(500)));
        // Once the delay elapses the schedule is retried.
        let base = jiff::SignedDuration::try_from(REGISTRATION_BACKOFF_BASE).unwrap();
        assert!(backoff.should_attempt("my_dag", t0 + base));
    }

    #[test]
    fn backoff_is_per_schedule_and_clears_on_success() {
        let t0 = Timestamp::now();
        let backoff = ScheduleRegistrationBackoff::new();

        backoff.record_failure("broken_dag", t0);
        // Defect 2: one unconvergeable schedule must not suppress its peers.
        assert!(!backoff.should_attempt("broken_dag", t0));
        assert!(backoff.should_attempt("healthy_dag", t0));

        // A success clears the penalty immediately so an operator repair is
        // picked up on the very next tick, not after the cap.
        backoff.record_success("broken_dag");
        assert!(backoff.should_attempt("broken_dag", t0));
    }

    #[test]
    fn backoff_escalates_on_repeated_failures() {
        let t0 = Timestamp::now();
        let backoff = ScheduleRegistrationBackoff::new();
        let base = jiff::SignedDuration::try_from(REGISTRATION_BACKOFF_BASE).unwrap();

        backoff.record_failure("k", t0);
        // Second failure recorded after the first delay elapsed: the next wait
        // is twice as long. A permanently broken schedule then quiesces. It does
        // not re-issue the identical write every tick forever.
        let t1 = t0 + base;
        backoff.record_failure("k", t1);
        assert!(!backoff.should_attempt("k", t1 + base));
        assert!(backoff.should_attempt("k", t1 + base * 2));
    }

    /// A converged (existing, desired) pair built from one `WorkflowSchedule`.
    fn converged_pair() -> (HarvestSchedule, WorkflowSchedule) {
        let mut ws = WorkflowSchedule::new(
            "nightly_report",
            Schedule::Interval(Duration::from_secs(60)),
        );
        ws.queue_name = "reports".to_string();
        let mut row = merge_base_row();
        row.workflow_name = Some("nightly_report".to_string());
        row.dag_name = None;
        row.schedule_expr = schedule_expr(Some(&ws.schedule));
        row.timezone = ws.schedule.timezone_str().to_string();
        row.catchup = ws.catchup;
        row.max_active_runs = i32::try_from(ws.max_active_runs).unwrap();
        row.workflow_input = Some(ws.input.clone());
        row.queue_name = Some(ws.queue_name.clone());
        row.jitter_secs = i64::try_from(ws.jitter.as_secs()).unwrap();
        row.overlap_policy = ws.overlap_policy.as_str().to_string();
        row.buffer_all_max = i32::try_from(ws.buffer_all_max).unwrap();
        row.buffered_runs = serde_json::json!([]);
        row.calendar_name = None;
        row.skip_policy = ws.skip_policy.as_str().to_string();
        row.consecutive_failure_limit = None;
        row.end_at = None;
        row.max_runs = None;
        row.catchup_policy = None;
        row.catchup_window_secs = None;
        row.retry_policy = None;
        row.next_run_at = Some(Timestamp::now() + jiff::SignedDuration::from_secs(60));
        row.exhausted_at = None;
        (row, ws)
    }

    #[test]
    fn a_converged_row_needs_no_write() {
        let (row, ws) = converged_pair();
        let now = Timestamp::now();
        // Defect 3: this is the fast path that removes ~2M no-op UPDATEs/day
        // on a healthy deployment.
        assert!(workflow_schedule_row_is_converged(&row, &ws, now));
    }

    /// A single-column drift injector for `every_written_column_is_compared`.
    type Mutator = fn(&mut HarvestSchedule);

    #[test]
    fn every_written_column_is_compared() {
        // The danger of the defect-3 fast path is the FALSE POSITIVE: a row
        // that has drifted but is reported converged would never be repaired
        // again. Mutate each column the registration UPDATE writes and assert
        // convergence flips to false. This catches a column added to the
        // changeset but not to the comparison.
        let now = Timestamp::now();
        let mutators: Vec<(&str, Mutator)> = vec![
            ("schedule_expr", |r| {
                r.schedule_expr = Some("interval:999".to_string());
            }),
            ("timezone", |r| r.timezone = "America/New_York".to_string()),
            ("catchup", |r| r.catchup = !r.catchup),
            ("max_active_runs", |r| r.max_active_runs += 1),
            // `dag_name` is covered by its own two tests below: the changeset
            // writes `ws.dag_name.or(existing.dag_name)`, so its drift
            // semantics differ between workflow-only and DAG-backed schedules.
            ("workflow_name", |r| {
                r.workflow_name = Some("someone_else".to_string());
            }),
            ("workflow_input", |r| {
                r.workflow_input = Some(serde_json::json!({"drift": true}));
            }),
            ("queue_name", |r| r.queue_name = Some("other".to_string())),
            ("next_run_at", |r| r.next_run_at = None),
            ("jitter_secs", |r| r.jitter_secs += 7),
            ("overlap_policy", |r| {
                r.overlap_policy = OverlapPolicy::BufferAll.as_str().to_string();
            }),
            ("buffer_all_max", |r| r.buffer_all_max += 1),
            ("buffered_runs", |r| {
                r.buffered_runs = serde_json::json!(["2026-01-01T00:00:00Z"]);
            }),
            ("calendar_name", |r| {
                r.calendar_name = Some("us_holidays".to_string());
            }),
            ("skip_policy", |r| {
                r.skip_policy = crate::policy::SkipPolicy::RunNextBusinessDay
                    .as_str()
                    .to_string();
            }),
            ("consecutive_failure_limit", |r| {
                r.consecutive_failure_limit = Some(3);
            }),
            ("end_at", |r| r.end_at = Some(Timestamp::now())),
            ("max_runs", |r| r.max_runs = Some(5)),
            ("catchup_policy", |r| {
                r.catchup_policy = Some("window".to_string());
            }),
            ("catchup_window_secs", |r| r.catchup_window_secs = Some(60)),
            ("retry_policy", |r| {
                r.retry_policy = Some(serde_json::json!({"max_attempts": 3}));
            }),
            // Not a changeset column, but the registration pass also performs
            // exhaustion reconciliation (#478) after the UPDATE. A row that
            // still needs that reconciliation is NOT converged.
            ("exhausted_at", |r| r.exhausted_at = Some(Timestamp::now())),
            // Likewise #360's auto-pause clear: the registration UPDATE NULLs
            // `auto_paused_at` when the failure limit is disabled (which
            // `converged_pair` leaves it as). This is the one write that lives
            // outside the changeset AND does not bump `updated_at`. A
            // changeset-shaped comparison misses it entirely. A row left
            // auto-paused then stays silently disabled forever.
            ("auto_paused_at", |r| {
                r.auto_paused_at = Some(Timestamp::now());
            }),
        ];

        for (column, mutate) in mutators {
            let (mut row, ws) = converged_pair();
            mutate(&mut row);
            assert!(
                !workflow_schedule_row_is_converged(&row, &ws, now),
                "drift in `{column}` must force a repairing write, otherwise the \
                 row can never be reconciled again"
            );
        }
    }

    #[test]
    fn dag_name_drift_is_absorbed_for_a_workflow_only_schedule() {
        // The registration changeset writes `ws.dag_name.or(existing.dag_name)`.
        // So a workflow-only schedule deliberately PRESERVES a dag_name already
        // on the row. That is how a unified DAG row keeps its identity when the
        // workflow-schedule pass reconciles it. The update writes the same
        // value back, so the row is converged, not a missed repair.
        let (mut row, ws) = converged_pair();
        assert!(ws.dag_name.is_none());
        row.dag_name = Some("adopted".to_string());
        assert!(workflow_schedule_row_is_converged(
            &row,
            &ws,
            Timestamp::now()
        ));
    }

    #[test]
    fn dag_name_drift_forces_a_write_for_a_dag_backed_schedule() {
        // A DAG-backed schedule DOES assert its own dag_name, so drift there
        // must be repaired.
        let (mut row, mut ws) = converged_pair();
        ws.dag_name = Some("nightly_report".to_string());
        row.dag_name = Some("nightly_report".to_string());
        assert!(workflow_schedule_row_is_converged(
            &row,
            &ws,
            Timestamp::now()
        ));

        row.dag_name = Some("someone_elses_dag".to_string());
        assert!(!workflow_schedule_row_is_converged(
            &row,
            &ws,
            Timestamp::now()
        ));
    }

    #[test]
    fn updated_at_alone_never_forces_a_write() {
        // `updated_at` is bumped by the write itself; comparing it would make
        // convergence impossible and reinstate the 1 Hz storm.
        let (mut row, ws) = converged_pair();
        row.updated_at = Timestamp::now() - crate::time::days(30);
        assert!(workflow_schedule_row_is_converged(
            &row,
            &ws,
            Timestamp::now()
        ));
    }

    #[test]
    fn pause_state_is_not_a_convergence_input() {
        // `is_paused` is operator-managed and deliberately excluded from the
        // registration changeset; a paused schedule must stay converged so
        // registration does not fight pause/resume.
        let (mut row, ws) = converged_pair();
        row.is_paused = true;
        row.paused_at = Some(Timestamp::now());
        row.paused_by = Some("operator".to_string());
        assert!(workflow_schedule_row_is_converged(
            &row,
            &ws,
            Timestamp::now()
        ));
    }

    /// A `Manual` schedule's `next_run_at` is permanently NULL. With a bare
    /// `is_none()` guard it can *never* converge. It rewrites on every 1 Hz
    /// tick forever, the storm that defect 3 ends.
    #[test]
    fn a_manual_schedule_converges_despite_a_null_next_run_at() {
        // Start from the known-converged fixture and change only the cadence,
        // so the assertion isolates the `next_run_at` rule.
        let (mut row, mut ws) = converged_pair();
        ws.schedule = Schedule::Manual;
        row.schedule_expr = schedule_expr(Some(&Schedule::Manual));
        // The registration UPDATE would write `None.or_else(|| None)` == None.
        row.next_run_at = None;

        assert!(
            workflow_schedule_row_is_converged(&row, &ws, Timestamp::now()),
            "a manual schedule with a NULL next_run_at is already what the write \
             would produce; reporting it un-converged reinstates the 1 Hz storm"
        );
    }

    /// The inverse: a *real* cadence whose `next_run_at` is genuinely missing
    /// must still be repaired. This is what keeps the fix above from becoming a
    /// false positive.
    #[test]
    fn a_scheduled_row_with_a_null_next_run_at_is_still_repaired() {
        let (mut row, ws) = converged_pair();
        row.next_run_at = None;
        assert!(
            !workflow_schedule_row_is_converged(&row, &ws, Timestamp::now()),
            "an interval schedule CAN compute a next_run_at, so a NULL column is drift"
        );
    }

    /// A `RegisteredDag` with everything `dag_schedule_row_is_converged` reads.
    fn dag_with_schedule(name: &str, schedule: Option<Schedule>) -> RegisteredDag {
        RegisteredDag {
            name: name.to_string(),
            module: "tests".to_string(),
            schedule,
            catchup: false,
            max_active_runs: 1,
            default_queue: None,
            is_unified: true,
            definition: crate::dag::DagBuilder::new()
                .build()
                .expect("an empty DAG is a valid graph"),
            jitter: Duration::ZERO,
            overlap_policy: OverlapPolicy::Skip,
            buffer_all_max: 0,
            owner: None,
            runbook_url: None,
            severity: None,
        }
    }

    /// A converged (row, dag) pair for the classic-DAG registration path.
    fn converged_dag_pair() -> (HarvestSchedule, RegisteredDag) {
        let dag = dag_with_schedule(
            "nightly_dag",
            Some(Schedule::Interval(Duration::from_secs(60))),
        );
        let mut row = merge_base_row();
        row.dag_name = Some("nightly_dag".to_string());
        row.schedule_expr = schedule_expr(dag.schedule.as_ref());
        row.timezone = "UTC".to_string();
        row.catchup = false;
        row.catchup_policy = None;
        row.catchup_window_secs = None;
        row.max_active_runs = 1;
        row.jitter_secs = 0;
        row.overlap_policy = OverlapPolicy::Skip.as_str().to_string();
        row.buffer_all_max = 0;
        row.buffered_runs = serde_json::json!([]);
        row.next_run_at = Some(Timestamp::now() + jiff::SignedDuration::from_secs(60));
        (row, dag)
    }

    #[test]
    fn a_converged_dag_row_needs_no_write() {
        let (row, dag) = converged_dag_pair();
        assert!(dag_schedule_row_is_converged(&row, &dag, Timestamp::now()));
    }

    /// The DAG-side twin of `every_written_column_is_compared`. The classic-DAG
    /// upsert has its own, smaller changeset with the identical false-positive
    /// hazard. It needs its own drift injector. Otherwise nothing guards a
    /// column added to `upsert_schedule`.
    #[test]
    fn every_dag_written_column_is_compared() {
        let mutators: Vec<(&str, Mutator)> = vec![
            ("schedule_expr", |r| {
                r.schedule_expr = Some("interval:999".to_string());
            }),
            ("timezone", |r| r.timezone = "America/New_York".to_string()),
            ("catchup", |r| r.catchup = !r.catchup),
            ("catchup_policy", |r| {
                r.catchup_policy = Some("window".to_string());
            }),
            ("catchup_window_secs", |r| r.catchup_window_secs = Some(60)),
            ("max_active_runs", |r| r.max_active_runs += 1),
            ("dag_name", |r| r.dag_name = Some("other_dag".to_string())),
            ("next_run_at", |r| r.next_run_at = None),
            ("jitter_secs", |r| r.jitter_secs += 7),
            ("overlap_policy", |r| {
                r.overlap_policy = OverlapPolicy::BufferAll.as_str().to_string();
            }),
            ("buffer_all_max", |r| r.buffer_all_max += 1),
            ("buffered_runs", |r| {
                r.buffered_runs = serde_json::json!(["2026-01-01T00:00:00Z"]);
            }),
        ];

        for (column, mutate) in mutators {
            let (mut row, dag) = converged_dag_pair();
            mutate(&mut row);
            assert!(
                !dag_schedule_row_is_converged(&row, &dag, Timestamp::now()),
                "drift in `{column}` must force a write, otherwise the classic-DAG \
                 fast path silently suppresses reconciliation of that column forever"
            );
        }
    }

    /// An *unscheduled* DAG (`schedule: None`) also has a permanently-NULL
    /// `next_run_at`, and `register_schedules_for_shard` iterates every DAG in
    /// the catalog. Trigger-only DAGs are often most of a catalog, so an
    /// `is_none()` guard here would leave the bulk of the cited write volume
    /// untouched.
    #[test]
    fn an_unscheduled_dag_converges_despite_a_null_next_run_at() {
        // Start from the known-converged DAG fixture and drop only the cadence.
        let (mut row, mut dag) = converged_dag_pair();
        dag.schedule = None;
        row.schedule_expr = None;
        row.next_run_at = None;

        assert!(
            dag_schedule_row_is_converged(&row, &dag, Timestamp::now()),
            "a trigger-only DAG needs no write; rewriting it every tick is the storm"
        );
    }

    /// A lock-skip must be neither a success nor a failure. A recorded success
    /// clears the penalty. On a multi-process fleet a broken schedule then
    /// alternates lose-lock (reset) / win-lock (fail, count = 1). It never
    /// escalates, and the storm persists at ~full rate.
    #[test]
    fn a_lock_skip_preserves_the_accumulated_backoff() {
        let t0 = Timestamp::now();
        let backoff = ScheduleRegistrationBackoff::new();
        let shard = ShardId::new(0);
        let key = registration_backoff_key("dag", "broken", shard);

        record_registration_outcome(
            &backoff,
            &key,
            "dag",
            "broken",
            shard,
            Err(HarvestError::Config("boom".to_string())),
            t0,
        );
        assert_eq!(backoff.failure_count(&key), 1);

        // A peer held the lock: nothing was attempted, so nothing changes.
        record_registration_outcome(
            &backoff,
            &key,
            "dag",
            "broken",
            shard,
            Ok(RegistrationOutcome::Skipped),
            t0,
        );
        assert_eq!(
            backoff.failure_count(&key),
            1,
            "a lock skip must not clear the penalty -- that is what lets a broken \
             schedule keep retrying at full rate across a fleet"
        );
        assert!(!backoff.should_attempt(&key, t0));

        // A genuine reconcile does clear it.
        record_registration_outcome(
            &backoff,
            &key,
            "dag",
            "broken",
            shard,
            Ok(RegistrationOutcome::Settled),
            t0,
        );
        assert_eq!(backoff.failure_count(&key), 0);
        assert!(backoff.should_attempt(&key, t0));
    }

    // ── Pure helper branch coverage (issue #2333) ────────────────────────────
    //
    // The nightly ratchet gates the branch coverage of this module. The DB
    // suites reach some branches only on some nights. These lib tests take each
    // branch of the pure helpers on every run.

    #[test]
    fn resolve_effective_fire_at_pure_needs_a_slot_and_a_cadence() {
        let slot = parse_utc("2026-06-13T12:00:00Z");
        let policy = "run_next_business_day";
        assert_eq!(
            resolve_effective_fire_at_pure(&[], true, policy, None, Some(slot)),
            None
        );
        assert_eq!(
            resolve_effective_fire_at_pure(&[], true, policy, Some("interval:3600"), None),
            None
        );
    }

    #[test]
    fn resolve_effective_fire_at_pure_does_not_defer_a_business_day_slot() {
        // 2026-06-15 is a Monday.
        let monday = parse_utc("2026-06-15T12:00:00Z");
        assert_eq!(
            resolve_effective_fire_at_pure(
                &[],
                true,
                "run_next_business_day",
                Some("interval:3600"),
                Some(monday),
            ),
            None
        );
    }

    #[test]
    fn scheduled_workflow_id_adds_microseconds_only_when_the_slot_has_them() {
        let id = uuid::Uuid::nil();
        let whole = parse_utc("2026-01-01T00:00:00Z");
        let fraction = whole + jiff::SignedDuration::from_micros(42);
        assert_eq!(
            scheduled_workflow_id(id, "wf", whole),
            format!("sched:{id}:wf:{}", whole.as_second())
        );
        assert_eq!(
            scheduled_workflow_id(id, "wf", fraction),
            format!("sched:{id}:wf:{}.000042", whole.as_second())
        );
        assert_eq!(
            scheduled_workflow_id_pub(id, "wf", fraction),
            scheduled_workflow_id(id, "wf", fraction)
        );
    }

    #[test]
    fn both_scheduled_ids_keep_the_chrono_split_before_the_epoch() {
        let id = uuid::Uuid::nil();
        let half_before = Timestamp::new(0, -500_000_000).expect("in range");
        assert_eq!(
            scheduled_workflow_id(id, "wf", half_before),
            format!("sched:{id}:wf:-1.500000")
        );
        assert_eq!(
            legacy_scheduled_workflow_id("wf", half_before),
            "sched:wf:-1.500000"
        );
        let earlier = Timestamp::new(-1, -750_000_000).expect("in range");
        assert_eq!(
            legacy_scheduled_workflow_id("wf", earlier),
            "sched:wf:-2.250000"
        );
    }

    /// A start result with a fixed execution id.
    fn started(created: bool) -> StartedWorkflowExecution {
        StartedWorkflowExecution {
            exec_id: ExecutionId::from_uuid(uuid::Uuid::from_u128(7)),
            workflow_name: "wf".to_string(),
            workflow_id: "sched:wf".to_string(),
            state: "RUNNING".to_string(),
            created,
        }
    }

    #[test]
    fn scheduled_start_outcome_tells_a_new_run_from_a_duplicate() {
        let created = scheduled_start_outcome(Ok(started(true))).expect("created");
        assert!(created.created());
        assert_eq!(created.exec_id(), started(true).exec_id);
        assert_eq!(created.state(), "RUNNING");

        let duplicate = scheduled_start_outcome(Ok(started(false))).expect("duplicate");
        assert!(!duplicate.created());
        assert_eq!(duplicate.exec_id(), started(false).exec_id);
    }

    #[test]
    fn scheduled_start_outcome_passes_other_errors_through() {
        let outcome = scheduled_start_outcome(Err(HarvestError::Config("boom".to_string())));
        assert!(matches!(outcome, Err(HarvestError::Config(message)) if message == "boom"));
    }

    #[test]
    fn const_str_eq_compares_every_byte() {
        assert!(const_str_eq("dag", "dag"));
        assert!(!const_str_eq("dag", "dags"));
        assert!(!const_str_eq("dag", "dog"));
    }

    #[test]
    fn scheduler_fence_key_pins_a_single_pool_to_the_default_shard() {
        let shard = ShardId::new(3);
        assert_eq!(scheduler_fence_key(shard, true), ShardId::UNENCODED);
        assert_eq!(scheduler_fence_key(shard, false), shard);
    }

    #[test]
    fn plan_backfill_timestamps_caps_a_cron_window() {
        let hourly = Schedule::Cron("0 * * * *".to_string());
        let from = parse_utc("2026-01-01T00:00:00Z");
        let to = from + jiff::SignedDuration::from_hours(10);
        assert_eq!(
            plan_backfill_timestamps(Some(&hourly), from, to, 3),
            Err(BackfillPlanError::LimitExceeded { limit: 3 })
        );
    }

    #[test]
    fn plan_backfill_timestamps_with_a_cron_that_never_fires_is_empty() {
        // An unknown zone never fires.
        let never = Schedule::CronInTimezone {
            expr: "0 * * * *".to_string(),
            tz: "Mars/Olympus_Mons".to_string(),
        };
        let from = parse_utc("2026-01-01T00:00:00Z");
        let to = from + jiff::SignedDuration::from_hours(10);
        assert_eq!(
            plan_backfill_timestamps(Some(&never), from, to, 100),
            Ok(vec![])
        );
    }

    // ── exhaustion_reconciliation_is_noop (issue #2333) ──────────────────────

    #[test]
    fn an_exhausted_row_stays_exhausted_while_a_bound_still_holds() {
        let now = parse_utc("2026-06-01T00:00:00Z");
        let (mut row, mut ws) = converged_pair();
        row.exhausted_at = Some(now);

        // The end has passed, so the exhaustion stays.
        ws.end_at = Some(now - jiff::SignedDuration::from_hours(1));
        assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));

        // A manual schedule compares the end with now.
        ws.schedule = Schedule::Manual;
        assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));
        ws.end_at = Some(now + jiff::SignedDuration::from_hours(1));
        assert!(!exhaustion_reconciliation_is_noop(&row, &ws, now));

        // The run budget is spent, so the exhaustion stays.
        ws.end_at = None;
        ws.max_runs = Some(3);
        row.runs_started = 3;
        assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));
        row.runs_started = 2;
        assert!(!exhaustion_reconciliation_is_noop(&row, &ws, now));
    }

    #[test]
    fn a_live_row_becomes_exhausted_when_its_budget_is_spent() {
        let now = parse_utc("2026-06-01T00:00:00Z");
        let (mut row, mut ws) = converged_pair();
        ws.max_runs = Some(2);
        row.runs_started = 2;
        assert!(!exhaustion_reconciliation_is_noop(&row, &ws, now));
        row.runs_started = 1;
        assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));

        // A zero budget means no limit.
        ws.max_runs = Some(0);
        row.runs_started = 50;
        assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));
    }

    #[test]
    fn a_live_row_becomes_exhausted_when_no_slot_is_left_before_the_end() {
        let now = parse_utc("2026-06-01T00:00:00Z");
        let (mut row, mut ws) = converged_pair();
        // `ws` fires every 60 s.
        ws.end_at = Some(now + jiff::SignedDuration::from_hours(1));

        // The pending slot is before the end.
        row.next_run_at = Some(now + jiff::SignedDuration::from_secs(60));
        assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));

        // The pending slot is past the end, but the next slot from now is not.
        row.next_run_at = Some(now + jiff::SignedDuration::from_hours(2));
        assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));

        // No slot from now is before the end.
        ws.end_at = Some(now + jiff::SignedDuration::from_secs(30));
        assert!(!exhaustion_reconciliation_is_noop(&row, &ws, now));

        // A manual schedule compares the end with now.
        ws.schedule = Schedule::Manual;
        assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));
        ws.end_at = Some(now);
        assert!(!exhaustion_reconciliation_is_noop(&row, &ws, now));
    }

    // ── Convergence under a buffering policy (issue #2333) ───────────────────

    /// A `buffered_runs` value with `count` hourly runs.
    fn buffered(count: usize) -> serde_json::Value {
        let first = parse_utc("2026-01-01T00:00:00Z");
        let runs: Vec<_> = (0..count)
            .map(|i| first + jiff::SignedDuration::from_hours(i64::try_from(i).expect("small")))
            .collect();
        buffered_runs_to_json(&runs)
    }

    #[test]
    fn a_buffer_one_row_converges_only_with_at_most_one_buffered_run() {
        let (mut row, mut ws) = converged_pair();
        ws.overlap_policy = OverlapPolicy::BufferOne;
        row.overlap_policy = OverlapPolicy::BufferOne.as_str().to_string();
        row.buffered_runs = buffered(1);
        assert!(workflow_schedule_row_is_converged(
            &row,
            &ws,
            Timestamp::now()
        ));
        row.buffered_runs = buffered(2);
        assert!(!workflow_schedule_row_is_converged(
            &row,
            &ws,
            Timestamp::now()
        ));
    }

    #[test]
    fn a_buffer_all_row_converges_only_within_its_cap() {
        let (mut row, mut ws) = converged_pair();
        ws.overlap_policy = OverlapPolicy::BufferAll;
        ws.buffer_all_max = 2;
        row.overlap_policy = OverlapPolicy::BufferAll.as_str().to_string();
        row.buffer_all_max = 2;
        row.buffered_runs = buffered(2);
        assert!(workflow_schedule_row_is_converged(
            &row,
            &ws,
            Timestamp::now()
        ));
        row.buffered_runs = buffered(3);
        assert!(!workflow_schedule_row_is_converged(
            &row,
            &ws,
            Timestamp::now()
        ));
    }

    #[test]
    fn an_auto_paused_row_stays_converged_while_the_failure_limit_is_on() {
        let (mut row, mut ws) = converged_pair();
        ws.consecutive_failure_limit = Some(3);
        row.consecutive_failure_limit = Some(3);
        row.auto_paused_at = Some(Timestamp::now());
        assert!(workflow_schedule_row_is_converged(
            &row,
            &ws,
            Timestamp::now()
        ));
    }

    #[test]
    fn a_buffering_dag_row_converges_only_within_its_cap() {
        let (mut row, mut dag) = converged_dag_pair();
        dag.overlap_policy = OverlapPolicy::BufferOne;
        row.overlap_policy = OverlapPolicy::BufferOne.as_str().to_string();
        row.buffered_runs = buffered(1);
        assert!(dag_schedule_row_is_converged(&row, &dag, Timestamp::now()));
        row.buffered_runs = buffered(2);
        assert!(!dag_schedule_row_is_converged(&row, &dag, Timestamp::now()));

        dag.overlap_policy = OverlapPolicy::BufferAll;
        dag.buffer_all_max = 2;
        row.overlap_policy = OverlapPolicy::BufferAll.as_str().to_string();
        row.buffer_all_max = 2;
        assert!(dag_schedule_row_is_converged(&row, &dag, Timestamp::now()));
        row.buffered_runs = buffered(3);
        assert!(!dag_schedule_row_is_converged(&row, &dag, Timestamp::now()));
    }

    // ── stored_schedule_input_matches (issue #2333) ──────────────────────────

    /// A codec that encodes by reversing the bytes.
    struct ReverseCodec;

    impl crate::payload_codec::PayloadCodec for ReverseCodec {
        fn codec_id(&self) -> &'static str {
            "reverse"
        }

        fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, crate::payload_codec::CodecError> {
            Ok(raw.iter().rev().copied().collect())
        }

        fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, crate::payload_codec::CodecError> {
            Ok(encoded.iter().rev().copied().collect())
        }
    }

    /// A registry with one key that encodes the codec columns.
    fn encrypting_codecs() -> crate::payload_codec::PayloadCodecs {
        let codecs = crate::payload_codec::PayloadCodecs::default();
        codecs
            .register_key("k1", Arc::new(ReverseCodec))
            .expect("register the codec");
        codecs.set_column_encoding(true);
        codecs
    }

    #[test]
    fn stored_input_in_clear_matches_by_value() {
        let codecs = crate::payload_codec::PayloadCodecs::default();
        let id = uuid::Uuid::nil();
        let configured = serde_json::json!({"env": "A"});
        assert!(stored_schedule_input_matches(
            Some(&configured),
            id,
            &configured,
            &codecs
        ));
        assert!(!stored_schedule_input_matches(
            Some(&serde_json::json!({"env": "B"})),
            id,
            &configured,
            &codecs
        ));
        assert!(!stored_schedule_input_matches(
            None,
            id,
            &configured,
            &codecs
        ));
    }

    #[test]
    fn stored_input_under_an_encrypting_codec_matches_by_plaintext() {
        let codecs = encrypting_codecs();
        let id = uuid::Uuid::nil();
        let configured = serde_json::json!({"env": "A"});
        let stored = codecs.encode_column(&configured).expect("encode");
        assert!(crate::payload_codec::is_codec_envelope(&stored));
        assert!(stored_schedule_input_matches(
            Some(&stored),
            id,
            &configured,
            &codecs
        ));
        // A clear-text cell reads as drift. Registration then stores it encoded.
        assert!(!stored_schedule_input_matches(
            Some(&configured),
            id,
            &configured,
            &codecs
        ));
    }

    #[test]
    fn stored_input_that_does_not_decode_reads_as_drift() {
        let writer = encrypting_codecs();
        let configured = serde_json::json!({"env": "A"});
        let stored = writer.encode_column(&configured).expect("encode");
        // This reader has no key for the envelope.
        let reader = crate::payload_codec::PayloadCodecs::default();
        assert!(!stored_schedule_input_matches(
            Some(&stored),
            uuid::Uuid::nil(),
            &configured,
            &reader
        ));
    }

    #[test]
    fn stored_input_in_clear_matches_when_no_key_encrypts() {
        // Column encoding is on, but no key is active, so clear text is no drift.
        let codecs = crate::payload_codec::PayloadCodecs::default();
        codecs.set_column_encoding(true);
        let configured = serde_json::json!({"env": "A"});
        assert!(stored_schedule_input_matches(
            Some(&configured),
            uuid::Uuid::nil(),
            &configured,
            &codecs
        ));
    }

    // ── Catchup slot arithmetic (issue #2333) ────────────────────────────────

    #[test]
    fn last_eligible_step_stops_at_now_and_before_the_end() {
        assert_eq!(last_eligible_step(-1, 10, None), None);
        assert_eq!(last_eligible_step(25, 10, None), Some(2));
        assert_eq!(last_eligible_step(25, 10, Some(0)), None);
    }

    #[test]
    fn eligible_slot_summary_walks_when_the_end_is_out_of_range() {
        // 400 years does not fit in i64 nanoseconds, so the summary walks.
        let hourly = Schedule::Interval(Duration::from_secs(3600));
        let first_due = parse_utc("2026-01-01T00:00:00Z");
        let now = first_due + jiff::SignedDuration::from_hours(3);
        let far_end = first_due + crate::time::days(400 * 365);
        let walked = eligible_slot_summary(Some(&hourly), first_due, now, Some(far_end));
        let arithmetic = eligible_slot_summary(Some(&hourly), first_due, now, None);
        assert_eq!(walked.eligible_count, 4);
        assert_eq!(walked.eligible_count, arithmetic.eligible_count);
        assert_eq!(walked.last_eligible, arithmetic.last_eligible);
        assert_eq!(walked.next_run_at, arithmetic.next_run_at);
    }

    #[test]
    fn eligible_slot_summary_of_a_cron_stops_counting_at_the_end() {
        let hourly = Schedule::Cron("0 * * * *".to_string());
        let first_due = parse_utc("2026-01-01T00:00:00Z");
        let now = first_due + jiff::SignedDuration::from_hours(3);
        let end_at = first_due + jiff::SignedDuration::from_mins(90);
        let summary = eligible_slot_summary(Some(&hourly), first_due, now, Some(end_at));
        assert_eq!(summary.eligible_count, 2);
        assert_eq!(
            summary.last_eligible,
            Some(first_due + jiff::SignedDuration::from_hours(1))
        );
        assert_eq!(
            summary.next_run_at,
            Some(first_due + jiff::SignedDuration::from_hours(4))
        );
    }

    #[test]
    fn window_eligible_slots_is_empty_before_the_first_slot() {
        let hourly = Schedule::Interval(Duration::from_secs(3600));
        let first_due = parse_utc("2026-01-01T00:00:00Z");
        let now = first_due - jiff::SignedDuration::from_mins(1);
        assert_eq!(
            window_eligible_slots(Some(&hourly), first_due, now, None, first_due),
            Vec::<Timestamp>::new()
        );
    }

    #[test]
    fn window_eligible_slots_between_two_slots_is_empty() {
        let hourly = Schedule::Interval(Duration::from_secs(3600));
        let first_due = parse_utc("2026-01-01T00:00:00Z");
        let now = first_due + jiff::SignedDuration::from_mins(150);
        let cutoff = first_due + jiff::SignedDuration::from_mins(135);
        assert_eq!(
            window_eligible_slots(Some(&hourly), first_due, now, None, cutoff),
            Vec::<Timestamp>::new()
        );
    }

    #[test]
    fn window_eligible_slots_walks_when_the_end_is_out_of_range() {
        let hourly = Schedule::Interval(Duration::from_secs(3600));
        let first_due = parse_utc("2026-01-01T00:00:00Z");
        let now = first_due + jiff::SignedDuration::from_hours(2);
        let far_end = first_due + crate::time::days(400 * 365);
        let walked = window_eligible_slots(Some(&hourly), first_due, now, Some(far_end), first_due);
        assert_eq!(
            walked,
            vec![
                first_due,
                first_due + jiff::SignedDuration::from_hours(1),
                first_due + jiff::SignedDuration::from_hours(2),
            ]
        );
        assert_eq!(
            walked,
            window_eligible_slots(Some(&hourly), first_due, now, None, first_due)
        );
    }

    #[test]
    fn window_eligible_slots_of_a_cron_stops_at_the_end() {
        let hourly = Schedule::Cron("0 * * * *".to_string());
        let first_due = parse_utc("2026-01-01T00:00:00Z");
        let now = first_due + jiff::SignedDuration::from_hours(3);
        let end_at = first_due + jiff::SignedDuration::from_mins(90);
        assert_eq!(
            window_eligible_slots(Some(&hourly), first_due, now, Some(end_at), first_due),
            vec![first_due, first_due + jiff::SignedDuration::from_hours(1)]
        );
    }

    #[test]
    fn window_eligible_slots_of_an_interval_past_the_end_of_time_is_empty() {
        // The first step of the period leaves the range of jiff. The walk
        // stops at once.
        let huge = Schedule::Interval(Duration::from_hours(2_500_000_000_000));
        let first_due = parse_utc("2026-01-01T00:00:00Z");
        let now = first_due + jiff::SignedDuration::from_hours(2);
        let cutoff = first_due + jiff::SignedDuration::from_hours(1);
        assert_eq!(
            window_eligible_slots(Some(&huge), first_due, now, None, cutoff),
            Vec::<Timestamp>::new()
        );
    }

    #[test]
    fn overdue_with_budget_left_is_flagged() {
        let sched = Schedule::Interval(Duration::from_secs(300));
        let now = dt(2026, 1, 1, 0, 10, 0);
        let next_run_at = now - jiff::SignedDuration::from_secs(400);
        let verdict = schedule_overdue(&OverdueInputs {
            max_runs: Some(5),
            runs_started: 2,
            ..base(Some(&sched), Some(next_run_at), now)
        });
        assert!(
            verdict.overdue,
            "a schedule with runs left is not bounded out"
        );
    }

    // ── buffered_drain_gated (issue #2333) ───────────────────────────────────

    /// A recorder that logs the skip and block metrics.
    #[cfg(feature = "db")]
    #[derive(Default)]
    struct GateLog(Mutex<Vec<String>>);

    #[cfg(feature = "db")]
    impl crate::telemetry::MetricsRecorder for GateLog {
        fn record_schedule_skipped(&self, kind: &str, name: &str, reason: &str) {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(format!("skipped:{kind}:{name}:{reason}"));
        }

        fn record_admission_blocked(&self, scope_kind: &str, reason_hash: &str) {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(format!("blocked:{scope_kind}:{reason_hash}"));
        }
    }

    /// An admission gate with no expiry.
    #[cfg(feature = "db")]
    fn gate(scope: crate::admission_gate::GateScope) -> crate::admission_gate::AdmissionGate {
        crate::admission_gate::AdmissionGate {
            id: uuid::Uuid::from_u128(1).into(),
            scope,
            reason: "maintenance".to_string(),
            message: None,
            created_by: "operator".to_string(),
            created_at: Timestamp::now(),
            expires_at: None,
        }
    }

    #[cfg(feature = "db")]
    #[test]
    fn buffered_drain_gated_blocks_only_under_a_matching_gate() {
        use crate::admission_gate::GateScope;
        let mut row = merge_base_row();
        row.dag_name = Some("owned_dag".to_string());
        let mut dag = dag_with_schedule("owned_dag", None);
        dag.owner = Some("team-a".to_string());
        let dags = DagCatalog::from([("owned_dag".to_string(), dag)]);
        let registry = HandlerRegistry::new(vec![], vec![]);
        let log = Arc::new(GateLog::default());
        let metrics: Arc<dyn crate::telemetry::MetricsRecorder> = log.clone();
        let shard = ShardId::new(0);

        let open = [gate(GateScope::Owner("team-b".to_string()))];
        assert!(!buffered_drain_gated(
            &row, "merge_wf", shard, &dags, &registry, &metrics, &open
        ));
        assert!(
            log.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        );

        // The DAG catalog supplies the owner.
        let closed = [gate(GateScope::Owner("team-a".to_string()))];
        assert!(buffered_drain_gated(
            &row, "merge_wf", shard, &dags, &registry, &metrics, &closed
        ));
        let entries = log.0.lock().unwrap_or_else(PoisonError::into_inner).clone();
        assert_eq!(entries.len(), 2, "{entries:?}");
        assert_eq!(entries[0], "skipped:workflow:merge_wf:admission_blocked");
        assert!(entries[1].starts_with("blocked:owner:"), "{entries:?}");
    }

    // ── compile_dag_catalog (issue #2333) ────────────────────────────────────

    /// A trigger-only DAG that team-a owns.
    fn plain_dag_info(name: &'static str) -> DagInfo {
        fn build(_dag: &mut crate::dag::DagBuilder) {}

        DagInfo {
            name,
            module: "tests",
            schedule: None,
            catchup: false,
            max_active_runs: 1,
            default_queue: None,
            builder: build,
            workflow_handler: None,
            jitter: Duration::ZERO,
            overlap_policy: OverlapPolicy::Skip,
            buffer_all_max: 0,
            owner: Some("team-a"),
            runbook_url: None,
            severity: None,
            mcp: false,
            execution_timeout: None,
            sla: None,
        }
    }

    #[test]
    fn compile_dag_catalog_keys_each_dag_by_name() {
        let catalog = compile_dag_catalog(vec![plain_dag_info("a"), plain_dag_info("b")])
            .expect("two names compile");
        assert_eq!(catalog.len(), 2);
        assert_eq!(catalog["a"].owner.as_deref(), Some("team-a"));
        assert!(!catalog["b"].is_unified);
    }

    #[test]
    fn compile_dag_catalog_rejects_a_duplicate_name() {
        let error = compile_dag_catalog(vec![plain_dag_info("a"), plain_dag_info("a")])
            .expect_err("a name registers once");
        assert!(
            matches!(&error, HarvestError::Config(message) if message.contains("'a'")),
            "{error:?}"
        );
    }
}
