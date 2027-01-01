//! The SQLite driver task (issue #2467).
//!
//! One task owns the [`SqliteRuntime`], which is the only write handle on the
//! Harvest file. It runs on the app's Tokio runtime, so an activity body runs
//! there too, as on the Postgres worker.
//!
//! ```text
//! HarvestSqlite (any task) ──► mpsc ──► driver task
//!                                        loop:
//!                                          take every queued command
//!                                          poll_once()  ── progress? ──► loop
//!                                          wait for a command or the next deadline
//! ```
//!
//! SQLite has no `LISTEN`/`NOTIFY`. Each write of this process is a command,
//! and a command drives at once. The next pass starts as soon as the command
//! returns. Only time is left to watch. An idle driver therefore sleeps until
//! the next deadline of the file. That is a due timer, a retry backoff, a run
//! backoff, a run deadline or a schedule slot. A ceiling bounds each sleep,
//! and a failed pass waits one tick. See [`idle_wait`] and ADR 0021
//! (`docs/adr/0021-sqlite-driver-deadline-wait.md`).
//!
//! Exactly one command or one pass runs at a time. That is the single-writer
//! contract of `autumn-harvest-sqlite`. A pass overlaps up to
//! `WorkerConfig::max_concurrent_activities` bodies, and it ends with the
//! last one. A long activity body therefore delays the next command. Reads do not wait: they use a read-only connection.
//!
//! The retention pass runs between drive passes, on its own interval (issue
//! #2471). So it is one more writer turn, never a second writer.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use autumn_harvest::context::SharedState;
use autumn_harvest::info::{ActivityInfo, WorkflowInfo};
use autumn_harvest::payload_orphans::OrphanSweepState;
use autumn_harvest::policy::WorkflowSchedule;
use autumn_harvest::retention::{RetentionConfig, RetentionStatus, RetentionTickResult};
use autumn_harvest::{ExecutionId, UpdateHandlerInfo};
use autumn_harvest_sqlite::{
    Admission, AdmittedUpdate, ArchiveBatch, PurgeCursor, PurgePolicy, PurgeReport, SignalDelivery,
    SignalWithStart, SignalWithStartOutcome, SqliteError, SqliteResult, SqliteRuntime,
    StartOptions, StartOutcome, UpdateWithStart, UpdateWithStartOutcome,
};
use autumn_web::fleet_layout::FleetDbKey;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::stream_hub::{HubSink, StreamHub};
use super::wake::WakeReport;

/// The most commands the driver runs before each drive pass.
///
/// Without a bound, a steady stream of starts or signals keeps the queue
/// non-empty, and the loop never reaches `poll_once`. Runs, due timers and
/// retries would then stop moving while every request still succeeds.
const COMMANDS_PER_PASS: usize = 32;

/// How many commands may wait while the driver is busy.
///
/// A sender waits when the queue is full. The bound keeps a burst of HTTP
/// starts from growing memory while one long activity runs.
const COMMAND_BACKLOG: usize = 256;

/// The longest wait of an idle driver, unless the tick is longer (ADR 0021).
///
/// The sleep runs on the monotonic clock, but a deadline is wall-clock time.
/// So a jump of the wall clock delays a deadline by at most this ceiling.
const IDLE_WAIT_CEILING: Duration = Duration::from_secs(5);

/// How long an idle driver waits for a command before its next pass
/// (ADR 0021).
///
/// `until` is the time to the next deadline or retention pass, or `None` when
/// there is neither. The wait ends at `until` or at the ceiling, whichever
/// comes first.
///
/// The ceiling is [`IDLE_WAIT_CEILING`] or `tick`, whichever is longer. When
/// `failed` is `true`, the last pass or the read of the next deadline failed.
/// The ceiling is then one `tick`, so a broken run cannot spin the driver.
fn idle_wait(failed: bool, until: Option<Duration>, tick: Duration) -> Duration {
    let ceiling = if failed {
        tick
    } else {
        IDLE_WAIT_CEILING.max(tick)
    };
    until.map_or(ceiling, |until| until.min(ceiling))
}

/// The time from `now` to `at`, both in epoch milliseconds. A time in the
/// past gives zero.
fn until_ms(at: i64, now: i64) -> Duration {
    Duration::from_millis(u64::try_from(at.saturating_sub(now)).unwrap_or(0))
}

/// The wait of an idle driver after a pass that started at `pass_started`, in
/// epoch milliseconds. `failed` is `true` when that pass failed.
///
/// A deadline at or before `pass_started` is one that the pass could not
/// clear. The read skips it, so it cannot spin the driver.
fn next_wait(
    runtime: &SqliteRuntime,
    failed: bool,
    pass_started: i64,
    next_purge: Option<Instant>,
    tick: Duration,
) -> Duration {
    let deadline = match runtime.next_wake_after(pass_started) {
        Ok(deadline) => deadline,
        Err(error) => {
            tracing::warn!(%error, "harvest-sqlite cannot read the next deadline");
            return idle_wait(true, None, tick);
        }
    };
    let now = jiff::Timestamp::now().as_millisecond();
    let purge = next_purge.map(|at| at.saturating_duration_since(Instant::now()));
    let until = deadline
        .map(|at| until_ms(at, now))
        .into_iter()
        .chain(purge)
        .min();
    idle_wait(failed, until, tick)
}

tokio::task_local! {
    /// Set on a driver task. An activity and a workflow run on that task.
    static DRIVER_TASK: ();
}

/// Whether the caller runs on a driver task, as an activity or a workflow
/// does (issue #2470).
///
/// A call there that waits for the driver would wait for itself.
pub fn on_driver() -> bool {
    DRIVER_TASK.try_with(|()| ()).is_ok()
}

/// Run `future` as if on a driver task, for a test of [`on_driver`].
#[cfg(test)]
pub async fn scope_as_driver<F: Future>(future: F) -> F::Output {
    DRIVER_TASK.scope((), future).await
}

/// A query replay, ready to run off the driver task.
pub type QueryFuture = Pin<Box<dyn Future<Output = SqliteResult<Value>> + Send>>;

/// The one circuit breaker registry of a process. The first runtime that
/// opens puts its own registry here, and each later runtime takes it.
pub type SharedBreakers =
    std::sync::OnceLock<Arc<autumn_harvest::circuit_breaker::CircuitBreakerRegistry>>;

/// What the driver registers before it opens the file.
///
/// The control driver and each tenant driver register from one registry.
pub struct Registry {
    /// The `#[workflow]` definitions.
    pub workflows: Vec<WorkflowInfo>,
    /// The `#[activity]` definitions.
    pub activities: Vec<ActivityInfo>,
    /// The declarative `#[update]` handlers.
    pub updates: Vec<UpdateHandlerInfo>,
    /// The declarative `#[signal]` handlers, for their payload schemas.
    pub signals: Vec<autumn_harvest::SignalHandlerInfo>,
    /// The declarative `#[query]` handlers (issue #2468).
    pub queries: Vec<autumn_harvest::QueryHandlerInfo>,
    /// The durable log sink policy. `None` stores no line (issue #2468).
    pub log_policy: Option<autumn_harvest::context::WorkflowLogPolicy>,
    /// The `HarvestPlugin::state` values.
    pub state: SharedState,
    /// The code schedules (issue #2471). Only the control Harvest gets them.
    pub schedules: Vec<WorkflowSchedule>,
    /// The `#[dag]` definitions (issue #2934). `workflows` holds the shadow
    /// workflow of each one, as `HarvestBuilder::dags` adds it.
    pub dags: Vec<autumn_harvest::DagInfo>,
    /// `harvest.scheduler_enabled`. `false` fires no schedule.
    pub scheduler_enabled: bool,
    /// `WorkerConfig::max_concurrent_sessions`. `0` turns sessions off, as
    /// on Postgres.
    pub max_sessions: u32,
    /// `WorkerConfig::max_concurrent_activities`. Each driver runs at most
    /// this many activity bodies of its file at once.
    pub max_activities: usize,
    /// `WorkerConfig::labels`. An activity with `requires` runs only when
    /// they meet it, as on Postgres.
    pub worker_labels: std::collections::HashMap<String, String>,
    /// `HarvestBuilder::write_ledger` (issue #3073). Each driver passes it to
    /// its runtime, as the Postgres worker passes it to each attempt.
    pub write_ledger: Option<Arc<autumn_harvest::write_ledger::WriteLedgerConfig>>,
    /// The cost hold of the worker configuration, or of
    /// `HarvestPlugin::cost_deferrable_activities` (autumn#1720). Each
    /// driver shares it, so one signal holds every file.
    pub cost_hold: Option<autumn_harvest::cost_hold::CostHold>,
    /// `WorkerConfig::max_workflow_pause_duration`. A pause past it resumes
    /// itself, as on Postgres.
    pub max_workflow_pause_duration: Duration,
    /// `WorkerConfig::workflow_task_timeout`. Each runtime bounds each
    /// decision with it, as the Postgres worker does. `Duration::ZERO`
    /// turns the budget off.
    pub workflow_task_timeout: Duration,
    /// `WorkerConfig::eager_activity_start`. Each runtime starts the first
    /// activity of a cycle at once, as the Postgres worker does.
    pub eager_activity_start: bool,
    /// `WorkerConfig::poison_pill_threshold`. The cut decisions in a row
    /// that fail a run, as on Postgres.
    pub poison_pill_threshold: i32,
    /// `HarvestBuilder::max_workflow_execution_timeout` and
    /// `max_workflow_chain_timeout`. Each runtime applies them to its
    /// starts, as the Postgres registry does.
    pub run_ceilings: autumn_harvest_sqlite::RunCeilings,
    /// `HarvestBuilder::start_idempotency_window`. Each runtime keeps a
    /// start key for it, as the Postgres registry does.
    pub start_idempotency_window: Duration,
    /// The run-default overrides of an operator. Each runtime applies them
    /// at each start. The control driver reloads them from the control file,
    /// so one change reaches each tenant within one TTL.
    pub run_defaults: Arc<autumn_harvest::run_defaults::RunDefaultsCache>,
    /// The control database path that holds the run-default and activity
    /// overrides and the route completion triggers, when the fleet has
    /// ownership on. Each host keeps its own control file, so the one
    /// database that every host shares holds them, as the default shard of
    /// Postgres does. `None` keeps them in the control file.
    pub fleet_store: Option<PathBuf>,
    /// The worker id that hosts each worker session.
    ///
    /// One id serves each open of each file in this process. So a fleet that
    /// closes a tenant and opens it again keeps the sessions of that tenant.
    pub worker_id: String,
    /// `HarvestPlugin::retention`. Each driver runs it on its own file.
    pub retention: RetentionConfig,
    /// The configuration that `GET /admin/config` reports. A test registry
    /// has none, and the route then answers `503`.
    pub effective_config: Option<Arc<autumn_harvest::effective_config::EffectiveConfigView>>,
    /// The payload codecs of the builder. Each runtime encodes with them on
    /// append, and each reader decodes with them on replay, as on Postgres.
    pub codecs: autumn_harvest::payload_codec::PayloadCodecs,
    /// The payload store of the builder, behind its offloader. Each runtime
    /// moves a payload over the threshold to it, and each reader reads the
    /// payload back. The fan-out result writer stores each result in it, as
    /// on Postgres.
    pub payload_offloader: Option<Arc<autumn_harvest::payload_store::PayloadOffloader>>,
    /// `HarvestBuilder::history_archiver`. Retention ships each run to it
    /// before the run goes, as on Postgres.
    pub history_archiver: Option<Arc<dyn autumn_harvest::HistoryArchiver>>,
    /// The Harvest files that share the payload store. A fleet app sets it,
    /// because each file of the fleet gets the same store.
    pub payload_ref_scope: Option<Arc<dyn autumn_harvest_sqlite::PayloadRefScope>>,
    /// The one gate store of a fleet app. Each tenant or slot file reads it
    /// beside its own gates, as each Postgres shard reads the one gate
    /// store. It is `fleet_gates` with a control database, else the gates
    /// of the control file.
    pub gate_store: Option<Arc<dyn autumn_harvest_sqlite::GateStore>>,
    /// The load shedder of this process. Each runtime checks it at each
    /// fresh start of an API route, as the Postgres start routes check the
    /// shedder of their gate cache. `None` sheds no start.
    pub load_shedder: Option<Arc<autumn_harvest::load_shed::LoadShedder>>,
    /// The gates of a fleet app on its control database, which every host
    /// shares. The control runtime reads them too, and moves the gates of
    /// its own file to them at its open. `None` without a fleet or without
    /// a control database file.
    pub fleet_gates: Option<Arc<autumn_harvest_sqlite::FleetGateStore>>,
    /// The one circuit breaker registry of this process in slot mode. The
    /// control runtime and each slot runtime share it, as the shards of a
    /// Postgres worker process share one registry. So a force or a trip
    /// holds the activity in each file that this process drives. `None`
    /// keeps one registry for each file.
    pub circuit_breakers: Option<Arc<SharedBreakers>>,
    /// The rate-limit gauge board of this process. Each runtime of the
    /// process posts its buckets to it. So a gauge sums the tokens of a key
    /// over the files, as the Postgres sampler sums the shards.
    pub rate_gauges: Arc<autumn_harvest_sqlite::RateGaugeBoard>,
    /// `WorkerConfig::codec_rotation_batch_size`. Each driver sweeps its own
    /// file with it. `0` or less turns the sweep off, as on Postgres.
    pub codec_rotation_batch_size: i64,
    /// The engine metrics recorder. It is the scrape recorder of
    /// `HarvestPlugin::with_metrics_scrape`, or else one that drops every
    /// sample. Each driver records its runs, schedules and retention in it.
    pub metrics: Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
    /// The completion triggers in code. Each open syncs them into its file
    /// as static rows, as the Postgres runner syncs each shard.
    pub completion_triggers: Vec<autumn_harvest::completion_trigger::CompletionTrigger>,
    /// The completion-callback config of the builder. Each runtime writes
    /// its delivery rows with it. Postgres keeps the same config in one
    /// process global, which this backend does not use.
    pub completion_callbacks:
        Option<Arc<autumn_harvest::completion_callback::CallbackRuntimeConfig>>,
    /// The relay of the external requests between the files of slot mode.
    /// `None` outside slot mode, where one file resolves each request.
    pub relay: Option<Arc<super::relay::Relay>>,
    /// The queues that `[harvest.worker] queues` names, when it names them.
    /// A driver with no task market decides and claims only these, as a
    /// Postgres worker polls only its queues. `None` serves each queue.
    pub served_queues: Option<Vec<String>>,
    /// The `[harvest.worker] build_id` of this process. A driver claims and
    /// decides only the runs that this build may run. Empty by default.
    pub worker_build: String,
    /// The outlier window of this process. Each driver, the decider and the
    /// serving loops count each attempt that they run in it. The heartbeat
    /// publishes a snapshot of it in the worker registry.
    pub task_outcomes: Arc<autumn_harvest::worker_outlier::TaskOutcomeWindow>,
}

impl Registry {
    /// The queues that a driver of this process claims and decides in its
    /// own file. `None` means each queue.
    ///
    /// In slot mode, they are the queues of the task market. A single file
    /// keeps the queues of a driver with no market: with no queue list,
    /// its driver serves each queue, as before the market. With a list,
    /// the market takes the tasks of each other queue.
    pub(crate) fn driver_queues(&self) -> Option<Vec<String>> {
        match self.relay.as_ref() {
            Some(relay) if relay.routes() => relay
                .market()
                .map(|market| market.served().to_vec())
                .or_else(|| self.served_queues.clone()),
            _ => self.served_queues.clone(),
        }
    }

    /// A registry with no definition, for a test.
    #[cfg(test)]
    pub fn empty() -> Self {
        Self {
            workflows: Vec::new(),
            activities: Vec::new(),
            updates: Vec::new(),
            signals: Vec::new(),
            queries: Vec::new(),
            log_policy: None,
            state: autumn_harvest::context::empty_shared_state(),
            schedules: Vec::new(),
            dags: Vec::new(),
            scheduler_enabled: true,
            max_sessions: 0,
            max_activities: autumn_harvest::builder::WorkerConfig::default()
                .max_concurrent_activities,
            worker_labels: std::collections::HashMap::new(),
            write_ledger: None,
            cost_hold: None,
            max_workflow_pause_duration:
                autumn_harvest::builder::DEFAULT_MAX_WORKFLOW_PAUSE_DURATION,
            workflow_task_timeout:
                autumn_harvest::workflow_task_timeout::DEFAULT_WORKFLOW_TASK_TIMEOUT,
            eager_activity_start: true,
            poison_pill_threshold:
                autumn_harvest::workflow_task_timeout::DEFAULT_POISON_PILL_THRESHOLD,
            run_ceilings: autumn_harvest_sqlite::RunCeilings::default(),
            start_idempotency_window:
                autumn_harvest::start_idempotency::DEFAULT_START_IDEMPOTENCY_WINDOW,
            run_defaults: Arc::default(),
            fleet_store: None,
            worker_id: uuid::Uuid::new_v4().to_string(),
            retention: RetentionConfig::default(),
            effective_config: None,
            codecs: autumn_harvest::payload_codec::PayloadCodecs::default(),
            payload_offloader: None,
            history_archiver: None,
            payload_ref_scope: None,
            gate_store: None,
            load_shedder: None,
            fleet_gates: None,
            circuit_breakers: None,
            rate_gauges: Arc::default(),
            codec_rotation_batch_size: autumn_harvest::codec_rotation::CODEC_ROTATION_DEFAULT_BATCH,
            metrics: Arc::new(autumn_harvest::telemetry::NoOpMetrics),
            completion_triggers: Vec::new(),
            completion_callbacks: None,
            relay: None,
            served_queues: None,
            worker_build: String::new(),
            task_outcomes: Arc::default(),
        }
    }
}

/// A write that runs on the driver task, in turn with every other write
/// (issue #2471). The admin routes send one for each schedule change.
pub type Job = Box<dyn FnOnce(&mut SqliteRuntime) + Send>;

/// The batches of one retention step. The driver yields between steps, so
/// a large backlog never holds the task for long (issue #2471).
const RETENTION_STEP_BATCHES: u32 = 8;

/// The retention of one Harvest file (issue #2471).
///
/// The driver runs a pass on its interval, one step at a time. Each step
/// removes at most [`RETENTION_STEP_BATCHES`] batches. `POST
/// /admin/retention/run-now` queues a pass, as on Postgres. `GET
/// /admin/retention` reads the status of the last finished pass.
pub struct Retention {
    config: RetentionConfig,
    /// `None` when no age is set. A pass then removes nothing.
    policy: Option<PurgePolicy>,
    every: Duration,
    status: Mutex<RetentionStatus>,
    /// The pass in progress, if any, with the candidate runs that it read.
    pass: Mutex<Option<(Instant, RetentionTickResult, u64)>>,
    /// Where the next purge step starts, as the Postgres scan cursor of a
    /// shard. A pass that reaches its end clears it.
    cursor: Mutex<Option<PurgeCursor>>,
    /// Set by run-now. The driver takes it on its next turn.
    requested: AtomicBool,
    /// Where the orphan sweep stopped, and whether it is off.
    orphans: Mutex<OrphanSweepState>,
    /// Whether this file runs the orphan sweep of the payload store.
    sweeps_orphans: bool,
    /// The history archiver, when the builder sets one.
    archive: Option<Archive>,
}

/// The history archiver of a retention, and its batch in flight.
///
/// The archive runs on a task of its own, off the driver task. A slow
/// archiver then delays no drive. The driver reads a batch, and commits it
/// once the archive ends. The commit checks each run again.
struct Archive {
    archiver: Arc<dyn autumn_harvest::HistoryArchiver>,
    /// The payload store, so each offloaded payload is inflated first.
    offloader: Option<Arc<autumn_harvest::payload_store::PayloadOffloader>>,
    /// `RetentionConfig::archival_timeout_secs`. It bounds each archive and
    /// each archived-history read.
    timeout: Duration,
    /// The tenant of a per-tenant file. Each archive of a run with no
    /// tenant keeps it, so a tenant route can scope its archive.
    file_tenant: Option<String>,
    /// The batch in flight, if any.
    in_flight: Mutex<Option<tokio::task::JoinHandle<ArchiveBatch>>>,
    /// Woken when the batch in flight ends.
    done: Arc<tokio::sync::Notify>,
}

/// What a retention step leaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// More of the pass remains. The next step runs after a yield.
    More,
    /// An archive is in flight. The next step runs when it ends.
    Archiving,
    /// The pass is over.
    Done,
}

impl Retention {
    pub fn new(config: &RetentionConfig) -> Self {
        Self::with_sweep(config, true)
    }

    /// Ship each run to the history archiver of `registry` before it goes.
    ///
    /// The archive inflates each offloaded payload from the store of
    /// `registry`. `RetentionConfig::archival_timeout_secs` bounds each
    /// archive, as on Postgres.
    #[must_use]
    pub fn with_archiver(mut self, registry: &Registry) -> Self {
        self.archive = registry.history_archiver.clone().map(|archiver| Archive {
            archiver,
            offloader: registry.payload_offloader.clone(),
            timeout: self.config.archival_timeout(),
            file_tenant: None,
            in_flight: Mutex::new(None),
            done: Arc::new(tokio::sync::Notify::new()),
        });
        self
    }

    /// Stamp `tenant` on each archive of a run with no tenant.
    ///
    /// The per-tenant file of `tenant` calls it. A slot file holds runs of
    /// many tenants, so it never does.
    #[must_use]
    pub fn in_tenant_file(mut self, tenant: Option<String>) -> Self {
        if let Some(archive) = &mut self.archive {
            archive.file_tenant = tenant;
        }
        self
    }

    /// The history archiver and its timeout, for the archived-history read.
    pub(crate) fn archiver(&self) -> (Option<Arc<dyn autumn_harvest::HistoryArchiver>>, Duration) {
        self.archive.as_ref().map_or_else(
            || (None, self.config.archival_timeout()),
            |archive| (Some(Arc::clone(&archive.archiver)), archive.timeout),
        )
    }

    /// The retention of a tenant file of a fleet app.
    ///
    /// Every file of the fleet shares one payload store, and the sweep lists
    /// the whole store. The control file sweeps it for every file, so a
    /// tenant file runs no sweep. One sweep per pass then reads each tenant
    /// file once, not once for each tenant. A purge release of a tenant
    /// still runs, with the check of every sharing file.
    pub fn for_tenant(config: &RetentionConfig) -> Self {
        Self::with_sweep(config, false)
    }

    fn with_sweep(config: &RetentionConfig, sweeps_orphans: bool) -> Self {
        Self {
            config: config.clone(),
            policy: purge_policy(config).map(|policy| policy.batch_limit(RETENTION_STEP_BATCHES)),
            every: Duration::from_secs(config.tick_interval_secs.max(1)),
            status: Mutex::new(RetentionStatus {
                config: config.clone(),
                // One file is one shard.
                per_shard: vec![RetentionTickResult::default()],
            }),
            pass: Mutex::new(None),
            cursor: Mutex::new(None),
            requested: AtomicBool::new(false),
            orphans: Mutex::new(OrphanSweepState::default()),
            sweeps_orphans,
            archive: None,
        }
    }

    /// The status of the last finished pass, in the Postgres shape.
    pub fn status(&self) -> RetentionStatus {
        self.status
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Queue a pass. The driver runs it on its next turn.
    pub fn request(&self) {
        self.requested.store(true, Ordering::Release);
    }

    fn take_request(&self) -> bool {
        self.requested.swap(false, Ordering::AcqRel)
    }

    /// The retention age of `workflow_name`, as on Postgres. An MCP task
    /// reports it as its TTL.
    #[cfg(feature = "mcp")]
    pub fn effective_max_age(&self, workflow_name: &str) -> Option<Duration> {
        self.policy
            .as_ref()
            .and_then(|_| self.config.effective_max_age(workflow_name))
    }

    /// Whether the driver runs a pass on its own.
    ///
    /// An orphan grace alone makes it periodic. So does a summary GC. The
    /// Postgres loop runs each of them on each tick, with or without a
    /// history age.
    fn periodic(&self) -> bool {
        self.policy.is_some()
            || (self.sweeps_orphans && self.config.payload_orphan_sweep_active())
            || self.collects_summaries()
    }

    /// Whether a pass runs the summary GC. A dry run removes nothing, so it
    /// runs no GC, as on Postgres. An unbounded summary age keeps each row.
    fn collects_summaries(&self) -> bool {
        self.config.summary_gc_active() && !self.config.dry_run
    }

    /// Remove the summaries and the completion trigger fires past the summary
    /// age, as the Postgres loop does once per tick. A failure is logged and changes no tick count, as on
    /// Postgres. The runtime records the deletion counter.
    fn collect_summaries(&self, runtime: &mut SqliteRuntime) {
        let Some(policy) = self.config.summary.filter(|_| self.collects_summaries()) else {
            return;
        };
        if let Err(error) =
            runtime.purge_expired_summaries_in_batches(&policy, false, self.config.batch_size)
        {
            tracing::warn!(
                %error,
                "harvest-sqlite execution-summary or completion-trigger fire GC failed"
            );
        }
    }

    /// Run one step of the pass. Returns [`Step::More`] while more remains.
    ///
    /// A pass reads at most `batch_size` candidate runs, as a Postgres tick
    /// does on each shard. The next pass starts where it stopped.
    ///
    /// The counts add up over the steps of one pass. A dry run counts the
    /// would-be deletes in `deleted_count`, as on Postgres. A dry run takes one
    /// step only, so its count is a lower bound on a large backlog.
    /// The next dry pass starts where that step stopped, as the next Postgres
    /// tick does.
    ///
    /// Each step starts where the step before stopped. Runs that an open
    /// recorded fork reads can fill a whole step. A step that started at
    /// the oldest run each time could then read them forever.
    ///
    /// Each step deletes the blobs that its purge released, as the Postgres
    /// pass does after each delete. The last step of a pass then runs the
    /// orphan sweep. `stop` ends the sweep between pages.
    ///
    /// With a history archiver, a step either sends a batch to the archive
    /// and returns [`Step::Archiving`], or commits the batch whose archive
    /// ended. A dry run archives nothing, as on Postgres.
    ///
    /// A real pass reclaims each orphaned `DELIVERED` delivery, as each
    /// Postgres tick does. The count stays out of `deleted_count`, which
    /// counts runs.
    pub async fn step(&self, runtime: &mut SqliteRuntime, stop: &CancellationToken) -> Step {
        let resumed = self
            .pass
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let fresh = resumed.is_none();
        let (started, mut tick, mut read) = resumed.unwrap_or_else(|| {
            (
                Instant::now(),
                RetentionTickResult {
                    ran_at: Some(jiff::Timestamp::now()),
                    ..RetentionTickResult::default()
                },
                0,
            )
        });
        let left = match (&self.policy, &self.archive) {
            (None, _) => Step::Done,
            (Some(policy), Some(archive)) if !policy.dry_run => {
                if fresh && !reclaim_orphaned_deliveries(runtime, &mut tick) {
                    Step::Done
                } else {
                    self.archive_step(archive, runtime, policy, &mut tick, &mut read)
                        .await
                }
            }
            (Some(policy), _) => {
                let report = runtime.purge_with(&self.resumed(policy, read));
                self.apply(runtime, report, &mut tick, &mut read).await
            }
        };
        if left == Step::Done {
            self.collect_summaries(runtime);
            self.sweep_orphans(runtime, stop).await;
        }
        tick.duration_ms = started.elapsed().as_millis();
        if left == Step::Done {
            *self.status.lock().unwrap_or_else(PoisonError::into_inner) = RetentionStatus {
                config: self.config.clone(),
                per_shard: vec![tick],
            };
        } else {
            *self.pass.lock().unwrap_or_else(PoisonError::into_inner) = Some((started, tick, read));
        }
        left
    }

    /// Add the report of one purge step to `tick` and to the runs `read`,
    /// and move the cursor.
    ///
    /// A pass that has read its budget of candidate runs ends. It keeps its
    /// cursor, so the next pass starts there, as the next Postgres tick does.
    async fn apply(
        &self,
        runtime: &mut SqliteRuntime,
        report: SqliteResult<PurgeReport>,
        tick: &mut RetentionTickResult,
        read: &mut u64,
    ) -> Step {
        match report {
            Ok(mut report) => {
                // A failed step keeps the cursor, as a failed Postgres
                // tick does.
                *self.cursor.lock().unwrap_or_else(PoisonError::into_inner) =
                    report.next_cursor.take();
                release(runtime, &report.released_blobs).await;
                let removed = usize::try_from(report.removed).unwrap_or(usize::MAX);
                tick.candidate_count = tick.candidate_count.saturating_add(removed);
                tick.deleted_count = tick.deleted_count.saturating_add(removed);
                let summarized = usize::try_from(report.summarized).unwrap_or(usize::MAX);
                tick.summarized_count = tick.summarized_count.saturating_add(summarized);
                for (workflow, count) in report.by_workflow {
                    *tick.deleted_by_workflow.entry(workflow).or_default() += count;
                }
                *read = read.saturating_add(report.scanned);
                // A failed archive ends the pass, as it ends the Postgres
                // tick. The next pass tries the run again.
                if !report.complete
                    && !report.dry_run
                    && !report.archive_failed
                    && !self.budget_spent(*read)
                {
                    Step::More
                } else {
                    Step::Done
                }
            }
            Err(error) => {
                tracing::warn!(%error, "harvest-sqlite retention pass failed");
                tick.last_error = Some(error.to_string());
                Step::Done
            }
        }
    }

    /// One step of a pass with a history archiver.
    ///
    /// With no batch in flight, the step reads the next batch and sends it
    /// to the archive task. When that task has ended, the step commits its
    /// batch. The archive holds no connection, so the driver drives other
    /// runs meanwhile.
    async fn archive_step(
        &self,
        archive: &Archive,
        runtime: &mut SqliteRuntime,
        policy: &PurgePolicy,
        tick: &mut RetentionTickResult,
        read: &mut u64,
    ) -> Step {
        let finished = {
            let mut in_flight = archive
                .in_flight
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match in_flight.as_ref() {
                Some(task) if !task.is_finished() => return Step::Archiving,
                Some(_) => in_flight.take(),
                None => None,
            }
        };
        if let Some(task) = finished {
            let report = match task.await {
                Ok(batch) => runtime.commit_archive_batch(batch),
                // A panic in the archiver removes nothing. The next pass
                // reads the batch again.
                Err(error) => {
                    tracing::error!(%error, "harvest-sqlite history archiver task failed");
                    return Step::Done;
                }
            };
            // A commit never sets `complete`, so the next read decides.
            return self.apply(runtime, report, tick, read).await;
        }
        match runtime.select_archive_batch(&self.resumed(policy, *read)) {
            Ok(None) => {
                *self.cursor.lock().unwrap_or_else(PoisonError::into_inner) = None;
                Step::Done
            }
            Ok(Some(mut batch)) => {
                if let Some(tenant) = &archive.file_tenant {
                    batch.set_file_tenant(tenant);
                }
                let archiver = Arc::clone(&archive.archiver);
                let offloader = archive.offloader.clone();
                let timeout = archive.timeout;
                let done = Arc::clone(&archive.done);
                let task = tokio::spawn(async move {
                    batch
                        .archive(offloader.as_deref(), archiver.as_ref(), timeout)
                        .await;
                    done.notify_one();
                    batch
                });
                *archive
                    .in_flight
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = Some(task);
                Step::Archiving
            }
            Err(error) => {
                tracing::warn!(%error, "harvest-sqlite retention pass failed");
                tick.last_error = Some(error.to_string());
                Step::Done
            }
        }
    }

    /// Whether the batch in flight has ended, so the next step commits it.
    fn archive_ended(&self) -> bool {
        self.archive.as_ref().is_some_and(|archive| {
            archive
                .in_flight
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .is_some_and(tokio::task::JoinHandle::is_finished)
        })
    }

    /// Wait for the batch in flight to end. With no archiver it never ends.
    async fn archive_done(&self) {
        match &self.archive {
            Some(archive) => archive.done.notified().await,
            None => std::future::pending().await,
        }
    }
}

impl Retention {
    /// `policy` from the cursor of the step before, with the budget of
    /// candidate runs that the pass has not yet `read`.
    fn resumed(&self, policy: &PurgePolicy, read: u64) -> PurgePolicy {
        let cursor = self
            .cursor
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut policy = policy.clone().resume_from(cursor);
        policy.max_runs = policy.max_runs.map(|budget| budget.saturating_sub(read));
        policy
    }

    /// Whether a pass that has read `read` candidate runs has spent its
    /// budget, the Postgres `RetentionConfig::batch_size` of one tick.
    fn budget_spent(&self, read: u64) -> bool {
        self.policy
            .as_ref()
            .and_then(|policy| policy.max_runs)
            .is_some_and(|budget| read >= budget)
    }

    /// Record the last finished pass as the Postgres retention loop does.
    ///
    /// A failed pass records nothing. A dry run records its tick but no
    /// deletion, because the deletion counter confirms real deletes only.
    fn record(&self, runtime: &SqliteRuntime) {
        let status = self.status();
        let Some(tick) = status.per_shard.first() else {
            return;
        };
        if tick.last_error.is_some() {
            return;
        }
        let metrics = runtime.metrics();
        #[allow(clippy::cast_precision_loss)] // a pass of 2^53 ms is not a real case
        metrics.record_retention_tick(
            0,
            tick.candidate_count as u64,
            tick.deleted_count as u64,
            tick.duration_ms as f64 / 1000.0,
        );
        if !self.config.dry_run {
            for (name, count) in &tick.deleted_by_workflow {
                metrics.record_retention_deleted(name, *count);
            }
        }
    }

    /// Run one pass of the orphan sweep with the grace of the config.
    ///
    /// The state leaves its lock for the pass, so no guard lives across an
    /// await. Only the driver task runs a step, so no other pass reads it.
    async fn sweep_orphans(&self, runtime: &mut SqliteRuntime, stop: &CancellationToken) {
        if !self.sweeps_orphans {
            return;
        }
        let mut state =
            std::mem::take(&mut *self.orphans.lock().unwrap_or_else(PoisonError::into_inner));
        runtime
            .run_orphan_sweep_pass(&self.config, &mut state, stop)
            .await;
        *self.orphans.lock().unwrap_or_else(PoisonError::into_inner) = state;
    }
}

/// Reclaim each orphaned `DELIVERED` delivery at the start of a pass with
/// a history archiver. A pass with none reclaims them in its purge.
///
/// The Postgres tick runs the reclaim before its candidates, and a failed
/// reclaim fails the tick. So a failure here records the error and ends the
/// pass. Returns `false` then.
fn reclaim_orphaned_deliveries(
    runtime: &mut SqliteRuntime,
    tick: &mut RetentionTickResult,
) -> bool {
    match runtime.reclaim_orphaned_deliveries() {
        Ok(_) => true,
        Err(error) => {
            tracing::warn!(%error, "harvest-sqlite retention pass failed");
            tick.last_error = Some(error.to_string());
            false
        }
    }
}

/// Delete the blobs that a purge step released from the store.
///
/// A failed read only leaks storage, as a failed delete does. The orphan
/// sweep deletes those blobs later.
async fn release(runtime: &mut SqliteRuntime, blobs: &[String]) {
    if blobs.is_empty() {
        return;
    }
    if let Err(error) = runtime.release_blobs(blobs).await {
        tracing::warn!(%error, "harvest-sqlite retention left its released blobs in the store");
    }
}

/// The purge policy of `config`, or `None` when it sets no age.
///
/// The ages are the Postgres ones: `max_age_secs`, the per-type `overrides`
/// and the per-tenant `tenant_overrides`. A tenant age alone turns the purge
/// on, as on Postgres. A summary policy demotes each purged run into a
/// summary row.
///
/// `batch_size` bounds the candidate runs of one pass, as it bounds one
/// Postgres tick on each shard. It does not set the size of a purge
/// transaction, so a large size never makes a long write.
pub fn purge_policy(config: &RetentionConfig) -> Option<PurgePolicy> {
    if config.max_age_secs.is_none()
        && config.overrides.is_empty()
        && config.tenant_overrides.is_empty()
    {
        return None;
    }
    let mut policy = PurgePolicy::new()
        .dry_run(config.dry_run)
        .run_limit(u64::try_from(config.batch_size).unwrap_or(u64::MAX));
    if let Some(summary) = config.summary {
        policy = policy.summary(summary);
    }
    if let Some(secs) = config.max_age_secs {
        policy = policy.max_age(Duration::from_secs(secs));
    }
    for (workflow, secs) in &config.overrides {
        policy = policy.override_age(workflow.clone(), Duration::from_secs(*secs));
    }
    for (tenant, secs) in &config.tenant_overrides {
        policy = policy.tenant_age(tenant.clone(), Duration::from_secs(*secs));
    }
    Some(policy)
}

/// An owned signal-with-start request. See [`SignalWithStart`].
///
/// A front process sends it to the driver of the file in its JSON form.
/// A field that a newer build adds needs `#[serde(default)]`, so the row
/// of an older front still parses.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SignalWithStartParams {
    /// The registered workflow type.
    pub workflow_name: String,
    /// The business id. It must not be blank.
    pub workflow_id: String,
    /// The input of a fresh run. An attach ignores it.
    pub input: Value,
    /// The reuse policy for a prior run of the key.
    pub reuse_policy: autumn_harvest::WorkflowIdReusePolicy,
    /// The signal name.
    pub signal_name: String,
    /// The signal payload.
    pub signal_payload: Value,
    /// An optional idempotency key. An empty key is no key.
    pub idempotency_key: Option<String>,
    /// The task queue of a new run. `None` runs on `default`.
    pub queue: Option<String>,
    /// The start source of a new run. `None` records
    /// `signal_with_start`. A webhook or a broker trigger sets its own
    /// source, as on Postgres.
    pub start_source: Option<autumn_harvest::StartSource>,
    /// The start source reference of a new run. `None` records the
    /// idempotency key, else the workflow id, as on Postgres.
    pub start_source_ref: Option<String>,
    /// Whether load shedding can refuse the run that the call would
    /// create. Only the HTTP route sets it, as on Postgres. A row of an
    /// older front has no field, and reads as `false`.
    #[serde(default)]
    pub load_shed: bool,
}

/// An owned update-with-start request. See [`UpdateWithStart`].
///
/// A front process sends it to the driver of the file in its JSON form,
/// as [`SignalWithStartParams`] does.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UpdateWithStartParams {
    /// The registered workflow type.
    pub workflow_name: String,
    /// The business id. It must not be blank.
    pub workflow_id: String,
    /// The input of a fresh run. An attach ignores it.
    pub input: Value,
    /// The reuse policy for a prior run of the key.
    pub reuse_policy: autumn_harvest::WorkflowIdReusePolicy,
    /// The update name.
    pub update_name: String,
    /// The update input.
    pub update_input: Value,
    /// The id that `UpdateAdmitted` records.
    pub update_id: autumn_harvest::UpdateId,
    /// An optional idempotency key. An empty key is no key.
    pub idempotency_key: Option<String>,
    /// The task queue of a new run. `None` runs on `default`.
    pub queue: Option<String>,
    /// Whether load shedding can refuse the run that the call would
    /// create. Only the HTTP route sets it, as on Postgres. A row of an
    /// older front has no field, and reads as `false`.
    #[serde(default)]
    pub load_shed: bool,
}

/// The most continue-as-new hops that a `/result` walk follows, as on
/// Postgres.
pub const MAX_CHAIN_HOPS: usize = 128;

/// The most retry hops that one walk of a retry chain follows, as on
/// Postgres (issue #843).
pub const MAX_RETRY_HOPS: usize = autumn_harvest::RETRY_CHAIN_MAX_DEPTH;

/// A run that a start or a signal-with-start resolved to, with its state at
/// that moment (issue #2489).
///
/// The driver reads the state in the same command, so no drive runs between
/// the write and the read. The response then reports the state that the
/// write left, as on Postgres.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Started<T> {
    /// The outcome of the write.
    pub outcome: T,
    /// The state of the run right after the write.
    pub state: String,
    /// The business id of the run. A start with no id gets one.
    pub workflow_id: Option<String>,
}

/// The result of an admitted start, and the state of the run that it
/// started, if any.
#[derive(Debug)]
pub struct Admitted {
    /// What the runtime did with the start.
    pub admission: Admission,
    /// The run that the start created or found, or that a full batch
    /// started. `None` while a debounce, a batch or a throttle holds it.
    pub started: Option<Started<ExecutionId>>,
}

impl Admitted {
    /// Read the state of the run of `admission`, if it has one.
    fn read(runtime: &SqliteRuntime, admission: Admission) -> Self {
        let exec = match &admission {
            Admission::Started(outcome) => Some(outcome.exec_id),
            Admission::Batched(batch) => batch.flushed,
            _ => None,
        };
        Self {
            started: exec.map(|exec| Started::read(runtime, exec, exec)),
            admission,
        }
    }
}

impl<T> Started<T> {
    /// Read the state and the business id of `exec` right after a write.
    ///
    /// A failed read reports `RUNNING` and no id, because a committed start
    /// must not answer an error. A client would retry it and start a second
    /// run.
    fn read(runtime: &SqliteRuntime, exec: ExecutionId, outcome: T) -> Self {
        let summary = runtime.describe(exec).ok().map(|row| row.summary);
        Self {
            outcome,
            state: summary
                .as_ref()
                .and_then(|summary| summary.state.value().cloned())
                .unwrap_or_else(|| "RUNNING".to_owned()),
            workflow_id: summary.and_then(|summary| summary.workflow_id.into_value()),
        }
    }
}

/// A signal that reached a run (issue #2489).
#[derive(Debug, Clone, Copy)]
pub struct RoutedSignal {
    /// The run that took the signal. It is a retry when the signal named a
    /// failed run (issue #843).
    pub exec: ExecutionId,
    /// `false` when the idempotency key was already delivered.
    pub delivered: bool,
}

/// The answer to a cancel or a terminate (issue #2489).
#[derive(Debug, Clone)]
pub struct StopAck {
    /// The run that the request acted on.
    pub exec: ExecutionId,
    /// The state of that run after the request.
    pub state: String,
    /// The reason that the run keeps.
    pub reason: String,
    /// `false` when an earlier request already did the same.
    pub newly: bool,
}

/// A signal by business key, with the run that the key resolved to
/// (issue #2489).
///
/// The driver resolves the key and delivers the signal in one command, so
/// no other write runs between them. The answer then names the run that
/// governed the delivery.
#[derive(Debug)]
pub struct KeyedSignal {
    /// The run that the key resolved to: the running run of the key, or
    /// else the newest, as on Postgres. `None` when the key has no run.
    pub resolved: Option<ExecutionId>,
    /// The delivery, or the refusal.
    pub delivery: SqliteResult<SignalDelivery>,
}

/// An update that the driver ran on a run (issue #2489).
#[derive(Debug, Clone)]
pub struct RoutedUpdate {
    /// The run that took the update.
    pub exec: ExecutionId,
    /// The admitted update.
    pub update: AdmittedUpdate,
}

/// One request to the driver task.
pub enum Command {
    Start {
        workflow_name: String,
        input: Value,
        options: StartOptions,
        reply: oneshot::Sender<SqliteResult<Started<StartOutcome>>>,
    },
    /// Start a run, or hold it under the admission options of its type.
    Admit {
        workflow_name: String,
        input: Value,
        options: StartOptions,
        reply: oneshot::Sender<SqliteResult<Admitted>>,
    },
    /// Return any run of the key, or else start one (issue #2470).
    StartOnce {
        workflow_name: String,
        input: Value,
        options: StartOptions,
        reply: oneshot::Sender<SqliteResult<StartOutcome>>,
    },
    SignalWithStart {
        request: SignalWithStartParams,
        reply: oneshot::Sender<SqliteResult<Started<SignalWithStartOutcome>>>,
    },
    UpdateWithStart {
        request: UpdateWithStartParams,
        reply: oneshot::Sender<SqliteResult<UpdateWithStartOutcome>>,
    },
    Signal {
        exec: ExecutionId,
        name: String,
        payload: Value,
        idempotency_key: Option<String>,
        reply: oneshot::Sender<SqliteResult<RoutedSignal>>,
    },
    SignalByWorkflowId {
        workflow_name: String,
        workflow_id: String,
        name: String,
        payload: Value,
        idempotency_key: Option<String>,
        reply: oneshot::Sender<KeyedSignal>,
    },
    Cancel {
        exec: ExecutionId,
        reason: String,
        reply: oneshot::Sender<SqliteResult<StopAck>>,
    },
    Terminate {
        exec: ExecutionId,
        reason: String,
        reply: oneshot::Sender<SqliteResult<StopAck>>,
    },
    Query {
        exec: ExecutionId,
        name: String,
        args: Value,
        reply: oneshot::Sender<QueryFuture>,
    },
    Update {
        exec: ExecutionId,
        name: String,
        input: Value,
        reply: oneshot::Sender<SqliteResult<RoutedUpdate>>,
    },
    /// Run a [`Job`] on the runtime (issue #2471).
    Run(Job),
    /// Apply the result of a remote attempt from the task market.
    ApplyRemote {
        result: autumn_harvest_sqlite::RemoteResult,
        reply: oneshot::Sender<SqliteResult<bool>>,
    },
    /// Apply the verdict of a remote decision from the task market. The
    /// reply says whether the row of the verdict may go.
    ApplyRemoteDecision {
        /// Boxed: a verdict is far larger than each other command.
        verdict: Box<autumn_harvest_sqlite::RemoteVerdict>,
        reply: oneshot::Sender<SqliteResult<bool>>,
    },
    /// Answer at the next idle point: after a pass that made no progress.
    /// A wake sweep sends it to run a woken tenant until it blocks.
    Settle { reply: oneshot::Sender<()> },
    /// Stop the loop. `reply` fires once the runtime is dropped, so the
    /// writer lock is free.
    Shutdown { reply: Option<oneshot::Sender<()>> },
}

/// The running driver task.
pub struct Driver {
    pub sender: mpsc::Sender<Command>,
    task: Option<tokio::task::JoinHandle<()>>,
    /// The stream hub of the file. The runtime gives it each live chunk and
    /// each durable wake, and the hub closes when the runtime drops.
    pub hub: Arc<StreamHub>,
}

impl Driver {
    /// Open the Harvest file and register every definition on it.
    ///
    /// It blocks on file IO, so the caller runs it on a blocking thread. A
    /// registration panic names the unsupported feature. It must fail the
    /// boot, so it is caught and returned.
    ///
    /// # Errors
    ///
    /// Returns the open error, such as a writer lock that another process
    /// holds, or the registration panic message.
    pub(crate) fn open(path: &Path, registry: &Registry) -> Result<SqliteRuntime, String> {
        Self::open_with(path, registry, false)
    }

    /// As [`open`](Self::open). With `replicated`, the runtime never
    /// checkpoints, because a replicator ships the file.
    ///
    /// # Errors
    ///
    /// As [`open`](Self::open).
    pub(crate) fn open_with(
        path: &Path,
        registry: &Registry,
        replicated: bool,
    ) -> Result<SqliteRuntime, String> {
        let opened = if replicated {
            SqliteRuntime::open_replicated(path)
        } else {
            SqliteRuntime::open(path)
        };
        Self::prepare(path, registry, opened)
    }

    /// As [`open_with`](Self::open_with), behind the write fence of a fleet
    /// tenant. The open records the epoch of the fence in the file.
    ///
    /// # Errors
    ///
    /// A closed fence, or a file that records a newer epoch, refuses the
    /// open with [`SqliteError::Fenced`]. Any other refusal is
    /// [`HarvestSqliteError::Tenant`](super::HarvestSqliteError::Tenant).
    pub(crate) fn open_fenced(
        path: &Path,
        registry: &Registry,
        replicated: bool,
        fence: Arc<dyn autumn_harvest_sqlite::fence::WriteFence>,
    ) -> Result<SqliteRuntime, super::HarvestSqliteError> {
        let opened = if replicated {
            SqliteRuntime::open_replicated_fenced(path, fence)
        } else {
            SqliteRuntime::open_fenced(path, fence)
        };
        // A held lock keeps its type, so the fleet can name the sibling.
        if let Err(error @ (SqliteError::Fenced { .. } | SqliteError::DatabaseLocked { .. })) =
            opened
        {
            return Err(super::HarvestSqliteError::Sqlite(error));
        }
        Self::prepare(path, registry, opened).map_err(super::HarvestSqliteError::Tenant)
    }

    /// Register every definition of `registry` on an opened runtime.
    fn prepare(
        path: &Path,
        registry: &Registry,
        opened: SqliteResult<SqliteRuntime>,
    ) -> Result<SqliteRuntime, String> {
        let mut runtime = opened.map_err(|error| {
            format!(
                "cannot open the Harvest SQLite database {}: {error}",
                path.display()
            )
        })?;
        // The recorder goes in before the first drive, so that no start
        // goes to the default recorder.
        runtime.set_metrics(Arc::clone(&registry.metrics));
        runtime.set_load_shedder(registry.load_shedder.clone());
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            register(&mut runtime, registry);
        }))
        .map_err(autumn_harvest::error::panic_message)?;
        // A file that cannot share the registry would miss each force and
        // each trip of the process. So the open fails, and the file reads as
        // unavailable, never as held.
        if let Some(shared) = &registry.circuit_breakers
            && !runtime.share_circuit_breakers(shared)
        {
            return Err(format!(
                "the circuit breaker policies of {} differ from the shared registry",
                path.display()
            ));
        }
        runtime.share_rate_gauges(&registry.rate_gauges);
        runtime.set_schedules_enabled(registry.scheduler_enabled);
        runtime.set_max_concurrent_sessions(registry.max_sessions);
        runtime.set_max_concurrent_activities(registry.max_activities);
        // With a task market, the driver claims and decides only the served
        // queues. The market takes each other task and decision.
        let market = registry.relay.as_ref().and_then(|relay| relay.market());
        runtime.set_served_queues(registry.driver_queues());
        runtime.set_decision_market(market.is_some());
        // The first market sync adopts the claimed decisions of the file.
        // Until then a keyed run of this driver waits. So does an inline
        // cycle of a run with an open local activity.
        if market.is_some() {
            runtime.expect_decision_adoption();
        }
        runtime.set_worker_build(registry.worker_build.clone());
        runtime.set_task_outcomes(Some(Arc::clone(&registry.task_outcomes)));
        runtime
            .set_worker_labels(registry.worker_labels.clone())
            .map_err(|error| format!("cannot set the worker labels: {error}"))?;
        runtime.set_cost_hold(registry.cost_hold.clone());
        runtime.set_worker_id(registry.worker_id.clone());
        runtime.set_write_ledger(registry.write_ledger.clone());
        runtime.set_max_workflow_pause_duration(registry.max_workflow_pause_duration);
        runtime.set_workflow_task_timeout(registry.workflow_task_timeout);
        runtime.set_eager_activity_start(registry.eager_activity_start);
        runtime.set_poison_pill_threshold(registry.poison_pill_threshold);
        runtime.set_run_ceilings(registry.run_ceilings);
        runtime.set_start_idempotency_window(registry.start_idempotency_window);
        runtime.set_run_defaults(Arc::clone(&registry.run_defaults));
        runtime.set_run_default_store(registry.fleet_store.clone());
        runtime
            .set_payload_codecs(registry.codecs.clone())
            .map_err(|error| format!("cannot install the payload codecs: {error}"))?;
        runtime
            .set_payload_offloader(registry.payload_offloader.clone())
            .map_err(|error| format!("cannot install the payload store: {error}"))?;
        runtime.set_payload_ref_scope(registry.payload_ref_scope.clone());
        runtime.set_codec_rotation_batch_size(registry.codec_rotation_batch_size);
        runtime
            .sync_completion_triggers(&registry.completion_triggers)
            .map_err(|error| format!("cannot sync the completion triggers: {error}"))?;
        runtime.set_completion_callback_config(registry.completion_callbacks.clone());
        Ok(runtime)
    }

    /// A runtime in memory that decides the claimed decisions of the task
    /// market, with each definition of `registry`. It drives no run.
    ///
    /// # Errors
    ///
    /// Returns the refusal of a definition, as a driver open does.
    pub(crate) fn decider(registry: &Registry) -> Result<SqliteRuntime, String> {
        let mut runtime = Self::prepare(
            Path::new(":memory:"),
            registry,
            SqliteRuntime::open_in_memory(),
        )?;
        runtime.set_served_queues(None);
        runtime.set_decision_market(false);
        // The market already matched the build of the claim. The serving
        // loop names that build on each verdict.
        runtime.set_worker_build(String::new());
        Ok(runtime)
    }

    /// Upsert each code schedule of `registry` (issue #2471).
    ///
    /// The control Harvest calls it once at open. A disabled scheduler
    /// upserts none, as on Postgres, where the scheduler upserts them.
    ///
    /// # Errors
    ///
    /// Returns a message that names the schedule and the refusal, such as an
    /// unknown workflow or a field that this backend cannot honour.
    pub(crate) fn upsert_code_schedules(
        runtime: &mut SqliteRuntime,
        registry: &Registry,
    ) -> Result<(), String> {
        if !registry.scheduler_enabled {
            return Ok(());
        }
        for schedule in &registry.schedules {
            runtime.upsert_schedule(schedule).map_err(|error| {
                format!(
                    "cannot register the schedule of {} on SQLite: {error}",
                    schedule.workflow_name
                )
            })?;
        }
        Ok(())
    }

    /// Start the drive loop as a task on the app's runtime.
    ///
    /// An activity then runs where the rest of the app runs. A task that it
    /// spawns, such as a fleet open, lives on the app's runtime too.
    ///
    /// This loop reloads the shared run-default cache from its file. A
    /// tenant loop never does, so each tenant reads the overrides of the
    /// control file.
    ///
    /// In slot mode, `relay` gets the pending external requests of the
    /// control file after each pass.
    pub(crate) fn start(
        mut runtime: SqliteRuntime,
        tick: Duration,
        retention: Arc<Retention>,
        relay: Option<Arc<super::relay::Relay>>,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(COMMAND_BACKLOG);
        let relay = relay.map(|relay| (relay, sender.downgrade()));
        let hub = feed_hub(&mut runtime);
        let notes_hub = Arc::clone(&hub);
        let stop = CancellationToken::new();
        let task = tokio::spawn(async move {
            let reply = DRIVER_TASK
                .scope(
                    (),
                    drive(
                        runtime,
                        receiver,
                        tick,
                        &stop,
                        &retention,
                        Role::Control,
                        notes_hub,
                        relay,
                    ),
                )
                .await;
            // `drive` owned the runtime, so the lock is released by now.
            if let Some(reply) = reply {
                let _ = reply.send(());
            }
        });
        Self {
            sender,
            task: Some(task),
            hub,
        }
    }

    /// Start the drive loop of one fleet tenant (issue #2472).
    ///
    /// The loop runs with `key` as [`HarvestTenant::current`]. It stops when
    /// `stop` fires, after the command or pass in flight. The caller hands
    /// the task to the fleet, which waits for it before the tenant closes.
    /// `on_exit` runs when the task ends or is aborted. `wake` gets the
    /// next wake time of the file at each idle point and at the stop.
    ///
    /// [`HarvestTenant::current`]: super::HarvestTenant::current
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_tenant(
        mut runtime: SqliteRuntime,
        tick: Duration,
        retention: Arc<Retention>,
        key: FleetDbKey,
        stop: CancellationToken,
        on_exit: Box<dyn FnOnce() + Send>,
        wake: Option<WakeReport>,
        relay: Option<Arc<super::relay::Relay>>,
    ) -> (
        mpsc::Sender<Command>,
        tokio::task::JoinHandle<()>,
        Arc<StreamHub>,
    ) {
        let (sender, receiver) = mpsc::channel(COMMAND_BACKLOG);
        let relay = relay.map(|relay| (relay, sender.downgrade()));
        let hub = feed_hub(&mut runtime);
        let notes_hub = Arc::clone(&hub);
        let task = tokio::spawn(super::fleet::scoped(key, async move {
            // Declared first, so it runs last: after the runtime drops, on a
            // return and on an abort alike.
            let _exit = OnExit(Some(on_exit));
            let reply = DRIVER_TASK
                .scope(
                    (),
                    drive(
                        runtime,
                        receiver,
                        tick,
                        &stop,
                        &retention,
                        Role::Tenant(wake),
                        notes_hub,
                        relay,
                    ),
                )
                .await;
            if let Some(reply) = reply {
                let _ = reply.send(());
            }
        }));
        (sender, task, hub)
    }

    /// Stop the drive loop and wait for it.
    ///
    /// The loop finishes the command or pass in flight first. Dropping the
    /// runtime releases the writer lock. A task still `RUNNING` is reclaimed
    /// by the next open, so its activity runs again (at least once).
    pub(crate) async fn shutdown(mut self) {
        let _ = self.sender.send(Command::Shutdown { reply: None }).await;
        if let Some(task) = self.task.take()
            && task.await.is_err()
        {
            tracing::warn!("the harvest-sqlite driver did not stop cleanly");
        }
    }
}

/// Give the runtime a new stream hub as its progress sink, and return the
/// hub.
///
/// The runtime holds the only sink. So the hub closes when the runtime
/// drops, which is when its driver stops.
///
/// The runtime also records the change notes of its writes. The drive loop
/// gives them to the hub. A runtime that cannot record them still drives
/// its runs, and the event stream then wakes on its idle tick only.
fn feed_hub(runtime: &mut SqliteRuntime) -> Arc<StreamHub> {
    let hub = Arc::new(StreamHub::default());
    runtime.set_progress_sink(Some(Arc::new(HubSink(Arc::clone(&hub)))));
    if let Err(error) = runtime.record_change_notes(true) {
        tracing::warn!(error = %error, "harvest-sqlite cannot record its change notes");
    }
    hub
}

/// Give the change notes of the last writes to the hub.
///
/// A failed drain logs a warning. The event stream then catches the change
/// on its idle tick, as a Postgres reader does after a lost `NOTIFY`.
fn publish_notes(runtime: &SqliteRuntime, hub: &StreamHub) {
    match runtime.take_change_notes() {
        Ok(notes) if notes.is_empty() => {}
        Ok(notes) => hub.changed(&notes),
        Err(error) => {
            tracing::warn!(error = %error, "harvest-sqlite cannot drain its change notes");
        }
    }
}

/// Runs its closure when dropped.
struct OnExit(Option<Box<dyn FnOnce() + Send>>);

impl Drop for OnExit {
    fn drop(&mut self) {
        if let Some(on_exit) = self.0.take() {
            on_exit();
        }
    }
}

fn register(runtime: &mut SqliteRuntime, registry: &Registry) {
    let is_dag = |name: &str| registry.dags.iter().any(|dag| dag.name == name);
    // `register_dag` registers the shadow workflow of each DAG, with the
    // DAG checks of the Postgres builder (issue #2934).
    for workflow in registry.workflows.iter().filter(|info| !is_dag(info.name)) {
        // The build warns once about an unserved `mcp` flag (issue #2609).
        // A per-registration warning would repeat for each tenant reopen.
        runtime.register_workflow_mcp_served(workflow);
    }
    for activity in &registry.activities {
        runtime.register_activity(activity);
    }
    for dag in &registry.dags {
        runtime.register_dag_mcp_served(dag);
    }
    for update in &registry.updates {
        runtime.register_update(update);
    }
    for signal in &registry.signals {
        runtime.register_signal_handler(signal);
    }
    for query in &registry.queries {
        runtime.register_query(query);
    }
    runtime.set_workflow_log_policy(registry.log_policy);
    runtime.set_shared_state(Arc::clone(&registry.state));
}

/// What a drive loop serves.
enum Role {
    /// The control file. Its loop reloads the shared run-default cache.
    Control,
    /// A fleet tenant, with the report of its next wake time.
    Tenant(Option<WakeReport>),
}

/// The last error text of a repeated step, so a loop logs each error once
/// per change.
#[derive(Default)]
struct ChangeLog(Option<String>);

impl ChangeLog {
    /// Record the outcome of one try. `warn` logs an error text that differs
    /// from the last one. A success clears the last text.
    fn record(&mut self, error: Option<String>, warn: impl FnOnce(&str)) {
        let Some(text) = error else {
            self.0 = None;
            return;
        };
        if self.0.as_deref() != Some(text.as_str()) {
            warn(&text);
            self.0 = Some(text);
        }
    }
}

/// Reload the shared run-default cache when it is stale.
///
/// A failed reload keeps the last snapshot, as on Postgres. The loop logs
/// it once per change, so a broken file does not flood the log.
fn refresh_run_defaults(runtime: &SqliteRuntime, errors: &mut ChangeLog) {
    let error = runtime.refresh_run_defaults().err();
    errors.record(error.map(|error| error.to_string()), |text| {
        tracing::warn!(error = %text, "cannot reload the run-default overrides; the last snapshot stays");
    });
}

/// The relay of slot mode and a weak sender to the loop that feeds it.
type Relayed = (Arc<super::relay::Relay>, mpsc::WeakSender<Command>);

/// The drive loop. It returns on [`Command::Shutdown`], with its reply, when
/// every sender is gone, or when `stop` fires. It drops the runtime as it
/// returns.
///
/// A periodic retention runs its first pass at once, then on its interval.
/// `wake` reports the next wake time at each idle point, and once at the
/// return, before the runtime drops. `relay` gets the pending external
/// requests after each pass, with a weak sender back to this loop.
#[allow(clippy::too_many_arguments)]
async fn drive(
    mut runtime: SqliteRuntime,
    receiver: mpsc::Receiver<Command>,
    tick: Duration,
    stop: &CancellationToken,
    retention: &Retention,
    role: Role,
    hub: Arc<StreamHub>,
    relay: Option<Relayed>,
) -> Option<oneshot::Sender<()>> {
    let control = matches!(role, Role::Control);
    let mut wake = match role {
        Role::Control => None,
        Role::Tenant(wake) => wake,
    };
    let reply = drive_loop(
        &mut runtime,
        receiver,
        tick,
        stop,
        retention,
        wake.as_mut(),
        control,
        &hub,
        relay.as_ref(),
    )
    .await;
    if let Some(wake) = &mut wake {
        wake.exit(&runtime);
    }
    drop(runtime);
    reply
}

/// What the driver does with the commits of a pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PassEnd {
    /// Each commit is durable, so clients and other files can see them.
    Show,
    /// A commit still waits for its sync, for example on a full disk. The
    /// next pass syncs the file first.
    Wait,
    /// A sync failed, and the file takes no later write. So no later sync
    /// can help, and the file must open again.
    Stop,
}

impl PassEnd {
    /// `fenced` is [`SqliteRuntime::is_fenced`], and `unsynced` is
    /// [`SqliteRuntime::has_unsynced_commits`].
    ///
    /// A fenced file with no unsynced commit still shows its last commits.
    /// [`after_pass`] then stops the driver.
    const fn of(fenced: bool, unsynced: bool) -> Self {
        match (fenced, unsynced) {
            (_, false) => Self::Show,
            (false, true) => Self::Wait,
            (true, true) => Self::Stop,
        }
    }
}

/// Publish the change notes of a pass, then hand the outbox of the file to
/// the relay, and its remote tasks to the task market. Returns `true` when
/// the file is fenced, so the loop stops. [`PassEnd`] tells which commits
/// this function can show.
fn after_pass(runtime: &mut SqliteRuntime, hub: &StreamHub, relay: Option<&Relayed>) -> bool {
    match PassEnd::of(runtime.is_fenced(), runtime.has_unsynced_commits()) {
        PassEnd::Stop => return true,
        PassEnd::Wait => {
            tracing::warn!("the commits of a drive pass wait for their sync");
            return false;
        }
        PassEnd::Show => {}
    }
    publish_notes(runtime, hub);
    if runtime.is_fenced() {
        return true;
    }
    if let Some((relay, own)) = relay {
        if relay.routes() {
            relay.pass(runtime, own);
            relay.children(runtime, own);
        }
        if let Some(market) = relay.market() {
            market.pass(runtime, own);
        }
    }
    false
}

/// The body of [`drive`]. `control` reloads the run-default cache. `hub`
/// gets the change notes after each command, each pass and each retention
/// step.
#[allow(clippy::too_many_arguments)]
async fn drive_loop(
    runtime: &mut SqliteRuntime,
    mut receiver: mpsc::Receiver<Command>,
    tick: Duration,
    stop: &CancellationToken,
    retention: &Retention,
    mut wake: Option<&mut WakeReport>,
    control: bool,
    hub: &StreamHub,
    relay: Option<&Relayed>,
) -> Option<oneshot::Sender<()>> {
    let mut settles: Vec<oneshot::Sender<()>> = Vec::new();
    let mut pass_errors = ChangeLog::default();
    let mut defaults_errors = ChangeLog::default();
    let mut next_purge = retention.periodic().then(Instant::now);
    let mut purging = false;
    // An archive is in flight. Its end wakes the loop for the next step.
    let mut archiving = false;
    let mut next_rotation = Instant::now();
    loop {
        if control {
            refresh_run_defaults(runtime, &mut defaults_errors);
        }
        if purging
            || (archiving && retention.archive_ended())
            || next_purge.is_some_and(|at| Instant::now() >= at)
            || retention.take_request()
        {
            let left = retention.step(runtime, stop).await;
            publish_notes(runtime, hub);
            purging = left == Step::More;
            archiving = left == Step::Archiving;
            if archiving {
                // The pass waits for the archive, not for the interval.
                next_purge = None;
            }
            if left == Step::Done {
                retention.record(runtime);
                next_purge = retention
                    .periodic()
                    .then(|| Instant::now() + retention.every);
            }
        }
        if stop.is_cancelled() {
            return None;
        }
        for _ in 0..COMMANDS_PER_PASS {
            match receiver.try_recv() {
                Ok(Command::Shutdown { reply }) => return reply,
                Err(mpsc::error::TryRecvError::Disconnected) => return None,
                Ok(Command::Settle { reply }) => settles.push(reply),
                Ok(command) => {
                    touch(wake.as_deref_mut());
                    run_command(runtime, command, hub).await;
                    if runtime.is_fenced() {
                        return fenced_stop();
                    }
                }
                Err(mpsc::error::TryRecvError::Empty) => break,
            }
        }
        if Instant::now() >= next_rotation {
            rotate_codec_keys(runtime);
            sweep_start_keys(runtime);
            next_rotation = Instant::now() + tick;
        }
        let pass_started = jiff::Timestamp::now().as_millisecond();
        // A pass can move a healthy run while another run fails. The
        // progress then still counts, so a woken tenant never settles over
        // due work.
        let (progressed, error) = match runtime.poll_once_reporting().await {
            Ok(pass) => (pass.progressed, pass.error),
            Err(error) => (false, Some(error)),
        };
        if after_pass(runtime, hub, relay) {
            return fenced_stop();
        }
        let failed = error.is_some();
        // A broken run fails every pass. Log it once per change. A failed
        // pass waits one tick, so a broken run cannot spin the task.
        pass_errors.record(error.map(|error| error.to_string()), |text| {
            tracing::warn!(error = %text, "harvest-sqlite drive pass failed");
        });
        if progressed {
            touch(wake.as_deref_mut());
        }
        // A retention pass in progress takes its next step after a yield.
        if progressed || purging {
            // A pass can finish without awaiting anything: the store is
            // synchronous SQLite. A chain of such passes, such as a workflow
            // that keeps continuing as new, would then hold the executor. On
            // a current-thread runtime that starves HTTP handlers, timers and
            // the shutdown. Yield before the next pass.
            tokio::task::yield_now().await;
            continue;
        }
        // The idle point: the last pass made no progress.
        if let Some(wake) = wake.as_deref_mut() {
            wake.idle(runtime, pass_started);
        }
        for settle in std::mem::take(&mut settles) {
            let _ = settle.send(());
        }
        let wait = next_wait(runtime, failed, pass_started, next_purge, tick);
        tokio::select! {
            () = stop.cancelled() => return None,
            command = receiver.recv() => match command {
                None => return None,
                Some(Command::Shutdown { reply }) => return reply,
                // The next turn runs a pass, then answers at its idle point.
                Some(Command::Settle { reply }) => settles.push(reply),
                Some(command) => {
                    touch(wake.as_deref_mut());
                    run_command(runtime, command, hub).await;
                    if runtime.is_fenced() {
                        return fenced_stop();
                    }
                }
            },
            () = retention.archive_done(), if archiving => {}
            () = tokio::time::sleep(wait) => {}
        }
    }
}

/// The exit of a driver whose write fence refused a commit, or whose file
/// failed a sync over unsynced commits.
///
/// The driver never retries at the stale epoch. It returns, so the runtime
/// and its warm history drop. The queued commands drop with the receiver,
/// and each caller reads the tripped fence as `Fenced`. Only a new open
/// under a held epoch drives the file again.
fn fenced_stop() -> Option<oneshot::Sender<()>> {
    tracing::warn!("the write fence refused a commit, or a sync failed: the Harvest driver stops");
    None
}

/// Read the active codec key of the file, then run one batch of the codec
/// re-encryption sweep. The Postgres timeout scanner does both on each tick.
///
/// The read comes first and runs on each tick. So an activation reaches
/// this process within one tick, which the staleness window of a
/// retirement counts on. A failed read logs a warning and the sweep still
/// runs.
///
/// The batch runs on its own cadence, so a busy file still converges. With
/// no keyed codec, the batch sends no statement. A failed batch logs a
/// warning, and the next tick tries again from the stored cursor.
fn rotate_codec_keys(runtime: &mut SqliteRuntime) {
    if let Err(error) = runtime.refresh_active_codec_key() {
        tracing::warn!(error = %error, "harvest-sqlite codec key state refresh failed");
    }
    if let Err(error) = runtime.sweep_codec_reencryption() {
        tracing::warn!(error = %error, "harvest-sqlite codec re-encryption batch failed");
    }
}

/// Delete one batch of the start idempotency claims past their window. The
/// Postgres timeout scanner sweeps its shards the same way. A failure only
/// warns: an expired claim never dedups, so the next start writes over it.
fn sweep_start_keys(runtime: &mut SqliteRuntime) {
    if let Err(error) = runtime.sweep_expired_start_idempotency() {
        tracing::warn!(error = %error, "harvest-sqlite start idempotency sweep failed");
    }
}

/// Mark the wake report dirty: work ran since the last idle point.
fn touch(wake: Option<&mut WakeReport>) {
    if let Some(wake) = wake {
        wake.touch();
    }
}

/// Run one command, then give its change notes to the hub.
async fn run_command(runtime: &mut SqliteRuntime, command: Command, hub: &StreamHub) {
    handle(runtime, command).await;
    publish_notes(runtime, hub);
}

/// Run one command. A dropped reply means the caller left; the write stays.
async fn handle(runtime: &mut SqliteRuntime, command: Command) {
    match command {
        command @ (Command::Start { .. } | Command::Admit { .. } | Command::StartOnce { .. }) => {
            handle_start(runtime, command);
        }
        Command::SignalWithStart { request, reply } => {
            let _ = reply.send(signal_with_start(runtime, request));
        }
        Command::Signal {
            exec,
            name,
            payload,
            idempotency_key,
            reply,
        } => {
            let routed = signal(runtime, exec, &name, payload, idempotency_key.as_deref());
            let _ = reply.send(routed);
        }
        Command::SignalByWorkflowId {
            workflow_name,
            workflow_id,
            name,
            payload,
            idempotency_key,
            reply,
        } => {
            let resolved = resolve_key(runtime, &workflow_name, &workflow_id);
            let delivery = signal_by_workflow_id(
                runtime,
                &workflow_name,
                &workflow_id,
                &name,
                payload,
                idempotency_key.as_deref(),
            );
            let _ = reply.send(KeyedSignal { resolved, delivery });
        }
        Command::Cancel {
            exec,
            reason,
            reply,
        } => {
            let _ = reply.send(cancel(runtime, exec, &reason));
        }
        Command::Terminate {
            exec,
            reason,
            reply,
        } => {
            let _ = reply.send(terminate(runtime, exec, &reason));
        }
        Command::Query {
            exec,
            name,
            args,
            reply,
        } => {
            // The replay runs on the caller's task. The driver only reads the
            // rows it needs, so a slow query never holds the writer.
            let replay: QueryFuture = match live_attempt(runtime, exec) {
                Ok(exec) => Box::pin(runtime.query(exec, &name, args)),
                Err(error) => Box::pin(std::future::ready(Err(error))),
            };
            let _ = reply.send(replay);
        }
        Command::Update {
            exec,
            name,
            input,
            reply,
        } => {
            let routed = match live_attempt(runtime, exec) {
                Ok(exec) => runtime
                    .update_admitted(exec, &name, input)
                    .await
                    .map(|update| RoutedUpdate { exec, update }),
                Err(error) => Err(error),
            };
            let _ = reply.send(routed);
        }
        Command::UpdateWithStart { request, reply } => {
            let outcome = runtime
                .update_with_start(UpdateWithStart {
                    workflow_name: &request.workflow_name,
                    workflow_id: &request.workflow_id,
                    input: request.input,
                    reuse_policy: request.reuse_policy,
                    update_name: &request.update_name,
                    update_input: request.update_input,
                    update_id: request.update_id,
                    idempotency_key: request.idempotency_key.as_deref(),
                    tenant: None,
                    queue: request.queue.as_deref(),
                    load_shed: request.load_shed,
                })
                .await;
            let _ = reply.send(outcome);
        }
        // `drive_loop` takes a shutdown and a settle before it calls
        // `handle`. `job` ignores both.
        command => job(runtime, command).await,
    }
}

/// Handle a command that starts or holds a run.
fn handle_start(runtime: &mut SqliteRuntime, command: Command) {
    match command {
        Command::Start {
            workflow_name,
            input,
            options,
            reply,
        } => {
            let started = runtime
                .start_workflow_with_options(&workflow_name, input, options)
                .map(|outcome| Started::read(runtime, outcome.exec_id, outcome));
            let _ = reply.send(started);
        }
        Command::Admit {
            workflow_name,
            input,
            options,
            reply,
        } => {
            let admitted = runtime
                .admit_start(&workflow_name, input, options)
                .map(|admission| Admitted::read(runtime, admission));
            let _ = reply.send(admitted);
        }
        Command::StartOnce {
            workflow_name,
            input,
            options,
            reply,
        } => {
            let _ = reply.send(start_once(runtime, &workflow_name, input, options));
        }
        _ => {}
    }
}

/// Run one job. A panic in it must not end the driver. The job's reply
/// drops, so its caller gets `Stopped` for that call only.
/// Handle a job: a closure, or the apply of a remote result.
async fn job(runtime: &mut SqliteRuntime, command: Command) {
    match command {
        Command::Run(job) => run_job(runtime, job),
        Command::ApplyRemote { result, reply } => {
            let _ = reply.send(runtime.apply_remote_result(&result).await);
        }
        Command::ApplyRemoteDecision { verdict, reply } => {
            let _ = reply.send(apply_decision(runtime, verdict).await);
        }
        _ => {}
    }
}

/// Apply the remote `verdict`, and answer whether its market row may go.
///
/// The row stays while its decision waits: the settle of a body that ran
/// failed, or the run is paused. The market then gives the same verdict
/// again. A failed settle of a verdict that ran no body drops its decision.
/// Its row then goes too, so no later sync adopts the row again.
pub(super) async fn apply_decision(
    runtime: &mut SqliteRuntime,
    verdict: Box<autumn_harvest_sqlite::RemoteVerdict>,
) -> SqliteResult<bool> {
    let decision_id = verdict.decision_id.clone();
    let applied = runtime.apply_remote_decision(*verdict).await;
    let waits = runtime.remote_decision_waits(&decision_id);
    match applied {
        // A cut that counted its strike answers with this error.
        Err(error @ autumn_harvest_sqlite::SqliteError::WorkflowTaskTimedOut { .. }) => Err(error),
        Err(error) if waits => Err(error),
        Err(error) => {
            tracing::warn!(%error, "harvest-sqlite drops a remote verdict whose settle failed");
            Ok(true)
        }
        Ok(_) => Ok(!waits),
    }
}

fn run_job(runtime: &mut SqliteRuntime, job: Job) {
    if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job(runtime))) {
        tracing::error!(
            panic = %autumn_harvest::error::panic_message(panic),
            "a harvest-sqlite driver job panicked"
        );
    }
}

/// Signal the live attempt of `exec`.
fn signal(
    runtime: &mut SqliteRuntime,
    exec: ExecutionId,
    name: &str,
    payload: Value,
    idempotency_key: Option<&str>,
) -> SqliteResult<RoutedSignal> {
    let exec = live_attempt(runtime, exec)?;
    runtime
        .send_signal_idempotent(exec, name, payload, idempotency_key)
        .map(|delivered| RoutedSignal { exec, delivered })
}

fn state_of(runtime: &SqliteRuntime, exec: ExecutionId) -> SqliteResult<String> {
    Ok(runtime
        .describe(exec)?
        .summary
        .state
        .into_value()
        .unwrap_or_default())
}

/// The live attempt of `exec` (issue #843).
///
/// A `FAILED` run that started a workflow retry hands each write to that
/// retry, as on Postgres. The walk follows the retry chain only. A
/// `CONTINUED_AS_NEW` run is not routed, as on Postgres. A retry row that is
/// gone ends the walk at the run before it.
///
/// # Errors
///
/// Returns [`SqliteError::RetryChainTooDeep`] past [`MAX_RETRY_HOPS`]. The
/// walk fails closed, so a write never lands on a failed run while its
/// retry runs on.
pub(super) fn live_attempt(
    runtime: &SqliteRuntime,
    exec: ExecutionId,
) -> SqliteResult<ExecutionId> {
    let mut current = exec;
    for _ in 0..MAX_RETRY_HOPS {
        if state_of(runtime, current)? != "FAILED" {
            return Ok(current);
        }
        let Some(next) = runtime.successor(current)? else {
            return Ok(current);
        };
        match runtime.describe(next) {
            Ok(_) => current = next,
            Err(SqliteError::ExecutionNotFound(_)) => return Ok(current),
            Err(error) => return Err(error),
        }
    }
    if state_of(runtime, current)? == "FAILED" && runtime.successor(current)?.is_some() {
        return Err(SqliteError::RetryChainTooDeep {
            exec_id: exec,
            max_depth: MAX_RETRY_HOPS,
        });
    }
    Ok(current)
}

/// Return the newest run of the key in `options`, in any state, or else
/// start one (issue #2470).
///
/// The outbox relay starts each row with this. A sealed prior, such as a
/// terminated run, counts too. A redelivery after a crash therefore never
/// runs a start twice. The driver runs one command at a time, so no write
/// comes between the check and the start.
///
/// A debounce, a batch or a throttle never holds the start, as on Postgres.
///
/// # Errors
///
/// Returns [`SqliteError::BlankWorkflowId`] when the key has no id. A start
/// with no id would run again on each redelivery.
fn start_once(
    runtime: &mut SqliteRuntime,
    workflow_name: &str,
    input: Value,
    options: StartOptions,
) -> SqliteResult<StartOutcome> {
    let Some(workflow_id) = options
        .workflow_id
        .clone()
        .filter(|id| !id.trim().is_empty())
    else {
        return Err(SqliteError::BlankWorkflowId);
    };
    if let Some(exec_id) = runtime.newest_run_of_key(workflow_name, &workflow_id)? {
        return Ok(StartOutcome {
            exec_id,
            created: false,
            deduplicated: false,
        });
    }
    runtime.start_workflow_undeferred(workflow_name, input, options)
}

/// Run a signal-with-start, and read the state that it left.
fn signal_with_start(
    runtime: &mut SqliteRuntime,
    request: SignalWithStartParams,
) -> SqliteResult<Started<SignalWithStartOutcome>> {
    let outcome = runtime.signal_with_start_sourced(
        SignalWithStart {
            workflow_name: &request.workflow_name,
            workflow_id: &request.workflow_id,
            input: request.input,
            reuse_policy: request.reuse_policy,
            signal_name: &request.signal_name,
            signal_payload: request.signal_payload,
            idempotency_key: request.idempotency_key.as_deref(),
            tenant: None,
            queue: request.queue.as_deref(),
            load_shed: request.load_shed,
        },
        request
            .start_source
            .unwrap_or(autumn_harvest::StartSource::SignalWithStart),
        request.start_source_ref.as_deref(),
    )?;
    Ok(Started::read(runtime, outcome.exec_id, outcome))
}

/// The run of a `(workflow_name, workflow_id)` key: the live run, `RUNNING`
/// or `PAUSED`, or else the newest, as on Postgres. `None` when the key has no run or the read
/// fails. The answer then carries no header, and the signal reports the
/// error.
fn resolve_key(
    runtime: &SqliteRuntime,
    workflow_name: &str,
    workflow_id: &str,
) -> Option<ExecutionId> {
    let key = autumn_harvest_sqlite::ExecutionFilter::new()
        .workflow_name(workflow_name.to_owned())
        .workflow_id(workflow_id.to_owned())
        .limit(1);
    [key.clone().state("RUNNING").state("PAUSED"), key]
        .iter()
        .find_map(|filter| {
            runtime
                .list_executions(filter)
                .ok()?
                .executions
                .first()
                .and_then(autumn_harvest_sqlite::ExecutionSummary::execution_id)
        })
}

/// Signal the run of a `(workflow_name, workflow_id)` key.
///
/// A key that names a failed run hands the signal to its live retry, as on
/// Postgres (issue #843). A retry has its own workflow id, so the key lookup
/// cannot find it.
fn signal_by_workflow_id(
    runtime: &mut SqliteRuntime,
    workflow_name: &str,
    workflow_id: &str,
    name: &str,
    payload: Value,
    idempotency_key: Option<&str>,
) -> SqliteResult<SignalDelivery> {
    let refused = match runtime.send_signal_by_workflow_id(
        workflow_name,
        workflow_id,
        name,
        payload.clone(),
        idempotency_key,
    ) {
        Err(SqliteError::WorkflowNotRunning {
            execution_id,
            state,
        }) => (execution_id, state),
        other => return other,
    };
    let target = live_attempt(runtime, refused.0)?;
    if target == refused.0 {
        return Err(SqliteError::WorkflowNotRunning {
            execution_id: refused.0,
            state: refused.1,
        });
    }
    let delivered = runtime.send_signal_idempotent(target, name, payload, idempotency_key)?;
    Ok(SignalDelivery {
        exec_id: target,
        delivered,
    })
}

/// The answer to a request that finds the run terminal: Postgres answers it
/// as a no-op (issue #1456). The stored error wins over the state phrase.
fn already_stopped(runtime: &SqliteRuntime, exec: ExecutionId) -> SqliteResult<StopAck> {
    let row = runtime.describe(exec)?;
    let state = row.summary.state.into_value().unwrap_or_default();
    let reason = row.error.into_value().unwrap_or_else(|| {
        autumn_harvest::CancelledWorkflowExecution::default_idempotent_reason(&state)
    });
    Ok(StopAck {
        exec,
        state,
        reason,
        newly: false,
    })
}

/// A cooperative cancel of the live attempt of `exec`. A paused run ends
/// `CANCELLED` in the call, as on Postgres.
///
/// A cancelled run and a repeat request answer as no-ops, with the reason
/// that the run keeps. A completed, failed or terminated run is refused, as
/// on Postgres.
fn cancel(runtime: &mut SqliteRuntime, exec: ExecutionId, reason: &str) -> SqliteResult<StopAck> {
    let exec = live_attempt(runtime, exec)?;
    // A run past its deadline ends `TIMED_OUT` first, as every other write
    // does. A repeat cancel then answers `409`, not a stale `RUNNING`.
    runtime.seal_if_overdue(exec)?;
    if state_of(runtime, exec)? == "CANCELLED" {
        return already_stopped(runtime, exec);
    }
    let newly = runtime.pending_cancel_reason(exec)?.is_none();
    if newly {
        runtime.cancel(exec, reason)?;
    }
    // A cancel of a paused run ends it at once, as on Postgres.
    if state_of(runtime, exec)? == "CANCELLED" {
        let mut ack = already_stopped(runtime, exec)?;
        ack.newly = newly;
        return Ok(ack);
    }
    let reason = runtime.pending_cancel_reason(exec)?.unwrap_or_default();
    Ok(StopAck {
        exec,
        state: "RUNNING".to_owned(),
        reason,
        newly,
    })
}

/// A terminate of the live attempt of `exec`. A terminal run answers as a
/// no-op, as on Postgres.
fn terminate(
    runtime: &mut SqliteRuntime,
    exec: ExecutionId,
    reason: &str,
) -> SqliteResult<StopAck> {
    let exec = live_attempt(runtime, exec)?;
    match runtime.terminate(exec, reason) {
        Ok(()) => {
            let mut ack = already_stopped(runtime, exec)?;
            ack.newly = true;
            Ok(ack)
        }
        // A run past its deadline ends `TIMED_OUT` in the same call.
        Err(SqliteError::WorkflowNotRunning { .. }) => already_stopped(runtime, exec),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    // The `#[workflow]` macro needs an `async fn`.
    #![allow(clippy::unused_async)]

    use super::*;
    use autumn_harvest::prelude::*;

    /// A failed sync closes the file while its commits still wait. The next
    /// pass cannot sync them, so the driver stops and does not wait.
    #[test]
    fn a_pass_over_a_closed_file_stops_the_driver() {
        assert_eq!(PassEnd::of(true, true), PassEnd::Stop);
        assert_eq!(PassEnd::of(false, true), PassEnd::Wait);
        assert_eq!(PassEnd::of(true, false), PassEnd::Show);
        assert_eq!(PassEnd::of(false, false), PassEnd::Show);
    }

    /// Continues as new forever. Each pass makes progress, and no pass
    /// awaits anything outside the store.
    #[workflow]
    async fn forever(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
        ctx.continue_as_new(serde_json::json!(n + 1))
            .await
            .map_err(|error| error.to_string())?;
        Ok(n)
    }

    /// Waits for a signal that never comes, so a run stays `RUNNING`.
    #[workflow]
    async fn parked(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
        ctx.wait_for_signal("never")
            .await
            .map_err(|error| error.to_string())?;
        Ok(n)
    }

    /// Debounced on `input.k`.
    #[workflow(debounce(key = "input.k", window = "1h"))]
    async fn held(ctx: &WorkflowContext, input: serde_json::Value) -> Result<i64, String> {
        let _ = ctx;
        Ok(input["k"].as_i64().unwrap_or(0))
    }

    /// The outbox relay starts a run at once, as on Postgres. A debounce of
    /// the type does not hold it, and a plain start is still refused.
    #[test]
    fn start_once_skips_the_options_that_hold_a_start() {
        let mut runtime = SqliteRuntime::open_in_memory().expect("open");
        runtime.register_workflow(&held_info());
        let options = StartOptions::new().workflow_id("o-1");
        let input = serde_json::json!({ "k": 1 });
        let started = start_once(&mut runtime, "held", input, options).unwrap();
        assert!(started.created);
        assert_eq!(runtime.pending_starts().unwrap().len(), 0);
        assert!(matches!(
            runtime.start_workflow("held", serde_json::json!({ "k": 2 })),
            Err(SqliteError::DeferrableStart { .. })
        ));
    }

    /// `StartOnce` returns any run of the key, a sealed one too. It starts
    /// a run only for a key with none (issue #2470).
    #[test]
    fn start_once_returns_any_run_of_the_key() {
        let dir = tempfile::tempdir().expect("temp dir");
        let mut runtime = SqliteRuntime::open(dir.path().join("h.db")).expect("open");
        runtime.register_workflow(&parked_info());
        let key = |id: &str| StartOptions::new().workflow_id(id);

        let first = start_once(&mut runtime, "parked", serde_json::json!(1), key("k")).unwrap();
        assert!(first.created);
        let again = start_once(&mut runtime, "parked", serde_json::json!(2), key("k")).unwrap();
        assert_eq!(again.exec_id, first.exec_id);
        assert!(!again.created);

        // The default reuse policy starts over a terminated run. This must not.
        runtime.terminate(first.exec_id, "operator").unwrap();
        let sealed = start_once(&mut runtime, "parked", serde_json::json!(3), key("k")).unwrap();
        assert_eq!(sealed.exec_id, first.exec_id);
        assert!(!sealed.created);

        // Another key starts its own run.
        let other = start_once(&mut runtime, "parked", serde_json::json!(4), key("j")).unwrap();
        assert!(other.created);
        assert_ne!(other.exec_id, first.exec_id);

        for blank in [StartOptions::new(), key("  ")] {
            assert!(matches!(
                start_once(&mut runtime, "parked", serde_json::json!(5), blank),
                Err(SqliteError::BlankWorkflowId)
            ));
        }
    }

    /// On a current-thread runtime, a chain of passes that never awaits
    /// must not hold the executor. Without a yield between passes, the test
    /// task is never polled again, and the watchdog below fires.
    #[test]
    fn a_progress_chain_does_not_starve_a_current_thread_runtime() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let tokio = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            tokio.block_on(async move {
                let registry = Registry {
                    workflows: vec![forever_info()],
                    ..Registry::empty()
                };
                let runtime = Driver::open(&path, &registry).expect("open");
                let retention = Arc::new(Retention::new(&registry.retention));
                let driver = Driver::start(runtime, Duration::from_millis(250), retention, None);
                let (reply, started) = oneshot::channel();
                driver
                    .sender
                    .send(Command::Start {
                        workflow_name: "forever".to_owned(),
                        input: serde_json::json!(0),
                        options: StartOptions::new(),
                        reply,
                    })
                    .await
                    .expect("send");
                started.await.expect("reply").expect("start");
                // Another task on the same runtime must still run.
                tokio::time::sleep(Duration::from_millis(50)).await;
                driver.shutdown().await;
                let _ = done_tx.send(());
            });
        });
        assert!(
            done_rx.recv_timeout(Duration::from_secs(30)).is_ok(),
            "the drive loop starved the current-thread runtime"
        );
    }

    #[workflow]
    async fn once(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
        Ok(n)
    }

    fn every_second() -> WorkflowSchedule {
        WorkflowSchedule::new(
            "once",
            autumn_harvest::policy::Schedule::Interval(Duration::from_secs(1)),
        )
    }

    /// The open passes the worker-session cap of the registry to the runtime.
    #[test]
    fn the_open_sets_the_session_cap() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let registry = Registry {
            max_sessions: 3,
            ..Registry::empty()
        };
        let runtime = Driver::open(&path, &registry).expect("open");
        assert_eq!(runtime.max_concurrent_sessions(), 3);
        drop(runtime);
        let runtime = Driver::open(&path, &Registry::empty()).expect("reopen");
        assert_eq!(runtime.max_concurrent_sessions(), 0, "the default is off");
    }

    /// The open passes the activity cap of the worker configuration to the
    /// runtime. The default is the Postgres default.
    #[test]
    fn the_open_sets_the_activity_cap() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let registry = Registry {
            max_activities: 3,
            ..Registry::empty()
        };
        let runtime = Driver::open(&path, &registry).expect("open");
        assert_eq!(runtime.max_concurrent_activities(), 3);
        drop(runtime);
        let runtime = Driver::open(&path, &Registry::empty()).expect("reopen");
        assert_eq!(
            runtime.max_concurrent_activities(),
            autumn_harvest::builder::WorkerConfig::default().max_concurrent_activities
        );
    }

    /// The open passes the worker labels of the registry to the runtime.
    #[test]
    fn the_open_sets_the_worker_labels() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let registry = Registry {
            worker_labels: std::collections::HashMap::from([("gpu".to_owned(), "a100".to_owned())]),
            ..Registry::empty()
        };
        let runtime = Driver::open(&path, &registry).expect("open");
        assert_eq!(
            runtime.worker_labels().get("gpu").map(String::as_str),
            Some("a100")
        );
        drop(runtime);
        let runtime = Driver::open(&path, &Registry::empty()).expect("reopen");
        assert!(runtime.worker_labels().is_empty(), "the default is none");
    }

    /// The open passes the pause ceiling of the registry to the runtime.
    #[test]
    fn the_open_sets_the_pause_ceiling() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let registry = Registry {
            max_workflow_pause_duration: Duration::from_secs(90),
            ..Registry::empty()
        };
        let runtime = Driver::open(&path, &registry).expect("open");
        assert_eq!(
            runtime.max_workflow_pause_duration(),
            Duration::from_secs(90)
        );
        drop(runtime);
        let runtime = Driver::open(&path, &Registry::empty()).expect("reopen");
        assert_eq!(
            runtime.max_workflow_pause_duration(),
            autumn_harvest::builder::DEFAULT_MAX_WORKFLOW_PAUSE_DURATION,
            "the default is the Postgres default"
        );
    }

    /// The open passes the workflow task timeout and the strike threshold
    /// of the registry to the runtime. A decider in memory gets them too.
    #[test]
    fn the_open_sets_the_workflow_task_budget() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let registry = Registry {
            workflow_task_timeout: Duration::from_secs(95),
            poison_pill_threshold: 7,
            ..Registry::empty()
        };
        let runtime = Driver::open(&path, &registry).expect("open");
        assert_eq!(runtime.workflow_task_timeout(), Duration::from_secs(95));
        assert_eq!(runtime.poison_pill_threshold(), 7);
        drop(runtime);
        let decider = Driver::decider(&registry).expect("decider");
        assert_eq!(decider.workflow_task_timeout(), Duration::from_secs(95));
        assert_eq!(decider.poison_pill_threshold(), 7);
        let runtime = Driver::open(&path, &Registry::empty()).expect("reopen");
        let config = autumn_harvest::builder::WorkerConfig::default();
        assert_eq!(
            runtime.workflow_task_timeout(),
            config.workflow_task_timeout,
            "the default is the Postgres default"
        );
        assert_eq!(
            runtime.poison_pill_threshold(),
            config.poison_pill_threshold
        );
    }

    /// A zero timeout and a zero threshold reach the runtime as they are.
    /// They turn the budget and the strike rule off, as on Postgres.
    #[test]
    fn the_open_keeps_a_zero_workflow_task_budget() {
        let dir = tempfile::tempdir().expect("temp dir");
        let registry = Registry {
            workflow_task_timeout: Duration::ZERO,
            poison_pill_threshold: 0,
            ..Registry::empty()
        };
        let runtime = Driver::open(&dir.path().join("h.db"), &registry).expect("open");
        assert_eq!(runtime.workflow_task_timeout(), Duration::ZERO);
        assert_eq!(runtime.poison_pill_threshold(), 0);
    }

    /// The eager start switch of the worker configuration reaches the runtime.
    /// The default is the Postgres default.
    #[test]
    fn the_open_sets_the_eager_activity_start() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let registry = Registry {
            eager_activity_start: false,
            ..Registry::empty()
        };
        let runtime = Driver::open(&path, &registry).expect("open");
        assert!(!runtime.eager_activity_start());
        drop(runtime);
        let runtime = Driver::open(&path, &Registry::empty()).expect("reopen");
        assert_eq!(
            runtime.eager_activity_start(),
            autumn_harvest::builder::WorkerConfig::default().eager_activity_start
        );
    }

    /// The open passes the start key window of the registry to the runtime.
    #[test]
    fn the_open_sets_the_start_idempotency_window() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let runtime = Driver::open(&path, &Registry::empty()).expect("open");
        assert_eq!(
            runtime.start_idempotency_window(),
            autumn_harvest::start_idempotency::DEFAULT_START_IDEMPOTENCY_WINDOW,
            "the default is the Postgres default"
        );
        drop(runtime);
        let registry = Registry {
            start_idempotency_window: Duration::from_secs(60),
            ..Registry::empty()
        };
        let runtime = Driver::open(&path, &registry).expect("reopen");
        assert_eq!(runtime.start_idempotency_window(), Duration::from_secs(60));
    }

    /// The open passes the run ceilings of the registry to the runtime.
    #[test]
    fn the_open_sets_the_run_ceilings() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let ceilings = autumn_harvest_sqlite::RunCeilings {
            max_workflow_execution_timeout: Some(Duration::from_secs(60)),
            max_workflow_chain_timeout: Some(Duration::from_secs(3600)),
            max_workflow_attempts: Some(3),
        };
        let registry = Registry {
            run_ceilings: ceilings,
            ..Registry::empty()
        };
        let runtime = Driver::open(&path, &registry).expect("open");
        assert_eq!(runtime.run_ceilings(), ceilings);
        drop(runtime);
        let runtime = Driver::open(&path, &Registry::empty()).expect("reopen");
        assert_eq!(
            runtime.run_ceilings(),
            autumn_harvest_sqlite::RunCeilings::default(),
            "the default sets no ceiling"
        );
    }

    /// The open stores each code trigger as a static row. A later open
    /// with no trigger in code drops the row.
    #[test]
    fn the_open_syncs_the_completion_triggers() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let trigger = autumn_harvest::completion_trigger::CompletionTrigger::new("a", "b");
        let registry = Registry {
            completion_triggers: vec![trigger.clone()],
            ..Registry::empty()
        };
        let runtime = Driver::open(&path, &registry).expect("open");
        let rows = runtime.completion_triggers().expect("list");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, trigger.id);
        assert!(rows[0].is_static);
        drop(runtime);
        let runtime = Driver::open(&path, &Registry::empty()).expect("reopen");
        assert_eq!(
            runtime.completion_triggers().expect("list"),
            [] as [autumn_harvest::completion_trigger::CompletionTriggerView; 0]
        );
    }

    /// Mirrors `test_runner_startup_fails_on_sync_failure`: a failed sync
    /// fails the open.
    #[test]
    fn a_failed_trigger_sync_fails_the_open() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        drop(Driver::open(&path, &Registry::empty()).expect("open"));
        rusqlite::Connection::open(&path)
            .expect("raw")
            .execute_batch(
                "CREATE TRIGGER refuse BEFORE INSERT ON harvest_completion_triggers \
                 BEGIN SELECT RAISE(ABORT, 'refused'); END;",
            )
            .expect("install the refusal");
        let registry = Registry {
            completion_triggers: vec![autumn_harvest::completion_trigger::CompletionTrigger::new(
                "a", "b",
            )],
            ..Registry::empty()
        };
        let error = Driver::open(&path, &registry)
            .err()
            .expect("the open fails");
        assert!(error.contains("completion triggers"), "{error}");
        assert!(error.contains("refused"), "{error}");
    }

    /// A store that lists, with blobs of a fixed age.
    #[derive(Default)]
    struct AgedStore {
        blobs: std::sync::Mutex<std::collections::BTreeMap<String, jiff::Timestamp>>,
    }

    impl AgedStore {
        fn add(&self, key: &str, age: Duration) {
            let at = jiff::Timestamp::now() - jiff::SignedDuration::try_from(age).expect("age");
            self.blobs.lock().expect("blobs").insert(key.to_owned(), at);
        }

        fn keys(&self) -> Vec<String> {
            self.blobs.lock().expect("blobs").keys().cloned().collect()
        }
    }

    impl autumn_harvest::payload_store::PayloadStore for AgedStore {
        fn put(
            &self,
            bytes: &[u8],
        ) -> autumn_harvest::payload_store::PayloadStoreFuture<'_, String> {
            let key = format!("blob-{}", bytes.len());
            self.blobs
                .lock()
                .expect("blobs")
                .insert(key.clone(), jiff::Timestamp::now());
            Box::pin(async move { Ok(key) })
        }

        fn get(&self, key: &str) -> autumn_harvest::payload_store::PayloadStoreFuture<'_, Vec<u8>> {
            let key = key.to_owned();
            Box::pin(async move {
                Err(autumn_harvest::payload_store::PayloadStoreError(format!(
                    "no bytes for {key}"
                )))
            })
        }

        fn delete(&self, key: &str) -> autumn_harvest::payload_store::PayloadStoreFuture<'_, ()> {
            self.blobs.lock().expect("blobs").remove(key);
            Box::pin(async move { Ok(()) })
        }

        fn list(
            &self,
            prefix: &str,
            created_before: jiff::Timestamp,
            _cursor: Option<&str>,
        ) -> Option<
            autumn_harvest::payload_store::PayloadStoreFuture<
                '_,
                autumn_harvest::payload_store::BlobPage,
            >,
        > {
            let blobs = self
                .blobs
                .lock()
                .expect("blobs")
                .iter()
                .filter(|(key, at)| key.starts_with(prefix) && **at < created_before)
                .map(|(key, at)| autumn_harvest::payload_store::StoredBlob {
                    key: key.clone(),
                    created_at: *at,
                })
                .collect();
            Some(Box::pin(async move {
                Ok(autumn_harvest::payload_store::BlobPage { blobs, next: None })
            }))
        }
    }

    /// A registry whose builder has `store`.
    fn with_store(store: &Arc<AgedStore>, retention: RetentionConfig) -> Registry {
        let store: Arc<dyn autumn_harvest::payload_store::PayloadStore> = store.clone();
        Registry {
            retention,
            payload_offloader: Some(Arc::new(
                autumn_harvest::payload_store::PayloadOffloader::new(
                    store,
                    1024,
                    Arc::new(autumn_harvest::telemetry::NoOpMetrics),
                ),
            )),
            ..Registry::empty()
        }
    }

    /// The open passes the payload store of the registry to the runtime.
    #[test]
    fn the_open_sets_the_payload_store() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let store = Arc::new(AgedStore::default());
        let registry = with_store(&store, RetentionConfig::default());
        let runtime = Driver::open(&path, &registry).expect("open");
        assert!(runtime.payload_offloader().is_some());
        drop(runtime);
        let runtime = Driver::open(&path, &Registry::empty()).expect("reopen");
        assert!(runtime.payload_offloader().is_none(), "the default is none");
    }

    /// A retention pass sweeps the orphaned blobs of the store, as the
    /// Postgres retention loop does. The grace alone makes it periodic.
    #[tokio::test]
    async fn a_retention_pass_sweeps_orphaned_blobs() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let store = Arc::new(AgedStore::default());
        store.add("old", Duration::from_secs(7200));
        store.add("young", Duration::ZERO);
        let config = RetentionConfig {
            payload_orphan_grace_secs: Some(3600),
            ..RetentionConfig::default()
        };
        let registry = with_store(&store, config);
        let mut runtime = Driver::open(&path, &registry).expect("open");
        let retention = Retention::new(&registry.retention);
        assert!(retention.periodic(), "the sweep runs on the interval");
        assert!(
            retention
                .step(&mut runtime, &CancellationToken::new())
                .await
                == Step::Done,
            "one step ends the pass"
        );
        assert_eq!(store.keys(), ["young"]);
    }

    /// Ends at once.
    #[workflow]
    async fn done(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
        let _ = ctx;
        Ok(n)
    }

    /// A completed run of `done` that an open recorded fork reads.
    async fn pinned_run(runtime: &mut SqliteRuntime, n: i64) -> ExecutionId {
        let source = runtime
            .start_workflow("done", serde_json::json!(n))
            .unwrap();
        runtime.run_until_blocked(source).await.unwrap();
        let request = autumn_harvest::fork_plan::WorkflowForkRequest {
            reason: "what-if".to_owned(),
            operator_id: "tester".to_owned(),
            ..autumn_harvest::fork_plan::WorkflowForkRequest::default()
        };
        runtime.fork(source, request).unwrap();
        source
    }

    /// Runs steps until a pass ends. Returns the number of steps.
    async fn steps_of_one_pass(retention: &Retention, runtime: &mut SqliteRuntime) -> u32 {
        let mut steps = 1;
        while retention.step(runtime, &CancellationToken::new()).await == Step::More {
            steps += 1;
            assert!(steps <= 4, "the pass ends past the pinned runs");
        }
        steps
    }

    /// More pinned runs than one step reads do not hold the driver in its
    /// purge loop. Each step starts where the step before stopped.
    #[tokio::test]
    async fn a_retention_pass_moves_past_pinned_runs() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let registry = Registry {
            workflows: vec![done_info()],
            retention: RetentionConfig {
                max_age_secs: Some(0),
                ..RetentionConfig::default()
            },
            ..Registry::empty()
        };
        let mut runtime = Driver::open(&path, &registry).expect("open");
        let mut retention = Retention::new(&registry.retention);
        retention.policy = retention
            .policy
            .map(|policy| policy.batch_size(4).batch_limit(1));
        let total = 5;
        for n in 0..total {
            pinned_run(&mut runtime, n).await;
        }
        let free = runtime
            .start_workflow("done", serde_json::json!(-1))
            .unwrap();
        runtime.run_until_blocked(free).await.unwrap();

        steps_of_one_pass(&retention, &mut runtime).await;
        assert_eq!(retention.status().per_shard[0].deleted_count, 1);
        assert!(matches!(
            runtime.describe(free),
            Err(SqliteError::ExecutionNotFound(_))
        ));

        // Only pinned runs are left. A new pass still ends.
        steps_of_one_pass(&retention, &mut runtime).await;
        assert_eq!(retention.status().per_shard[0].deleted_count, 0);
    }

    /// A pass reads at most `batch_size` candidate runs, as a Postgres tick
    /// does on each shard. The next pass starts where the pass before
    /// stopped.
    #[tokio::test]
    async fn a_retention_pass_reads_at_most_the_batch_size() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let registry = Registry {
            workflows: vec![done_info()],
            retention: RetentionConfig {
                max_age_secs: Some(0),
                batch_size: 3,
                ..RetentionConfig::default()
            },
            ..Registry::empty()
        };
        let mut runtime = Driver::open(&path, &registry).expect("open");
        let retention = Retention::new(&registry.retention);
        for n in 0..5 {
            let run = runtime
                .start_workflow("done", serde_json::json!(n))
                .unwrap();
            runtime.run_until_blocked(run).await.unwrap();
        }

        steps_of_one_pass(&retention, &mut runtime).await;
        assert_eq!(retention.status().per_shard[0].deleted_count, 3);
        steps_of_one_pass(&retention, &mut runtime).await;
        assert_eq!(retention.status().per_shard[0].deleted_count, 2);
    }

    /// A large batch size bounds the pass, not the purge transaction. Each
    /// transaction and each step of the driver stay as short as with the
    /// default size.
    #[test]
    fn a_large_batch_size_keeps_each_purge_transaction_short() {
        let config = RetentionConfig {
            max_age_secs: Some(60),
            batch_size: 50_000,
            ..RetentionConfig::default()
        };
        let retention = Retention::new(&config);
        let policy = retention.policy.as_ref().expect("an age is set");
        assert_eq!(policy.rows_per_batch(), autumn_harvest_sqlite::PURGE_BATCH);
        assert_eq!(policy.max_batches, Some(RETENTION_STEP_BATCHES));
    }

    /// The summary GC of the driver deletes at most the configured batch
    /// size in one write transaction, as the Postgres loop does.
    #[tokio::test]
    async fn the_summary_gc_takes_the_configured_batch_size() {
        use std::sync::{Arc, Mutex};
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let registry = Registry {
            retention: RetentionConfig {
                summary: Some(autumn_harvest::retention::SummaryPolicy::for_days(1)),
                batch_size: 2,
                ..RetentionConfig::default()
            },
            ..Registry::empty()
        };
        let mut runtime = Driver::open(&path, &registry).expect("open");
        let old = jiff::Timestamp::now().as_microsecond() - 3 * 86_400_000_000;
        let raw = rusqlite::Connection::open(&path).expect("raw");
        for n in 0..5_i64 {
            raw.execute(
                "INSERT INTO harvest_execution_summaries (exec_id, workflow_name, \
                 workflow_id, state, started_at, completed_at, duration_ms, summarized_at) \
                 VALUES (?1, 'w', ?1, 'COMPLETED', ?2, ?2, 0, ?2)",
                rusqlite::params![format!("s{n}"), old - n],
            )
            .expect("insert");
        }
        let deletes = Arc::new(Mutex::new(0_u32));
        let sink = Arc::clone(&deletes);
        runtime
            .observe_statements(move |trace| {
                if trace
                    .sql
                    .contains("DELETE FROM harvest_execution_summaries")
                {
                    *sink.lock().expect("lock") += 1;
                }
            })
            .expect("observe");
        Retention::new(&registry.retention).collect_summaries(&mut runtime);
        runtime.stop_observing_statements().expect("stop");
        let left: i64 = raw
            .query_row(
                "SELECT COUNT(*) FROM harvest_execution_summaries",
                [],
                |r| r.get(0),
            )
            .expect("count");
        assert_eq!(left, 0, "each expired summary goes");
        assert_eq!(
            *deletes.lock().expect("lock"),
            3,
            "five rows in batches of two take three deletes"
        );
    }

    /// A tenant file of a fleet app runs no orphan sweep. The control file
    /// sweeps the shared store for every file, so an orphan grace alone does
    /// not make a tenant pass periodic.
    #[tokio::test]
    async fn a_tenant_retention_runs_no_orphan_sweep() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let store = Arc::new(AgedStore::default());
        store.add("old", Duration::from_secs(7200));
        let config = RetentionConfig {
            payload_orphan_grace_secs: Some(3600),
            ..RetentionConfig::default()
        };
        let registry = with_store(&store, config);
        let mut runtime = Driver::open(&path, &registry).expect("open");
        let retention = Retention::for_tenant(&registry.retention);
        assert!(!retention.periodic(), "a grace alone starts no tenant pass");
        assert_eq!(
            retention
                .step(&mut runtime, &CancellationToken::new())
                .await,
            Step::Done
        );
        assert_eq!(store.keys(), ["old"], "the tenant swept nothing");
    }

    /// Each open of one registry hosts its sessions under one worker id.
    /// So a reopen in the same process keeps each live session.
    #[test]
    fn each_open_of_a_registry_keeps_its_worker_id() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let registry = Registry::empty();
        let first = Driver::open(&path, &registry).expect("open");
        assert_eq!(first.worker_id(), registry.worker_id);
        drop(first);
        let second = Driver::open(&path, &registry).expect("reopen");
        assert_eq!(second.worker_id(), registry.worker_id);
        assert_ne!(Registry::empty().worker_id, registry.worker_id);
    }

    /// `harvest.scheduler_enabled = false` upserts no code schedule, and a
    /// stored schedule does not fire (issue #2471).
    #[tokio::test]
    async fn a_disabled_scheduler_upserts_and_fires_nothing() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let on = Registry {
            workflows: vec![once_info()],
            schedules: vec![every_second()],
            ..Registry::empty()
        };
        let mut runtime = Driver::open(&path, &on).expect("open");
        Driver::upsert_code_schedules(&mut runtime, &on).expect("upsert");
        assert_eq!(runtime.list_schedules().expect("list").len(), 1);
        drop(runtime);

        let off = Registry {
            scheduler_enabled: false,
            schedules: vec![every_second()],
            ..on
        };
        let mut runtime = Driver::open(&path, &off).expect("reopen");
        runtime.delete_schedule("once").expect("delete");
        Driver::upsert_code_schedules(&mut runtime, &off).expect("no upsert");
        assert!(runtime.list_schedules().expect("list").is_empty());

        // A schedule from the admin API stays, and does not fire.
        runtime
            .upsert_schedule(&every_second())
            .expect("admin upsert");
        let later = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(5);
        runtime.poll_once_as_of(later).await.expect("poll");
        let runs = runtime
            .list_executions(&autumn_harvest_sqlite::ExecutionFilter::new())
            .expect("runs");
        assert!(runs.executions.is_empty(), "no slot fires");
    }

    /// Sleeps on a durable timer of `secs` seconds.
    #[workflow]
    async fn napping(ctx: &WorkflowContext, secs: u64) -> Result<(), String> {
        ctx.timer("nap", secs)
            .await
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    /// `Settle` answers at the next idle point. A tenant driver then reports
    /// its next wake time, and writes it again when it stops.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_settled_tenant_driver_reports_its_next_wake() {
        let dir = tempfile::tempdir().expect("temp dir");
        let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
            url: Some(format!(
                "sqlite://{}",
                dir.path().join("control.db").display()
            )),
            ..autumn_web::config::DatabaseConfig::default()
        })
        .expect("pool")
        .expect("a url gives a pool");
        let book = Arc::new(
            super::super::wake::WakeBook::open(pool, None)
                .await
                .expect("wake table"),
        );
        let registry = Registry {
            workflows: vec![napping_info()],
            ..Registry::empty()
        };
        let runtime = Driver::open(&dir.path().join("t.harvest.db"), &registry).expect("open");
        let retention = Arc::new(Retention::new(&registry.retention));
        let key = FleetDbKey::Slot(7);
        let stop = CancellationToken::new();
        let report = super::super::wake::WakeReport::new(Arc::clone(&book), key.clone());
        book.flush().await.expect("flush");
        let first = jiff::Timestamp::now().as_millisecond();
        let due = |at: i64| {
            let book = Arc::clone(&book);
            async move { book.due_names(at).await.expect("due") }
        };
        assert_eq!(due(first).await, vec![key.name()], "a start records now");
        let (sender, task, _hub) = Driver::spawn_tenant(
            runtime,
            Duration::from_millis(250),
            retention,
            key.clone(),
            stop.clone(),
            Box::new(|| {}),
            Some(report),
            None,
        );
        let before = jiff::Timestamp::now().as_millisecond();
        let (reply, started) = oneshot::channel();
        sender
            .send(Command::Start {
                workflow_name: "napping".to_owned(),
                input: serde_json::json!(600),
                options: StartOptions::new(),
                reply,
            })
            .await
            .expect("send");
        started.await.expect("reply").expect("start");
        let (reply, settled) = oneshot::channel();
        sender.send(Command::Settle { reply }).await.expect("send");
        tokio::time::timeout(Duration::from_secs(10), settled)
            .await
            .expect("the driver settles")
            .expect("reply");

        // The idle point recorded the timer. A flush writes it.
        book.flush().await.expect("flush");
        assert!(due(before + 599_000).await.is_empty(), "not due yet");
        assert_eq!(due(before + 700_000).await, vec![key.name()]);

        // A start with no settle, then a stop. The stop records either now
        // or the new 60 s timer, and the sweep flush writes it.
        let (reply, started) = oneshot::channel();
        sender
            .send(Command::Start {
                workflow_name: "napping".to_owned(),
                input: serde_json::json!(60),
                options: StartOptions::new(),
                reply,
            })
            .await
            .expect("send");
        started.await.expect("reply").expect("start");
        stop.cancel();
        task.await.expect("the driver stops");
        book.flush().await.expect("flush");
        assert_eq!(due(before + 61_000 + 10_000).await, vec![key.name()]);
    }

    /// An idle driver wakes at the next deadline, not at the next tick. A
    /// timer of one second fires long before a tick of one minute.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_idle_driver_wakes_at_the_next_deadline_not_the_tick() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let registry = Registry {
            workflows: vec![napping_info()],
            ..Registry::empty()
        };
        let runtime = Driver::open(&path, &registry).expect("open");
        let retention = Arc::new(Retention::new(&registry.retention));
        let driver = Driver::start(runtime, Duration::from_secs(60), retention, None);
        let (reply, started) = oneshot::channel();
        driver
            .sender
            .send(Command::Start {
                workflow_name: "napping".to_owned(),
                input: serde_json::json!(1),
                options: StartOptions::new(),
                reply,
            })
            .await
            .expect("send");
        let exec = started
            .await
            .expect("reply")
            .expect("start")
            .outcome
            .exec_id;

        let reader = autumn_harvest_sqlite::SqliteReader::open(&path).expect("reader");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let state = reader
                .describe(exec)
                .expect("describe")
                .summary
                .state
                .into_value();
            if state.as_deref() == Some("COMPLETED") {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the timer did not fire before the tick: {state:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        driver.shutdown().await;
    }

    /// The codecs of a driver: AES-256-GCM keys `k1` and `k2`, `k1` active.
    fn two_key_codecs() -> autumn_harvest::payload_codec::PayloadCodecs {
        use autumn_harvest::aead_codec::{AeadCodec, DataKey};
        let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
        for (key_id, byte) in [("k1", 0x11), ("k2", 0x22)] {
            let key = DataKey::from_bytes(&[byte; 32]).expect("key");
            AeadCodec::new(key_id, &key)
                .expect("codec")
                .register_with(&codecs)
                .expect("register");
        }
        codecs.set_active_key("k1").expect("activate k1");
        codecs
    }

    /// The key id of the stored `WorkflowStarted` input of `exec`.
    fn stored_input_key_id(path: &std::path::Path, exec: autumn_harvest::ExecutionId) -> String {
        let conn = rusqlite::Connection::open(path).expect("open");
        let text: String = conn
            .query_row(
                "SELECT event_json FROM harvest_events WHERE exec_id = ?1 AND seq = 0",
                [exec.to_string()],
                |row| row.get(0),
            )
            .expect("the started event");
        let event: serde_json::Value = serde_json::from_str(&text).expect("json");
        autumn_harvest::payload_codec::codec_envelope_key_id(&event["data"]["input"])
            .expect("an envelope")
            .to_owned()
    }

    /// Start a `parked` run on `driver` and return its id.
    async fn start_parked(driver: &Driver) -> autumn_harvest::ExecutionId {
        let (reply, started) = oneshot::channel();
        driver
            .sender
            .send(Command::Start {
                workflow_name: "parked".to_owned(),
                input: serde_json::json!(7),
                options: StartOptions::new(),
                reply,
            })
            .await
            .expect("send");
        started
            .await
            .expect("reply")
            .expect("start")
            .outcome
            .exec_id
    }

    /// The driver runs the codec re-encryption sweep on its tick, as the
    /// Postgres timeout scanner does. A flip of the active key moves each
    /// stored envelope onto the new key with no admin call.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_driver_sweeps_stored_envelopes_onto_the_active_key() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let codecs = two_key_codecs();
        let registry = Registry {
            workflows: vec![parked_info()],
            codecs: codecs.clone(),
            ..Registry::empty()
        };
        let runtime = Driver::open(&path, &registry).expect("open");
        let retention = Arc::new(Retention::new(&registry.retention));
        let driver = Driver::start(runtime, Duration::from_millis(20), retention, None);
        let exec = start_parked(&driver).await;
        assert_eq!(stored_input_key_id(&path, exec), "k1");

        codecs.set_active_key("k2").expect("flip");
        let deadline = Instant::now() + Duration::from_secs(10);
        while stored_input_key_id(&path, exec) != "k2" {
            assert!(Instant::now() < deadline, "the driver did not sweep");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        driver.shutdown().await;
    }

    /// A batch size of `0` turns the sweep of the driver off, as on Postgres.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_zero_batch_size_turns_the_driver_sweep_off() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("h.db");
        let codecs = two_key_codecs();
        let registry = Registry {
            workflows: vec![parked_info()],
            codecs: codecs.clone(),
            codec_rotation_batch_size: 0,
            ..Registry::empty()
        };
        let runtime = Driver::open(&path, &registry).expect("open");
        let retention = Arc::new(Retention::new(&registry.retention));
        let driver = Driver::start(runtime, Duration::from_millis(20), retention, None);
        let exec = start_parked(&driver).await;

        codecs.set_active_key("k2").expect("flip");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(stored_input_key_id(&path, exec), "k1");
        driver.shutdown().await;
    }

    /// A clean wait ends at the deadline, and never after the ceiling.
    #[test]
    fn a_clean_wait_ends_at_the_deadline_or_the_ceiling() {
        let tick = Duration::from_millis(250);
        let ms = Duration::from_millis;
        assert_eq!(idle_wait(false, Some(ms(1200)), tick), ms(1200));
        assert_eq!(idle_wait(false, Some(Duration::ZERO), tick), Duration::ZERO);
        assert_eq!(idle_wait(false, None, tick), IDLE_WAIT_CEILING);
        assert_eq!(
            idle_wait(false, Some(Duration::from_secs(3600)), tick),
            IDLE_WAIT_CEILING
        );
        // A tick longer than the ceiling is the ceiling.
        let long = Duration::from_secs(60);
        assert_eq!(idle_wait(false, None, long), long);
        assert_eq!(idle_wait(false, Some(ms(1200)), long), ms(1200));
    }

    /// A failed pass waits one tick, unless a healthy deadline comes first.
    #[test]
    fn a_failed_wait_is_one_tick_at_most() {
        let tick = Duration::from_millis(250);
        let ms = Duration::from_millis;
        assert_eq!(idle_wait(true, None, tick), tick);
        assert_eq!(idle_wait(true, Some(Duration::from_secs(3600)), tick), tick);
        assert_eq!(idle_wait(true, Some(ms(40)), tick), ms(40));
    }

    /// A time in the past gives zero, and no extreme overflows.
    #[test]
    fn until_ms_saturates_at_zero() {
        assert_eq!(until_ms(1_500, 1_000), Duration::from_millis(500));
        assert_eq!(until_ms(1_000, 1_000), Duration::ZERO);
        assert_eq!(until_ms(999, 1_000), Duration::ZERO);
        assert_eq!(until_ms(i64::MIN, i64::MAX), Duration::ZERO);
        assert_eq!(
            until_ms(i64::MAX, i64::MIN),
            Duration::from_millis(u64::try_from(i64::MAX).expect("positive"))
        );
    }

    proptest::proptest! {
        /// Each wait is at most the ceiling and at most the deadline. A
        /// failed wait is at most one tick.
        #[test]
        fn a_wait_never_passes_its_bounds(
            failed: bool,
            until in proptest::option::of(0_u64..10_000_000),
            tick in 1_u64..=60_000,
        ) {
            let tick = Duration::from_millis(tick);
            let until = until.map(Duration::from_millis);
            let wait = idle_wait(failed, until, tick);
            proptest::prop_assert!(wait <= IDLE_WAIT_CEILING.max(tick));
            if failed {
                proptest::prop_assert!(wait <= tick);
            }
            if let Some(until) = until {
                proptest::prop_assert!(wait <= until);
            }
            // A wait ends early only at the deadline.
            if until.is_none_or(|until| until >= IDLE_WAIT_CEILING.max(tick)) {
                let ceiling = if failed { tick } else { IDLE_WAIT_CEILING.max(tick) };
                proptest::prop_assert_eq!(wait, ceiling);
            }
        }
    }

    /// An unknown workflow in a code schedule fails the open, and names it.
    #[test]
    fn a_code_schedule_of_an_unknown_workflow_is_refused() {
        let dir = tempfile::tempdir().expect("temp dir");
        let registry = Registry {
            schedules: vec![every_second()],
            ..Registry::empty()
        };
        let mut runtime = Driver::open(&dir.path().join("h.db"), &registry).expect("open");
        let error = Driver::upsert_code_schedules(&mut runtime, &registry).unwrap_err();
        assert!(error.contains("once"), "{error}");
    }
}
