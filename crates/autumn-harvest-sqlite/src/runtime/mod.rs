//! The embedded, single-writer runtime: registration, start/signal ingress, the
//! decision loop, and the two atomic-persist sites (dispatch + terminal).

mod activity_ops;
mod admission;
mod apply;
mod batch_jobs;
mod batch_reset;
mod batch_start;
mod block;
mod build_routing;
mod calendars;
mod callback_delivery;
mod callbacks;
mod cancel;
mod cancel_seal;
mod cascade_closed;
mod checks;
mod codec_rotation;
mod commands;
mod completion;
mod completion_outbox;
mod cross_slot_children;
mod cycle;
mod dags;
mod dead_letters;
mod decision_slots;
mod dispatch_pause;
mod drains;
mod drive;
mod engine_metrics;
mod erase;
mod external;
mod external_outbox;
mod fairness;
mod features;
mod fork;
mod ledger_export;
mod ledger_key;
mod loaded_cycle;
mod local_activity;
mod open;
mod outcome;
mod pause;
mod payloads;
mod progress;
mod purge;
mod queries;
mod rate_gauges;
mod rate_limits;
mod read;
mod register;
mod remote_budget;
mod remote_decisions;
mod remote_tasks;
mod rerun;
mod reset;
mod run_default_cache;
mod run_rows;
mod schedule_activity;
mod schedule_backfill;
mod schedule_fire;
mod schedules;
mod sealed_close;
mod sealed_runs;
mod sessions;
mod signal;
mod spec;
mod start;
mod start_tx;
mod successor;
mod superseded_runs;
mod support;
mod task_timeout;
mod terminal;
mod triage;
mod updates;

#[cfg(test)]
mod commit_sync_tests;
#[cfg(test)]
mod parity;
#[cfg(test)]
mod resident_tests;
#[cfg(test)]
mod tests;

pub use activity_ops::{ForceFailActivityOutcome, RetryActivityNowOutcome};
pub use admission::producer_contract as admission_producer_contract;
pub use admission::status as admission_status;
pub use admission::{
    Admission, BatchAdmission, DebounceAdmission, PendingKind, PendingStart, ThrottleAdmission,
};
pub use admission::{
    ConcurrencyUsage, HeldBatch, HeldDebounce, MAX_THROTTLE_OVERRIDE_TTL, QuotaUsage,
    ThrottleBacklog, ThrottleBucket, ThrottleOverride,
};
pub use admission::{
    FLEET_GATES_DDL, FileGateStore, FleetGateStore, GateStore, UNREAD_GATE_REASON,
};
pub use admission::{admit_child, llm_budget, refuse_child_quota_key};
pub use batch_reset::{BATCH_RESET_MAX_COHORT, BatchResetReport, BatchResetRequest};
pub use batch_start::{BatchStartReport, BatchStartRequest};
pub use callback_delivery::{COMPLETION_DELIVERY_BATCH, DeliveryClaim, DeliveryReport};
pub use cascade_closed::record as record_cascade_closed;
pub use completion::TerminalEffects;
pub use completion::{Fire, fire_closed};
pub use erase::{ChildElsewhere, EraseElsewhere, TriggerTargetElsewhere};
pub use ledger_export::deliver_write_ledger_claim;
pub use outcome::{
    AdmittedUpdate, ExecutionOutcome, PassReport, RunState, SignalDelivery, SignalWithStart,
    SignalWithStartOutcome, StartOptions, StartOutcome, UNSUPPORTED_FEATURE_ERROR_TYPE,
    UpdateWithStart, UpdateWithStartOutcome,
};
pub use pause::{
    AUTO_RESUME_ACTOR, MAX_PAUSE_REASON_LEN, PausedWorkflowExecution, ResumedWorkflowExecution,
};
pub use progress::ProgressSink;
pub use rate_gauges::RateGaugeBoard;
pub use rerun::SqliteRerunRequest;
pub use spec::activity_spec;
pub use spec::chain_deadline_at;
pub use spec::child_run_config;
pub use spec::{
    ActivityBody, ActivityRunner, ActivitySpec, ContextActivityBody, ContextFn, LedgerActivityBody,
    RunCeilings, WorkflowPolicies, WorkflowPolicy,
};
pub use support::duration_to_millis_saturating;

use std::collections::{BTreeMap, HashMap, HashSet};

use autumn_harvest::context::{SharedState, WorkflowLogPolicy};
use autumn_harvest::{
    DagInfo, ExecutionId, QueryHandlerInfo, SignalHandlerInfo, UpdateHandlerInfo,
    WorkflowHandlerFn, WorkflowHistoryPolicy, WorkflowInfo,
};
use jiff::Timestamp;
use rusqlite::Connection;

use crate::history_cache::HistoryCache;
use crate::lock::WriterLock;
use crate::worker::ClaimSync;

/// A single-writer, single-server, embedded workflow runtime backed by one `SQLite`
/// database.
///
/// All durable state lives in the database. So dropping a runtime and
/// re-opening the same file is a faithful crash and restart.
/// [`open`](Self::open) reclaims any task stranded `RUNNING` by the previous
/// process (see the crash model in [`worker`](crate::worker)). The workflow
/// then resumes purely by deterministic replay of the recorded history.
///
/// # Stack
///
/// A drive polls the workflow on the thread that awaits it. A debug build
/// makes large poll frames there (issue #2752). Box a large child future of
/// your own workflow with [`autumn_harvest::frame::boxed`]. The guide
/// `docs/sqlite-backend.md` gives the stack need.
// Each flag is an independent switch of the runtime.
#[allow(clippy::struct_excessive_bools)]
pub struct SqliteRuntime {
    conn: Connection,
    workflows: autumn_harvest::workflow_table::WorkflowTable<WorkflowHandlerFn>,
    /// The `execution_timeout` and retry policy of each workflow (issue
    /// #2029). A start freezes them on the run row. The run-default
    /// overrides of an operator apply to each read.
    workflow_policies: WorkflowPolicies,
    activities: HashMap<String, ActivitySpec>,
    /// Declarative `#[update]` handlers, keyed by workflow name (issue #2025).
    update_handlers: HashMap<String, Vec<UpdateHandlerInfo>>,
    /// Declarative `#[query]` handlers, keyed by workflow name (issue #2468).
    query_handlers: HashMap<String, Vec<QueryHandlerInfo>>,
    /// The durable log sink policy (issue #2468). `None` stores no line.
    log_policy: Option<WorkflowLogPolicy>,
    /// The time limit for one update handler (issue #2025).
    update_timeout: std::time::Duration,
    /// Consecutive contained-workflow-panic strike counter, keyed by execution
    /// (issue #782 analog). It is in-process and resets on restart, like the
    /// Postgres worker's strike map. Each panicked decision cycle increments it.
    /// Any non-panic outcome clears it, so only *consecutive* panics count
    /// against [`WORKFLOW_PANIC_MAX_ATTEMPTS`](outcome::WORKFLOW_PANIC_MAX_ATTEMPTS).
    workflow_panic_strikes: HashMap<ExecutionId, u32>,
    /// The workflow task timeout, as `WorkerConfig::workflow_task_timeout`
    /// sets it on Postgres. `ZERO` turns the budget off. See
    /// [`task_timeout`].
    workflow_task_timeout: std::time::Duration,
    /// The strikes that fail a run, as `WorkerConfig::poison_pill_threshold`
    /// sets them on Postgres. `0` or less never fails a run.
    poison_pill_threshold: i32,
    /// Consecutive cut decisions, by run. It is in-process and resets on
    /// restart, like the strike map of the Postgres worker. A decision
    /// within the budget clears the strikes of its run.
    workflow_task_timeout_strikes: HashMap<ExecutionId, i32>,
    /// The run that the cycle that runs now failed for its cut decisions.
    /// That end records a terminal and no duration, as a Postgres quarantine
    /// does.
    quarantined_run: Option<ExecutionId>,
    /// The deliveries of the decision cycle that runs now. The drive
    /// records their metrics once the cycle ends. See
    /// [`engine_metrics::CycleWatch`].
    cycle_watch: Option<engine_metrics::CycleWatch>,
    /// Wall-clock source for the public drivers (issue #1069).
    /// [`run_until_blocked`](Self::run_until_blocked) and
    /// [`poll_once`](Self::poll_once) read it **once per decision cycle**. A
    /// timer can arm in a later cycle, e.g. after a real-time activity. It then
    /// anchors its deadline to its true arm time, not to the start of the outer
    /// call.
    /// Defaults to [`Timestamp::now`]; tests install a controllable clock via
    /// [`set_clock`](Self::set_clock). The `_as_of`
    /// drivers bypass it: they take a caller-fixed timestamp, the
    /// deterministic-simulation seam.
    now_fn: NowFn,
    /// The single-writer lock (issue #1834). It is released when the runtime
    /// drops.
    writer_lock: Option<WriterLock>,
    /// The write fence of a fenced open. `None` for an unfenced open.
    fence: Option<crate::fence::FenceState>,
    /// The history caps and the soft continue-as-new threshold (issue #2023).
    /// The defaults match the Postgres worker.
    history_policy: WorkflowHistoryPolicy,
    /// The waited-on runs that one `run_until_blocked` call found blocked
    /// (issue #2026). The call clears it at its start and end. Any progress
    /// also clears it, because progress can unblock a run.
    drive_blocked: HashSet<ExecutionId>,
    /// The time limit of one query replay (issue #2022).
    query_timeout: std::time::Duration,
    /// The app state that `ctx.state::<T>()` reads, in workflows, activities
    /// and query replays (issue #2467). It is empty by default.
    shared_state: SharedState,
    /// The registered workflow definitions, for their `input_schema`
    /// (issue #2467).
    workflow_infos: autumn_harvest::workflow_table::WorkflowTable<WorkflowInfo>,
    /// The declarative `#[signal]` handlers that carry an `arg_schema`, by
    /// `(workflow, signal)` (issue #2467).
    signal_handlers: HashMap<(String, String), SignalHandlerInfo>,
    /// `false` fires no schedule (issue #2471). The plugin sets it from
    /// `harvest.scheduler_enabled`.
    schedules_enabled: bool,
    /// The registered `#[dag]` definitions, by name (issue #2934).
    dags: BTreeMap<String, DagInfo>,
    /// The names of the registered local activities. A DAG node must not
    /// name one (issue #2934).
    local_activities: HashSet<String>,
    /// Whether a claim commit is synced. The open sets it from the journal
    /// mode. See [`ClaimSync`].
    claim_sync: ClaimSync,
    /// The sync state of the connection. See
    /// [`commit_sync`](crate::commit_sync).
    commit_sync: crate::commit_sync::CommitSync,
    /// The most activity bodies that one drive runs at once. See
    /// [`set_max_concurrent_activities`](Self::set_max_concurrent_activities).
    activity_slots: usize,
    /// The slots of the drive that runs now. Each drive sets it at its start.
    /// An `_as_of` drive has one slot, so a simulation stays deterministic.
    drive_slots: usize,
    /// Whether the cycle that runs now drains its own run. See [`drains`].
    cycle_mode: drains::CycleMode,
    /// The cycle that decided and did not drain yet. See [`drains`].
    open_drain: Option<Box<drains::OpenDrain>>,
    /// The cycles that the pass of now left open. See [`drains`].
    open_pass: drains::OpenPass,
    /// The warm history of each run that a drive read last. See
    /// [`history_cache`](crate::history_cache).
    history_cache: HistoryCache,
    /// Whether a parked workflow stays resident between decision cycles.
    /// See [`SqliteRuntime::set_resident_workflows`].
    resident_workflows: bool,
    /// The metrics recorder of workflow code (issue #3009). The default
    /// drops every sample.
    metrics: std::sync::Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
    /// The worker id that hosts the sessions of this runtime. The open
    /// sets a random one.
    worker_id: String,
    /// The most sessions that this worker hosts at one time.
    max_sessions: u32,
    /// The capability labels of this worker. A task runs here only when
    /// they meet its `requires`.
    worker_labels: std::sync::Arc<HashMap<String, String>>,
    /// The write ledger switch (issue #3073). `None`, the default, keeps the
    /// ledger off, so no attempt stages an entry.
    write_ledger: Option<std::sync::Arc<autumn_harvest::write_ledger::WriteLedgerConfig>>,
    /// The stream id of the ledger export of this file (issue #3074). It is
    /// `LEDGER_STREAM` unless a fleet gives each tenant file its own.
    write_ledger_stream: autumn_harvest::write_ledger::LedgerCode,
    /// Whether a cycle can start its first task in its own transaction. See
    /// [`set_eager_activity_start`](Self::set_eager_activity_start).
    eager_activity_start: bool,
    /// The cost hold of this worker. While its signal is high, a claim
    /// skips each task of a held activity type.
    cost_hold: Option<autumn_harvest::cost_hold::CostHold>,
    /// The breaker policy of each registered activity that is not local.
    breaker_policies: HashMap<String, autumn_harvest::policy::CircuitBreakerPolicy>,
    /// The in-process circuit breakers, as on a Postgres worker. Each
    /// registration builds them again from `breaker_policies`.
    breakers: std::sync::Arc<autumn_harvest::circuit_breaker::CircuitBreakerRegistry>,
    /// The declared input cap of each activity, by name. A schedule uses
    /// the larger of it and the global cap.
    activity_input_caps: HashMap<String, u64>,
    /// The longest pause. A drive resumes a run paused for longer, as the
    /// Postgres auto-resume scanner does.
    max_workflow_pause_duration: std::time::Duration,
    /// The fleet ceilings of the run timeouts. The default sets none.
    run_ceilings: RunCeilings,
    /// The window of a start idempotency key, in milliseconds. A second
    /// start of the key inside it returns the run of the first.
    start_idempotency_window_ms: i64,
    /// The payload store of the fan-out result writer.
    /// `None` has no store, as a Postgres worker without one.
    payload_offloader: Option<std::sync::Arc<autumn_harvest::payload_store::PayloadOffloader>>,
    /// The files that share the payload store. `None` checks the own file
    /// only.
    payload_ref_scope: Option<std::sync::Arc<dyn crate::PayloadRefScope>>,
    /// Whether the runtime logged that its scope cannot name every file.
    /// The sweep and the release delete then stay off, with one log line.
    payload_scope_off_logged: bool,
    /// The payload codecs that the codec functions of `conn` hold. The result
    /// writer encodes a blob with them, as the history encodes an event.
    payload_codecs: autumn_harvest::payload_codec::PayloadCodecs,
    /// Where the codec-column pass of the re-encryption sweep stopped. It
    /// lives in memory, as the column cursor of a Postgres worker does.
    codec_column_cursor: crate::codec_rotation::ColumnCursor,
    /// The rows of one batch of the re-encryption sweep. `0` or less turns
    /// the sweep off.
    codec_rotation_batch_size: i64,
    /// The last row of the last page of the external outbox that
    /// [`next_external_requests`](Self::next_external_requests) read. It
    /// lives in memory. A new open starts at the oldest row.
    relay_cursor: std::cell::Cell<Option<crate::outbox::PendingRow>>,
    /// The last child id of the last page of cross-slot children that the
    /// relay read. The next page starts after it.
    cross_slot_cursor: std::cell::RefCell<Option<String>>,
    /// The slot identity of the file. The open reads it, and
    /// [`claim_shard`](Self::claim_shard) sets it. `None` mints `UNENCODED`
    /// ids. See [`shard_identity`](crate::shard_identity).
    shard_identity: Option<crate::shard_identity::ShardIdentity>,
    /// The router that plans the workflow id of a start with no business
    /// id. A drive never gives it to the workflow context.
    shard_router: Option<autumn_harvest::shard::ShardRouter>,
    /// Reads the other files of a slot fleet for a cross-type
    /// continue-as-new. See [`fleet_occupancy`](crate::fleet_occupancy).
    fleet_occupancy: Option<std::sync::Arc<dyn crate::fleet_occupancy::FleetOccupancy>>,
    /// The gate store of the fleet of this file. `None` reads the gates of
    /// this file only. See [`GateStore`](admission::gate::GateStore).
    gate_store: Option<std::sync::Arc<dyn admission::gate::GateStore>>,
    /// The load shedder of the process. `None` sheds no start. See
    /// [`set_load_shedder`](Self::set_load_shedder).
    load_shedder: Option<std::sync::Arc<autumn_harvest::load_shed::LoadShedder>>,
    /// The runtime clock, in epoch milliseconds, of the last pass that
    /// recorded `harvest.admission.gates_active`. `None` before the first.
    gates_gauge_at: Option<i64>,
    /// The runtime clock, in epoch milliseconds, of the last pass that
    /// recorded `harvest.dlq.entries`. `None` before the first.
    dlq_gauge_at: Option<i64>,
    /// The runtime clock, in epoch milliseconds, of the last pass that
    /// recorded the rate-limit gauges. `None` before the first.
    rate_gauge_at: Option<i64>,
    /// The seat of this file on the rate-limit gauge board of its process.
    /// See [`share_rate_gauges`](Self::share_rate_gauges).
    rate_gauge_seat: rate_gauges::GaugeSeat,
    /// Where the live progress chunks go. `None` drops them. See
    /// [`set_progress_sink`](Self::set_progress_sink).
    progress_sink: Option<std::sync::Arc<dyn ProgressSink>>,
    /// Whether the connection records the run changes. See
    /// [`record_change_notes`](Self::record_change_notes).
    change_notes: crate::change_notes::Recording,
    /// The completion-callback config of this runtime. `None` writes no
    /// delivery row. See
    /// [`set_completion_callback_config`](Self::set_completion_callback_config).
    callback_config:
        Option<std::sync::Arc<autumn_harvest::completion_callback::CallbackRuntimeConfig>>,
    /// The served queue list as a JSON array. `None`, the default, serves
    /// each queue. See [`set_served_queues`](Self::set_served_queues).
    served_queues: Option<String>,
    /// The build id of the worker of this runtime. Empty by default. See
    /// [`set_worker_build`](Self::set_worker_build).
    worker_build: String,
    /// The outlier window of the process of this runtime. `None`, the
    /// default, keeps no window. See
    /// [`set_task_outcomes`](Self::set_task_outcomes).
    task_outcomes: Option<std::sync::Arc<autumn_harvest::worker_outlier::TaskOutcomeWindow>>,
    /// The decision cycles of the runs of unserved queues. See
    /// [`set_decision_market`](Self::set_decision_market).
    remote_decisions: remote_decisions::Decisions,
}

impl Drop for SqliteRuntime {
    fn drop(&mut self) {
        // A dropped drive can leave a commit unsynced. The close of the file
        // syncs it only when no other connection is open.
        if let Err(error) = self.commit_sync.barrier(&self.conn) {
            tracing::warn!(%error, "the last commits of a Harvest file were not synced");
        }
        if let Some(lock) = &self.writer_lock {
            lock.release(&self.conn);
        }
    }
}

/// Who checkpoints the WAL of the runtime's file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Checkpointer {
    /// `SQLite`, with its default auto checkpoint.
    Sqlite,
    /// An external replicator. The runtime never checkpoints.
    External,
}

/// A wall-clock source for the public drivers — see [`SqliteRuntime::set_clock`].
///
/// It is an `Fn`, not a stored timestamp, so each decision cycle can re-read
/// it. `Arc` + `Send`/`Sync` keeps [`SqliteRuntime`] cheaply cloneable in bound
/// and usable across the async drivers. The closure runs synchronously and is
/// never held across an `.await`.
type NowFn = std::sync::Arc<dyn Fn() -> Timestamp + Send + Sync>;
