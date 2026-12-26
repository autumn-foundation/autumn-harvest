//! Execution contexts passed to workflow and activity functions.
//!
//! `WorkflowContext` drives deterministic replay -- it tracks the event history
//! pointer and routes commands either to real execution or to history lookup.
//!
//! `ActivityContext` provides heartbeating, state access, and a DB connection
//! to activities.

mod activity;
mod activity_input;
mod await_futures;
mod business_day;
mod command;
mod history_policy;
mod logger;
mod mutex_handle;
mod park;
mod race;
mod search_attrs;
mod session;
mod state;
#[cfg(test)]
mod tests;
mod timer;
mod workflow;

pub(crate) use activity::HeartbeatSink;
#[cfg(feature = "db")]
pub use activity::TransactionalState;
#[cfg(feature = "db")]
pub(crate) use activity::attempt_deadline;
pub use activity::{ActivityExecutionInfo, ActivityIdentity, AutoHeartbeatGuard, StampedHeartbeat};
pub use await_futures::{AwaitConditionFut, AwaitConditionTimeoutFut};
pub use command::{LoserCancelReason, WorkflowCommand};
pub use history_policy::{
    DEFAULT_CONTINUE_AS_NEW_DEADLINE_FRACTION, DEFAULT_CURRENT_DETAILS_CAP_BYTES,
    DEFAULT_HISTORY_BLOAT_WARN_FRACTION, DEFAULT_HISTORY_BYTE_HARD_CAP,
    DEFAULT_HISTORY_CONTINUE_AS_NEW_THRESHOLD, DEFAULT_HISTORY_EVENT_HARD_CAP,
    DURABLE_STREAM_MAX_CHUNKS, MAX_HISTORY_BLOAT_WARN_FRACTION, PROGRESS_CHUNK_MAX_BYTES,
    SharedState, SharedStateMap, WorkflowHistoryPolicy, empty_shared_state,
    history_bloat_warn_threshold,
};
pub use logger::{
    DEFAULT_WORKFLOW_LOG_MAX_LINES, DEFAULT_WORKFLOW_LOG_MAX_MESSAGE_BYTES, WorkflowLogLevel,
    WorkflowLogPolicy, WorkflowLogger,
};
pub use mutex_handle::{MutexGuard, MutexHandle};
pub(crate) use park::{EntitySnapshot, ParkCounter};
pub use race::{RaceBuilder, RaceWinner};
pub use session::{
    DEFAULT_SESSION_ACQUISITION_TIMEOUT, SESSION_ACQUIRE_ACTIVITY_NAME,
    SESSION_DROP_RELEASE_ACTIVITY_NAME, SESSION_RELEASE_ACTIVITY_NAME, Session, SessionOptions,
    is_reserved_session_activity_name,
};
pub(crate) use state::ResidentDelta;
pub(crate) use timer::CHILD_TIMEOUT_TIMER_PREFIX;
pub use timer::{TimerHandle, TimerOutcome};
pub use workflow::WorkflowExecutionInfo;

use crate::error::NonDeterministicDetails;
use crate::query::QueryRegistry;
use crate::replay::HistoryMatcher;
use crate::signal_handler::SignalHandlerRegistry;
use crate::types::{ExecutionId, IdempotencyKey, StartProvenance};
use crate::update::UpdateRegistry;
#[cfg(feature = "db")]
use activity::ActivityCancellationCheck;
use jiff::Timestamp;
use state::{BufferedCommand, PendingCancel};
use std::collections::HashMap;
#[cfg(any(test, feature = "testing"))]
use std::sync::Arc;
use std::sync::Mutex;
use timer::{TimerLogicalState, TimerUndo};

/// Context passed to every workflow function.
///
/// In **replay mode** (resuming from Postgres history): commands are matched
/// against recorded events and return the stored result without re-executing.
///
/// In **live mode** (past end of history): commands emit [`WorkflowCommand`]s
/// and suspend the coroutine until the worker resolves them.
///
/// Interior mutability via [`Mutex`] is required because the macro-generated
/// handler signature takes `&self` (not `&mut self`), and the returned future
/// must be `Send`.
pub struct WorkflowContext {
    /// Unique ID for this workflow execution (run).
    exec_id: ExecutionId,
    /// Replay engine -- matches commands against recorded event history.
    matcher: Mutex<HistoryMatcher>,
    /// Commands accumulated during live execution, drained by the worker.
    /// Each command keeps the cancellation scopes that issued it (issue #1984).
    commands: Mutex<Vec<BufferedCommand>>,
    /// Harvest futures parked with no result channel (issue #1797).
    parks: ParkCounter,
    /// Keys of the promises this run has made, named or generated (issue
    /// #1985). A key settles once, so a second handle for it would wait
    /// forever.
    promise_keys: Mutex<std::collections::HashSet<String>>,
    /// Deterministic "now" -- the timestamp from the `WorkflowStarted` event.
    start_time: Timestamp,
    /// History-size thresholds visible to author code.
    history_policy: WorkflowHistoryPolicy,
    /// The effective execution-timeout budget for this run (issue #243/#772), or
    /// `None` when the workflow has no `execution_timeout`. Used as the source
    /// for the replay-stable nominal [`deadline`](Self::deadline) (`start_time +
    /// execution_timeout`), and as the total budget for the deadline-fraction
    /// continue-as-new check. Records no event. Threaded from the execution row
    /// by the worker.
    execution_timeout: Option<jiff::SignedDuration>,
    /// The authoritative absolute wall-clock deadline for this run (issue #772),
    /// read live from the execution row's `deadline_at` column at context
    /// construction. This is the *effective* deadline the timeout scanner
    /// enforces. Pause/resume (#383) and redrive push it forward. So for a
    /// resumed or redriven run it is NOT always `start_time + execution_timeout`.
    /// Consumed **only** by the internal continue-as-new budget check
    /// ([`effective_deadline_live`](Self::effective_deadline_live)), never by the
    /// public [`deadline`](Self::deadline) accessor (which stays replay-stable
    /// nominal). Falls back to `start_time + execution_timeout` when no absolute
    /// deadline was threaded (the replayer / test-env paths). `None` = fall back.
    deadline_at: Option<Timestamp>,
    /// Monotonically increasing counter for generating activity sequence IDs.
    activity_seq: Mutex<u32>,
    /// Monotonically increasing counter for naming fan-out count markers.
    /// Each `execute_activity_fan_out*` call increments this once so each
    /// fan-out group has a stable, unique marker name across replays.
    fan_out_seq: Mutex<u32>,
    /// Monotonically increasing counter for naming signal-timeout race timers
    /// (issue #476). Each `wait_for_signal_timeout` call increments this once
    /// so each race has a stable, unique timer ID across replays.
    signal_timeout_seq: Mutex<u32>,
    /// Monotonically increasing counter for naming child-workflow-timeout race
    /// timers (issue #779). Each `spawn_child_workflow_timeout` call increments
    /// this once so each race has a stable, unique `__child_timeout:{seq}:{name}`
    /// timer ID across replays, distinct from `signal_timeout_seq`.
    child_timeout_seq: Mutex<u32>,
    /// Monotonically increasing counter for the deterministic child *placement*
    /// key (issue #956). [`crate::shard::child_placement_key`] combines it with
    /// the parent's `ExecutionId` into the rendezvous key. So the Nth
    /// placement-aware child spawn in a workflow always hashes the same key and
    /// lands on the same shard.
    ///
    /// Incremented on **every** invocation of a placement-aware spawn, live and
    /// replay alike. That is like `fan_out_seq`, `race_seq` and
    /// `child_timeout_seq`, and unlike `activity_seq` on purpose. The
    /// distinction is load-bearing. A fresh `WorkflowContext` is built per
    /// decision cycle. A counter that advanced only on a *fresh* dispatch would
    /// restart at zero every cycle. Take a sequential
    /// `for … { spawn(…).await }` loop: each child is the only fresh dispatch
    /// in its own cycle. Every child then gets the same key, and the whole loop
    /// lands on one shard. Counting invocations makes the key of the Nth spawn
    /// depend on its position in the workflow, not on the cycle that dispatched
    /// it. That also gives a crash-retried cycle the identical placement. A
    /// top-level start gets the same restart stability from its
    /// caller-supplied `workflow_id`.
    child_placement_seq: Mutex<u32>,
    /// Shard router used to resolve a non-default [`ChildPlacement`]
    /// (issue #956).
    ///
    /// `None` — the default, and what every executor entry point constructs —
    /// falls back to the process-global [`crate::shard::GLOBAL_SHARD_ROUTER`]
    /// the runtime installs at boot. Tests, and embedders that run several
    /// topologies in one process, pass an explicit router. So placement never
    /// depends on mutating a process global.
    shard_router: Option<crate::shard::ShardRouter>,
    /// Whether placement reads the process-global router when no router is
    /// threaded. [`Self::with_placement_router`] turns it off, so a backend
    /// with no Postgres shards never reads the Postgres router.
    global_router_fallback: bool,
    /// The shard the parent row lives on RIGHT NOW (issue #1405). Read live
    /// from the execution row's `shard_id` column at context construction,
    /// the same pattern as `deadline_at`. `self.exec_id.shard()` names
    /// where this run was MINTED, not where a rebalanced run lives today.
    ///
    /// Used only to place a `ParentShard` child (the default) on the row's
    /// true current shard. `None` -- the replayer / test-env paths that carry
    /// no live row -- falls back to `self.exec_id.shard()`, the pre-#1405
    /// behaviour. A fresh dispatch never reaches this during pure replay: a
    /// history-matched child spawn reuses its recorded `child_id` and never
    /// mints (see [`Self::mint_child_id`]).
    current_shard_id: Option<crate::types::ShardId>,
    /// Monotonically increasing counter for naming `ctx.race()` markers
    /// (issue #600). Each `race()` call increments this once so each race has
    /// stable, unique `race:{seq}` / `race_winner:{seq}` marker names across
    /// replays, mirroring `fan_out_seq`.
    race_seq: Mutex<u32>,
    /// Sequence counter for `ctx.cancellation_scope()` (issue #1984).
    scope_seq: Mutex<u32>,
    /// Sequence counter for `ctx.non_cancellable()` (issue #1984).
    shield_seq: Mutex<u32>,
    /// The scopes and shields whose body is polled now, innermost last.
    scope_stack: Mutex<Vec<crate::cancellation_scope::ScopeFrame>>,
    /// Every scope of this run, so a resident cycle can drop the members
    /// that resolved (issue #1984).
    live_scopes: Mutex<Vec<std::sync::Weak<crate::cancellation_scope::ScopeShared>>>,
    /// The number of `ctx.race()` calls in flight (issue #2007). A race
    /// that suspends cannot stay resident.
    open_races: std::sync::atomic::AtomicUsize,
    /// Set while a resident cycle runs with re-parked siblings (issue #2008).
    /// Such a cycle must not read the replay position.
    speculative: std::sync::atomic::AtomicBool,
    /// Set when a speculative cycle reads the replay position.
    speculation_read_position: std::sync::atomic::AtomicBool,
    /// Monotonically increasing counter for naming worker-session identity
    /// markers (issue #606). Each `create_session()` call increments this once
    /// so each session has a stable, unique `session:{seq}` marker name across
    /// replays, mirroring `fan_out_seq`/`race_seq`.
    session_seq: Mutex<u32>,
    /// Monotonically increasing counter for naming business-day freeze
    /// side-effects (issue #806). Each `timer_business_days` /
    /// `business_days_from_now` call increments this once so each *invocation*
    /// gets a distinct `__harvest_business_day:{seq}:{id}` name across replays,
    /// mirroring `fan_out_seq`/`race_seq`/`session_seq`.
    ///
    /// This is load-bearing, not cosmetic. The prologue's "is this call already
    /// frozen?" peek is a whole-history *name* scan, but `side_effect` matches
    /// *positionally*. With the name keyed on the caller-supplied `id` alone,
    /// the two answers diverge when a loop reuses an `id`. The second iteration
    /// is a real fresh dispatch. But the peek finds the freeze of the first
    /// iteration and skips the snapshot guard of the prologue. That durably
    /// records a rejection that only a workflow reset can undo. The
    /// per-invocation seq makes the name unique. So the name scan and the
    /// positional match answer the same question.
    business_day_seq: Mutex<u32>,
    /// Per-cycle 0-based local index for progress `seq` generation (issue #791).
    /// Incremented once per live [`publish_progress`](Self::publish_progress)
    /// call. [`encode_progress_seq`] combines it with the loaded-history-length
    /// epoch into a lifetime-monotonic `seq`. A fresh context is built per
    /// decision cycle, so this resets to 0 each cycle. The epoch, in the high
    /// bits, carries monotonicity across cycles. Not part of replay state:
    /// `publish_progress` is a no-op during replay.
    progress_local_index: std::sync::atomic::AtomicU64,
    /// 0-based call ordinal of `publish_durable_progress` (issue #1974).
    ///
    /// It is the chunk offset. Each call claims one value, also during replay.
    /// A re-drive re-runs the body from the top, so a chunk gets the same
    /// offset again. The epoch `seq` of `publish_progress` cannot do this.
    /// See `log_call_ordinal` for the cases that move the epoch.
    durable_progress_ordinal: std::sync::atomic::AtomicU64,
    /// Count of `PublishDurableProgress` commands queued this cycle
    /// (issue #1974). It bounds memory at `DURABLE_STREAM_MAX_CHUNKS + 1`.
    durable_progress_queued: std::sync::atomic::AtomicU64,
    /// 0-based **call ordinal** for durable-log `seq` generation (issue #790):
    /// the count of `ctx.log_*` calls made so far by *this run of the workflow
    /// body*.
    ///
    /// Deliberately **not** the `progress_local_index` + epoch encoding of its
    /// sibling `publish_progress`. That encoding keys a line to the
    /// loaded-history length at cycle start. It is stable only when a re-drive
    /// happens at an unchanged history length. Two cases move the epoch. One
    /// is a cycle that appends *any* event before a later log, such as a side
    /// effect, a marker or a version gate. The other is a pause/resume that
    /// inserts replay-transparent events. The same logical line then gets a
    /// *different* `seq`, and the store holds it twice. In the ephemeral
    /// progress stream a repeated `seq` is harmless. A durable log row is not.
    ///
    /// The ordinal is incremented on **every** call, replay-suppressed ones
    /// included. So the Nth `ctx.log_*` call of a deterministic workflow body
    /// always carries `seq == N`, whichever cycle emits it live. That makes the
    /// store's `UNIQUE (workflow_exec_id, seq)` dedup a real identity, not a
    /// coincidence. The context is rebuilt per decision cycle, so this resets
    /// to 0 each cycle. That is correct, because replay runs the body again
    /// from the top.
    log_call_ordinal: std::sync::atomic::AtomicU64,
    /// Count of [`WorkflowCommand::RecordLog`] commands **queued** so far this
    /// decision cycle (issue #790).
    ///
    /// Deliberately a *second* counter, not a reuse of
    /// [`log_call_ordinal`](WorkflowContext::log_call_ordinal). The ordinal
    /// counts every `ctx.log_*` call, replay-suppressed ones included. That
    /// makes it a stable identity. This counter counts only the commands kept
    /// in memory. A bound on the ordinal would shrink the queue by the number
    /// of lines the cycle replayed.
    ///
    /// The bound is `max_lines + 1`, not `max_lines`. The store admits at most
    /// `max_lines` rows from any one batch. A batch of exactly `max_lines`
    /// gives `admit == lines.len()` and never trips the truncation marker.
    /// That turns the *visible* AC4 overflow into silent loss. One extra
    /// queued command makes `admit < lines.len()`, so the marker fires.
    log_commands_queued: std::sync::atomic::AtomicU64,
    /// Opt-in durable-log-sink policy (issue #790). `None` (the default) means
    /// the sink is disabled: [`WorkflowLogger`] stays tracing-only and pushes
    /// no [`WorkflowCommand::RecordLog`] at all.
    log_policy: Option<WorkflowLogPolicy>,
    /// Monotonically increasing counter for naming saga compensation dedup
    /// markers (issue #801). Each non-empty `Saga` unwind increments this
    /// once so each compensation sequence has stable, unique
    /// `saga_compensated:{seq}` / `saga_compensation_failed:{seq}` marker
    /// names across replays, mirroring `fan_out_seq`/`race_seq`/`session_seq`.
    /// Numbers are never released once allocated.
    saga_seq: Mutex<u32>,
    /// Per-`timer_id` logical lifecycle of author-controlled durable timers
    /// (issue #768). `start_timer`/`reset_timer` set the entry to
    /// [`TimerLogicalState::Armed`] (carrying the recorded duration);
    /// `cancel_timer` sets it to
    /// [`TimerLogicalState::Cancelled`]. `await_timer_fire` checks this only
    /// when recorded history holds no resolving event. So a same-task
    /// `cancel(); await_fire()`, live or on replay, resolves
    /// [`TimerOutcome::Cancelled`] and does not re-arm a cancelled timer.
    cancellable_timer_state: Mutex<std::collections::HashMap<String, TimerLogicalState>>,
    /// The arm count of each handle timer id (issue #1984). A scope cancel uses
    /// it to cancel only the arm that its body made.
    timer_arm_epochs: Mutex<std::collections::HashMap<String, u64>>,
    /// The timer state before each timer command that a scope body pushes
    /// this cycle (issue #1984). A scope cancel restores the entries of the
    /// commands that it withdraws.
    timer_undo: Mutex<Vec<TimerUndo>>,
    /// The next push order of a buffered command (issue #1984).
    command_order: std::sync::atomic::AtomicU64,
    /// Per-run set of `timer_id`s used by the classic `ctx.timer`/`sleep_until`
    /// API this task (issue #768). [`Self::timer`] fills it.
    /// [`Self::start_timer`] / [`Self::reset_timer`] check it, so an id belongs
    /// to at most ONE timer API per run. The cancellable
    /// (`start_timer`/`cancel_timer`/`reset_timer`) and classic
    /// (`ctx.timer`/`sleep_until`) APIs never share an id, in either order.
    /// This set makes the two namespaces disjoint in both directions. It
    /// catches classic-first use. The `Armed`-state check in [`Self::timer`]
    /// catches cancellable-first use. Cancel and reset check it, so they never
    /// delete the durable row of a classic timer.
    classic_timer_ids: Mutex<std::collections::HashSet<String>>,
    /// Set of durable-mutex keys this workflow currently holds (issue #691).
    ///
    /// Reconstructed fresh each decision cycle: a `MutexGranted` history match in
    /// [`MutexHandle::acquire`] inserts the key, and the [`MutexGuard`]'s `Drop`
    /// removes it. Consulted by [`holds_mutex`](Self::holds_mutex) so a
    /// re-acquire of a key the workflow already holds returns
    /// [`HarvestError::MutexSelfDeadlock`] synchronously instead of deadlocking.
    ///
    /// Locked with `.unwrap_or_else(std::sync::PoisonError::into_inner)`, not
    /// `.expect(...)`. The `Drop` of a [`MutexGuard`] changes this set. It can
    /// run while the workflow task unwinds under panic containment (issue
    /// #782), when the lock may already be poisoned.
    held_mutex_keys: Mutex<std::collections::HashSet<String>>,
    /// Whether the current decision cycle is suspending (parking) rather than
    /// completing (issue #691). The executor's suspension arm sets it to `true`
    /// *before* it drops the handler future and any [`MutexGuard`] held across
    /// the suspension. So a guard dropped only because the holder parked does
    /// NOT push a `ReleaseMutex` command. It does not free the lock under the
    /// parked holder. A guard dropped mid-poll or at real completion sees
    /// `false` and releases normally.
    suspending: std::sync::atomic::AtomicBool,
    /// Shared typed state map (same `AppState` extras as the web server).
    state: SharedState,
    /// In-memory query handlers (not persisted to history).
    query_registry: Mutex<QueryRegistry>,
    /// Declarative query handlers registered via `register_declarative_query_handler`.
    /// These are keyed by handler name and dispatched with the context passed in.
    declarative_queries: Mutex<std::collections::HashMap<String, crate::info::QueryHandlerFn>>,
    /// In-memory update handlers and their validators (not persisted to history).
    /// Registration is idempotent — the first registration wins on each replay.
    update_registry: Mutex<UpdateRegistry>,
    /// Declarative update handlers registered via `register_declarative_update_handler`.
    declarative_updates: Mutex<std::collections::HashMap<String, crate::info::UpdateHandlerFn>>,
    /// In-memory push-based signal handlers (issue #546), not persisted to
    /// history. Registration is idempotent -- the first registration wins on
    /// each replay, mirroring `update_registry`.
    signal_registry: Mutex<SignalHandlerRegistry>,
    /// Depth of the current *signal-pump hold* (issues #950 and #1252).
    ///
    /// `pump_signal_handlers` normally runs after every `match_history` call.
    /// A `ctx.race()` with a signal branch has to open a window in that rule.
    /// It makes several matcher calls between reading its own `race:{seq}`
    /// open marker and giving each signal branch a chance to claim. A handler
    /// registered for a branch's name could claim the signal in one of those
    /// gaps, before the branch it belongs to has run. `race_impl` raises this
    /// counter across that window and pumps once on the way out. It is a
    /// counter, not a flag, so nesting cannot clear an outer hold early. A
    /// `Drop` guard keeps the early `return Err(..)` paths of `race_impl`
    /// from leaking one.
    signal_pump_hold: std::sync::atomic::AtomicUsize,
    /// Cancellation reason captured from a `WorkflowCancelled` event in history,
    /// or a pending request from `WorkflowExecuteSpanMeta::cancellation_reason`
    /// (issue #2021). A recorded event wins. When set, `is_cancelled()` returns true and `check_cancellation()`
    /// yields [`HarvestError::Cancelled`]. Cooperative: the workflow function is
    /// expected to consult these at strategic points to run cleanup logic.
    cancellation_reason: Option<String>,
    /// Whether `cancellation_reason` is a pending request, not a recorded
    /// `WorkflowCancelled`, and where the body sees it (issue #1984).
    cancellation_pending: PendingCancel,
    /// When `true`, activity and local-activity dispatch compares the input
    /// payload against what was recorded in history, in addition to the name.
    /// Set by the `WorkflowReplayer` to detect non-deterministic input changes.
    strict_replay: bool,
    /// When `true`, a running workflow execution replays as a deploy-time
    /// canary. It can then suspend at the end of its history without a
    /// non-determinism error.
    canary_mode: bool,
    /// When set, the executor runs each admitted update that has no result at
    /// the end of the cycle (issue #2035). Only the worker sets it. A replay
    /// gate leaves it `None`, so a gate never runs a handler.
    update_dispatch: Option<crate::update::UpdateDispatch>,
    // ── Payload size caps (issue #252) ────────────────────────────────
    /// Logical workflow type name for use in `PayloadTooLarge` errors.
    /// Empty string when not known (legacy contexts, update handlers).
    workflow_name: String,
    /// Task queue name the current workflow task was claimed from (issue
    /// #801). The executor passes it from `WorkflowExecuteSpanMeta.queue_name`,
    /// so in-context engine metrics can carry the `queue` label. Empty string
    /// when not known (legacy contexts, testing, update handlers).
    queue_name: String,
    /// Business-level workflow identifier (e.g. "subscription-123").
    /// Empty when not known (legacy contexts, testing, update handlers).
    /// Set by the worker via `with_workflow_id` before executing the handler.
    workflow_id: String,
    /// The build ID of the worker executing this workflow.
    build_id: Option<String>,
    /// In-memory holder of structured non-determinism details.
    nd_details: Mutex<Option<NonDeterministicDetails>>,
    /// Global cap on activity input payloads (bytes). Checked at schedule time.
    payload_max_activity_input: u64,
    /// Global cap on workflow/child-workflow input payloads (bytes).
    payload_max_workflow_input: u64,
    /// Global cap on `side_effect` value payloads (bytes).
    /// Uses the workflow-input cap as a reasonable default.
    payload_max_side_effect: u64,
    /// Global cap on signal payloads sent via `signal_external_workflow`.
    payload_max_signal: u64,
    /// Offload threshold (bytes) when a [`PayloadStore`](crate::payload_store::PayloadStore)
    /// is registered (issue #524). With `Some(t)`, a payload-bearing field
    /// larger than `t` is offloaded into a tiny reference envelope. So it does
    /// not trip the #252 size cap. `None` means no store is registered, and the
    /// caps apply as before.
    payload_offload_threshold: Option<u64>,
    /// Builder-level default activity retry policy (issue #620). Used by the
    /// LOCAL activity path as the lowest-priority fallback. `None` = no floor.
    default_activity_retry_policy: Option<crate::policy::RetryPolicy>,
    /// Builder-level default activity `start_to_close` (issue #620). Used by the
    /// LOCAL activity path (still clamped by the worker's local-STC cap). `None`.
    default_activity_start_to_close: Option<std::time::Duration>,
    /// The operator overrides of the activity defaults. `None` applies none.
    activity_overrides: Option<std::sync::Arc<crate::run_defaults::RunDefaultsCache>>,
    /// Per-activity input cap overrides: `activity_name → max_bytes`.
    /// When an entry exists, the effective cap is `max(global, override)`.
    activity_input_cap_overrides: HashMap<String, u64>,
    /// First non-determinism error observed by an infallible deterministic
    /// primitive (`system_now`, `new_uuid`, `random_*`). Those helpers return a
    /// plain value (not a `Result`), so they cannot surface a divergence to the
    /// caller directly. They record the first divergence here. The executor
    /// turns the workflow outcome to `Failed` after the handler returns. The
    /// [`WorkflowReplayer`](crate::testing::WorkflowReplayer) then reports a
    /// structured `SideEffectDrift` non-determinism, not a silent pass (issue
    /// #384).
    deferred_nd_error: Mutex<Option<String>>,
    /// Maximum byte length for `current_details` strings (issue #473). Values
    /// longer than this cap are truncated to the cap boundary on a UTF-8
    /// character boundary. Configurable via `HarvestBuilder::with_current_details_cap`.
    current_details_cap: usize,
    /// Ambient string key-value context attached at workflow start and propagated
    /// automatically to all activities and child workflows (issue #481).
    /// Immutable after construction; read via `header()` / `headers()`.
    context_headers: std::sync::Arc<HashMap<String, String>>,
    /// Frozen output of the most recent prior COMPLETED run of the same schedule (issue #488).
    /// `None` for manual starts, first scheduled run, or when no prior run succeeded.
    /// Resolved once at workflow start and frozen into the `WorkflowStarted` event.
    last_completion_result: Option<serde_json::Value>,
    /// Frozen error from the most recent terminal run if it ended `FAILED` or `TIMED_OUT` (issue #488).
    /// `None` when the most recent terminal run `COMPLETED` (recovery) or for manual starts.
    last_error: Option<String>,
    /// Nominal scheduled fire-time (logical slot) frozen in `WorkflowStarted` (issue #508).
    /// `Some` for scheduled / backfilled / caught-up runs; `None` for manual/ad-hoc starts
    /// and pre-#508 histories (which deserialize the absent field to `None`).
    scheduled_time: Option<Timestamp>,
    /// Total virtual seconds elapsed from durable timers (issue #526).
    /// `None` = production behavior (`ctx.now()` always returns `start_time`).
    /// `Some` = test harness advancing-clock mode; incremented each time a
    /// durable timer resolves from history so `ctx.now()` reflects virtual elapsed time.
    ///
    /// Shared through an `Arc`, so a declarative update handler can read the
    /// clock when it runs (issue #1991).
    #[cfg(any(test, feature = "testing"))]
    timer_clock_elapsed_secs: Option<Arc<std::sync::atomic::AtomicU64>>,
    /// `Some` in a workflow simulation run (issue #2033): a seeded generator
    /// and the virtual time in milliseconds. A live built-in side effect then
    /// reads them, so a seed replays.
    #[cfg(any(test, feature = "testing"))]
    side_effect_rng: Option<Arc<(Mutex<crate::dst::SplitMix64>, i64)>>,
    /// The clock of the decision cycle in epoch milliseconds, when the
    /// runtime fixes one (issue #2276). A live clock read then returns it.
    /// The SQLite runtime sets it, so its timers and clock reads agree.
    /// [`NO_DRIVE_CLOCK`] means no fixed clock. A resident workflow keeps its
    /// context, so each resumed cycle sets its own clock here.
    drive_clock_ms: std::sync::atomic::AtomicI64,
    /// Metrics recorder for user-emitted custom business metrics (issue #532).
    /// Defaults to [`NoOpMetrics`](crate::telemetry::NoOpMetrics) when the
    /// worker has no telemetry configured.  Workflow metrics are replay-safe:
    /// [`metrics()`](Self::metrics) returns a suppressed handle while
    /// `is_replaying()` is `true`.
    metrics: std::sync::Arc<dyn crate::telemetry::MetricsRecorder>,
    /// The execution id of the parent workflow that spawned this run, or `None`
    /// for a top-level run (issue #698). Threaded from the execution row's
    /// `parent_id` column by the worker (via
    /// [`WorkflowExecuteSpanMeta`](crate::executor::WorkflowExecuteSpanMeta)) so
    /// a child workflow can identify its spawner via [`info()`](Self::info) /
    /// [`parent_execution_id()`](Self::parent_execution_id). Records no event and
    /// is replay-stable (it is a fixed row value). Left `None` for the
    /// query/update throwaway (`new_for_handler`), replayer, and test contexts
    /// that never went through the worker.
    parent_execution_id: Option<ExecutionId>,
    /// How this run started and which run it continued from (issue #2082).
    /// Threaded from the execution row's `start_source` and
    /// `continued_from_exec_id` columns. The row never changes after the insert,
    /// so the value is replay-stable. Unknown for contexts that never went
    /// through the worker.
    start_provenance: StartProvenance,
}

/// Context passed to every activity function.
///
/// Activities may perform I/O, call external services, and interact with the
/// database. The context provides heartbeating to signal liveness, cancellation
/// detection, and state access for shared resources.
pub struct ActivityContext {
    /// Shared state map.
    state: SharedState,
    /// Heartbeat channel -- `None` in test contexts.
    heartbeat_tx: Option<HeartbeatSink>,
    /// Latest heartbeat payload durably persisted by the previous attempt.
    heartbeat_details: Option<serde_json::Value>,
    /// Why heartbeat APIs are unavailable for this activity context.
    heartbeat_unsupported_reason: Option<&'static str>,
    /// Cancellation token -- allows the worker to signal graceful shutdown.
    cancel: tokio_util::sync::CancellationToken,
    /// Optional durable queue-state cancellation check for worker activities.
    #[cfg(feature = "db")]
    cancellation_check: Option<ActivityCancellationCheck>,
    /// W3C tracecontext carrier captured at enqueue, surfaced so activity
    /// handlers can propagate the trace to downstream services.
    trace_context: Option<crate::telemetry::TraceContextCarrier>,
    /// Stable idempotency key for this logical activity invocation.
    ///
    /// Derived from the `ActivityExecId` recorded in the `ActivityScheduled`
    /// or `LocalActivityScheduled` event — identical across all retry attempts
    /// for the same logical invocation.
    idempotency_key: Option<IdempotencyKey>,
    /// Which attempt of the logical activity invocation this context represents.
    /// `1` for the first attempt. Stable retries share a key but differ here.
    attempt: Option<u32>,
    /// The earlier starts that the backend counted for this claim (issue
    /// #3015). `None` when no backend set it.
    earlier_starts: Option<u32>,
    /// Error string from the most recent failed attempt, if this is a retry.
    ///
    /// `None` on the first attempt. Derived from the task row's last recorded
    /// failure at dispatch time; populated identically for regular activities,
    /// local activities, and Saga steps.
    previous_failure: Option<String>,
    /// Maximum number of attempts configured for this activity (retry policy
    /// `max_attempts`, or `1` if no policy). Use `attempt() == max_attempts()`
    /// to detect the final attempt and branch on last-attempt behaviour.
    max_attempts: Option<u32>,
    /// State needed by [`Self::run_transactional`].
    ///
    /// `None` for test contexts, local activity contexts, and any context that
    /// was not constructed by the worker's regular activity dispatch path.
    #[cfg(feature = "db")]
    transactional_state: Option<TransactionalState>,
    /// Payload-codec registry for writes this context issues (issue #1243).
    ///
    /// `ActivityCompleted.output` is payload-bearing, so the inline commit in
    /// `run_transactional` must encode through the same registry the worker
    /// writes and replays with. Defaults to identity, so a context built
    /// without one behaves exactly as before.
    ///
    /// `db`-gated because its only reader is that commit, which is itself
    /// `db`-gated. Without the feature there is no transactional write path,
    /// so the field would be dead.
    #[cfg(feature = "db")]
    payload_codecs: crate::payload_codec::PayloadCodecs,
    /// Ambient context headers propagated from the parent workflow (issue #481).
    /// Read via `header()` / `headers()`. Empty for activities dispatched before
    /// this feature was deployed.
    context_headers: std::sync::Arc<HashMap<String, String>>,
    /// Metrics recorder for user-emitted custom business metrics (issue #532).
    /// Activity metrics are never suppressed — each invocation (including retries)
    /// emits independently.
    metrics: std::sync::Arc<dyn crate::telemetry::MetricsRecorder>,
    /// Set to `true` when a [`Self::run_transactional`] call on this context
    /// successfully commits (issue #680).
    ///
    /// A transactional activity atomically appends `ActivityCompleted` and marks
    /// its task `COMPLETED` *inside the user's transaction* — before an outer
    /// activity interceptor regains control from `next.run`. Any result/error
    /// transform the interceptor then applies is silently discarded from history
    /// (the sealed outcome is immutable). The worker reads this flag after the
    /// interceptor chain resolves. It keeps metrics + the circuit breaker
    /// consistent with the committed outcome, not the discarded
    /// post-interceptor result. Interior-mutable so `run_transactional(&self)`
    /// can set it. The worker reads the same context instance the handler
    /// borrows, so no `Arc` is required.
    #[cfg(feature = "db")]
    transactional_commit_occurred: std::sync::atomic::AtomicBool,
    /// Cross-retry heartbeat timeout configured for this activity (issue #682).
    ///
    /// Required by [`Self::start_auto_heartbeat`] /
    /// [`Self::start_auto_heartbeat_default`]. If the timeout scanner never
    /// checks the liveness pings, an auto-heartbeat is a silent no-op. So
    /// those methods reject when this is `None`. Set by the worker from the
    /// task row's `heartbeat_timeout`; `None` for test / local / no-flusher
    /// contexts unless [`Self::with_heartbeat_timeout`] is called.
    heartbeat_timeout: Option<std::time::Duration>,
    /// The LLM budget and the spend that an embedded backend read at claim.
    /// [`Self::check_llm_budget`] checks it. `None` checks nothing here.
    llm_budget: Option<crate::llm_budget::LlmBudgetSnapshot>,
    /// Owning-run and dispatch identity for [`Self::info`] (issue #783).
    ///
    /// A **required** constructor argument, not an optional builder. With an
    /// `Option`, deleting a worker's wiring line would still compile. It
    /// would also pass every test that only exercises a hand-built context.
    /// Making it required turns an unwired dispatch path into a compile error.
    identity: ActivityIdentity,
    /// `true` when this activity runs inline on the workflow worker (issue
    /// #783). Set by the constructor, not by the caller's identity, so it can
    /// never disagree with the dispatch path that actually built the context.
    is_local: bool,
    /// `false` on a backend that stores no run tenant. The embedded
    /// constructors clear it. An embedded backend that seeds the tenant sets
    /// it again.
    keeps_run_tenant: bool,
    /// The run tenant that an embedded backend read at claim (issue #1977).
    /// [`Self::run_tenant`] returns it when the context has no pool.
    embedded_run_tenant: Option<String>,
    /// The dispatch task queue (issue #783); the owning workflow task's queue
    /// for a local activity.
    queue_name: String,
    /// The `harvest_task_queue` row id (issue #783). `None` for a local
    /// activity, which has no task-queue row.
    task_id: Option<uuid::Uuid>,
    /// This attempt's absolute deadline (issue #783), or `None` when the
    /// attempt is unbounded.
    ///
    /// Regular path: [`attempt_deadline`] of the task row's `started_at`,
    /// `start_to_close`, and `schedule_to_close_at` — the earlier of the two
    /// clocks the timeout scanners actually enforce. Local path:
    /// `now + per_attempt_timeout`, recomputed on each retry (never `None` —
    /// an unset local `start_to_close` resolves to
    /// `WorkerConfig::max_local_activity_start_to_close`).
    deadline: Option<Timestamp>,
    /// Shared last-heartbeat payload cell for the auto-heartbeat ticker
    /// (issue #682).
    ///
    /// [`Self::heartbeat`] writes the most recent serialized payload here.
    /// The background ticker of [`Self::start_auto_heartbeat`] reads it. So a
    /// liveness ping re-sends the current checkpoint (last-write-wins). It
    /// does not clobber `harvest_task_queue.heartbeat_details` with a
    /// sentinel. Seeded from the previous attempt's resume snapshot when one
    /// exists. So the first liveness ping, before any manual heartbeat,
    /// preserves the durable checkpoint (issue #151).
    last_heartbeat_payload: std::sync::Arc<std::sync::Mutex<Option<serde_json::Value>>>,
    /// The LLM calls this attempt recorded (issue #1996).
    ///
    /// The engine takes them when the attempt completes and writes them to
    /// `harvest_llm_ledger` in the completion transaction.
    llm_calls: crate::llm_ledger::LlmCallSlot,
    /// The write ledger entries this attempt staged (issue #3073).
    ///
    /// The slot holds the config only when the run opted in. The engine takes
    /// the entries when the attempt completes and stores them in the
    /// completion transaction.
    write_ledger: crate::write_ledger::WriteLedgerSlot,
    /// Where the live chunks of [`Self::publish_progress`] go (issue #2268).
    /// Set once: by [`Self::with_progress_sink`], or at the first chunk.
    progress_sink: std::sync::OnceLock<
        Option<std::sync::Arc<dyn crate::activity_progress::ActivityProgressSink>>,
    >,
    /// The index of the next live chunk of this attempt.
    progress_index: std::sync::atomic::AtomicU64,
}
