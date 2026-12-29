//! The builder methods of `WorkflowContext`.

use crate::context::WorkflowContext;
#[cfg(test)]
use crate::context::command::WorkflowCommand;
use crate::context::history_policy::WorkflowHistoryPolicy;
use crate::context::logger::WorkflowLogPolicy;
#[cfg(test)]
use crate::context::session::{SESSION_ACQUIRE_ACTIVITY_NAME, SessionOptions};
use crate::context::state::PendingCancel;
#[cfg(test)]
use crate::event::WorkflowEvent;
#[cfg(test)]
use crate::types::ActivityExecId;
use crate::types::{ExecutionId, StartProvenance};
use jiff::Timestamp;
use serde_json::Value;
use std::sync::atomic::Ordering;
#[cfg(any(test, feature = "testing"))]
use std::sync::{Arc, Mutex};

/// The value of `drive_clock_ms` when no cycle fixes the clock. A live clock
/// read then reads the wall clock. No `Timestamp` has this millisecond value.
pub const NO_DRIVE_CLOCK: i64 = i64::MIN;

impl WorkflowContext {
    /// Enable the advancing virtual clock (issue #526, test harness only).
    ///
    /// When set, `ctx.now()` reflects cumulative durable-timer duration consumed
    /// from history, rather than the fixed `WorkflowStarted` timestamp.
    /// Only the test harness (`WorkflowTestEnv`) sets this; production entry
    /// points leave it `None`, preserving byte-for-byte identical behaviour.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    #[allow(clippy::missing_const_for_fn)]
    pub fn with_advancing_timer_clock(mut self) -> Self {
        self.timer_clock_elapsed_secs = Some(Arc::new(std::sync::atomic::AtomicU64::new(0)));
        self
    }

    /// Draw live built-in side effects from a generator seeded with `seed`
    /// (issue #2033, test harness only).
    ///
    /// `new_uuid`, the `random_*` helpers and the `system_*` clock reads then
    /// give the same value on each run of a simulation seed. A clock read
    /// returns `now`, the virtual time of the cycle. Production leaves it unset.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub(crate) fn with_seeded_side_effects(mut self, seed: u64, now: Timestamp) -> Self {
        let rng = Mutex::new(crate::dst::SplitMix64::new(seed));
        self.side_effect_rng = Some(Arc::new((rng, now.as_millisecond())));
        self
    }

    /// The next seeded draw and the virtual time of a simulation run.
    ///
    /// It returns `None` outside a run, so each caller keeps its live source.
    #[cfg_attr(
        not(any(test, feature = "testing")),
        allow(clippy::unused_self, clippy::missing_const_for_fn)
    )]
    pub(super) fn seeded_draw(&self) -> Option<(u64, i64)> {
        #[cfg(any(test, feature = "testing"))]
        if let Some(seeded) = &self.side_effect_rng {
            let mut rng = seeded
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            return Some((rng.next_u64(), seeded.1));
        }
        None
    }

    /// The live value of a clock read: the virtual time in a simulation run.
    pub(super) fn live_now_millis(&self) -> i64 {
        self.seeded_draw().map_or_else(
            || match self.drive_clock_ms.load(Ordering::Relaxed) {
                NO_DRIVE_CLOCK => Timestamp::now().as_millisecond(),
                fixed => fixed,
            },
            |(_, now)| now,
        )
    }

    /// Fix the clock of this decision cycle (issue #2276).
    ///
    /// A live `system_now` then returns `now`, as the timers of the cycle do.
    /// A recorded read still replays its recorded value. `None` reads the
    /// wall clock. The SQLite runtime sets it on each cycle.
    #[doc(hidden)]
    #[must_use]
    pub fn with_drive_clock(self, now: Option<Timestamp>) -> Self {
        self.set_drive_clock(now);
        self
    }

    /// Fix the clock of the next cycle of a parked context.
    ///
    /// A resident workflow keeps its context between cycles. Without this
    /// call, a resumed cycle reads the clock of the cycle that parked it.
    pub(crate) fn set_drive_clock(&self, now: Option<Timestamp>) {
        let millis = now.map_or(NO_DRIVE_CLOCK, Timestamp::as_millisecond);
        self.drive_clock_ms.store(millis, Ordering::Relaxed);
    }

    /// The live value of `new_uuid`. In a simulation run it is a seeded v7
    /// UUID at the virtual time, so its time order still holds.
    pub(super) fn live_uuid(&self) -> uuid::Uuid {
        self.seeded_draw()
            .map_or_else(uuid::Uuid::now_v7, |(bits, now)| {
                let mut random = [0_u8; 10];
                random[..8].copy_from_slice(&bits.to_be_bytes());
                let millis = u64::try_from(now).unwrap_or_default();
                uuid::Builder::from_unix_timestamp_millis(millis, &random).into_uuid()
            })
    }

    /// Advance the virtual timer clock by `duration_secs` (no-op in production).
    ///
    /// Called at each `TimerStarted` resolution site in `timer()` and
    /// `wait_for_signal_timeout()`. `TestRunOutcome::final_now()` separately
    /// sums the same `TimerStarted { duration_secs }` events from the recorded
    /// history. The two mechanisms must stay in sync. Every call here matches
    /// exactly one `TimerStarted` event appended to history.
    #[cfg(any(test, feature = "testing"))]
    pub(super) fn advance_timer_clock(&self, duration_secs: u64) {
        if let Some(ref atomic) = self.timer_clock_elapsed_secs {
            atomic.fetch_add(duration_secs, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Advance the virtual timer clock so elapsed reaches AT LEAST `target_secs`
    /// (a monotonic `fetch_max`). Cancellable timers use it, because their
    /// deadline is `arm_anchor + duration` (issue #768). Concurrently-armed
    /// timers share an anchor. So firing them all advances the clock to the MAX
    /// deadline, not the SUM of durations. That matches production, where all
    /// deadlines in one `await_fire` batch start at the same instant. A no-op in
    /// production (no virtual clock).
    /// Read the virtual timer clock's current elapsed seconds — the shared
    /// **anchor** for a set of concurrently-armed timers (issue #950). `0` in
    /// production (no virtual clock).
    #[cfg(any(test, feature = "testing"))]
    pub(super) fn timer_clock_elapsed(&self) -> u64 {
        self.timer_clock_elapsed_secs
            .as_ref()
            .map_or(0, |a| a.load(std::sync::atomic::Ordering::Relaxed))
    }

    #[cfg(any(test, feature = "testing"))]
    pub(super) fn advance_timer_clock_to(&self, target_secs: u64) {
        if let Some(ref atomic) = self.timer_clock_elapsed_secs {
            atomic.fetch_max(target_secs, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Override all payload size caps on this context (builder-style chaining).
    ///
    /// Arguments: `(max_activity_input, max_activity_result, max_signal, max_workflow_input)`
    /// in bytes.
    /// - `max_activity_input` caps activity inputs at schedule time.
    /// - `max_workflow_input` caps child-workflow inputs and side-effect values.
    ///
    /// `max_activity_result` is accepted for API symmetry but is enforced by
    /// the worker, not by `WorkflowContext`.
    #[must_use]
    pub const fn with_payload_caps(
        mut self,
        max_activity_input: u64,
        _max_activity_result: u64,
        max_signal: u64,
        max_workflow_input: u64,
    ) -> Self {
        self.payload_max_activity_input = max_activity_input;
        self.payload_max_workflow_input = max_workflow_input;
        self.payload_max_side_effect = max_workflow_input;
        self.payload_max_signal = max_signal;
        self
    }

    /// Set the large-payload offload threshold (issue #524).
    ///
    /// When set, a payload-bearing field larger than `threshold` bytes is
    /// offloaded at persist time. Its inline form becomes a tiny reference
    /// envelope, so the #252 size cap does not apply to it.
    #[must_use]
    pub const fn with_payload_offload_threshold(mut self, threshold: Option<u64>) -> Self {
        self.payload_offload_threshold = threshold;
        self
    }

    /// Install the opt-in durable workflow-log policy (issue #790).
    ///
    /// `None` (the default) disables the durable sink.
    /// [`WorkflowLogger`] then stays tracing-only and pushes no
    /// [`WorkflowCommand::RecordLog`]. So the drained command stream is
    /// byte-for-byte identical to a build before #790.
    #[must_use]
    pub const fn with_log_policy(mut self, policy: Option<WorkflowLogPolicy>) -> Self {
        self.log_policy = policy;
        self
    }

    /// Install the builder-level default activity retry/timeout floor (issue #620).
    ///
    /// Consumed by the LOCAL activity path (`execute_local_activity_with_opts`)
    /// as the lowest-priority fallback. `None` sets no floor. The regular/DAG
    /// activity path resolves the same floor
    /// worker-side in `persist_scheduled_activities`.
    #[must_use]
    pub fn with_activity_defaults(
        mut self,
        retry: Option<crate::policy::RetryPolicy>,
        start_to_close: Option<std::time::Duration>,
    ) -> Self {
        self.default_activity_retry_policy = retry;
        self.default_activity_start_to_close = start_to_close;
        self
    }

    /// Install the operator overrides of the activity defaults.
    ///
    /// A typed call then resolves its retry policy and its `start_to_close`
    /// as call site, then override, then code. A local activity does the
    /// same, then takes the builder default. The worker freezes the result,
    /// so a recovered or replayed activity keeps it.
    #[must_use]
    pub fn with_activity_overrides(
        mut self,
        cache: std::sync::Arc<crate::run_defaults::RunDefaultsCache>,
    ) -> Self {
        self.activity_overrides = Some(cache);
        self
    }

    /// The retry policy and the `start_to_close` of a typed call of `info`.
    ///
    /// The code values, with the operator override applied. A call-site
    /// option still wins over both, so each caller tries it first.
    pub(in crate::context) fn activity_call_defaults(
        &self,
        info: &crate::info::ActivityInfo,
    ) -> (
        Option<crate::policy::RetryPolicy>,
        Option<std::time::Duration>,
    ) {
        let code = crate::activity_defaults::ActivityDefaults {
            retry_policy: info.default_retry_policy.clone(),
            start_to_close: info.default_start_to_close,
            ..crate::activity_defaults::ActivityDefaults::default()
        };
        let effective = match &self.activity_overrides {
            Some(cache) if !crate::activity_defaults::is_reserved_activity(info.name) => {
                cache.apply_activity(info.name, code)
            }
            _ => code,
        };
        (effective.retry_policy, effective.start_to_close)
    }

    /// Whether a payload of `observed` bytes will be offloaded rather than stored
    /// inline, and therefore must NOT be rejected by the #252 size cap.
    pub(super) const fn offload_will_apply(&self, observed: u64) -> bool {
        matches!(self.payload_offload_threshold, Some(t) if observed > t)
    }

    /// Would a schedule of the activity `name` take `input` now?
    ///
    /// It applies the depth cap, the input cap and its override, and the
    /// offload threshold, as a schedule does. A refused schedule records
    /// nothing. So a workflow that must not depend on the caps records this
    /// answer with [`Self::side_effect`]. A replay then takes the same branch
    /// after a cap change.
    #[must_use]
    pub fn activity_input_fits(&self, name: &str, input: &Value) -> bool {
        if crate::payload_depth::nests_past_cap(input) {
            return false;
        }
        let global = self.payload_max_activity_input;
        let cap = self
            .activity_input_override(name)
            .map_or(global, |over| global.max(over));
        let observed = serde_json::to_string(input).map_or(0, |s| s.len() as u64);
        cap == 0 || observed <= cap || self.offload_will_apply(observed)
    }

    /// The history policy this run runs under.
    pub(crate) const fn history_policy(&self) -> WorkflowHistoryPolicy {
        self.history_policy
    }

    /// Serialized bytes of the history loaded for this task.
    ///
    /// It reads only the loaded events. The result is the same on each call
    /// within one task (issue #1975), unless
    /// [`Self::loaded_history_bytes_can_shrink`].
    pub(crate) fn loaded_history_bytes(&self) -> u64 {
        self.match_history(crate::replay::HistoryMatcher::loaded_bytes)
    }

    /// Whether a later [`Self::loaded_history_bytes`] of the same events can
    /// be smaller. See [`HistoryMatcher::loaded_bytes_can_shrink`].
    ///
    /// [`HistoryMatcher::loaded_bytes_can_shrink`]: crate::replay::HistoryMatcher::loaded_bytes_can_shrink
    pub(crate) fn loaded_history_bytes_can_shrink(&self) -> bool {
        self.match_history(|matcher| matcher.loaded_bytes_can_shrink())
    }

    /// The largest same-type continue-as-new input this run can write.
    ///
    /// Returns `None` when every size is accepted. That is true when the cap
    /// is `0`. It is also true when the offload threshold is at or below the
    /// cap, because each input above the cap is then offloaded. A higher
    /// threshold leaves a size band that is rejected, so the cap applies.
    /// The entity loop uses it to size a checkpoint (issue #1975).
    pub(crate) const fn continue_as_new_input_budget(&self) -> Option<u64> {
        let cap = self.payload_max_workflow_input;
        if cap == 0 {
            return None;
        }
        match self.payload_offload_threshold {
            Some(threshold) if threshold <= cap => None,
            _ => Some(cap),
        }
    }

    /// The input cap override of an activity. A DAG node name
    /// `<activity>@<id>` reads the override of its activity (issue #3235).
    pub(crate) fn activity_input_override(&self, name: &str) -> Option<u64> {
        self.activity_input_cap_overrides
            .get(name)
            .or_else(|| {
                self.activity_input_cap_overrides
                    .get(crate::dag::base_activity_name(name))
            })
            .copied()
    }

    /// Add or replace a per-activity input cap override.
    ///
    /// The effective cap is `max(global, override)` — overrides can only raise,
    /// never lower, the global cap.
    #[must_use]
    pub fn with_activity_input_override(mut self, activity_name: &str, max_bytes: u64) -> Self {
        self.activity_input_cap_overrides
            .insert(activity_name.to_string(), max_bytes);
        self
    }

    /// Set the maximum byte length for `current_details` strings (issue #473).
    ///
    /// Overrides [`DEFAULT_CURRENT_DETAILS_CAP_BYTES`]. The executor calls this
    /// with the value from [`crate::builder::BuiltHarvest::max_current_details_bytes`].
    #[must_use]
    pub const fn with_current_details_cap(mut self, cap_bytes: usize) -> Self {
        self.current_details_cap = cap_bytes;
        self
    }

    /// Set the logical workflow type name used in `PayloadTooLarge` error messages.
    ///
    /// Called by the worker after creating the context so that cap-enforcement
    /// errors carry the correct workflow type name for observability.
    #[must_use]
    pub fn with_workflow_name(mut self, name: impl Into<String>) -> Self {
        self.workflow_name = name.into();
        self
    }

    /// Set the task queue name the current workflow task was claimed from.
    ///
    /// The executor calls this with `WorkflowExecuteSpanMeta.queue_name`. So
    /// in-context engine metrics, such as the saga compensation counters
    /// (issue #801), can carry the `queue` label beside `workflow`.
    #[must_use]
    pub fn with_queue_name(mut self, queue: impl Into<String>) -> Self {
        self.queue_name = queue.into();
        self
    }

    /// Set the business-level workflow identifier (e.g. `"subscription-123"`).
    ///
    /// The worker calls this, so [`WorkflowLogger`] events carry the
    /// correlation key. Operators search Loki / Elastic for a run by that key.
    #[must_use]
    pub fn with_workflow_id(mut self, id: impl Into<String>) -> Self {
        self.workflow_id = id.into();
        self
    }

    /// Set the worker build ID.
    #[must_use]
    pub fn with_build_id(mut self, build_id: Option<String>) -> Self {
        self.build_id = build_id;
        self
    }

    /// Set the execution id of the parent workflow that spawned this run
    /// (issue #698).
    ///
    /// Threaded by the executor from
    /// [`WorkflowExecuteSpanMeta::parent_execution_id`](crate::executor::WorkflowExecuteSpanMeta),
    /// which the worker populates from the execution row's `parent_id` column.
    /// `None` (the default) means a top-level run with no spawning parent.
    /// Surfaced to author code via [`info()`](Self::info) /
    /// [`parent_execution_id()`](Self::parent_execution_id).
    #[must_use]
    pub const fn with_parent_execution_id(mut self, parent: Option<ExecutionId>) -> Self {
        self.parent_execution_id = parent;
        self
    }

    /// Set how this run started and which run it continued from (issue #2082).
    ///
    /// Threaded by the executor from
    /// [`WorkflowExecuteSpanMeta::start_provenance`](crate::executor::WorkflowExecuteSpanMeta),
    /// which the worker reads from the execution row. The default is an unknown
    /// source with no predecessor. Surfaced through [`info()`](Self::info),
    /// [`start_source()`](Self::start_source) and
    /// [`continued_from()`](Self::continued_from).
    #[must_use]
    pub const fn with_start_provenance(mut self, provenance: StartProvenance) -> Self {
        self.start_provenance = provenance;
        self
    }

    /// Set the effective execution-timeout budget for deadline-aware
    /// continue-as-new (issue #772).
    ///
    /// Threaded by the executor from the execution row's `execution_timeout`
    /// (issue #243). `None` (the default) leaves [`deadline`](Self::deadline)
    /// as `None`, so [`should_continue_as_new`](Self::should_continue_as_new)
    /// behaves exactly as before and records no side-effect.
    #[must_use]
    pub const fn with_execution_timeout(
        mut self,
        execution_timeout: Option<jiff::SignedDuration>,
    ) -> Self {
        self.execution_timeout = execution_timeout;
        self
    }

    /// Set the authoritative absolute wall-clock deadline for this run
    /// (issue #772), read live from the execution row's `deadline_at` column.
    ///
    /// The executor passes it from the loaded execution row. Pause/resume (#383)
    /// and redrive shift `deadline_at` forward past the original
    /// `start_time + execution_timeout`. So this is the *effective* deadline the
    /// timeout scanner enforces. Only the deadline branch of the internal
    /// continue-as-new budget check
    /// ([`should_continue_as_new`](Self::should_continue_as_new)) reads it. So
    /// the budget of a resumed run matches the scanner. A healthy run then
    /// never continues-as-new right after a long pause.
    ///
    /// It is **not** exposed through the public [`deadline`](Self::deadline) /
    /// [`time_until_deadline`](Self::time_until_deadline) accessors. Those
    /// return the replay-stable nominal `start_time + execution_timeout`, so
    /// author code that depends on them replays deterministically. With `None`
    /// (the default), the internal check falls back to
    /// `start_time + execution_timeout`. The replayer and test-env paths, which
    /// carry only the timeout, use that fallback.
    #[must_use]
    pub const fn with_deadline(mut self, deadline_at: Option<Timestamp>) -> Self {
        self.deadline_at = deadline_at;
        self
    }

    /// Set a cancel request that the history does not hold yet (issue #2021).
    ///
    /// A `WorkflowCancelled` event in the history wins, so this call cannot
    /// replace a recorded reason. `None` changes nothing. A backend that
    /// rebuilds a context outside the executor, such as for an update, calls
    /// it directly.
    ///
    /// Issue #1984: a history with an open non-cancellable block hides the
    /// request for the whole replay. A check before the block then reads as it
    /// did when the block opened. The request shows once no block is open.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher mutex is poisoned.
    #[must_use]
    pub fn with_pending_cancellation(mut self, reason: Option<String>) -> Self {
        if self.cancellation_reason.is_none() {
            self.cancellation_pending = if reason.is_none() {
                PendingCancel::None
            } else if self
                .matcher
                .lock()
                .expect("matcher lock poisoned")
                .open_non_cancellable_blocks()
                > 0
            {
                PendingCancel::BehindOpenBlock
            } else {
                PendingCancel::Pending
            };
            self.cancellation_reason = reason;
        }
        self
    }

    /// Let the executor run admitted updates at the end of each cycle
    /// (issue #2035).
    ///
    /// The worker calls this for a live decision. A replay gate does not.
    /// `dispatch` holds the end of the workflow-task budget. The dispatch
    /// stops early, so the cycle persists before the budget ends.
    #[must_use]
    #[cfg_attr(not(feature = "db"), allow(dead_code))] // Only the worker dispatches updates.
    pub(crate) const fn with_update_dispatch(
        mut self,
        dispatch: crate::update::UpdateDispatch,
    ) -> Self {
        self.update_dispatch = Some(dispatch);
        self
    }

    /// How the executor dispatches admitted updates, or `None` when it does not.
    pub(crate) const fn update_dispatch(&self) -> Option<crate::update::UpdateDispatch> {
        self.update_dispatch
    }

    /// Set the shard the parent row lives on right now (issue #1405).
    ///
    /// Threaded by the executor from the loaded execution row's `shard_id`
    /// column, mirroring [`with_deadline`](Self::with_deadline). Used to
    /// place a `ParentShard` child on the row's true current shard rather
    /// than the origin bits encoded in `self.exec_id`.
    #[must_use]
    pub const fn with_current_shard_id(
        mut self,
        current_shard_id: Option<crate::types::ShardId>,
    ) -> Self {
        self.current_shard_id = current_shard_id;
        self
    }

    /// Override the history policy this context replays under.
    ///
    /// The canary/replay constructors default to
    /// [`WorkflowHistoryPolicy::default`], but the live worker threads the
    /// runtime registry's own policy (`registry.history_policy()`). A workflow
    /// can branch command-affecting control flow on
    /// [`should_continue_as_new`](Self::should_continue_as_new). That reads the
    /// policy's `continue_as_new_threshold` / `continue_as_new_deadline_fraction`.
    /// So the workflow replays faithfully only under the same policy.
    /// Used by the deploy replay canary and the replay-diagnosis endpoint to stay
    /// byte-faithful to the live worker's replay.
    #[must_use]
    pub const fn with_history_policy(mut self, history_policy: WorkflowHistoryPolicy) -> Self {
        self.history_policy = history_policy;
        self
    }
}

#[cfg(test)]
mod activity_override_tests {
    use super::*;
    use crate::activity_defaults::ActivityDefaultFields;
    use crate::info::ActivityInfo;
    use crate::policy::RetryPolicy;
    use crate::run_defaults::RunDefaultsCache;
    use crate::workflow_retry::RetryLimits;
    use std::sync::Arc;
    use std::time::Duration;

    const CODE_STC: Duration = Duration::from_secs(30);
    const OVERRIDE_STC: Duration = Duration::from_secs(90);

    fn info(name: &'static str, is_local: bool) -> ActivityInfo {
        ActivityInfo {
            name,
            module: "activity_override_tests",
            default_retry_policy: Some(RetryPolicy::fixed(4, Duration::from_millis(100))),
            default_start_to_close: Some(CODE_STC),
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: None,
            max_concurrent: None,
            concurrency_key: None,
            is_local,
            max_input_bytes: None,
            max_result_bytes: None,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            requires: None,
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            input_schema: None,
            output_schema: None,
        }
    }

    /// Stop the retries and allow a longer attempt.
    const OVERRIDE: ActivityDefaultFields = ActivityDefaultFields {
        retry: RetryLimits {
            max_attempts: Some(1),
            initial_interval: None,
            max_interval: None,
        },
        start_to_close: Some(OVERRIDE_STC),
        heartbeat_timeout: None,
        schedule_to_start: None,
        schedule_to_close: None,
        max_concurrent: None,
    };

    fn cache(name: &str) -> Arc<RunDefaultsCache> {
        let cache = Arc::new(RunDefaultsCache::new());
        cache.write_through_activity(name, OVERRIDE);
        cache
    }

    /// Poll `fut` until it suspends, then return the commands it emitted.
    async fn commands_of<F: std::future::Future>(
        ctx: &WorkflowContext,
        fut: F,
    ) -> Vec<WorkflowCommand> {
        tokio::pin!(fut);
        tokio::select! {
            _ = &mut fut => panic!("the call must suspend on its command"),
            () = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
        ctx.drain_commands()
    }

    /// The activity commands of `commands`. A fan-out and a race also emit
    /// a marker.
    fn activities(commands: &[WorkflowCommand]) -> Vec<&WorkflowCommand> {
        commands
            .iter()
            .filter(|c| {
                matches!(
                    c,
                    WorkflowCommand::ScheduleActivity { .. }
                        | WorkflowCommand::RunLocalActivity { .. }
                )
            })
            .collect()
    }

    /// The retry `max_attempts` and `start_to_close` of a schedule command.
    fn scheduled(command: &WorkflowCommand) -> (Option<u32>, Option<Duration>) {
        match command {
            WorkflowCommand::ScheduleActivity {
                retry_policy_override,
                start_to_close_override,
                ..
            } => (
                retry_policy_override.as_ref().map(|p| p.max_attempts),
                *start_to_close_override,
            ),
            WorkflowCommand::RunLocalActivity {
                retry_policy,
                start_to_close,
                ..
            } => (
                retry_policy.as_ref().map(|p| p.max_attempts),
                *start_to_close,
            ),
            other => panic!("expected an activity command, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_typed_call_takes_the_override() {
        let ctx = WorkflowContext::new_test().with_activity_overrides(cache("charge"));
        let info = info("charge", false);
        let commands = commands_of(&ctx, ctx.execute_activity::<_, Value>(&info, 1_u32)).await;
        assert_eq!(commands.len(), 1);
        assert_eq!(scheduled(&commands[0]), (Some(1), Some(OVERRIDE_STC)));
    }

    #[tokio::test]
    async fn a_call_site_option_wins_over_the_override() {
        let ctx = WorkflowContext::new_test().with_activity_overrides(cache("charge"));
        let info = info("charge", false);
        let call = ctx.execute_activity_with_opts::<_, Value>(
            &info,
            1_u32,
            None,
            Some(RetryPolicy::fixed(7, Duration::from_millis(10))),
            Some(Duration::from_secs(5)),
        );
        let commands = commands_of(&ctx, call).await;
        assert_eq!(
            scheduled(&commands[0]),
            (Some(7), Some(Duration::from_secs(5)))
        );
    }

    #[tokio::test]
    async fn another_activity_and_a_bare_context_keep_the_code_values() {
        let ctx = WorkflowContext::new_test().with_activity_overrides(cache("refund"));
        let info = info("charge", false);
        let commands = commands_of(&ctx, ctx.execute_activity::<_, Value>(&info, 1_u32)).await;
        assert_eq!(scheduled(&commands[0]), (Some(4), Some(CODE_STC)));

        let bare = WorkflowContext::new_test();
        let commands = commands_of(&bare, bare.execute_activity::<_, Value>(&info, 1_u32)).await;
        assert_eq!(scheduled(&commands[0]), (Some(4), Some(CODE_STC)));
    }

    #[tokio::test]
    async fn a_typed_fan_out_takes_the_override() {
        let ctx = WorkflowContext::new_test().with_activity_overrides(cache("charge"));
        let info = info("charge", false);
        let call = ctx.execute_activity_fan_out::<_, Value>(&info, vec![1_u32, 2_u32]);
        let commands = commands_of(&ctx, call).await;
        let scheduled_activities = activities(&commands);
        assert_eq!(scheduled_activities.len(), 2);
        for command in scheduled_activities {
            assert_eq!(scheduled(command), (Some(1), Some(OVERRIDE_STC)));
        }
    }

    #[tokio::test]
    async fn a_typed_collect_fan_out_takes_the_override() {
        let ctx = WorkflowContext::new_test().with_activity_overrides(cache("charge"));
        let info = info("charge", false);
        let call = ctx.execute_activity_fan_out_collect::<_, Value>(&info, vec![1_u32, 2_u32]);
        let commands = commands_of(&ctx, call).await;
        let scheduled_activities = activities(&commands);
        assert_eq!(scheduled_activities.len(), 2);
        for command in scheduled_activities {
            assert_eq!(scheduled(command), (Some(1), Some(OVERRIDE_STC)));
        }
    }

    #[tokio::test]
    async fn a_typed_session_call_takes_the_override() {
        let host_activity_id = ActivityExecId::new();
        let events = vec![
            WorkflowEvent::WorkflowStarted {
                input: Value::Null,
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::MarkerRecorded {
                name: "session:1".into(),
                details: Value::from(uuid::Uuid::new_v4().to_string()),
            },
            WorkflowEvent::ActivityScheduled {
                activity_id: host_activity_id,
                name: SESSION_ACQUIRE_ACTIVITY_NAME.to_string(),
                input: Value::Null,
                queue: "gpu-workers".to_string(),
                result_cap: None,
            },
            WorkflowEvent::ActivityCompleted {
                activity_id: host_activity_id,
                output: serde_json::json!("worker-42"),
            },
        ];
        let ctx = WorkflowContext::for_replay(ExecutionId::new(), events)
            .with_activity_overrides(cache("charge"));
        let session = ctx
            .create_session(SessionOptions::new("gpu-workers"))
            .await
            .expect("the session replays");
        let info = info("charge", false);
        let commands = commands_of(&ctx, session.execute_activity::<_, Value>(&info, 1_u32)).await;
        let scheduled_activities = activities(&commands);
        assert_eq!(scheduled_activities.len(), 1);
        assert_eq!(
            scheduled(scheduled_activities[0]),
            (Some(1), Some(OVERRIDE_STC))
        );
    }

    /// The canary and the session activities are engine machinery.
    #[tokio::test]
    async fn an_engine_activity_takes_no_override() {
        let ctx = WorkflowContext::new_test()
            .with_activity_overrides(cache(crate::canary::CANARY_ACTIVITY_NAME));
        let info = info(crate::canary::CANARY_ACTIVITY_NAME, false);
        let commands = commands_of(&ctx, ctx.execute_activity::<_, Value>(&info, 1_u32)).await;
        assert_eq!(scheduled(&commands[0]), (Some(4), Some(CODE_STC)));
    }

    #[tokio::test]
    async fn a_typed_race_branch_takes_the_override() {
        let ctx = WorkflowContext::new_test().with_activity_overrides(cache("charge"));
        let info = info("charge", false);
        let race = ctx.race().activity(&info, 1_u32).run();
        let commands = commands_of(&ctx, race).await;
        let scheduled_activities = activities(&commands);
        assert_eq!(scheduled_activities.len(), 1);
        assert_eq!(
            scheduled(scheduled_activities[0]),
            (Some(1), Some(OVERRIDE_STC))
        );
    }

    #[tokio::test]
    async fn a_local_activity_takes_the_override_and_a_call_site_option_wins() {
        let ctx = WorkflowContext::new_test().with_activity_overrides(cache("checksum"));
        let info = info("checksum", true);
        let commands =
            commands_of(&ctx, ctx.execute_local_activity::<_, Value>(&info, 1_u32)).await;
        assert_eq!(scheduled(&commands[0]), (Some(1), Some(OVERRIDE_STC)));

        let ctx = WorkflowContext::new_test().with_activity_overrides(cache("checksum"));
        let call = ctx.execute_local_activity_with_opts::<_, Value>(
            &info,
            1_u32,
            Some(RetryPolicy::fixed(6, Duration::from_millis(10))),
            Some(Duration::from_secs(2)),
        );
        let commands = commands_of(&ctx, call).await;
        assert_eq!(
            scheduled(&commands[0]),
            (Some(6), Some(Duration::from_secs(2)))
        );
    }

    /// A raw local call reads no code value. It takes the override over the
    /// builder default, and a call-site value still wins.
    #[tokio::test]
    async fn a_raw_local_call_takes_the_override() {
        let ctx = WorkflowContext::new_test()
            .with_activity_defaults(Some(RetryPolicy::fixed(4, Duration::from_millis(5))), None)
            .with_activity_overrides(cache("checksum"));
        let call = ctx.execute_local_activity_raw("checksum", Value::from(1), None, None);
        let commands = commands_of(&ctx, call).await;
        assert_eq!(scheduled(&commands[0]), (Some(1), Some(OVERRIDE_STC)));

        let ctx = WorkflowContext::new_test()
            .with_activity_defaults(Some(RetryPolicy::fixed(4, Duration::from_millis(5))), None)
            .with_activity_overrides(cache("checksum"));
        let call = ctx.execute_local_activity_raw(
            "checksum",
            Value::from(1),
            Some(RetryPolicy::fixed(6, Duration::from_millis(5))),
            Some(2),
        );
        let commands = commands_of(&ctx, call).await;
        assert_eq!(
            scheduled(&commands[0]),
            (Some(6), Some(Duration::from_secs(2)))
        );

        let ctx = WorkflowContext::new_test().with_activity_overrides(cache("checksum"));
        let call = ctx.execute_local_activity_raw("checksum", Value::from(1), None, None);
        let commands = commands_of(&ctx, call).await;
        assert_eq!(
            scheduled(&commands[0]),
            (None, Some(OVERRIDE_STC)),
            "no builder policy, so the override adds none"
        );
    }

    /// A local activity that recovers mid-retry keeps the values that its
    /// event froze. An override with one attempt would end it at once.
    #[tokio::test]
    async fn a_recovered_local_activity_keeps_its_frozen_values() {
        let activity_id = ActivityExecId::new();
        let frozen = RetryPolicy::fixed(3, Duration::from_millis(10));
        let events = vec![
            WorkflowEvent::WorkflowStarted {
                input: Value::Null,
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::LocalActivityScheduled {
                activity_id,
                name: "checksum".into(),
                input: serde_json::json!(1),
                resolved: true,
                retry_policy: Some(frozen),
                start_to_close_nanos: Some(
                    u64::try_from(CODE_STC.as_nanos()).expect("fits in u64"),
                ),
            },
            WorkflowEvent::LocalActivityFailed {
                activity_id,
                error: "first attempt failed".into(),
                attempt: 1,
                retry_delay_ms: None,
            },
        ];
        let ctx = WorkflowContext::for_replay(ExecutionId::new(), events)
            .with_activity_overrides(cache("checksum"));
        let info = info("checksum", true);
        let commands =
            commands_of(&ctx, ctx.execute_local_activity::<_, Value>(&info, 1_u32)).await;
        assert_eq!(commands.len(), 1, "a retry remains under the frozen budget");
        assert_eq!(scheduled(&commands[0]), (Some(3), Some(CODE_STC)));
        assert!(matches!(
            commands[0],
            WorkflowCommand::RunLocalActivity {
                already_scheduled: true,
                ..
            }
        ));
    }
}
