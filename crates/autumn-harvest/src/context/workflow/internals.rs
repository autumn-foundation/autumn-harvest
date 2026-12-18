//! Command buffers, scopes and history lending.

use crate::context::WorkflowContext;
use crate::context::command::WorkflowCommand;
use crate::context::park::ParkToken;
use crate::context::state::BufferedCommand;
use crate::error::{HarvestError, HarvestResult, PayloadKind};
use crate::event::WorkflowEvent;
use crate::replay::HistoryMatcher;
use crate::resident::CountedPrefix;
use crate::types::ActivityExecId;
use serde_json::Value;
use std::sync::Mutex;

impl WorkflowContext {
    /// Drain all accumulated commands. Called by the worker after the
    /// workflow coroutine suspends or completes, to persist them.
    ///
    /// This is an internal framework method.
    ///
    /// # Panics
    ///
    /// Panics if the internal commands mutex is poisoned.
    pub fn drain_commands(&self) -> Vec<WorkflowCommand> {
        let mut cmds = self.commands.lock().expect("commands lock poisoned");
        std::mem::take(&mut *cmds)
            .into_iter()
            .map(|buffered| buffered.cmd)
            .collect()
    }

    /// Non-consuming count of the pending command buffer: returns how many
    /// pending commands match `pred`, **without draining it**.
    ///
    /// The query-replay driver (issue #612,
    /// [`executor::drive_query_replay`](crate::executor::drive_query_replay))
    /// uses it. It tells a genuine command-suspension from a pure
    /// `tokio::task::yield_now()` spin or a command-less cold park such as
    /// `await_condition`. Waker timing cannot show this, because tokio's
    /// `yield_now` defers its wake to the scheduler queue inside a runtime.
    ///
    /// The driver reads this as a **per-poll delta**: it snapshots the count
    /// before each poll and compares against the count after. A *positive* delta
    /// means the handler emitted a replay-significant command on **this** poll
    /// (→ a genuine suspension). It must be a **count**, not an "any pending"
    /// boolean, because the drive never drains the command buffer. An "any
    /// pending" peek would stay `true` after the first push. It would then
    /// misread a later command-less cold park (e.g. `await_condition`) as
    /// progress. It does not consume, so the driver can keep polling the same
    /// coroutine after inspecting its emitted commands.
    ///
    /// # Panics
    ///
    /// Panics if the internal commands mutex is poisoned.
    pub(crate) fn count_commands(&self, pred: impl Fn(&WorkflowCommand) -> bool) -> usize {
        self.commands
            .lock()
            .expect("commands lock poisoned")
            .iter()
            .filter(|buffered| pred(&buffered.cmd))
            .count()
    }

    // ── Internal helpers ──────────────────────────────────────────────

    /// Refuse a payload that nests past the depth cap (issue #2224).
    ///
    /// A scope that replays its cancel holds its dispatches (issue #1984). The
    /// cap applied when the cancelling cycle made them, so the check skips them
    /// and an older recorded cancel still replays.
    pub(super) fn check_payload_depth(
        &self,
        kind: PayloadKind,
        activity_name: Option<&str>,
        value: &Value,
    ) -> HarvestResult<()> {
        if !self.replays_a_scope_cancel() && crate::payload_depth::nests_past_cap(value) {
            return Err(HarvestError::PayloadTooDeep {
                kind,
                cap_depth: crate::payload_depth::MAX_PAYLOAD_DEPTH,
                workflow_type: self.workflow_name.clone(),
                activity_name: activity_name.map(str::to_string),
            });
        }
        Ok(())
    }

    /// Generate the next sequential activity execution ID.
    pub(super) fn next_activity_id(&self) -> ActivityExecId {
        {
            let mut seq = self
                .activity_seq
                .lock()
                .expect("activity_seq lock poisoned");
            *seq += 1;
        }
        // Only called during live execution (NoMatch), so a random UUID is fine.
        ActivityExecId::new()
    }

    /// Park forever and hold a park mark (issue #1797).
    ///
    /// Terminal commands such as `continue_as_new` use this. The worker
    /// acts on the drained command, so this future never resolves.
    pub(in crate::context) async fn park_forever<T>(&self) -> T {
        let mut park = ParkToken::new(&self.parks);
        park.hold();
        std::future::pending::<T>().await
    }

    /// Park forever, typed for the `HarvestResult<()>` call sites.
    pub(super) async fn park_until_dropped(&self) -> HarvestResult<()> {
        self.park_forever().await
    }

    /// Returns `true` when a Harvest future is parked (issue #1797).
    ///
    /// A future is parked when a buffered command still holds an open result
    /// channel, or when a [`ParkToken`] is held. The executor treats a pending
    /// handler with a parked future as suspended.
    ///
    /// # Panics
    ///
    /// Panics if the commands mutex is poisoned.
    pub(crate) fn has_parked_harvest_future(&self) -> bool {
        self.parks.is_held()
            || self
                .commands
                .lock()
                .expect("commands lock poisoned")
                .iter()
                .any(|buffered| buffered.cmd.awaits_result())
            // Issue #1984: a replayed scope that never gets its recorded cancel
            // holds the body's park. The cycle suspends, and the skipped-command
            // check then reports the unconsumed cancel marker as drift.
            || crate::cancellation_scope::holds_a_park(
                &self.live_scopes.lock().expect("live scopes lock poisoned"),
            )
    }

    /// Push a command onto the pending commands queue.
    ///
    /// The scopes on the scope stack see the command first (issue #1984). A
    /// scope that holds commands keeps it, and the worker never gets it.
    pub(crate) fn push_command(&self, cmd: WorkflowCommand) {
        let timer_id = match &cmd {
            WorkflowCommand::CancelTimer { timer_id }
            | WorkflowCommand::ArmTimer {
                timer_id,
                for_await: false,
                ..
            } => Some(timer_id.as_str().to_string()),
            _ => None,
        };
        let stack = self.scope_stack.lock().expect("scope stack lock poisoned");
        let scopes = crate::cancellation_scope::cancellable_seqs(&stack);
        let drift = crate::cancellation_scope::captured_marker_drift(&stack, &cmd);
        let routed = crate::cancellation_scope::route_command(&stack, cmd);
        drop(stack);
        if let Some(drift) = drift {
            self.record_deferred_nd(format!("non-deterministic replay: {drift}"));
        }
        // The caller changes the timer state after this push.
        if let Some(timer_id) = timer_id
            && !scopes.is_empty()
        {
            self.journal_timer_undo(scopes, timer_id);
        }
        if let Some((cmd, scopes)) = routed {
            self.commands
                .lock()
                .expect("commands lock poisoned")
                .push(BufferedCommand {
                    order: self
                        .command_order
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                    cmd,
                    scopes,
                });
        }
    }

    // ── Cancellation scope support (issue #1984) ──────────────────────

    /// Next cancellation-scope sequence number.
    pub(crate) fn next_scope_seq(&self) -> u32 {
        let mut seq = self.scope_seq.lock().expect("scope_seq lock poisoned");
        *seq += 1;
        *seq
    }

    /// Remember `scope` so a resident cycle can update its members.
    pub(crate) fn register_scope(
        &self,
        scope: &std::sync::Arc<crate::cancellation_scope::ScopeShared>,
    ) {
        self.live_scopes
            .lock()
            .expect("live scopes lock poisoned")
            .push(std::sync::Arc::downgrade(scope));
    }

    /// Next non-cancellable block sequence number.
    pub(crate) fn next_shield_seq(&self) -> u32 {
        let mut seq = self.shield_seq.lock().expect("shield_seq lock poisoned");
        *seq += 1;
        *seq
    }

    /// Run `f` with `frame` on top of the scope stack.
    pub(crate) fn with_scope_frame<R>(
        &self,
        frame: crate::cancellation_scope::ScopeFrame,
        f: impl FnOnce() -> R,
    ) -> R {
        struct Pop<'a>(&'a Mutex<Vec<crate::cancellation_scope::ScopeFrame>>);
        impl Drop for Pop<'_> {
            fn drop(&mut self) {
                if let Ok(mut stack) = self.0.lock() {
                    stack.pop();
                }
            }
        }
        self.scope_stack
            .lock()
            .expect("scope stack lock poisoned")
            .push(frame);
        let _pop = Pop(&self.scope_stack);
        f()
    }

    /// Reject `operation` inside a cancellable scope (issue #1984).
    ///
    /// A cancelled scope drops its body. The operations named here have a
    /// durable result that arrives later, and that late result would stay
    /// unconsumed on replay. So a scope cannot start them.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Config`] inside a cancellable scope.
    pub(crate) fn reject_in_cancellable_scope(&self, operation: &str) -> HarvestResult<()> {
        if self.in_cancellable_scope() {
            return Err(HarvestError::Config(format!(
                "{operation} cannot run inside a cancellation scope"
            )));
        }
        Ok(())
    }

    /// Whether a cancellable scope is on the scope stack.
    pub(crate) fn in_cancellable_scope(&self) -> bool {
        self.scope_stack
            .lock()
            .expect("scope stack lock poisoned")
            .iter()
            .any(crate::cancellation_scope::ScopeFrame::is_cancellable)
    }

    /// The number of history events that this cycle can see.
    pub(crate) fn history_len(&self) -> usize {
        self.matcher.lock().expect("matcher lock poisoned").len()
    }

    /// Keep the replay history whole, so that
    /// [`reclaim_history`](Self::reclaim_history) can return it. See
    /// [`HistoryMatcher::lend_events`].
    pub(crate) fn lend_history(&self) {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .lend_events();
    }

    /// [`Self::lend_history`] with the byte count of the first events, from
    /// another matcher of the same history. See
    /// [`HistoryMatcher::seed_prefix_bytes`].
    pub(crate) fn lend_history_counted(&self, prefix: Option<CountedPrefix>) {
        let mut matcher = self.matcher.lock().expect("matcher lock poisoned");
        matcher.lend_events();
        if let Some(CountedPrefix { events, bytes }) = prefix {
            matcher.seed_prefix_bytes((events, bytes));
        }
    }

    /// The byte count that the matcher kept of a history that it gave back.
    /// See [`HistoryMatcher::released_prefix_bytes`].
    pub(crate) fn released_prefix_bytes(&self, delta_start: usize) -> Option<CountedPrefix> {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .released_prefix_bytes(delta_start)
            .map(|(events, bytes)| CountedPrefix { events, bytes })
    }

    /// Take the replay history back after the cycle. See
    /// [`HistoryMatcher::reclaim_events`].
    ///
    /// The matcher holds no event after this call, so call it only when the
    /// cycle is over and its handler future is gone.
    pub(crate) fn reclaim_history(&self) -> Option<Vec<WorkflowEvent>> {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .reclaim_events()
    }

    /// True while the matcher holds none of its events. See
    /// [`HistoryMatcher::events_released`].
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn history_is_released(&self) -> bool {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .events_released()
    }

    /// Lend the history again to a resident context that gave it back. See
    /// [`HistoryMatcher::restore_events`].
    ///
    /// # Errors
    ///
    /// Returns `history` unchanged when it is not the history that the
    /// context gave back.
    #[cfg_attr(not(any(feature = "db", feature = "testing")), allow(dead_code))] // Resident paths need the worker or the test harness.
    pub(crate) fn restore_history(
        &self,
        history: Vec<WorkflowEvent>,
    ) -> Result<(), Vec<WorkflowEvent>> {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .restore_events(history)
    }

    /// Run `f` while the matcher sees only the first `horizon` events.
    ///
    /// A cancelled scope replays its body this way. The body then sees the
    /// history that it saw when the scope was cancelled live.
    pub(crate) fn with_history_horizon<R>(&self, horizon: usize, f: impl FnOnce() -> R) -> R {
        struct Restore<'a> {
            matcher: &'a Mutex<HistoryMatcher>,
            cut: Option<crate::replay::ViewCut>,
        }
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                if let (Some(cut), Ok(mut matcher)) = (self.cut.take(), self.matcher.lock()) {
                    matcher.restore_view(cut);
                }
            }
        }
        let cut = self
            .matcher
            .lock()
            .expect("matcher lock poisoned")
            .cut_view(horizon);
        let _restore = Restore {
            matcher: &self.matcher,
            cut,
        };
        f()
    }

    /// Remove the buffered commands that scope `seq` issued, and return them.
    ///
    /// `ReleaseMutex` stays, so a guard dropped in the body still releases.
    /// `RecordUpdateResult` stays, so an admitted update gets its terminal.
    pub(crate) fn withdraw_scope_commands(&self, seq: u32) -> Vec<(u64, WorkflowCommand)> {
        let mut cmds = self.commands.lock().expect("commands lock poisoned");
        let (withdrawn, kept): (Vec<_>, Vec<_>) =
            std::mem::take(&mut *cmds)
                .into_iter()
                .partition(|buffered| {
                    buffered.scopes.contains(&seq)
                        && !matches!(
                            buffered.cmd,
                            WorkflowCommand::ReleaseMutex { .. }
                                | WorkflowCommand::RecordUpdateResult { .. }
                        )
                });
        *cmds = kept;
        drop(cmds);
        // A withdrawn chunk or log line leaves the queue, so it no longer
        // counts toward the queue bound of this cycle.
        for buffered in &withdrawn {
            let counter = match buffered.cmd {
                WorkflowCommand::PublishDurableProgress { .. } => &self.durable_progress_queued,
                WorkflowCommand::RecordLog { .. } => &self.log_commands_queued,
                _ => continue,
            };
            counter.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
        withdrawn
            .into_iter()
            .map(|buffered| (buffered.order, buffered.cmd))
            .collect()
    }

    /// Keep only the members that are still open in history.
    pub(crate) fn open_scope_members(
        &self,
        members: &crate::cancellation_scope::ScopeMembers,
    ) -> crate::cancellation_scope::ScopeMembers {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .open_members(members)
    }

    /// Find the details of an unconsumed marker without consuming it.
    ///
    /// The read does not pump signal handlers. A scope peeks before it cuts
    /// history at its horizon, and a signal past the horizon must wait.
    pub(crate) fn peek_marker_details(&self, name: &str) -> Option<Value> {
        self.match_history_unpumped(|m| m.unconsumed_marker_details(name))
    }

    /// Whether an unconsumed marker with this name is in history.
    ///
    /// The read does not pump signal handlers, as a scope or shield marker
    /// lookup does not (issue #1984).
    pub(crate) fn has_unconsumed_marker(&self, name: &str) -> bool {
        self.match_history_unpumped(|m| m.has_unconsumed_marker(name))
    }

    /// Consume the marker `name`, tolerating interleaved sibling events.
    ///
    /// Returns the marker's index and details, or `None` at the frontier.
    pub(crate) fn take_marker(&self, name: &str) -> Option<(usize, Value)> {
        self.match_history_unpumped(|m| m.take_marker(name))
    }

    /// Whether the cycle parks on Harvest work (issue #1984 tests).
    #[cfg(test)]
    pub(crate) fn parks_on_harvest_work(&self) -> bool {
        self.has_parked_harvest_future()
    }

    /// The durable chunks queued this cycle (issue #1984 tests).
    #[cfg(test)]
    pub(crate) fn durable_chunks_queued(&self) -> u64 {
        self.durable_progress_queued
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Run `f` on the matcher, but do not pump signal handlers (issue #1984).
    ///
    /// A scope or shield marker can lie past signals that other writers
    /// appended after the recording cycle. That cycle did not see them.
    /// Their handlers therefore run at the next history read, after the
    /// marker, as in the live run.
    pub(super) fn match_history_unpumped<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&mut HistoryMatcher) -> R,
    {
        self.note_position_read();
        let mut matcher = self.matcher.lock().expect("matcher lock poisoned");
        f(&mut matcher)
    }

    /// Consume the events of a cancelled scope's members on replay.
    pub(crate) fn consume_scope_members(
        &self,
        members: &crate::cancellation_scope::ScopeMembers,
        timer_window: std::ops::Range<usize>,
    ) {
        self.match_history_unpumped(|m| m.consume_scope_members(members, timer_window));
    }

    /// Consume the start and heartbeat events of members cancelled live.
    pub(crate) fn consume_cancelled_member_frontier(
        &self,
        members: &crate::cancellation_scope::ScopeMembers,
    ) {
        // Unpumped, as the replay path is: a live cancel runs no signal
        // handler that its replay would run only after the scope.
        self.match_history_unpumped(|m| {
            m.consume_race_loser_frontier(&members.activities, &members.children);
        });
    }

    /// Build a non-determinism error for a scope or a shield.
    pub(crate) fn scope_nd_error(&self, reason: String, expected: String) -> HarvestError {
        self.nd_error(reason, None, Some(expected), Some("no match".to_string()))
    }
}

/// A workflow-side payload nested past the depth cap is refused at the call
/// site (issue #2224). Each test checks the cap, one level over it, and that
/// the refusal queues no command.
#[cfg(test)]
mod payload_depth_tests {
    use super::*;
    use crate::error::PayloadKind;
    use crate::payload_depth::MAX_PAYLOAD_DEPTH;

    fn nested(depth: usize) -> Value {
        let mut value = serde_json::json!(1);
        for _ in 0..depth {
            value = Value::Array(vec![value]);
        }
        value
    }

    fn assert_too_deep(err: &HarvestError, expected: &PayloadKind) {
        match err {
            HarvestError::PayloadTooDeep {
                kind, cap_depth, ..
            } => {
                assert_eq!(kind, expected);
                assert_eq!(*cap_depth, MAX_PAYLOAD_DEPTH);
            }
            other => panic!("expected PayloadTooDeep, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn activity_input_over_the_cap_is_refused() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .execute_activity_raw("a", nested(MAX_PAYLOAD_DEPTH + 1), "default")
            .await
            .expect_err("a deep input must be refused");
        assert_too_deep(&err, &PayloadKind::ActivityInput);
        assert!(ctx.drain_commands().is_empty());
    }

    #[tokio::test]
    async fn local_activity_input_over_the_cap_is_refused() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .execute_local_activity_raw("a", nested(MAX_PAYLOAD_DEPTH + 1), None, None)
            .await
            .expect_err("a deep input must be refused");
        assert_too_deep(&err, &PayloadKind::ActivityInput);
        assert!(ctx.drain_commands().is_empty());
    }

    #[tokio::test]
    async fn child_input_over_the_cap_is_refused() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .spawn_child_workflow_raw("c", nested(MAX_PAYLOAD_DEPTH + 1))
            .await
            .expect_err("a deep input must be refused");
        assert_too_deep(&err, &PayloadKind::ChildWorkflowInput);
        assert!(ctx.drain_commands().is_empty());
    }

    #[tokio::test]
    async fn child_timeout_input_over_the_cap_is_refused() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .spawn_child_workflow_timeout(
                "c",
                nested(MAX_PAYLOAD_DEPTH + 1),
                std::time::Duration::from_secs(5),
            )
            .await
            .expect_err("a deep input must be refused");
        assert_too_deep(&err, &PayloadKind::ChildWorkflowInput);
        assert!(ctx.drain_commands().is_empty());
    }

    #[test]
    fn detached_child_input_over_the_cap_is_refused() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .spawn_child_workflow_detached_raw(
                "c",
                nested(MAX_PAYLOAD_DEPTH + 1),
                crate::types::ParentClosePolicy::default(),
            )
            .expect_err("a deep input must be refused");
        assert_too_deep(&err, &PayloadKind::ChildWorkflowInput);
        assert!(ctx.drain_commands().is_empty());
    }

    #[tokio::test]
    async fn continue_as_new_input_over_the_cap_is_refused() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .continue_as_new(nested(MAX_PAYLOAD_DEPTH + 1))
            .await
            .expect_err("a deep input must be refused");
        assert_too_deep(&err, &PayloadKind::WorkflowInput);
        assert!(ctx.drain_commands().is_empty());
    }

    #[test]
    fn side_effect_value_over_the_cap_is_refused() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .side_effect("s", || nested(MAX_PAYLOAD_DEPTH + 1))
            .expect_err("a deep value must be refused");
        assert_too_deep(&err, &PayloadKind::SideEffectValue);
        assert!(ctx.drain_commands().is_empty());
    }

    #[test]
    fn side_effect_value_at_the_cap_is_recorded() {
        let ctx = WorkflowContext::new_test();
        ctx.side_effect("s", || nested(MAX_PAYLOAD_DEPTH))
            .expect("a value at the cap is accepted");
        assert_eq!(ctx.drain_commands().len(), 1);
    }

    #[tokio::test]
    async fn race_activity_branch_over_the_cap_is_refused() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .race()
            .activity_raw("a", nested(MAX_PAYLOAD_DEPTH + 1), "default")
            .timer(std::time::Duration::from_secs(60))
            .run()
            .await
            .expect_err("a deep input must be refused");
        assert_too_deep(&err, &PayloadKind::ActivityInput);
        assert!(ctx.drain_commands().is_empty());
    }

    #[tokio::test]
    async fn race_child_branch_over_the_cap_is_refused() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .race()
            .child_workflow_raw("c", nested(MAX_PAYLOAD_DEPTH + 1))
            .timer(std::time::Duration::from_secs(60))
            .run()
            .await
            .expect_err("a deep input must be refused");
        assert_too_deep(&err, &PayloadKind::ChildWorkflowInput);
        assert!(ctx.drain_commands().is_empty());
    }

    #[tokio::test]
    async fn child_fan_out_over_the_cap_is_refused() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .spawn_child_workflow_fan_out_raw(vec![
                ("c".to_string(), serde_json::json!(1)),
                ("c".to_string(), nested(MAX_PAYLOAD_DEPTH + 1)),
            ])
            .await
            .expect_err("a deep input must be refused");
        assert_too_deep(&err, &PayloadKind::ChildWorkflowInput);
    }

    #[tokio::test]
    async fn activity_fan_out_over_the_cap_queues_nothing() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .execute_activity_fan_out_raw(vec![
                ("a".to_string(), serde_json::json!(1), "default".to_string()),
                (
                    "a".to_string(),
                    nested(MAX_PAYLOAD_DEPTH + 1),
                    "default".to_string(),
                ),
            ])
            .await
            .expect_err("a deep input must be refused");
        assert_too_deep(&err, &PayloadKind::ActivityInput);
        assert!(
            ctx.drain_commands().is_empty(),
            "no marker and no earlier activity is queued"
        );
    }

    #[tokio::test]
    async fn option_based_activity_fan_out_over_the_cap_queues_nothing() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .execute_activity_fan_out_raw_with(
                vec![
                    ("a".to_string(), serde_json::json!(1), "default".to_string()),
                    (
                        "a".to_string(),
                        nested(MAX_PAYLOAD_DEPTH + 1),
                        "default".to_string(),
                    ),
                ],
                &crate::fan_out::FanOutOptions::new(),
            )
            .await
            .expect_err("a deep input must be refused");
        assert_too_deep(&err, &PayloadKind::ActivityInput);
        assert!(
            ctx.drain_commands().is_empty(),
            "no marker and no earlier activity is queued"
        );
    }

    #[tokio::test]
    async fn strict_replay_reproduces_the_refusal_not_a_divergence() {
        let ctx = WorkflowContext::for_replay_strict(crate::types::ExecutionId::new(), Vec::new());
        let err = ctx
            .execute_activity_raw("a", nested(MAX_PAYLOAD_DEPTH + 1), "default")
            .await
            .expect_err("a deep input must be refused");
        assert_too_deep(&err, &PayloadKind::ActivityInput);
    }

    #[tokio::test]
    async fn external_signal_over_the_cap_is_refused() {
        let ctx = WorkflowContext::new_test();
        let err = ctx
            .signal_external_workflow(
                crate::types::ExecutionId::new(),
                "go",
                nested(MAX_PAYLOAD_DEPTH + 1),
            )
            .await
            .expect_err("a deep payload must be refused");
        assert_too_deep(&err, &PayloadKind::SignalPayload);
        assert!(ctx.drain_commands().is_empty());
    }

    #[tokio::test]
    async fn inputs_at_the_cap_are_not_refused_for_depth() {
        let ctx = WorkflowContext::new_test();
        let deep = nested(MAX_PAYLOAD_DEPTH);
        let wait = std::time::Duration::from_millis(100);
        // Each call parks on its result. A depth refusal returns at once.
        assert!(
            tokio::time::timeout(wait, ctx.execute_activity_raw("a", deep.clone(), "default"))
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(
                wait,
                ctx.execute_local_activity_raw("a", deep.clone(), None, None)
            )
            .await
            .is_err()
        );
        assert!(
            tokio::time::timeout(wait, ctx.continue_as_new(deep.clone()))
                .await
                .is_err()
        );
        let commands = ctx.drain_commands();
        assert!(
            commands
                .iter()
                .any(|c| matches!(c, WorkflowCommand::ScheduleActivity { .. }))
                && commands
                    .iter()
                    .any(|c| matches!(c, WorkflowCommand::ContinueAsNew { .. })),
            "the calls must queue their commands: {commands:?}"
        );
    }

    #[tokio::test]
    async fn child_input_at_the_cap_is_not_refused_for_depth() {
        let ctx = WorkflowContext::new_test();
        let fut = ctx.spawn_child_workflow_raw("c", nested(MAX_PAYLOAD_DEPTH));
        let res = tokio::time::timeout(std::time::Duration::from_millis(200), fut).await;
        // The call parks on the child result. A depth refusal returns at once.
        assert!(res.is_err(), "a value at the cap must be accepted");
        assert_eq!(ctx.drain_commands().len(), 1);
    }
}
