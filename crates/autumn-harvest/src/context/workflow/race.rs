//! Races between workflow branches.

use crate::context::WorkflowContext;
use crate::context::command::{LoserCancelReason, WorkflowCommand};
use crate::context::race::{
    OpenRace, RaceBranch, RaceBranchKind, RaceBranchReceiver, RaceBuilder, RaceDispatch,
    RaceFirstFut, RaceWinner,
};
use crate::context::timer::race_timer_id;
use crate::error::{HarvestError, HarvestResult, PayloadKind};
use crate::replay::HistoryMatch;
use crate::types::{ExecutionId, TimerId};
use serde_json::Value;
use tokio::sync::oneshot;

impl WorkflowContext {
    // ── Race / select (issue #600) ───────────────────────────────────────────

    /// Whether a `ctx.race()` call is in flight (issue #2007).
    pub(crate) fn has_open_race(&self) -> bool {
        self.open_races.load(std::sync::atomic::Ordering::SeqCst) > 0
    }

    /// Generate the next race sequence number for marker naming (mirrors
    /// `next_fan_out_seq`).
    fn next_race_seq(&self) -> u32 {
        let mut seq = self.race_seq.lock().expect("race_seq lock poisoned");
        *seq += 1;
        *seq
    }

    /// Start building a deterministic race between several ctx-managed
    /// awaitables (issue #600) — see [`RaceBuilder`] for the supported shapes,
    /// determinism contract, and cancellation semantics.
    #[must_use]
    pub const fn race(&self) -> RaceBuilder<'_> {
        RaceBuilder {
            ctx: self,
            branches: Vec::new(),
            pending_error: None,
        }
    }

    #[allow(clippy::too_many_lines)]
    pub(in crate::context) async fn race_impl(
        &self,
        branches: Vec<RaceBranch>,
    ) -> HarvestResult<RaceWinner> {
        let _open = OpenRace::enter(&self.open_races);
        self.check_cancellation()?;

        if branches.is_empty() {
            return Err(HarvestError::Config(
                "ctx.race() requires at least one branch".to_string(),
            ));
        }

        // The #476 exactly-one-timer + exactly-one-signal pair keeps its own
        // dedicated implementation (issue #950, AC6). It delegates to the
        // fully-tested `wait_for_signal_timeout` primitive. It records the
        // reserved `__signal_timeout:{seq}:{name}` timer id and NO `race:{seq}`
        // open marker, and it reports fixed role-based indices. Routing it through the
        // generalized path below would change all three, so histories recorded
        // before this issue would no longer replay. Checked BEFORE
        // `next_race_seq` so the legacy shape does not consume a race sequence
        // number either.
        let is_timer_signal_pair = branches.len() == 2
            && branches
                .iter()
                .any(|b| matches!(b.kind, RaceBranchKind::Timer { .. }))
            && branches
                .iter()
                .any(|b| matches!(b.kind, RaceBranchKind::Signal { .. }));

        if is_timer_signal_pair {
            return self.race_timer_signal_impl(branches).await;
        }

        // Every other combination, fully heterogeneous ones included, is
        // handled below (issue #950). The worker persists an arbitrary mixed
        // command batch in one transaction (`persist_mixed_suspension_batch`).
        // So the pre-#950 `HarvestError::Config` rejection for mixed kinds is gone.

        // Hold the signal pump across this race's entire signal phase (issue
        // #1252). It starts HERE, not at the branch loop. The open-marker read
        // below is itself a `match_history` call. Its `prepare_match` sweep
        // first stashes this cycle's `SignalReceived` events into
        // `pending_signals`. The pump that follows it could claim a branch's
        // signal before any branch has run. The hold is released after Phase A,
        // and the deferred handlers are dispatched there.
        let pump_hold = self.hold_signal_pump();

        let seq = self.next_race_seq();
        let count = branches.len();
        let open_marker = format!("race:{seq}");
        // Deferred, not pushed immediately. A freshly dispatched branch can
        // fail its payload-cap check below (the validation pass after Phase
        // A). This race must then leave zero durable trace of the cycle.
        // Otherwise the mapped terminal failure would persist this marker
        // with no branch dispatch event. Replay would expect
        // ActivityScheduled/ChildWorkflowStarted and find the terminal event.
        let needs_open_marker =
            match self.match_history(|m| m.match_u64_marker(&open_marker, count as u64)) {
                HistoryMatch::Matched { .. } => false,
                HistoryMatch::NoMatch => true,
                HistoryMatch::Diverged {
                    expected,
                    actual,
                    event_index,
                } => {
                    return Err(self.nd_error(
                    format!(
                        "race #{seq}: history has {expected} but current code supplies {actual} \
                         — the branch count changed between deploy and replay; use ctx.version() \
                         to guard this race if the change is intentional"
                    ),
                    event_index,
                    Some(expected),
                    Some(actual),
                ));
                }
                _ => unreachable!("match_u64_marker only returns Matched, NoMatch, or Diverged"),
            };

        // Phase A: synchronously check every branch's history state, and push
        // no command yet. A branch with a recorded terminal is the common case
        // on any replay after the race resolves. It must never re-emit a stray
        // dispatch/wait command for a cancelled sibling.
        let mut resolved: Vec<(usize, HarvestResult<Value>)> = Vec::new();
        let mut to_dispatch: Vec<RaceDispatch> = Vec::new();
        // This race's settlement marker, used to bound a signal branch's scan
        // (see `HistoryMatcher::match_race_signal`). `settle_race` derives the
        // same name.
        let winner_marker_name = format!("race_winner:{seq}");

        // Issue #950: evaluate SIGNAL branches first, then the rest.
        //
        // This is ordering hygiene, NOT the protection against a push handler
        // stealing a branch's signal -- the `pump_hold` taken above is. An
        // earlier revision claimed otherwise; issue #1252 showed why it cannot
        // be true. Claiming first only narrows the window to the calls a race
        // makes *before* its first signal branch. There is always at least one
        // such call (the open-marker read), so the window never closes.
        //
        // The reservation index that protects the #476 timer+signal race
        // (`race_reserved_signal_events`) keys off the `__signal_timeout:{seq}:{name}`
        // timer id, which encodes the signal name. A mixed race's `__race:{seq}:{index}`
        // id encodes no name. An activity-vs-signal race arms no timer at
        // all. Nothing a general race records -- `race:{seq}` and
        // `race_winner:{seq}` -- names its signal branches, so no
        // history-derived reservation can cover this shape either. Holding the
        // pump is what covers it.
        //
        // The ordering is kept, but do not read correctness into it: with the
        // hold in place, deleting this sort leaves every race test green
        // (measured). It is outcome-neutral by construction too. The branch
        // INDEX decides the tie-break, because `settle_race` takes the minimum
        // resolved index. So evaluation order cannot change which branch wins.
        // It stays only because it is the simpler cursor path: a signal branch
        // reaches its own event before a sibling's scan stashes it.
        let mut eval_order: Vec<usize> = (0..branches.len()).collect();
        eval_order.sort_by_key(|&i| !matches!(branches[i].kind, RaceBranchKind::Signal { .. }));

        // Every timer branch of one race is armed at the SAME instant, so they
        // share this anchor. Each resolved branch advances the virtual clock to
        // `anchor + its own duration` (a monotonic max), never a sum of
        // durations. `TestRunOutcome::final_now` computes the same max from the
        // recorded history. So `ctx.now()` agrees with it after a race in which
        // more than one timer fired. This applies issue #768's
        // `advance_timer_clock_to` rationale to concurrently-armed race deadlines.
        #[cfg(any(test, feature = "testing"))]
        let clock_anchor = self.timer_clock_elapsed();

        for index in eval_order {
            let branch = &branches[index];
            match &branch.kind {
                RaceBranchKind::Activity { name, input, .. } => {
                    let history_match = if self.strict_replay {
                        self.match_history(|m| m.match_activity_strict(name, input))
                    } else {
                        self.match_history(|m| m.match_activity(name))
                    };
                    match self.unarmed_branch(history_match, &winner_marker_name) {
                        HistoryMatch::Matched { output } => resolved.push((index, Ok(output))),
                        HistoryMatch::Failed {
                            error,
                            attempt,
                            error_type,
                            details,
                            non_retryable: _,
                        } => resolved.push((
                            index,
                            Err(HarvestError::ActivityFailed {
                                name: name.clone(),
                                attempt,
                                error_type,
                                details,
                                source: error.into(),
                            }),
                        )),
                        HistoryMatch::TimedOut { timeout_type } => resolved.push((
                            index,
                            Err(HarvestError::Timeout {
                                timeout_type,
                                task_name: name.clone(),
                            }),
                        )),
                        HistoryMatch::Diverged {
                            expected,
                            actual,
                            event_index,
                        } => {
                            return Err(self.nd_error(
                                format!(
                                    "race #{seq} branch {index} ({name}): activity mismatch: \
                                     expected {expected}, got {actual}"
                                ),
                                event_index,
                                Some(expected),
                                Some(actual),
                            ));
                        }
                        HistoryMatch::ActivityInProgress { activity_id } => {
                            to_dispatch.push(RaceDispatch {
                                index,
                                activity_id: Some(activity_id),
                                child_id: None,
                                timer_id: None,
                                is_new: false,
                            });
                        }
                        HistoryMatch::NoMatch => {
                            to_dispatch.push(RaceDispatch {
                                index,
                                activity_id: Some(self.next_activity_id()),
                                child_id: None,
                                timer_id: None,
                                is_new: true,
                            });
                        }
                        _ => unreachable!("match_activity never returns this variant"),
                    }
                }
                RaceBranchKind::ChildWorkflow {
                    workflow_name,
                    input,
                } => {
                    let history_match =
                        self.match_history(|m| m.match_child_workflow(workflow_name, input));
                    match self.unarmed_branch(history_match, &winner_marker_name) {
                        HistoryMatch::Matched { output } => resolved.push((index, Ok(output))),
                        HistoryMatch::Failed {
                            error,
                            attempt: _,
                            error_type,
                            details,
                            non_retryable,
                        } => {
                            // Legacy untyped child → all typed fields `None`
                            // (identical to a direct untyped failure); any typed
                            // signal preserves the typed surface. Mirrors the
                            // single-child replay path (#767).
                            let was_typed =
                                error_type != "Error" || details.is_some() || non_retryable;
                            resolved.push((
                                index,
                                Err(HarvestError::WorkflowFailed {
                                    name: format!("child-workflow:{workflow_name}"),
                                    reason: error,
                                    error_type: (error_type != "Error").then_some(error_type),
                                    details,
                                    non_retryable: was_typed.then_some(non_retryable),
                                }),
                            ));
                        }
                        HistoryMatch::Diverged {
                            expected,
                            actual,
                            event_index,
                        } => {
                            return Err(self.nd_error(
                                format!(
                                    "race #{seq} branch {index} ({workflow_name}): child \
                                     workflow mismatch: expected {expected}, got {actual}"
                                ),
                                event_index,
                                Some(expected),
                                Some(actual),
                            ));
                        }
                        HistoryMatch::ChildInProgress { child_id } => {
                            to_dispatch.push(RaceDispatch {
                                index,
                                activity_id: None,
                                child_id: Some(child_id),
                                timer_id: None,
                                is_new: false,
                            });
                        }
                        HistoryMatch::NoMatch => {
                            to_dispatch.push(RaceDispatch {
                                index,
                                activity_id: None,
                                // Inherit the parent's CURRENT shard (issue
                                // #697 AC4, #1405) -- same rationale as
                                // `mint_child_id`, not the origin bits
                                // `self.exec_id` encodes.
                                child_id: Some(ExecutionId::new_for_shard(
                                    self.current_shard_id
                                        .unwrap_or_else(|| self.exec_id.shard()),
                                )),
                                timer_id: None,
                                is_new: true,
                            });
                        }
                        _ => unreachable!("match_child_workflow never returns this variant"),
                    }
                }
                RaceBranchKind::Timer { duration_secs } => {
                    // Deterministic, reserved id. Every replay re-derives it from
                    // the race seq + branch index. So the recorded `TimerStarted`
                    // always matches, and the worker sees an idempotent re-park of
                    // the same row. The reserved prefix keeps it out of the user
                    // timer-id namespace, like #476's `__signal_timeout:` and
                    // #779's `__child_timeout:`.
                    let timer_id = race_timer_id(seq, index);
                    let history_match = self
                        .match_history(|m| m.match_timer_strict(&timer_id, Some(*duration_secs)));
                    match self.unarmed_branch(history_match, &winner_marker_name) {
                        HistoryMatch::Matched { .. } => {
                            // Keep ctx.now() in step with the recorded fire.
                            // `_to` (max), not `advance_timer_clock` (sum):
                            // concurrent race deadlines share `clock_anchor`.
                            #[cfg(any(test, feature = "testing"))]
                            self.advance_timer_clock_to(
                                clock_anchor.saturating_add(*duration_secs),
                            );
                            resolved.push((index, Ok(Value::Null)));
                        }
                        HistoryMatch::Diverged {
                            expected,
                            actual,
                            event_index,
                        } => {
                            return Err(self.nd_error(
                                format!(
                                    "race #{seq} branch {index} (timer): timer mismatch: \
                                     expected {expected}, got {actual}"
                                ),
                                event_index,
                                Some(expected),
                                Some(actual),
                            ));
                        }
                        // NoMatch covers BOTH "never dispatched" and "TimerStarted
                        // recorded but not yet fired". `StartTimer` is correct for
                        // each. The worker's new-vs-existing row check makes the
                        // re-park idempotent.
                        HistoryMatch::NoMatch => {
                            to_dispatch.push(RaceDispatch {
                                index,
                                activity_id: None,
                                child_id: None,
                                timer_id: Some(TimerId::new(&timer_id)),
                                is_new: true,
                            });
                        }
                        other => {
                            return Err(self.nd_error(
                                format!(
                                    "race #{seq} branch {index} (timer): unexpected history \
                                     match {other:?}"
                                ),
                                None,
                                Some(format!("TimerStarted({timer_id})")),
                                Some(format!("{other:?}")),
                            ));
                        }
                    }
                }
                RaceBranchKind::Signal { signal_name } => {
                    // `match_race_signal`, not `match_signal`. A race branch whose
                    // signal never arrived is the normal "this branch lost"
                    // outcome. Its siblings legitimately record their own events
                    // around it. Neither is a divergence (#950). This race's own
                    // winner marker bounds the scan. So a LOSING branch can never
                    // consume a signal delivered after the race resolved, which
                    // belongs to a later waiter.
                    match self
                        .match_history(|m| m.match_race_signal(signal_name, &winner_marker_name))
                    {
                        HistoryMatch::Matched { output } => resolved.push((index, Ok(output))),
                        HistoryMatch::Diverged {
                            expected,
                            actual,
                            event_index,
                        } => {
                            return Err(self.nd_error(
                                format!(
                                    "race #{seq} branch {index} ({signal_name}): signal \
                                     mismatch: expected {expected}, got {actual}"
                                ),
                                event_index,
                                Some(expected),
                                Some(actual),
                            ));
                        }
                        // A signal branch has no in-flight durable resource: it is
                        // either already delivered (Matched above) or still waiting.
                        HistoryMatch::NoMatch => {
                            to_dispatch.push(RaceDispatch {
                                index,
                                activity_id: None,
                                child_id: None,
                                timer_id: None,
                                is_new: true,
                            });
                        }
                        other => {
                            return Err(self.nd_error(
                                format!(
                                    "race #{seq} branch {index} ({signal_name}): unexpected \
                                     history match {other:?}"
                                ),
                                None,
                                Some(format!("SignalReceived({signal_name})")),
                                Some(format!("{other:?}")),
                            ));
                        }
                    }
                }
            }
        }

        // Every signal branch has now had its chance to claim. So the pump can
        // resume and dispatch anything they left behind. A handler whose signal
        // no branch wanted still fires, one cycle position later than an
        // unheld pump would run it. Releasing is not flushing. The pump is a
        // post-hook on `match_history`, so drive it once explicitly here.
        // Otherwise a claimable signal could wait for the next matcher call.
        drop(pump_hold);
        self.flush_pending_signal_handlers();

        // Validate payload caps for every branch about to be freshly
        // dispatched *before* pushing any bookkeeping for this cycle. That
        // bookkeeping is the open marker below, or a branch's own
        // schedule/start command in Phase B. An oversized branch must abort this race with zero
        // durable trace -- see the comment on `needs_open_marker` above.
        // Issue #1984: a scope that replays its cancel holds these dispatches.
        // The caps applied when the cancelling cycle made them.
        let replays_a_scope_cancel = self.replays_a_scope_cancel();
        // A recorded winner means the race is decided. A branch that it never
        // armed dispatches nothing, so a later cap change must not fail it.
        let decided = self.has_unconsumed_marker(&winner_marker_name);
        for dispatch in &to_dispatch {
            if !dispatch.is_new || replays_a_scope_cancel || decided {
                continue;
            }
            match &branches[dispatch.index].kind {
                RaceBranchKind::Activity { name, input, .. } => {
                    self.check_payload_depth(PayloadKind::ActivityInput, Some(name), input)?;
                    let effective_cap = {
                        let global = self.payload_max_activity_input;
                        self.activity_input_cap_overrides
                            .get(name)
                            .copied()
                            .map_or(global, |ov| global.max(ov))
                    };
                    let observed = serde_json::to_string(input).map_or(0, |s| s.len() as u64);
                    if effective_cap > 0
                        && observed > effective_cap
                        && !self.offload_will_apply(observed)
                    {
                        return Err(HarvestError::PayloadTooLarge {
                            kind: PayloadKind::ActivityInput,
                            observed_bytes: observed,
                            cap_bytes: effective_cap,
                            workflow_type: self.workflow_name.clone(),
                            activity_name: Some(name.clone()),
                        });
                    }
                }
                RaceBranchKind::ChildWorkflow { input, .. } => {
                    self.check_payload_depth(PayloadKind::ChildWorkflowInput, None, input)?;
                    let observed = serde_json::to_string(input).map_or(0, |s| s.len() as u64);
                    if self.payload_max_workflow_input > 0
                        && observed > self.payload_max_workflow_input
                    {
                        return Err(HarvestError::PayloadTooLarge {
                            kind: PayloadKind::ChildWorkflowInput,
                            observed_bytes: observed,
                            cap_bytes: self.payload_max_workflow_input,
                            workflow_type: self.workflow_name.clone(),
                            activity_name: None,
                        });
                    }
                }
                // Neither a timer nor a signal branch carries an author-supplied
                // payload, so there is no input to cap-check.
                RaceBranchKind::Timer { .. } | RaceBranchKind::Signal { .. } => {}
            }
        }

        // Defence in depth (issue #950): a race whose winner is ALREADY recorded
        // must be able to re-resolve that branch on every later replay. If
        // nothing resolved yet, the marker is still unconsumed in history. The
        // recorded winner then cannot be reproduced, so fail loudly here. Do
        // not re-dispatch every branch and park on a resolution that already
        // happened (a silent hang). `settle_race` raises the same class of
        // error when SOMETHING resolved but not the recorded winner. This
        // covers the empty case it cannot see. A pure read: it consumes
        // nothing, so `settle_race` still claims the marker itself below.
        if resolved.is_empty()
            && self.match_history(|m| m.has_unconsumed_marker(&winner_marker_name))
        {
            return Err(self.nd_error(
                format!(
                    "race #{seq}: a winner is already recorded in history but no branch \
                     could re-resolve it on this replay — the race's branches no longer \
                     match the recorded ones"
                ),
                None,
                Some(winner_marker_name),
                Some("no branch resolved".to_string()),
            ));
        }

        if needs_open_marker {
            self.push_command(WorkflowCommand::RecordMarker {
                name: open_marker,
                details: Value::from(count as u64),
            });
        }

        if !resolved.is_empty() {
            return self.settle_race(seq, &branches, resolved, &to_dispatch);
        }

        // Nothing resolved yet — dispatch every branch and await the first
        // live resolution. Branches are pushed in ascending index order. So
        // the race future's poll-order tie-break (lowest index first) matches
        // the documented tie-break for branches that a later replay cycle
        // finds already resolved.
        let mut receivers: Vec<(usize, RaceBranchReceiver)> = Vec::with_capacity(to_dispatch.len());
        for dispatch in &to_dispatch {
            let branch = &branches[dispatch.index];
            // A timer branch parks on a `oneshot::Sender<()>`, a signal branch on
            // a `oneshot::Sender<Value>`. So each kind mints its own channel
            // inside its arm and normalises through `RaceBranchReceiver`.
            if let RaceBranchKind::Timer { duration_secs } = &branch.kind {
                let timer_id = dispatch
                    .timer_id
                    .clone()
                    .expect("timer dispatch always carries a timer_id");
                let (tx, rx) = oneshot::channel::<()>();
                self.push_command(WorkflowCommand::StartTimer {
                    timer_id,
                    duration_secs: *duration_secs,
                    result_tx: tx,
                });
                receivers.push((dispatch.index, RaceBranchReceiver::Timer(rx)));
                continue;
            }
            if let RaceBranchKind::Signal { signal_name } = &branch.kind {
                let (tx, rx) = oneshot::channel::<Value>();
                self.push_command(WorkflowCommand::WaitForSignal {
                    signal_name: signal_name.clone(),
                    result_tx: tx,
                });
                receivers.push((dispatch.index, RaceBranchReceiver::Signal(rx)));
                continue;
            }
            let (tx, rx) = oneshot::channel();
            match &branch.kind {
                RaceBranchKind::Activity {
                    name,
                    input,
                    queue,
                    retry,
                    start_to_close,
                } => {
                    let activity_id = dispatch
                        .activity_id
                        .expect("activity dispatch always carries an activity_id");
                    if dispatch.is_new {
                        // Payload cap already validated in the pre-dispatch pass above.
                        self.push_command(WorkflowCommand::ScheduleActivity {
                            activity_id,
                            name: name.clone(),
                            input: input.clone(),
                            queue: queue.clone(),
                            retry_policy_override: retry.clone(),
                            start_to_close_override: *start_to_close,
                            session_id: None,
                            session_worker_id: None,
                            schedule_to_start_override: None,
                            result_writer: false,
                            result_tx: tx,
                        });
                    } else {
                        self.push_command(WorkflowCommand::WaitForActivity {
                            activity_id,
                            result_tx: tx,
                        });
                    }
                }
                RaceBranchKind::ChildWorkflow {
                    workflow_name,
                    input,
                } => {
                    let child_id = dispatch
                        .child_id
                        .expect("child dispatch always carries a child_id");
                    // The pre-dispatch pass above already validated the payload cap
                    // when dispatch.is_new. ChildWorkflowStarted goes to the
                    // parent's history via append_single_event, so the offload
                    // bypass never applies to this kind.
                    self.push_command(WorkflowCommand::StartChildWorkflow {
                        child_id,
                        workflow_name: workflow_name.clone(),
                        input: input.clone(),
                        result_tx: tx,
                    });
                }
                RaceBranchKind::Timer { .. } | RaceBranchKind::Signal { .. } => {
                    unreachable!("timer/signal branches are dispatched above")
                }
            }
            receivers.push((dispatch.index, RaceBranchReceiver::Output(rx)));
        }

        let (winner_index, winner_raw) = RaceFirstFut { receivers }.await?;
        let winner_result = match winner_raw {
            Ok(value) => Ok(value),
            Err(error) => match &branches[winner_index].kind {
                RaceBranchKind::Activity { name, .. } => {
                    Err(HarvestError::activity_failed(name, 1, &error))
                }
                RaceBranchKind::ChildWorkflow { workflow_name, .. } => {
                    // Live child failure in a race: surface the typed
                    // `HarvestError::WorkflowFailed` (issue #767).
                    Err(HarvestError::workflow_failed(
                        format!("child-workflow:{workflow_name}"),
                        &error,
                    ))
                }
                // A timer fire and a signal delivery carry no error channel.
                // `RaceBranchReceiver` only yields `Ok` for them. So this arm
                // is reached only if a future refactor changes that.
                RaceBranchKind::Timer { .. } | RaceBranchKind::Signal { .. } => Err(
                    HarvestError::Cancelled(format!("race #{seq} branch {winner_index}: {error}")),
                ),
            },
        };

        self.settle_race(
            seq,
            &branches,
            vec![(winner_index, winner_result)],
            &to_dispatch,
        )
    }

    /// Read a race branch that met the winner marker of its own race as
    /// `NoMatch`.
    ///
    /// A race can settle on its first poll from a signal that arrived before
    /// it opened. That poll arms no timer, activity or child branch, so the
    /// winner marker follows the open marker. Replay then meets the marker
    /// where such a branch looks for its start event. That branch was never
    /// armed, so `NoMatch` repeats the first poll. Any other mismatch stays a
    /// divergence. If no branch resolves, the marker stays unconsumed, and the
    /// end-of-cycle drift guard still fails the cycle.
    fn unarmed_branch(&self, matched: HistoryMatch, winner_marker: &str) -> HistoryMatch {
        match matched {
            HistoryMatch::Diverged { event_index, .. }
                if self.match_history(|m| m.is_marker_at(event_index, winner_marker)) =>
            {
                HistoryMatch::NoMatch
            }
            other => other,
        }
    }

    /// Decide the winning branch of a race, given its known branch states.
    ///
    /// On the first cycle that knows a winner, this durably records it.
    /// `resolved` holds the branch-level history states. `to_dispatch` holds
    /// the still-open branches, which are durably cancelled unless they win.
    fn settle_race(
        &self,
        seq: u32,
        branches: &[RaceBranch],
        mut resolved: Vec<(usize, HarvestResult<Value>)>,
        to_dispatch: &[RaceDispatch],
    ) -> HarvestResult<RaceWinner> {
        let winner_marker_name = format!("race_winner:{seq}");
        let winner_index = if let Some(recorded) =
            self.match_history(|m| m.peek_u64_marker(&winner_marker_name))
        {
            let recorded_index = usize::try_from(recorded).unwrap_or(usize::MAX);
            if !resolved.iter().any(|(i, _)| *i == recorded_index) {
                return Err(self.nd_error(
                    format!(
                        "race #{seq}: previously recorded winner (branch {recorded_index}) has \
                         no resolved terminal on this replay"
                    ),
                    None,
                    Some(format!("winner={recorded_index}")),
                    Some("no matching resolved branch".to_string()),
                ));
            }
            recorded_index
        } else {
            // First cycle a winner is known: lowest-indexed resolved branch
            // wins (documented tie-break), the marker is recorded, and every
            // still-open sibling branch is durably cancelled.
            let winner_index = resolved
                .iter()
                .map(|(i, _)| *i)
                .min()
                .expect("resolved is non-empty (checked by callers)");
            self.push_command(WorkflowCommand::RecordMarker {
                name: winner_marker_name,
                details: Value::from(winner_index as u64),
            });

            let mut activities = Vec::new();
            let mut children = Vec::new();
            // Issue #950: delete a losing TIMER branch's still-armed
            // `harvest_timers` row too. Otherwise it fires later against a
            // decided race and blocks retention. A losing SIGNAL branch needs
            // no teardown. An undelivered signal stays observable to a later
            // wait, exactly as in the #476 pair shape.
            let mut timers = Vec::new();
            for dispatch in to_dispatch {
                // Skip the winner. The terminal-settling path that resolved it
                // this cycle (`settle_terminal` / `scan_activity_terminal`)
                // consumes its progress-frontier events. So the winner never
                // strands an unconsumed `ActivityStarted`. Only the still-open
                // LOSER branches need `consume_race_loser_frontier`.
                if dispatch.index == winner_index {
                    continue;
                }
                if let Some(id) = dispatch.activity_id {
                    activities.push(id);
                }
                if let Some(id) = dispatch.child_id {
                    children.push(id);
                }
                if let Some(id) = dispatch.timer_id.clone() {
                    timers.push(id);
                }
            }
            // Issue #1126: loser branches that resolved as `*InProgress` this
            // cycle get their synthetic terminal only at persist time, through
            // the `CancelRaceLosers` command below. So their in-flight
            // progress-frontier events (`ActivityStarted` / `ActivityHeartbeat`,
            // or a child's `ChildWorkflowStarted`) straddle the matcher cursor
            // unconsumed. Consume them in-cycle. Then a follow-on positional
            // durable command in the SAME decision cycle lands cleanly. Examples
            // are a plain activity, `ctx.mutex(k).acquire()` or a timer.
            // Otherwise it diverges on the leftover event -> nd-block.
            self.match_history(|m| m.consume_race_loser_frontier(&activities, &children));
            if !activities.is_empty() || !children.is_empty() || !timers.is_empty() {
                self.push_command(WorkflowCommand::CancelRaceLosers {
                    reason: LoserCancelReason::RaceLoser,
                    activities,
                    children,
                    timers,
                });
            }
            winner_index
        };

        let pos = resolved
            .iter()
            .position(|(i, _)| *i == winner_index)
            .expect("winner_index is always present in resolved (checked above)");
        let (_, winner_result) = resolved.remove(pos);
        winner_result.map(|value| RaceWinner {
            index: winner_index,
            label: branches[winner_index].label.clone(),
            value,
        })
    }

    /// Thin wrapper around [`wait_for_signal_timeout`](Self::wait_for_signal_timeout)
    /// (issue #476) for the exactly-one-timer + exactly-one-signal race shape.
    /// A losing signal stays observable, so there is nothing to cancel. The
    /// signal-won branch of `wait_for_signal_timeout` tears down a losing
    /// timer's durable row. This wrapper delegates to it through
    /// `wait_for_signal_timeout_with_timer_id`. So it adds no teardown of its
    /// own, which would double-push a redundant `CancelRaceLosers`.
    async fn race_timer_signal_impl(&self, branches: Vec<RaceBranch>) -> HarvestResult<RaceWinner> {
        // Fixed, role-based indices, NOT each branch's position in the builder
        // chain. wait_for_signal_timeout's recorded-history-order contract
        // alone decides the winner for this shape. The order of `.timer()` and
        // `.signal()` calls does not matter.
        //
        // Deriving RaceWinner.index from `.position()` in `branches` would be
        // unsafe. A pure builder-call reorder (same signal_name/duration_secs)
        // would silently flip the index an in-flight execution sees on replay.
        // No NonDeterministic error would fire, because no marker records the
        // winner for this shape. The activity/child-workflow shapes above differ.
        const TIMER_INDEX: usize = 0;
        const SIGNAL_INDEX: usize = 1;

        let (signal_name, signal_label) = branches
            .iter()
            .find_map(|b| match &b.kind {
                RaceBranchKind::Signal { signal_name } => {
                    Some((signal_name.clone(), b.label.clone()))
                }
                _ => None,
            })
            .expect("validated by caller: exactly one signal branch");
        let (duration_secs, timer_label) = branches
            .iter()
            .find_map(|b| match &b.kind {
                RaceBranchKind::Timer { duration_secs } => Some((*duration_secs, b.label.clone())),
                _ => None,
            })
            .expect("validated by caller: exactly one timer branch");

        let timeout = std::time::Duration::from_secs(duration_secs);
        // On signal-win, `wait_for_signal_timeout_with_timer_id` itself pushes
        // the `CancelRaceLosers` that durably deletes the now-stale deadline
        // timer row (issue #476 parity fix, mirroring the child-timeout twin).
        // This wrapper therefore adds no teardown of its own — re-pushing here
        // would be a redundant (idempotent) double-cancel.
        let (payload, _timer_id) = self
            .wait_for_signal_timeout_with_timer_id(&signal_name, timeout)
            .await?;
        Ok(payload.map_or_else(
            || RaceWinner {
                index: TIMER_INDEX,
                label: timer_label,
                value: Value::Null,
            },
            |payload| RaceWinner {
                index: SIGNAL_INDEX,
                label: signal_label,
                value: payload,
            },
        ))
    }
}
