//! Activity calls from a workflow.

use crate::context::WorkflowContext;
use crate::context::activity_input::ActivityInput;
use crate::context::command::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult, PayloadKind};
use crate::replay::HistoryMatch;
use crate::types::SessionId;
use serde_json::Value;
use tokio::sync::oneshot;

impl WorkflowContext {
    // ── Core activity dispatch ────────────────────────────────────────

    /// Execute an activity, returning the recorded result during replay or
    /// suspending the coroutine during live execution.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NonDeterministic`] if the activity at this history
    ///   position does not match `name`.
    /// - [`HarvestError::ActivityFailed`] if the recorded history shows a failure.
    /// - [`HarvestError::Cancelled`] if the oneshot sender was dropped (workflow
    ///   was cancelled while the activity was in flight).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn execute_activity_raw(
        &self,
        name: &str,
        input: Value,
        queue: &str,
    ) -> HarvestResult<Value> {
        let input = ActivityInput::ready(input);
        self.execute_activity_raw_full(name, input, queue, None, None, None, None, None, false)
            .await
    }

    /// Like [`execute_activity_raw`](Self::execute_activity_raw) but allows
    /// per-call overrides for retry policy and start-to-close timeout.
    /// Used by the DAG unified handler to honour task-level `.retry()` and
    /// `.start_to_close()` settings from the `DagBuilder`.
    #[doc(hidden)]
    pub async fn execute_activity_raw_with_opts(
        &self,
        name: &str,
        input: Value,
        queue: &str,
        retry_policy_override: Option<crate::policy::RetryPolicy>,
        start_to_close_override: Option<std::time::Duration>,
    ) -> HarvestResult<Value> {
        self.execute_activity_raw_full(
            name,
            ActivityInput::ready(input),
            queue,
            retry_policy_override,
            start_to_close_override,
            None,
            None,
            None,
            false,
        )
        .await
    }

    /// [`execute_activity_raw_with_opts`](Self::execute_activity_raw_with_opts)
    /// for an input that is expensive to build.
    ///
    /// A replayed call matches by name and never runs `build_input`. A live
    /// dispatch and the strict matcher run it. So `build_input` must be pure,
    /// and its result must not depend on when it runs.
    pub(crate) async fn execute_activity_deferred<F>(
        &self,
        name: &str,
        build_input: F,
        queue: &str,
        retry_policy_override: Option<crate::policy::RetryPolicy>,
        start_to_close_override: Option<std::time::Duration>,
    ) -> HarvestResult<Value>
    where
        F: FnOnce() -> Value + Send,
    {
        self.execute_activity_raw_full(
            name,
            ActivityInput::Deferred(build_input),
            queue,
            retry_policy_override,
            start_to_close_override,
            None,
            None,
            None,
            false,
        )
        .await
    }

    /// The full activity-dispatch state machine underlying
    /// [`execute_activity_raw`](Self::execute_activity_raw),
    /// [`execute_activity_raw_with_opts`](Self::execute_activity_raw_with_opts),
    /// and [`Session`]'s session-scoped activity dispatch (issue #606).
    ///
    /// `session_id`/`session_worker_id`/`schedule_to_start_override` are
    /// `None` for every ordinary (non-session) call site. `None` for all
    /// three is byte-identical to the pre-#606 behavior of the two public
    /// wrappers above.
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    pub(in crate::context) async fn execute_activity_raw_full<F>(
        &self,
        name: &str,
        input: ActivityInput<F>,
        queue: &str,
        retry_policy_override: Option<crate::policy::RetryPolicy>,
        start_to_close_override: Option<std::time::Duration>,
        session_id: Option<SessionId>,
        session_worker_id: Option<String>,
        schedule_to_start_override: Option<std::time::Duration>,
        result_writer: bool,
    ) -> HarvestResult<Value>
    where
        F: FnOnce() -> Value + Send,
    {
        let (history_match, input) = if self.strict_replay {
            let input = input.into_value();
            let matched = self.match_history(|m| m.match_activity_strict(name, &input));
            (matched, ActivityInput::Ready(input))
        } else {
            (self.match_history(|m| m.match_activity(name)), input)
        };

        match history_match {
            HistoryMatch::Matched { output } => Ok(output),
            HistoryMatch::Failed {
                error,
                attempt,
                error_type,
                details,
                // Activity failures do not carry the workflow-level non_retryable
                // flag on this path; it is consumed only by child-workflow matches.
                non_retryable: _,
            } => Err(HarvestError::ActivityFailed {
                name: name.to_string(),
                attempt,
                error_type,
                details,
                source: error.into(),
            }),
            HistoryMatch::TimedOut { timeout_type } => Err(HarvestError::Timeout {
                timeout_type,
                task_name: name.to_string(),
            }),
            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("activity mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),
            HistoryMatch::ActivityInProgress { activity_id } => {
                let (tx, rx) = oneshot::channel();
                self.push_command(WorkflowCommand::WaitForActivity {
                    activity_id,
                    result_tx: tx,
                });
                match rx.await {
                    Ok(Ok(output)) => Ok(output),
                    Ok(Err(error)) => Err(HarvestError::activity_failed(name, 1, &error)),
                    Err(_) => Err(HarvestError::Cancelled(format!(
                        "activity '{name}' cancelled: result channel dropped"
                    ))),
                }
            }
            HistoryMatch::AwaitingExternalCompletion { .. }
            | HistoryMatch::ChildInProgress { .. }
            | HistoryMatch::LocalActivityInProgress { .. }
            | HistoryMatch::ExternalSignalInProgress { .. }
            | HistoryMatch::ExternalSignalFailed { .. }
            | HistoryMatch::ExternalCancelInProgress { .. }
            | HistoryMatch::ExternalCancelFailed { .. }
            | HistoryMatch::ExternalAwaitInProgress { .. }
            | HistoryMatch::ExternalAwaitFailed { .. }
            | HistoryMatch::DetachedChildSpawned { .. } => {
                unreachable!(
                    "match_activity never returns AwaitingExternalCompletion, \
                     ChildInProgress, LocalActivityInProgress, or ExternalSignalInProgress"
                )
            }
            HistoryMatch::NoMatch => {
                let input = input.into_value();
                self.check_payload_depth(PayloadKind::ActivityInput, Some(name), &input)?;
                self.check_strict_replay_no_match(&format!("ActivityScheduled({name})"))?;

                // Enforce activity input payload cap before scheduling.
                let effective_cap = {
                    let global = self.payload_max_activity_input;
                    self.activity_input_cap_overrides
                        .get(name)
                        .copied()
                        .map_or(global, |ov| global.max(ov))
                };
                let observed = serde_json::to_string(&input).map_or(0, |s| s.len() as u64);
                // Issue #1984: a scope that replays its cancel holds this
                // dispatch. The cap applied when the cancelling cycle made it.
                if effective_cap > 0
                    && observed > effective_cap
                    && !self.offload_will_apply(observed)
                    && !self.replays_a_scope_cancel()
                {
                    return Err(HarvestError::PayloadTooLarge {
                        kind: PayloadKind::ActivityInput,
                        observed_bytes: observed,
                        cap_bytes: effective_cap,
                        workflow_type: self.workflow_name.clone(),
                        activity_name: Some(name.to_string()),
                    });
                }

                let activity_id = self.next_activity_id();
                let (tx, rx) = oneshot::channel();
                self.push_command(WorkflowCommand::ScheduleActivity {
                    activity_id,
                    name: name.to_string(),
                    input,
                    queue: queue.to_string(),
                    retry_policy_override,
                    start_to_close_override,
                    session_id,
                    session_worker_id,
                    schedule_to_start_override,
                    result_writer,
                    result_tx: tx,
                });
                match rx.await {
                    Ok(Ok(output)) => Ok(output),
                    Ok(Err(error)) => Err(HarvestError::activity_failed(name, 1, &error)),
                    Err(_) => Err(HarvestError::Cancelled(format!(
                        "activity '{name}' cancelled: result channel dropped"
                    ))),
                }
            }
        }
    }

    // ── Local activity dispatch ───────────────────────────────────────

    /// Execute a *local* activity inline on the workflow worker — never enqueued.
    ///
    /// During **replay**, returns the recorded outcome from `harvest_events`
    /// without running the handler body.
    ///
    /// During **live execution**, emits a [`WorkflowCommand::RunLocalActivity`]
    /// command and suspends the coroutine until the worker runs the handler
    /// inline and resolves the result channel.
    ///
    /// Local activities respect only `start_to_close`. They do not support
    /// heartbeats, `schedule_to_start`, or a named task queue (they always
    /// run on the same worker task driving the workflow).
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NonDeterministic`] if history at this position does
    ///   not match `name`.
    /// - [`HarvestError::ActivityFailed`] if recorded history shows exhausted retries.
    /// - [`HarvestError::Cancelled`] if the result channel was dropped.
    /// - [`HarvestError::Config`] if this call shares a suspension batch with a
    ///   **durable** awaitable — an activity, timer, signal wait or child
    ///   workflow (issue #950). A local activity resolves *within* the decision
    ///   cycle and does not park. So it cannot be joined with waits that park:
    ///   `futures::join!(ctx.execute_local_activity_raw(..), ctx.timer(..))` is
    ///   rejected, naming the sibling commands. Before #950 the siblings were
    ///   silently dropped. The timer was then armed a whole decision cycle late.
    ///   Await the local activity before or after the concurrent block, or use a
    ///   regular `ctx.execute_activity`, which composes freely in
    ///   `join!`/`try_join!`/`ctx.race()`.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn execute_local_activity_raw(
        &self,
        name: &str,
        input: Value,
        retry_policy: Option<crate::policy::RetryPolicy>,
        start_to_close_secs: Option<u64>,
    ) -> HarvestResult<Value> {
        // Public seconds-granularity escape hatch (DAG/raw local dispatch). The
        // whole-second value is exact. The subsecond-capable resolution happens
        // in `execute_local_activity_raw_resolved`: the builder default and the
        // typed `_with_opts` per-call/activity override. That function carries
        // the full `Duration`, so a subsecond OR sub-millisecond floor never truncates
        // to `0` (issue #620).
        let (retry_policy, start_to_close) = self.raw_local_call_defaults(
            name,
            retry_policy,
            start_to_close_secs.map(std::time::Duration::from_secs),
        );
        self.execute_local_activity_raw_resolved(name, input, retry_policy, start_to_close)
            .await
    }

    /// The retry policy and the `start_to_close` of a raw local call.
    ///
    /// A raw call reads no code value. So it resolves call site, then
    /// operator override, then builder default. A retry field applies only
    /// over the builder policy, so the override never adds a policy.
    fn raw_local_call_defaults(
        &self,
        name: &str,
        retry_policy: Option<crate::policy::RetryPolicy>,
        start_to_close: Option<std::time::Duration>,
    ) -> (
        Option<crate::policy::RetryPolicy>,
        Option<std::time::Duration>,
    ) {
        let fields = self
            .activity_overrides
            .as_ref()
            .filter(|_| !crate::activity_defaults::is_reserved_activity(name))
            .and_then(|cache| cache.activity(name));
        let Some(fields) = fields else {
            return (retry_policy, start_to_close);
        };
        let retry_policy = retry_policy.or_else(|| {
            self.default_activity_retry_policy
                .clone()
                .map(|policy| fields.retry.apply(policy))
        });
        (retry_policy, start_to_close.or(fields.start_to_close))
    }

    /// Core local-activity dispatch state machine underlying
    /// [`execute_local_activity_raw`](Self::execute_local_activity_raw) and the
    /// typed [`execute_local_activity_with_opts`](Self::execute_local_activity_with_opts).
    ///
    /// `start_to_close` is a full [`std::time::Duration`], so subsecond
    /// precision survives to the worker's per-attempt timeout (issue #620).
    /// The typed path passes a subsecond override or default through here.
    /// It avoids the seconds truncation that the public `_raw` escape hatch
    /// still exposes.
    ///
    /// # Errors
    ///
    /// Same as [`execute_local_activity_raw`](Self::execute_local_activity_raw).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    #[allow(clippy::too_many_lines)]
    async fn execute_local_activity_raw_resolved(
        &self,
        name: &str,
        input: Value,
        retry_policy: Option<crate::policy::RetryPolicy>,
        start_to_close: Option<std::time::Duration>,
    ) -> HarvestResult<Value> {
        // Issue #620: builder-level default activity floor, applied as the
        // lowest-priority fallback. `_with_opts` has already resolved
        // call-site → activity-level into `retry_policy`/`start_to_close`,
        // so appending the builder default here yields the full precedence
        // (call → activity → builder). A direct `_raw` caller with `None`
        // (e.g. a DAG/raw local dispatch) falls straight through to the builder
        // default. `None` sets no floor. The
        // regular/remote path resolves the same floor worker-side via the
        // shared `policy::resolve_effective_*` helpers.
        let retry_policy = retry_policy.or_else(|| self.default_activity_retry_policy.clone());
        // Carry the FULL resolved `Duration` (issue #620), with no truncation
        // at seconds OR milliseconds. A subsecond floor (`from_millis(500)`)
        // and a sub-millisecond floor (`from_micros(500)`) both reach the
        // worker's `tokio::time::timeout` intact.
        let start_to_close = start_to_close.or(self.default_activity_start_to_close);
        let history_match = if self.strict_replay {
            self.match_history(|m| m.match_local_activity_strict(name, &input))
        } else {
            self.match_history(|m| m.match_local_activity(name))
        };

        match history_match {
            HistoryMatch::Matched { output } => Ok(output),

            HistoryMatch::Failed {
                error,
                attempt,
                error_type,
                details,
                // Activity failures do not carry the workflow-level non_retryable
                // flag on this path; it is consumed only by child-workflow matches.
                non_retryable: _,
            } => Err(HarvestError::ActivityFailed {
                name: name.to_string(),
                attempt,
                error_type,
                details,
                source: error.into(),
            }),

            HistoryMatch::TimedOut { timeout_type } => Err(HarvestError::Timeout {
                timeout_type,
                task_name: name.to_string(),
            }),

            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("local activity mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),

            HistoryMatch::AwaitingExternalCompletion { .. }
            | HistoryMatch::ActivityInProgress { .. }
            | HistoryMatch::ChildInProgress { .. }
            | HistoryMatch::ExternalSignalInProgress { .. }
            | HistoryMatch::ExternalSignalFailed { .. }
            | HistoryMatch::ExternalCancelInProgress { .. }
            | HistoryMatch::ExternalCancelFailed { .. }
            | HistoryMatch::ExternalAwaitInProgress { .. }
            | HistoryMatch::ExternalAwaitFailed { .. }
            | HistoryMatch::DetachedChildSpawned { .. } => {
                unreachable!(
                    "match_local_activity never returns AwaitingExternalCompletion, \
                     ChildInProgress, or ExternalSignalInProgress"
                )
            }

            // The worker crashed after it appended `LocalActivityScheduled`
            // (and possibly `LocalActivityFailed` events), before a terminal
            // event. Or the local activity is simply mid-retry, in an in-flight
            // fixture that the #798 drift gate samples. Re-run with the original
            // `activity_id`, so the idempotency key is stable across the crash.
            //
            // Issue #798: this arm deliberately makes NO inline
            // non-determinism decision. It mirrors the `InProgress` arms of the
            // signal/child race twins (issue #1048). `replay_canary_snapshot`
            // sets `strict_replay` as well as `canary_mode`. So an inline
            // `strict_replay` error here false-reported drift on an ordinary
            // in-flight shape and blocked promotion. Reaching this arm means the
            // strict matcher already verified name+input against the recorded
            // `LocalActivityScheduled`. A genuine divergence returns `Diverged`,
            // which always errors. So the only thing "wrong" is an absent
            // terminal, and that is the defining property of a non-terminal run.
            //
            // Falling through re-parks (suspends). The executor's end-of-cycle
            // authority then decides. `run_workflow_canary` maps a clean parked
            // cycle to `Suspended` (→ `ReplaySucceeded`). It still fails when
            // `history_has_unconsumed_events()`. `outcome_to_report` maps
            // `Suspended` to `NonDeterminismDetected` for non-canary strict
            // replay. So `verify_dir`'s completed-history fixture check keeps
            // rejecting an incomplete history.
            //
            // NOTE: the zero-failure shape never reaches here —
            // `match_local_activity_strict` maps `failed_attempts: 0` to
            // `NoMatch`, which `check_strict_replay_no_match` already grants the
            // canary frontier exception. This arm is the `failed_attempts > 0`
            // (mid-retry) case.
            HistoryMatch::LocalActivityInProgress {
                activity_id,
                failed_attempts,
                last_error,
            } => {
                // Issue #620 (AC8): the retry budget AND per-attempt timeout of
                // an in-flight local activity come from its ORIGINAL schedule.
                // The `LocalActivityScheduled` event froze those values. Do not
                // re-derive them from the current builder default, which can
                // change during the crash-recovery window.
                //
                // The `resolved` marker tells a #620+ event from a genuine
                // pre-#620 legacy event. A #620+ event's frozen retry/STC are
                // authoritative even when `None` ("explicitly resolved to no
                // floor"). A legacy event has no marker. It falls back to
                // today's live re-derivation for backward compatibility.
                // Without the marker, a builder default ADDED from nothing
                // after this activity was scheduled would wrongly apply on
                // recovery.
                //
                // A pure, cursor-independent read: lock the matcher directly
                // rather than routing through `match_history` so the
                // signal-handler pump is not triggered a second time here.
                let recorded = {
                    let matcher = self.matcher.lock().expect("matcher lock poisoned");
                    matcher.recorded_local_activity_resolution(activity_id)
                };
                let (effective_retry, effective_stc) = if recorded.resolved {
                    // #620+ event: frozen values (Some OR None) are authoritative.
                    // The frozen `start_to_close` is stored as nanos → restore the
                    // exact `Duration` with no precision loss.
                    (
                        recorded.retry_policy,
                        recorded
                            .start_to_close_nanos
                            .map(std::time::Duration::from_nanos),
                    )
                } else {
                    // Legacy (pre-#620) event: re-derive from the live defaults.
                    (retry_policy, start_to_close)
                };

                // If the recorded failure count already covers all retry
                // attempts, return the last error now. Run no handler and
                // push no command.
                let max_attempts = effective_retry.as_ref().map_or(1, |p| p.max_attempts);
                if failed_attempts >= max_attempts {
                    let error = last_error.unwrap_or_else(|| {
                        format!("local activity '{name}' failed after {failed_attempts} attempts")
                    });
                    return Err(HarvestError::activity_failed(name, failed_attempts, &error));
                }

                // Some retry attempts remain — push the command so the worker
                // re-runs the handler starting from the next unrecorded attempt.
                // Thread the ORIGINAL resolved policy AND timeout so the worker's
                // own `max_attempts`/backoff/per-attempt-timeout derivation stays
                // consistent with the budget check above (issue #620 AC8).
                let (tx, rx) = oneshot::channel();
                self.push_command(WorkflowCommand::RunLocalActivity {
                    activity_id,
                    name: name.to_string(),
                    input,
                    start_to_close: effective_stc,
                    retry_policy: effective_retry,
                    result_tx: tx,
                    already_scheduled: true,
                    failed_attempts,
                    last_error,
                });
                match rx.await {
                    Ok(Ok(output)) => Ok(output),
                    Ok(Err(error)) => Err(HarvestError::activity_failed(
                        name,
                        failed_attempts.max(1),
                        &error,
                    )),
                    Err(_) => Err(HarvestError::Cancelled(format!(
                        "local activity '{name}' cancelled: result channel dropped"
                    ))),
                }
            }

            HistoryMatch::NoMatch => {
                self.check_payload_depth(PayloadKind::ActivityInput, Some(name), &input)?;
                self.check_strict_replay_no_match(&format!("LocalActivityScheduled({name})"))?;

                // Enforce activity input payload cap for local activities too.
                let effective_cap = {
                    let global = self.payload_max_activity_input;
                    self.activity_input_cap_overrides
                        .get(name)
                        .copied()
                        .map_or(global, |ov| global.max(ov))
                };
                let observed = serde_json::to_string(&input).map_or(0, |s| s.len() as u64);
                // Local activities are written with plain store::append_events (no
                // offloader), so the offload bypass must NOT apply here even when a
                // PayloadStore is configured. Always enforce the cap.
                // Issue #1984: a scope that replays its cancel holds this
                // dispatch. The cap applied when the cancelling cycle made it.
                if effective_cap > 0 && observed > effective_cap && !self.replays_a_scope_cancel() {
                    return Err(HarvestError::PayloadTooLarge {
                        kind: PayloadKind::ActivityInput,
                        observed_bytes: observed,
                        cap_bytes: effective_cap,
                        workflow_type: self.workflow_name.clone(),
                        activity_name: Some(name.to_string()),
                    });
                }

                let activity_id = self.next_activity_id();
                let (tx, rx) = oneshot::channel();

                self.push_command(WorkflowCommand::RunLocalActivity {
                    activity_id,
                    name: name.to_string(),
                    input,
                    start_to_close,
                    retry_policy,
                    result_tx: tx,
                    already_scheduled: false,
                    failed_attempts: 0,
                    last_error: None,
                });

                match rx.await {
                    Ok(Ok(output)) => Ok(output),
                    Ok(Err(error)) => Err(HarvestError::activity_failed(name, 1, &error)),
                    Err(_) => Err(HarvestError::Cancelled(format!(
                        "local activity '{name}' cancelled: result channel dropped"
                    ))),
                }
            }
        }
    }

    // ── Typed dispatch helpers ────────────────────────────────────────────────

    /// Execute an activity using its [`ActivityInfo`] for name, queue, and defaults.
    ///
    /// This is the typed alternative to [`execute_activity_raw`](Self::execute_activity_raw).
    /// Pass the companion function generated by `#[activity]` as `info`:
    ///
    /// ```rust,ignore
    /// // Given: #[activity(queue = "email")] async fn send_email(ctx: &ActivityContext, addr: String) -> Result<(), String>
    /// ctx.execute_activity(&send_email_info(), addr).await?;
    /// ```
    ///
    /// Delegates to [`execute_activity_with_opts`](Self::execute_activity_with_opts) with all
    /// overrides set to `None`, so `ActivityInfo` defaults are always applied consistently.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `input` cannot be serialized.
    /// Propagates all errors from
    /// [`execute_activity_with_opts`](Self::execute_activity_with_opts).
    pub async fn execute_activity<I, O>(
        &self,
        info: &crate::info::ActivityInfo,
        input: I,
    ) -> HarvestResult<O>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        self.execute_activity_with_opts(info, input, None, None, None)
            .await
    }

    /// Execute an activity with per-call queue, retry, and timeout overrides.
    ///
    /// All overrides take precedence over `ActivityInfo` defaults. Pass `None`
    /// to fall back to the info defaults for that field.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `input` cannot be serialized.
    /// Propagates all errors from
    /// [`execute_activity_raw_with_opts`](Self::execute_activity_raw_with_opts).
    pub async fn execute_activity_with_opts<I, O>(
        &self,
        info: &crate::info::ActivityInfo,
        input: I,
        queue_override: Option<&str>,
        retry_override: Option<crate::policy::RetryPolicy>,
        timeout_override: Option<std::time::Duration>,
    ) -> HarvestResult<O>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        let json_input = serde_json::to_value(input)?;
        let queue = queue_override.or(info.default_queue).unwrap_or("default");
        let (retry, timeout) = self.activity_call_defaults(info);
        let retry = retry_override.or(retry);
        let timeout = timeout_override.or(timeout);
        let raw = self
            .execute_activity_raw_with_opts(info.name, json_input, queue, retry, timeout)
            .await?;
        Ok(serde_json::from_value(raw)?)
    }

    /// Execute a local activity inline on the workflow worker using its [`ActivityInfo`].
    ///
    /// This is the typed alternative to
    /// [`execute_local_activity_raw`](Self::execute_local_activity_raw).
    /// Delegates to [`execute_local_activity_with_opts`](Self::execute_local_activity_with_opts)
    /// with all overrides set to `None`.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Config`] if `info.is_local` is `false` — use
    /// [`execute_activity`](Self::execute_activity) for remote activities.
    /// Returns [`HarvestError::Serialization`] if `input` cannot be serialized.
    /// Propagates all errors from
    /// [`execute_local_activity_with_opts`](Self::execute_local_activity_with_opts).
    /// In particular, [`HarvestError::Config`] when the call shares a suspension
    /// batch with a durable awaitable (issue #950) — see
    /// [`execute_local_activity_raw`](Self::execute_local_activity_raw).
    pub async fn execute_local_activity<I, O>(
        &self,
        info: &crate::info::ActivityInfo,
        input: I,
    ) -> HarvestResult<O>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        self.execute_local_activity_with_opts(info, input, None, None)
            .await
    }

    /// Execute a local activity with per-call retry and timeout overrides.
    ///
    /// Overrides take precedence over `ActivityInfo` defaults. Pass `None` to
    /// fall back to the info defaults for that field.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Config`] if `info.is_local` is `false` — use
    /// [`execute_activity_with_opts`](Self::execute_activity_with_opts) for remote activities.
    /// Returns [`HarvestError::Serialization`] if `input` cannot be serialized.
    /// Propagates all errors from
    /// [`execute_local_activity_raw`](Self::execute_local_activity_raw).
    /// In particular, [`HarvestError::Config`] when the call shares a suspension
    /// batch with a durable awaitable (issue #950) — see
    /// [`execute_local_activity_raw`](Self::execute_local_activity_raw).
    pub async fn execute_local_activity_with_opts<I, O>(
        &self,
        info: &crate::info::ActivityInfo,
        input: I,
        retry_override: Option<crate::policy::RetryPolicy>,
        timeout_override: Option<std::time::Duration>,
    ) -> HarvestResult<O>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        if !info.is_local {
            return Err(HarvestError::Config(format!(
                "activity '{}' is not marked local = true; use execute_activity_with_opts instead",
                info.name
            )));
        }
        let json_input = serde_json::to_value(input)?;
        // Call site, then operator override, then code. The worker freezes
        // the result in `LocalActivityScheduled`.
        let (retry, start_to_close) = self.activity_call_defaults(info);
        let retry = retry_override.or(retry);
        // Preserve subsecond precision: pass the resolved call → activity
        // `Duration` straight to the millis-carrying core (issue #620).
        // The old `.as_secs()` truncated a subsecond override/default to `0`,
        // instantly timing out every attempt.
        let start_to_close = timeout_override.or(start_to_close);
        let raw = self
            .execute_local_activity_raw_resolved(info.name, json_input, retry, start_to_close)
            .await?;
        Ok(serde_json::from_value(raw)?)
    }
}
