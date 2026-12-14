//! Continue-as-new.

use crate::context::WorkflowContext;
use crate::context::command::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult, PayloadKind};
use crate::replay::HistoryMatch;
use serde_json::Value;

impl WorkflowContext {
    // ── Continue-as-new ───────────────────────────────────────────────

    /// Atomically end the current execution and start a fresh one with the
    /// same `WorkflowId` (logical identity) but a new `ExecutionId` and an
    /// empty event history. The new run begins with the supplied `input`.
    ///
    /// Used by long-lived orchestrations (recurring billing cycles, polling
    /// loops, `IoT` device monitors) to bound event-history growth and keep
    /// replay times constant.
    ///
    /// The returned future never resolves on its own — calling
    /// `ctx.continue_as_new(input).await?` is effectively a "tail call" to a
    /// new execution. The worker drains the emitted command after the
    /// executor suspends the cycle and performs the transition in a
    /// single transaction. Any code after the await is therefore unreachable
    /// in practice.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Cancelled`] if the workflow is cancelled while
    /// it is parked on the continue-as-new command. The worker drops the
    /// resolution sender during cancellation cleanup. Returns
    /// [`HarvestError::NonDeterministic`] if replay history does not contain
    /// the expected `WorkflowContinuedAsNew` event at this position.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn continue_as_new(&self, input: Value) -> HarvestResult<()> {
        self.continue_as_new_impl(None, input).await
    }

    /// Continue as a **different** registered workflow type, keeping the same
    /// logical `WorkflowId` (issue #803).
    ///
    /// This is the entity / state-machine phase-transition primitive. Some
    /// entities change behavior across lifecycle phases
    /// (`trial_subscription → paid_subscription → churned`,
    /// `cart → checkout → fulfillment`). Each phase gets one focused,
    /// replay-safe handler instead of one ever-branching function. The stable
    /// `workflow_id`, shard and queue carry across every transition.
    ///
    /// Everything [`continue_as_new`](Self::continue_as_new) does still
    /// applies. The current execution is sealed `CONTINUED_AS_NEW`. A fresh
    /// execution with an empty history starts in its place, and unconsumed
    /// signals move to it. The returned future never resolves.
    ///
    /// # Successor defaults
    ///
    /// The successor's **lifecycle defaults are resolved from
    /// `workflow_type`'s own [`WorkflowInfo`]** — not the predecessor's:
    ///
    /// - `execution_timeout` (#243).
    /// - `sla` (#487), clamped to at most the execution timeout, exactly as
    ///   at start.
    /// - The `concurrency` key/limit (#247).
    /// - The `quota` key (#946).
    /// - The `max_input_bytes` payload cap (#1161).
    /// - The workflow-level `retry_policy` (#523).
    /// - The `owner`/`runbook_url`/`severity` ops metadata (#372).
    ///
    /// This mirrors how a spawned child resolves its own type's defaults. An
    /// alert on the new phase pages the team that owns *that* phase.
    ///
    /// `max_input_bytes` re-resolves at the **worker**, not here. This
    /// in-process context has no registry, so it cannot look up another
    /// type's declared cap. An over-cap transition input is therefore not
    /// rejected synchronously from this call. The command is still pushed;
    /// the worker fails the predecessor terminally at persist time (see
    /// *Errors*) if the TARGET type's cap rejects it.
    ///
    /// Carried forward verbatim, as in a same-type continuation:
    ///
    /// - `workflow_id`, shard, `queue_name`, `memo` and search attributes.
    /// - Context headers and build id.
    /// - Schedule lineage (#488/#534) and completion callbacks (#605).
    /// - The run-chain back-links (#701).
    /// - Deliberately, the chain-scoped lifetime cap
    ///   `chain_execution_timeout`/`chain_deadline_at` (#617).
    ///
    /// The chain cap is anchored at the *first* run of the chain.
    /// Changing type must not reset it: cross-type continuation is not an
    /// escape hatch from a runaway-loop budget.
    ///
    /// The fleet-wide `max_workflow_execution_timeout` ceiling is applied to
    /// the target's declared timeout, exactly as at every other
    /// registry-aware start path. A type change is not an escape hatch from
    /// that either.
    ///
    /// **Not consulted on this path**: the target type's `throttle` (#607),
    /// `debounce` (#499) and `batch` (#518). These are *admission* policies
    /// that defer or collapse a *start*. Continue-as-new is in-flight
    /// continuation, not a start, so a target declaring one of these gets no
    /// pacing when entered via continue-as-new. If a phase must be paced or
    /// rate-limited on entry, gate it at the caller instead.
    ///
    /// Every other `WorkflowInfo` field falls into one of two remaining
    /// tiers:
    ///
    /// - Declarative metadata this path never reads: `description`,
    ///   `input_schema`, `output_schema`, `error_schema`, `mcp`,
    ///   `mcp_hints`, `declared_activities`, `declared_children`.
    /// - Identifies the target itself rather than governing successor
    ///   behavior: `name`, `module`, `handler`.
    ///
    /// This partition is exhaustive. A newly added `WorkflowInfo` field must
    /// be placed in one of the tiers above. Update this rustdoc and the
    /// table in `docs/architecture.md`'s "Cross-type continue-as-new"
    /// section together.
    ///
    /// # Addressing consequence (read this)
    ///
    /// Harvest's active-run identity is `(workflow_name, workflow_id)`. So
    /// after a cross-type transition, an external `signal_with_start` /
    /// `update_with_start` must name the **new** type to reach the live
    /// successor. Naming the old type starts a *fresh* run of the old type.
    /// That run can legitimately coexist with the live successor, because the
    /// two occupy different uniqueness slots. Address the entity by its
    /// current phase type, or keep a stable front-door type that transitions
    /// only internally.
    ///
    /// The inverse is the hazard. The successor must *take*
    /// `(workflow_type, workflow_id)`. A **live** run already started under
    /// that pair blocks the transition. This execution then fails terminally
    /// and does not displace it (see *Errors*). So starting the next phase
    /// out-of-band while the current phase runs is not benign. Let the entity
    /// transition itself.
    ///
    /// A cross-type successor also leaves its schedule's overlap controls
    /// behind. `max_active_runs` counting and `OverlapPolicy::CancelOther` /
    /// `TerminateOther` select on the *schedule's* `workflow_name`. So they no
    /// longer see the run, even though `schedule_id`/`scheduled_for` carry over.
    ///
    /// # Rollout ordering
    ///
    /// The target type must be registered on the worker that runs the
    /// transition. Continuing into an unregistered type fails the execution
    /// terminally (see *Errors*). It never creates a successor that no worker
    /// can dispatch. So **deploy the new phase's handler to the whole fleet
    /// before** deploying code that continues into it.
    ///
    /// # Errors
    ///
    /// Same as [`continue_as_new`](Self::continue_as_new). Additionally, the
    /// worker fails the execution terminally (a `WorkflowFailed` event, no
    /// successor created, no retry offered) in five cases:
    ///
    /// 1. `workflow_type` is empty or blank.
    /// 2. `workflow_type` is not registered on the worker running the
    ///    transition (see *Rollout ordering*).
    /// 3. `workflow_type` names a registered **unified DAG**, not a plain
    ///    workflow type. A DAG successor would run the level walker and skip
    ///    the admission gates of `POST /dags/{name}/trigger`. So it is
    ///    rejected with a pointer to that route.
    /// 4. A **live** (`RUNNING`/`PAUSED`) run already occupies
    ///    `(workflow_type, workflow_id)`. Harvest admits exactly one active
    ///    run per pair, and this path never displaces a bystander. Recovery is
    ///    to resolve that run, then restart or reset (#148) the entity.
    /// 5. The input exceeds the target type's own `max_input_bytes` cap
    ///    (#1161), resolved at the worker rather than returned synchronously
    ///    from this call (see *Successor defaults*).
    ///
    /// Naming the *current* type is **not** an error. It requests that type's
    /// declared defaults, which plain [`continue_as_new`](Self::continue_as_new)
    /// deliberately does not re-resolve. The predecessor's own seal frees the slot.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn continue_as_new_as_type(
        &self,
        workflow_type: &str,
        input: Value,
    ) -> HarvestResult<()> {
        self.continue_as_new_impl(Some(workflow_type.to_string()), input)
            .await
    }

    /// Typed sibling of
    /// [`continue_as_new_as_type`](Self::continue_as_new_as_type): continue as
    /// the workflow described by `info`, serializing `input` for you (issue
    /// #803).
    ///
    /// Prefer this over the raw string form. The target type name comes from
    /// the `#[workflow]`-generated companion function. So a renamed or deleted
    /// phase handler is a compile error, not a runtime failure:
    ///
    /// ```ignore
    /// ctx.continue_as_new_as(&paid_subscription_info(), PaidInput { plan }).await?;
    /// ```
    ///
    /// See [`continue_as_new_as_type`](Self::continue_as_new_as_type) for the
    /// successor-default, addressing, and rollout-ordering semantics.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `input` cannot be encoded to
    /// JSON; otherwise as
    /// [`continue_as_new_as_type`](Self::continue_as_new_as_type).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn continue_as_new_as<I: serde::Serialize>(
        &self,
        info: &crate::info::WorkflowInfo,
        input: I,
    ) -> HarvestResult<()> {
        let payload = serde_json::to_value(input).map_err(HarvestError::Serialization)?;
        self.continue_as_new_as_type(info.name, payload).await
    }

    /// Shared implementation behind [`continue_as_new`](Self::continue_as_new)
    /// and its cross-type siblings.
    ///
    /// `new_workflow_type` is `None` for a same-type continuation — the legacy
    /// path, byte-identical to pre-#803 — and `Some(type)` for a cross-type
    /// one. **Presence decides**. The field stays even when the named type
    /// equals the current one. Naming a type explicitly requests *that type's*
    /// declared defaults.
    async fn continue_as_new_impl(
        &self,
        new_workflow_type: Option<String>,
        input: Value,
    ) -> HarvestResult<()> {
        let history_match =
            self.match_history(|m| m.match_continue_as_new(&input, new_workflow_type.as_deref()));

        match history_match {
            HistoryMatch::Matched { output } => {
                // Replay still emits the terminal command so the worker can
                // observe the recorded intent while draining commands.
                //
                // `input` echoes the recorded value (`output`), while
                // `new_workflow_type` is the live argument. That asymmetry is
                // sound only because `match_continue_as_new` compares the
                // recorded target type FIRST and returns `Diverged` on any
                // mismatch. So reaching this arm proves the two are equal. The
                // assert pins that coupling. If the guard is ever loosened,
                // this fires in debug/test. It does not silently fork the
                // chain into a type that history never recorded.
                debug_assert!(
                    self.recorded_continue_as_new_type_matches(new_workflow_type.as_deref()),
                    "reaching Matched must imply the recorded target type equals the live one"
                );
                self.push_command(WorkflowCommand::ContinueAsNew {
                    input: output,
                    new_workflow_type,
                });
                self.park_until_dropped().await
            }
            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("continue_as_new mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),
            HistoryMatch::Failed { .. }
            | HistoryMatch::TimedOut { .. }
            | HistoryMatch::ActivityInProgress { .. }
            | HistoryMatch::AwaitingExternalCompletion { .. }
            | HistoryMatch::ChildInProgress { .. }
            | HistoryMatch::LocalActivityInProgress { .. }
            | HistoryMatch::ExternalSignalInProgress { .. }
            | HistoryMatch::ExternalSignalFailed { .. }
            | HistoryMatch::ExternalCancelInProgress { .. }
            | HistoryMatch::ExternalCancelFailed { .. }
            | HistoryMatch::ExternalAwaitInProgress { .. }
            | HistoryMatch::ExternalAwaitFailed { .. }
            | HistoryMatch::DetachedChildSpawned { .. } => {
                let actual = format!("{history_match:?}");
                Err(self.nd_error(
                    "continue_as_new history contains unexpected terminal state".to_string(),
                    self.match_history(|m| i32::try_from(m.position()).ok()),
                    Some("ContinueAsNew".to_string()),
                    Some(actual),
                ))
            }
            HistoryMatch::NoMatch => {
                self.check_payload_depth(PayloadKind::WorkflowInput, None, &input)?;
                self.check_strict_replay_no_match("ContinueAsNew")?;
                // Issue #1161: check the cap only for a SAME-type
                // continuation. `self.payload_max_workflow_input` is
                // resolved for the CURRENT type, which is also the successor
                // type here, so the value is correct. A cross-type target's
                // cap can differ in either direction. This in-process
                // context has no registry to look the target up in. So a
                // cross-type transition skips this check. It relies instead
                // on the worker's own authoritative re-check at persist time
                // (`persist_workflow_continue_as_new`), which resolves the
                // TARGET type's `max_input_bytes` correctly.
                if new_workflow_type.is_none() {
                    let observed = serde_json::to_string(&input).map_or(0, |s| s.len() as u64);
                    // Issue #1984: a scope that replays its cancel holds this
                    // command. The cap applied when the cancelling cycle made it.
                    if self.payload_max_workflow_input > 0
                        && observed > self.payload_max_workflow_input
                        && !self.offload_will_apply(observed)
                        && !self.replays_a_scope_cancel()
                    {
                        return Err(HarvestError::PayloadTooLarge {
                            kind: crate::error::PayloadKind::WorkflowInput,
                            observed_bytes: observed,
                            cap_bytes: self.payload_max_workflow_input,
                            workflow_type: self.workflow_name.clone(),
                            activity_name: None,
                        });
                    }
                }
                self.push_command(WorkflowCommand::ContinueAsNew {
                    input,
                    new_workflow_type,
                });
                self.park_until_dropped().await
            }
        }
    }
}
