//! Child workflow placement and spawning.

use crate::context::WorkflowContext;
use crate::context::await_futures::ChildOrTimerRaceFut;
use crate::context::command::{LoserCancelReason, WorkflowCommand};
use crate::context::timer::CHILD_TIMEOUT_TIMER_PREFIX;
use crate::error::{HarvestError, HarvestResult, PayloadKind};
use crate::replay::HistoryMatch;
use crate::types::{ExecutionId, TimerId};
use serde_json::Value;
use tokio::sync::oneshot;

impl WorkflowContext {
    /// Thread an explicit [`ShardRouter`](crate::shard::ShardRouter) for
    /// resolving non-default [`ChildPlacement`](crate::shard::ChildPlacement)
    /// (issue #956).
    ///
    /// Without this the context falls back to the process-global router the
    /// runtime installs at boot, which is the production path. An explicit
    /// router is for tests and for embedders that run more than one topology
    /// in a single process. Neither should have to mutate a process global to
    /// exercise placement.
    #[must_use]
    pub fn with_shard_router(mut self, router: crate::shard::ShardRouter) -> Self {
        self.shard_router = Some(router);
        self
    }

    /// Thread an explicit router, or none, for a non-default
    /// [`ChildPlacement`](crate::shard::ChildPlacement).
    ///
    /// Unlike [`Self::with_shard_router`], `None` here means no router. The
    /// context then never reads the process-global router. A backend with no
    /// Postgres shards uses it. A Postgres runtime in the same process
    /// installs the global router, and it must not place a child of that
    /// backend.
    #[must_use]
    pub fn with_placement_router(mut self, router: Option<crate::shard::ShardRouter>) -> Self {
        self.shard_router = router;
        self.global_router_fallback = false;
        self
    }

    /// The EXPLICITLY threaded router, if [`Self::with_shard_router`] installed
    /// one — never the process-global fallback (issue #1263 items 11/15/17).
    ///
    /// The worker's persist-time preflight
    /// (`crate::cross_shard_child::preflight_target_shard`) needs to
    /// validate a placement against the SAME router that resolved it. Not
    /// against whichever router happens to be installed by the time
    /// persistence runs.
    ///
    /// Handing it the global router's OWN snapshot here would defeat that.
    /// A context with no explicit router intends "ask the global, fresh,
    /// at the time each question is asked". That is exactly what the
    /// persist layer already does on its own when this returns `None`.
    ///
    /// Only an EXPLICIT context-local router is a genuine second topology
    /// that the persist layer cannot otherwise see. Only that case is
    /// worth carrying forward.
    pub(crate) fn resolved_placement_router(&self) -> Option<crate::shard::ShardRouter> {
        self.shard_router.clone()
    }

    /// The router placement resolution should consult: the explicitly threaded
    /// one, else the process-global one, else none. After
    /// [`Self::with_placement_router`], only the threaded one counts.
    fn placement_router(&self) -> Option<crate::shard::ShardRouter> {
        if let Some(router) = self.shard_router.clone() {
            return Some(router);
        }
        if !self.global_router_fallback {
            return None;
        }
        // The process-global router is itself `db`-gated (it is installed by the
        // runtime/plugin at boot). A `--no-default-features` build has no
        // global to fall back to. There an explicitly threaded router is the
        // only source, which is exactly what the pure executor tests use.
        #[cfg(feature = "db")]
        {
            crate::shard::GLOBAL_SHARD_ROUTER
                .read()
                .ok()
                .and_then(|guard| guard.as_ref().cloned())
        }
        #[cfg(not(feature = "db"))]
        None
    }

    /// The next child-placement sequence number (issue #956).
    ///
    /// Called once at the top of **every** placement-aware child spawn, before
    /// the history matcher runs. That holds whether this cycle dispatches the
    /// child freshly or replays it. The field's own note explains why a count
    /// of invocations, not of fresh dispatches, makes a sequential spawn loop
    /// spread across shards.
    ///
    /// # Panics
    ///
    /// Panics if the internal `child_placement_seq` mutex is poisoned.
    fn next_child_placement_seq(&self) -> u32 {
        let mut seq = self
            .child_placement_seq
            .lock()
            .expect("child_placement_seq lock poisoned");
        *seq += 1;
        *seq
    }

    /// Prove a `placement` can be resolved at all, before a fan-out records its
    /// count marker (issue #956).
    ///
    /// Every child in a fan-out shares one `&ChildPlacement`. The only
    /// placement failures depend solely on the placement and the router, never
    /// on which child is being placed. They are: no router installed, an
    /// unknown or drained shard, an undeclared residency key, no writable
    /// shard. So one resolution answers the question for the whole group.
    ///
    /// Doing it up front is load-bearing, not tidy. `record_fan_out_marker`
    /// pushes a durable `MarkerRecorded { name: "fan_out:{n}" }` command, and
    /// `peek_fan_out_count`'s own contract is that no such marker is ever
    /// persisted without a corresponding dispatch attempt. A placement
    /// rejection found *inside* `try_join_all` lands strictly after the marker.
    /// No child is pushed, but the marker persists. On the next replay the
    /// marker matches, so `fresh_dispatch` is `false`. The child-input payload
    /// cap is then silently skipped on what is in fact the first real
    /// dispatch.
    ///
    /// It is equally load-bearing that this runs on a **fresh dispatch only**
    /// (issue #956). Replay needs no placement at all. The child ids are
    /// already recorded in `ChildWorkflowStarted` and are reused verbatim, which
    /// is what makes AC6's byte-identical replay true. A router probe on replay
    /// lets an operational change made *after* dispatch raise `Config` on a
    /// parent that was replaying perfectly well. Examples are a worker that has
    /// not yet installed a router, a pinned shard removed from the topology, or
    /// an edited residency mapping. The handler ABI erases the type: a
    /// workflow's `?` stringifies it and the executor maps a handler `Err` to a
    /// terminal `Failed`. So a routine topology edit would become the permanent
    /// failure of every parent that had ever placed a fan-out. The two
    /// constraints compose: inside `if fresh_dispatch`, above
    /// `record_fan_out_marker`.
    ///
    /// # Errors
    ///
    /// Whatever [`resolve_child_placement`](crate::shard::resolve_child_placement)
    /// returns for this placement.
    pub(super) fn preflight_placement(
        &self,
        placement: &crate::shard::ChildPlacement,
        workflow_name: &str,
    ) -> HarvestResult<()> {
        // Issue #1984: a scope that replays its cancel holds this dispatch.
        // The placement resolved when the cancelling cycle made it.
        if placement.is_parent_shard() || self.replays_a_scope_cancel() {
            return Ok(());
        }
        // The key is irrelevant to every failure mode this is checking for; a
        // stable sentinel keeps the probe from perturbing the real counter.
        crate::shard::resolve_child_placement(
            self.placement_router().as_ref(),
            placement,
            self.exec_id.shard(),
            workflow_name,
            &crate::shard::child_placement_key(self.exec_id, 0),
        )
        .map(|_| ())
    }

    /// Mint a **fresh** child `ExecutionId` on the shard `placement` selects.
    ///
    /// The default [`ChildPlacement::ParentShard`](crate::shard::ChildPlacement::ParentShard)
    /// short-circuits to today's `ExecutionId::new_for_shard(parent_shard)` and
    /// never touches the router, so a deployment that never opts in is
    /// byte-for-byte unchanged.
    ///
    /// `parent_shard` is the row's CURRENT shard (issue #1405), not the
    /// origin bits `self.exec_id` encodes. A rebalanced parent's child must
    /// land where the parent actually lives. Otherwise `worker.rs` classifies
    /// it as cross-shard against the parent's live residence and silently
    /// relays it onto the stale origin shard instead. Falls back to
    /// `self.exec_id.shard()` only when no live shard was threaded in, the
    /// replayer / test-env paths' pre-#1405 behaviour.
    ///
    /// Only ever called on a **fresh dispatch**. A replay reuses the `child_id`
    /// recorded in `ChildWorkflowStarted`. So placement is decided exactly once
    /// in a child's lifetime. The parent's history replays identically
    /// wherever the child physically lives (issue #956 AC6). The caller
    /// supplies `seq` (from [`next_child_placement_seq`](Self::next_child_placement_seq)).
    /// It is not taken here, because it must advance on the replay
    /// invocations that never reach this function.
    ///
    /// # Errors
    ///
    /// Propagates [`HarvestError::Config`] when a non-default placement is
    /// requested with no router installed, or when the router rejects the pin.
    /// Never falls back to the parent's shard (issue #956 AC8).
    fn mint_child_id(
        &self,
        placement: &crate::shard::ChildPlacement,
        workflow_name: &str,
        seq: u32,
    ) -> HarvestResult<ExecutionId> {
        let parent_shard = self
            .current_shard_id
            .unwrap_or_else(|| self.exec_id.shard());
        // Issue #1984: a scope that replays its cancel discards this id with
        // the held command. The router can have changed since the cancel.
        if placement.is_parent_shard() || self.replays_a_scope_cancel() {
            return Ok(ExecutionId::new_for_shard(parent_shard));
        }
        let key = crate::shard::child_placement_key(self.exec_id, seq);
        let shard = crate::shard::resolve_child_placement(
            self.placement_router().as_ref(),
            placement,
            parent_shard,
            workflow_name,
            &key,
        )?;
        Ok(ExecutionId::new_for_shard(shard))
    }

    /// Spawn a child workflow and await its terminal result.
    ///
    /// During replay, returns the recorded child output or failure.
    /// During live execution, emits a `StartChildWorkflow` command and suspends.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::ActivityFailed`] or [`HarvestError::Timeout`] when
    ///   replay finds a terminal child-workflow event.
    /// - [`HarvestError::NonDeterministic`] if the recorded history does not
    ///   match the requested child workflow.
    /// - [`HarvestError::Cancelled`] if the workflow task is dropped before a
    ///   live child result arrives.
    ///
    /// # Panics
    ///
    /// Panics if the internal replay matcher mutex is poisoned.
    pub async fn spawn_child_workflow_raw(
        &self,
        workflow_name: &str,
        input: Value,
    ) -> HarvestResult<Value> {
        self.spawn_child_workflow_raw_placed(
            workflow_name,
            input,
            &crate::shard::ChildPlacement::ParentShard,
        )
        .await
    }

    /// Spawn a child workflow on the shard `placement` selects and await its
    /// terminal result (issue #956).
    ///
    /// Identical to [`spawn_child_workflow_raw`](Self::spawn_child_workflow_raw)
    /// in every respect except where the child's rows live. With the default
    /// [`ChildPlacement::ParentShard`](crate::shard::ChildPlacement::ParentShard)
    /// the two are the same call.
    ///
    /// # Cross-shard semantics
    ///
    /// Say `placement` resolves to a shard other than the parent's. Then the
    /// child is **not** created inside the parent's decision transaction. That
    /// transaction stays shard-local by design. Instead the spawn durably
    /// records a cross-shard outbox row alongside `ChildWorkflowStarted`. The
    /// runtime's cross-shard relay creates the child on the target shard and
    /// later delivers its terminal back. The effects are **at-least-once with
    /// dedupe**. The observable contract for the workflow author is unchanged.
    /// But the child's start and its terminal wake are each one scanner tick
    /// away, not one transaction away.
    ///
    /// # Errors
    ///
    /// Everything [`spawn_child_workflow_raw`](Self::spawn_child_workflow_raw)
    /// returns, plus [`HarvestError::Config`] when a non-default placement is
    /// requested and no [`ShardRouter`](crate::shard::ShardRouter) is installed
    /// or the router rejects the requested pin. Placement never silently falls
    /// back to the parent's shard.
    ///
    /// # Panics
    ///
    /// Panics if the internal replay matcher mutex is poisoned.
    #[allow(clippy::too_many_lines)]
    pub async fn spawn_child_workflow_raw_placed(
        &self,
        workflow_name: &str,
        input: Value,
        placement: &crate::shard::ChildPlacement,
    ) -> HarvestResult<Value> {
        // Advance the placement counter FIRST, on every invocation (live or
        // replay) — see `next_child_placement_seq`. Taken before the matcher runs
        // so an early return from any arm cannot desynchronise it.
        let placement_seq = self.next_child_placement_seq();
        let history_match = self.match_history(|m| m.match_child_workflow(workflow_name, &input));

        match history_match {
            HistoryMatch::Matched { output } => Ok(output),
            HistoryMatch::Failed {
                error,
                attempt: _,
                error_type,
                details,
                non_retryable,
            } => {
                // A pure-untyped legacy child failure (`error_type == "Error"`
                // sentinel, no details, not non-retryable) must surface
                // identically to a direct untyped failure — all typed fields
                // `None`. Any typed signal (a real class, details, or the
                // non-retryable flag — incl. the degenerate
                // `WorkflowFailure::new("Error", ..).non_retryable()`) preserves
                // the typed surface. Mirrors the live child path below (#767).
                let was_typed = error_type != "Error" || details.is_some() || non_retryable;
                Err(HarvestError::WorkflowFailed {
                    // Keep the `child-workflow:` name prefix for log disambiguation.
                    name: format!("child-workflow:{workflow_name}"),
                    reason: error,
                    // `"Error"` is the untyped sentinel. Convert it back to
                    // `None`, so the parent's typed error surface shows a legacy
                    // child failure as untyped, not as a synthetic `"Error"` class.
                    error_type: (error_type != "Error").then_some(error_type),
                    details,
                    non_retryable: was_typed.then_some(non_retryable),
                })
            }
            HistoryMatch::TimedOut { .. }
            | HistoryMatch::ActivityInProgress { .. }
            | HistoryMatch::AwaitingExternalCompletion { .. }
            | HistoryMatch::LocalActivityInProgress { .. }
            | HistoryMatch::ExternalSignalInProgress { .. }
            | HistoryMatch::ExternalSignalFailed { .. }
            | HistoryMatch::ExternalCancelInProgress { .. }
            | HistoryMatch::ExternalCancelFailed { .. }
            | HistoryMatch::ExternalAwaitInProgress { .. }
            | HistoryMatch::ExternalAwaitFailed { .. }
            | HistoryMatch::DetachedChildSpawned { .. } => {
                unreachable!("child workflows do not time out in match_child_workflow")
            }
            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("child workflow mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),
            // The child was already started (its ChildWorkflowStarted event is in
            // history) but its terminal has not arrived yet.  This is the normal
            // state when the parent wakes because one of several parallel children
            // completed while this child is still running.
            //
            // We re-emit the command carrying the *existing* child_id so the
            // worker can re-park the parent without creating a duplicate child
            // execution.
            //
            // Issue #798 (sibling of the local-activity arm): this arm
            // deliberately makes NO inline non-determinism decision. It mirrors
            // the `InProgress` arms of the signal/child race twins (issue
            // #1048). `replay_canary_snapshot` sets `strict_replay` as well as
            // `canary_mode`. So an inline `strict_replay` error here
            // false-reported drift on *any* parent parked on a running child,
            // and blocked promotion. That is one of the most common in-flight
            // shapes the #798 gate samples. Reaching this arm means
            // `match_child_workflow` already verified name+input against the
            // recorded `ChildWorkflowStarted`. A changed child returns
            // `Diverged`, which always errors. So the only thing "wrong" is an
            // absent terminal, and that is the defining property of a
            // non-terminal run.
            //
            // Falling through re-parks (suspends). The executor's end-of-cycle
            // authority then decides. `run_workflow_canary` maps a clean parked
            // cycle to `Suspended` (→ `ReplaySucceeded`). It still fails when
            // `history_has_unconsumed_events()`. `outcome_to_report` maps
            // `Suspended` to `NonDeterminismDetected` for non-canary strict
            // replay. So `verify_dir`'s completed-history fixture check keeps
            // rejecting an incomplete history.
            HistoryMatch::ChildInProgress { child_id } => {
                let (tx, rx) = oneshot::channel();
                self.push_command(WorkflowCommand::StartChildWorkflow {
                    child_id,
                    workflow_name: workflow_name.to_string(),
                    input,
                    result_tx: tx,
                });
                match rx.await {
                    Ok(Ok(output)) => Ok(output),
                    // Live child failure: decode the typed envelope so the parent
                    // observes a typed `HarvestError::WorkflowFailed` (issue #767),
                    // consistent with the replay path above.
                    Ok(Err(error)) => Err(HarvestError::workflow_failed(
                        format!("child-workflow:{workflow_name}"),
                        &error,
                    )),
                    Err(_) => Err(HarvestError::Cancelled(format!(
                        "child workflow '{workflow_name}' cancelled: result channel dropped"
                    ))),
                }
            }
            HistoryMatch::NoMatch => {
                self.check_payload_depth(PayloadKind::ChildWorkflowInput, None, &input)?;
                self.check_strict_replay_no_match(&format!(
                    "ChildWorkflowStarted({workflow_name})"
                ))?;

                // Enforce child-workflow input payload cap before scheduling.
                // ChildWorkflowStarted is written to the parent's history via
                // append_single_event (plain), so the offload bypass must NOT apply here.
                // Issue #1984: a scope that replays its cancel holds this
                // dispatch. The cap applied when the cancelling cycle made it.
                let observed = serde_json::to_string(&input).map_or(0, |s| s.len() as u64);
                if self.payload_max_workflow_input > 0
                    && observed > self.payload_max_workflow_input
                    && !self.replays_a_scope_cancel()
                {
                    return Err(HarvestError::PayloadTooLarge {
                        kind: PayloadKind::ChildWorkflowInput,
                        observed_bytes: observed,
                        cap_bytes: self.payload_max_workflow_input,
                        workflow_type: self.workflow_name.clone(),
                        activity_name: None,
                    });
                }

                // Inherit the parent's shard, so data residency is transitive
                // across the workflow tree (issue #697 AC4). The caller can opt
                // this spawn out via `placement` (issue #956). Either way the
                // encoded shard makes every later id-based lookup route to the
                // child's database in O(1), with no directory.
                // Resolved BEFORE the command is pushed so a rejected placement
                // fails the spawn with nothing recorded.
                let child_id = self.mint_child_id(placement, workflow_name, placement_seq)?;
                let (tx, rx) = oneshot::channel();
                self.push_command(WorkflowCommand::StartChildWorkflow {
                    child_id,
                    workflow_name: workflow_name.to_string(),
                    input,
                    result_tx: tx,
                });

                match rx.await {
                    Ok(Ok(output)) => Ok(output),
                    // Live child failure: decode the typed envelope so the parent
                    // observes a typed `HarvestError::WorkflowFailed` (issue #767),
                    // consistent with the replay path above.
                    Ok(Err(error)) => Err(HarvestError::workflow_failed(
                        format!("child-workflow:{workflow_name}"),
                        &error,
                    )),
                    Err(_) => Err(HarvestError::Cancelled(format!(
                        "child workflow '{workflow_name}' cancelled: result channel dropped"
                    ))),
                }
            }
        }
    }

    // ── Detached child workflow ───────────────────────────────────────────────

    /// Spawn a child workflow in **detached** mode and return its [`ExecutionId`]
    /// immediately.
    ///
    /// Unlike [`spawn_child_workflow_raw`](Self::spawn_child_workflow_raw), the
    /// parent **does not suspend** awaiting the child's terminal result. The
    /// child runs independently. The parent eventually reaches a terminal
    /// state: Completed, Failed, Cancelled, Terminated, or execution-timeout.
    /// The executor then applies `parent_close_policy` to any still-running
    /// children spawned via this method.
    ///
    /// # Parent-close policy semantics
    ///
    /// | Policy | Effect when parent closes |
    /// |---|---|
    /// | `Abandon` | Child continues running — no cascade |
    /// | `RequestCancel` | Executor cancels the child; child observes `ctx.is_cancelled()` |
    /// | `Terminate` | Executor force-fails the child with `"ParentClosed"` error |
    ///
    /// The default policy is `RequestCancel`. Use `Abandon` for "fire-and-forget"
    /// fan-out and long-lived monitor patterns.
    ///
    /// # Shard placement
    ///
    /// The child is placed on the **same shard** as the parent. To place a
    /// detached child elsewhere, use
    /// [`spawn_child_workflow_detached_raw_placed`](Self::spawn_child_workflow_detached_raw_placed)
    /// with an explicit [`ChildPlacement`](crate::shard::ChildPlacement)
    /// (issue #956); the `ParentClosePolicy` cascade reaches a cross-shard
    /// child too.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::PayloadTooLarge`] when the serialised `input`
    /// exceeds the configured workflow-input cap.
    /// Returns [`HarvestError::NonDeterministic`] in strict-replay mode when
    /// history does not contain a matching `ChildWorkflowSpawnedDetached` event.
    ///
    /// # Panics
    ///
    /// Panics if the internal replay matcher mutex is poisoned.
    pub fn spawn_child_workflow_detached_raw(
        &self,
        workflow_name: &str,
        input: Value,
        parent_close_policy: crate::types::ParentClosePolicy,
    ) -> HarvestResult<ExecutionId> {
        self.spawn_child_workflow_detached_raw_placed(
            workflow_name,
            input,
            parent_close_policy,
            &crate::shard::ChildPlacement::ParentShard,
        )
    }

    /// Spawn a **detached** child workflow on the shard `placement` selects
    /// (issue #956).
    ///
    /// Identical to
    /// [`spawn_child_workflow_detached_raw`](Self::spawn_child_workflow_detached_raw)
    /// except for where the child's rows live; the default placement makes the
    /// two the same call.
    ///
    /// The `ParentClosePolicy` cascade reaches a cross-shard detached child too.
    /// The cross-shard relay observes the parent's close. It applies
    /// `RequestCancel`/`Terminate` on the target shard with the same
    /// at-least-once + idempotent-delivery semantics as the external
    /// signal/cancel outboxes. That hop is not inside the parent's terminal
    /// transaction. So the cascade lands one scanner tick after the parent
    /// seals, not atomically with it.
    ///
    /// # Errors
    ///
    /// Everything
    /// [`spawn_child_workflow_detached_raw`](Self::spawn_child_workflow_detached_raw)
    /// returns, plus [`HarvestError::Config`] when a non-default placement
    /// cannot be resolved. Never falls back to the parent's shard.
    ///
    /// # Panics
    ///
    /// Panics if the internal replay matcher mutex is poisoned.
    pub fn spawn_child_workflow_detached_raw_placed(
        &self,
        workflow_name: &str,
        input: Value,
        parent_close_policy: crate::types::ParentClosePolicy,
        placement: &crate::shard::ChildPlacement,
    ) -> HarvestResult<ExecutionId> {
        // Issue #1984: a scope cancel withdraws the spawn, but the body has
        // the minted id. Replay mints another one, so code after the scope
        // would see a different child.
        self.reject_in_cancellable_scope("ctx.spawn_child_workflow_detached")?;
        // Advance on every invocation, before the matcher — see
        // `next_child_placement_seq`.
        let placement_seq = self.next_child_placement_seq();
        let history_match = self.match_history(|m| {
            m.match_detached_child_spawn(workflow_name, &input, parent_close_policy)
        });

        match history_match {
            HistoryMatch::DetachedChildSpawned { child_id } => {
                // Replaying: return the recorded child ID.
                Ok(child_id)
            }
            HistoryMatch::NoMatch => {
                self.check_payload_depth(PayloadKind::ChildWorkflowInput, None, &input)?;
                self.check_strict_replay_no_match(&format!(
                    "ChildWorkflowSpawnedDetached({workflow_name})"
                ))?;

                // Enforce child-workflow input payload cap before scheduling.
                // ChildWorkflowSpawnedDetached is written via pre_suspension_events_from_commands
                // using plain store::append_events (no offloader), so the offload bypass must
                // NOT apply here even when a PayloadStore is configured.
                let observed = serde_json::to_string(&input).map_or(0, |s| s.len() as u64);
                if self.payload_max_workflow_input > 0 && observed > self.payload_max_workflow_input
                {
                    return Err(HarvestError::PayloadTooLarge {
                        kind: PayloadKind::ChildWorkflowInput,
                        observed_bytes: observed,
                        cap_bytes: self.payload_max_workflow_input,
                        workflow_type: self.workflow_name.clone(),
                        activity_name: None,
                    });
                }

                let child_id = self.mint_child_id(placement, workflow_name, placement_seq)?;
                self.push_command(WorkflowCommand::SpawnDetachedChildWorkflow {
                    child_id,
                    workflow_name: workflow_name.to_string(),
                    input,
                    parent_close_policy,
                });
                Ok(child_id)
            }
            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("detached child workflow mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),
            _ => unreachable!(
                "match_detached_child_spawn only returns DetachedChildSpawned, NoMatch, or Diverged"
            ),
        }
    }

    /// Typed wrapper around
    /// [`spawn_child_workflow_detached_raw`](Self::spawn_child_workflow_detached_raw).
    ///
    /// Serializes the input using `serde_json` and returns the child
    /// [`ExecutionId`] immediately. The parent does **not** suspend.
    ///
    /// See [`spawn_child_workflow_detached_raw`](Self::spawn_child_workflow_detached_raw)
    /// for the full contract and policy semantics.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `input` cannot be serialized.
    /// Propagates all errors from
    /// [`spawn_child_workflow_detached_raw`](Self::spawn_child_workflow_detached_raw).
    pub fn spawn_child_workflow_detached<I>(
        &self,
        info: &crate::info::WorkflowInfo,
        input: I,
        parent_close_policy: crate::types::ParentClosePolicy,
    ) -> HarvestResult<ExecutionId>
    where
        I: serde::Serialize,
    {
        self.spawn_child_workflow_detached_placed(
            info,
            input,
            parent_close_policy,
            &crate::shard::ChildPlacement::ParentShard,
        )
    }

    /// Typed wrapper around
    /// [`spawn_child_workflow_detached_raw_placed`](Self::spawn_child_workflow_detached_raw_placed)
    /// (issue #956).
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `input` cannot be serialized.
    /// Propagates all errors from
    /// [`spawn_child_workflow_detached_raw_placed`](Self::spawn_child_workflow_detached_raw_placed).
    pub fn spawn_child_workflow_detached_placed<I>(
        &self,
        info: &crate::info::WorkflowInfo,
        input: I,
        parent_close_policy: crate::types::ParentClosePolicy,
        placement: &crate::shard::ChildPlacement,
    ) -> HarvestResult<ExecutionId>
    where
        I: serde::Serialize,
    {
        // Issue #1984: reject before the input serializes. A scope cancel
        // replays this call, and a rejected spawn must not run a serializer.
        self.reject_in_cancellable_scope("ctx.spawn_child_workflow_detached")?;
        let json_input = serde_json::to_value(input).map_err(HarvestError::Serialization)?;
        self.spawn_child_workflow_detached_raw_placed(
            info.name,
            json_input,
            parent_close_policy,
            placement,
        )
    }

    /// Spawn a child workflow and await its result using a [`WorkflowInfo`].
    ///
    /// This is the typed alternative to
    /// [`spawn_child_workflow_raw`](Self::spawn_child_workflow_raw).
    ///
    /// ```rust,ignore
    /// // Given: #[workflow] async fn child_job(ctx: &WorkflowContext, id: u64) -> Result<String, String>
    /// let result: String = ctx.spawn_child_workflow(&child_job_info(), id).await?;
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `input` cannot be serialized.
    /// Propagates all errors from
    /// [`spawn_child_workflow_raw`](Self::spawn_child_workflow_raw).
    pub async fn spawn_child_workflow<I, O>(
        &self,
        info: &crate::info::WorkflowInfo,
        input: I,
    ) -> HarvestResult<O>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        self.spawn_child_workflow_placed(info, input, &crate::shard::ChildPlacement::ParentShard)
            .await
    }

    /// Typed wrapper around
    /// [`spawn_child_workflow_raw_placed`](Self::spawn_child_workflow_raw_placed)
    /// (issue #956).
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `input` cannot be serialized
    /// or the child output cannot be deserialized. Propagates all errors from
    /// [`spawn_child_workflow_raw_placed`](Self::spawn_child_workflow_raw_placed).
    pub async fn spawn_child_workflow_placed<I, O>(
        &self,
        info: &crate::info::WorkflowInfo,
        input: I,
        placement: &crate::shard::ChildPlacement,
    ) -> HarvestResult<O>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        let json_input = serde_json::to_value(input)?;
        let raw = self
            .spawn_child_workflow_raw_placed(info.name, json_input, placement)
            .await?;
        Ok(serde_json::from_value(raw)?)
    }

    /// Spawn a child workflow and await its result with a deadline (issue #779).
    ///
    /// Resolves to `Ok(Some(output))` when the child completes before the
    /// deadline. Resolves to `Ok(None)` when the deadline fires first. The
    /// still-running child is then durably request-cancelled, so it never leaks.
    /// A child that *fails* before the deadline surfaces as a typed
    /// [`HarvestError::WorkflowFailed`] carrying the child's
    /// `error_type`/`details`/`non_retryable` (issue #767 parity with
    /// [`spawn_child_workflow_raw`](Self::spawn_child_workflow_raw)).
    ///
    /// # Determinism contract
    ///
    /// The race composes the existing
    /// `ChildWorkflowStarted`/`ChildWorkflowCompleted`/`ChildWorkflowFailed` and
    /// `TimerStarted`/`TimerFired` events — **no new event variant, no
    /// migration**. The winner is decided by **recorded history order**.
    /// Whichever of the child terminal or `TimerFired` appears first wins on
    /// every replay, whatever the wall-clock timing on the replaying worker.
    ///
    /// The child spawn and the deadline timer are armed together in a
    /// **single** mixed suspension batch. So the timer is always ticking, even
    /// if the child hangs. Like
    /// [`spawn_child_workflow_raw`](Self::spawn_child_workflow_raw) and
    /// [`wait_for_signal_timeout`](Self::wait_for_signal_timeout), this call
    /// cannot share a suspension batch with a *new* activity/child-workflow
    /// command. This call spawns the child, and no other command may ride
    /// the same batch.
    ///
    /// # Known limitation — panic before the deadline-cancel is persisted
    ///
    /// On the `Ok(None)` (deadline-won) branch, a `CancelRaceLosers`
    /// bookkeeping command request-cancels the still-running child. It is
    /// durably applied when that decision cycle's commands persist. So the
    /// "never leaks" guarantee holds for every *normal* resolution, including
    /// the common `None => Ok(fallback)` shape. It does **not** hold when the
    /// workflow function **panics** after this branch. The issue #782
    /// panic-containment contract deliberately discards a panicked cycle's
    /// entire command buffer as untrustworthy. It does so on both the retry
    /// and the terminal path. Say a panic recurs until the panic-retry budget
    /// is exhausted. That seals the parent `FAILED`, and the over-deadline
    /// child is never request-cancelled. The parent-close cascade does not
    /// reach an awaited child either. This is the
    /// same broad, pre-existing class as the child/activity fan-out
    /// "panicking/failing cycle drops its pending commands" limitation. It is
    /// not child-timeout-specific and is out of scope for a local fix.
    ///
    /// Similarly, the parent can hit its event-history hard cap on the same
    /// cycle that the deadline branch resolves. The hard-cap seal
    /// (`fail_workflow_for_history_cap`) then bypasses the pending-command
    /// persist path and drops the deadline `CancelRaceLosers` cleanup. The
    /// over-deadline child stays un-cancelled, and its `__child_timeout:`
    /// timer row stays un-deleted. That is the same
    /// terminal-seal-drops-pending-commands class as the panic case above and
    /// the #601 fan-out limitation. It is only reachable on a run already
    /// being force-killed at the hard cap.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::WorkflowFailed`] if the child fails before the
    ///   deadline.
    /// - [`HarvestError::PayloadTooLarge`] if the child input exceeds the
    ///   configured cap.
    /// - [`HarvestError::NonDeterministic`] on replay divergence.
    /// - [`HarvestError::Cancelled`] if both the child and timer result
    ///   channels are dropped (mirrors `wait_for_signal_timeout`).
    ///
    /// # Panics
    ///
    /// Panics if the internal `child_timeout_seq` mutex is poisoned.
    pub async fn spawn_child_workflow_timeout(
        &self,
        workflow_name: &str,
        input: Value,
        timeout: std::time::Duration,
    ) -> HarvestResult<Option<Value>> {
        self.spawn_child_workflow_timeout_placed(
            workflow_name,
            input,
            timeout,
            &crate::shard::ChildPlacement::ParentShard,
        )
        .await
    }

    /// Spawn a child on the shard `placement` selects and await its result with
    /// a deadline (issue #956, extending #779).
    ///
    /// Identical to
    /// [`spawn_child_workflow_timeout`](Self::spawn_child_workflow_timeout)
    /// except for where the child's rows live. The deadline timer is a
    /// **parent-side** durable timer, so it is unaffected by placement and still
    /// arms in the same suspension batch as the child.
    ///
    /// # Errors
    ///
    /// Everything
    /// [`spawn_child_workflow_timeout`](Self::spawn_child_workflow_timeout)
    /// returns, plus [`HarvestError::Config`] when a non-default placement
    /// cannot be resolved.
    ///
    /// # Panics
    ///
    /// Panics if the internal `child_timeout_seq` mutex is poisoned.
    #[allow(clippy::too_many_lines)]
    #[allow(clippy::single_match_else)]
    pub async fn spawn_child_workflow_timeout_placed(
        &self,
        workflow_name: &str,
        input: Value,
        timeout: std::time::Duration,
        placement: &crate::shard::ChildPlacement,
    ) -> HarvestResult<Option<Value>> {
        use crate::replay::ChildOrTimerMatch;

        // Advance on every invocation, before any matching — see
        // `next_child_placement_seq`.
        let placement_seq = self.next_child_placement_seq();

        // Deterministic timer ID. The counter increments on every call, live
        // and replay alike. So the Nth race in workflow code always carries the
        // same ID as the Nth recorded race timer. Distinct from the signal-timeout
        // counter and prefix so the two race families never collide.
        let seq = {
            let mut seq = self
                .child_timeout_seq
                .lock()
                .expect("child_timeout_seq lock poisoned");
            *seq += 1;
            *seq
        };
        let timer_id = format!("{CHILD_TIMEOUT_TIMER_PREFIX}{seq}:{workflow_name}");
        // Round up so a sub-second timeout still arms a durable timer.
        let duration_secs = timeout
            .as_secs()
            .saturating_add(u64::from(timeout.subsec_nanos() > 0));

        // Enforce the child-workflow input payload cap on a FRESH dispatch
        // BEFORE the history matcher runs (issue #779). A live over-cap call
        // never dispatches the child, so it records no child/timer events. On
        // replay of that history, `match_child_or_timer` would otherwise find
        // the next real event at the cursor: `WorkflowFailed`, or a
        // caught-and-continued activity. It would then report a spurious
        // non-determinism and not reproduce the same `PayloadTooLarge`.
        // Running the pure input-size check first makes a cap-failure history
        // replay deterministically. Gated to a fresh dispatch via a read-only
        // peek (mirroring the fan-out's `peek_fan_out_count`). So an
        // already-recorded child, under-cap at record time, is never
        // re-judged against a possibly-changed cap. For every under-cap input
        // this is byte-identical to the prior behavior (the cap check is a
        // no-op and the matcher proceeds exactly as before). The peek is
        // fingerprinted by this call's `timer_id` (`__child_timeout:{seq}:{name}`,
        // seq burned per call). A caught over-cap call records nothing. The
        // fingerprint stops it from taking credit for the NEXT call's
        // `ChildWorkflowStarted`. That next call would then skip its cap
        // re-check and diverge (issue #779). Scope:
        // the cap decision depends on the live `payload_max_workflow_input`. So
        // replay-consistency holds when the cap is stable (the normal case).
        // This does not claim replay-safety across a cap change. See the
        // fan-out `validate_child_payload_caps` note.
        let fresh_dispatch = !self.match_history(|m| m.peek_child_start_at_cursor(&timer_id));
        // Issue #1984: a scope that replays its cancel holds this dispatch.
        // The cap applied when the cancelling cycle made it.
        if fresh_dispatch && !self.replays_a_scope_cancel() {
            self.check_payload_depth(PayloadKind::ChildWorkflowInput, None, &input)?;
            let observed = serde_json::to_string(&input).map_or(0, |s| s.len() as u64);
            if self.payload_max_workflow_input > 0 && observed > self.payload_max_workflow_input {
                return Err(HarvestError::PayloadTooLarge {
                    kind: PayloadKind::ChildWorkflowInput,
                    observed_bytes: observed,
                    cap_bytes: self.payload_max_workflow_input,
                    workflow_type: self.workflow_name.clone(),
                    activity_name: None,
                });
            }
        }

        let history_match = self.match_history(|m| {
            m.match_child_or_timer(workflow_name, &input, &timer_id, Some(duration_secs))
        });

        match history_match {
            // Child wins. Proactively tear down the still-armed deadline timer:
            // `CancelRaceLosers` durably deletes the `__child_timeout:{seq}` row
            // via `queue::delete_pending_timer`, mirroring `ctx.race()`'s
            // `race_timer_signal_impl` signal-won branch. An unfired
            // `harvest_timers` row (`fired = false`) would otherwise pin the
            // terminal parent forever, because
            // `retention::has_inflight_dependencies` blocks retention on any
            // such row. It could also surface a stray `TimerFired` on a later
            // wake. The delete appends NO event. So a push on every replay
            // cycle, not just the first, is strict-replay-safe. This
            // bookkeeping-only command has no marker to gate on.
            ChildOrTimerMatch::ChildCompleted { output } => {
                self.push_command(WorkflowCommand::CancelRaceLosers {
                    reason: LoserCancelReason::RaceLoser,
                    activities: Vec::new(),
                    children: Vec::new(),
                    timers: vec![TimerId::new(&timer_id)],
                });
                Ok(Some(output))
            }
            ChildOrTimerMatch::ChildFailed {
                error,
                error_type,
                details,
                non_retryable,
            } => {
                // Child wins — tear down the deadline timer (see the
                // `ChildCompleted` branch above for the retention rationale).
                self.push_command(WorkflowCommand::CancelRaceLosers {
                    reason: LoserCancelReason::RaceLoser,
                    activities: Vec::new(),
                    children: Vec::new(),
                    timers: vec![TimerId::new(&timer_id)],
                });
                // Mirror the typed decode of `spawn_child_workflow_raw`'s replay
                // path (issue #767). The `"Error"` sentinel maps back to `None`
                // typed fields, so a legacy child failure surfaces as untyped.
                let was_typed = error_type != "Error" || details.is_some() || non_retryable;
                Err(HarvestError::WorkflowFailed {
                    name: format!("child-workflow:{workflow_name}"),
                    reason: error,
                    error_type: (error_type != "Error").then_some(error_type),
                    details,
                    non_retryable: was_typed.then_some(non_retryable),
                })
            }
            ChildOrTimerMatch::TimerFired {
                child_id,
                child_already_terminal,
            } => {
                // Deadline won. On the one live cycle the child is still
                // running, and its loser terminal is not yet recorded. Durably
                // request-cancel it. Every future replay then resolves that
                // branch to a terminal and does not loop on `ChildInProgress`.
                // When the loser terminal is already recorded
                // (`child_already_terminal`), suppress the re-push, so strict
                // replay sees no spurious bookkeeping command.
                if !child_already_terminal {
                    self.push_command(WorkflowCommand::CancelRaceLosers {
                        reason: LoserCancelReason::RaceLoser,
                        activities: Vec::new(),
                        children: vec![child_id],
                        timers: Vec::new(),
                    });
                }
                // Advance the virtual clock (same coupling as timer()).
                #[cfg(any(test, feature = "testing"))]
                self.advance_timer_clock(duration_secs);
                Ok(None)
            }
            ChildOrTimerMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("child-or-timeout mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),
            outcome @ (ChildOrTimerMatch::NoMatch | ChildOrTimerMatch::InProgress { .. }) => {
                let recorded_child_id = match outcome {
                    ChildOrTimerMatch::InProgress { child_id } => {
                        // A running workflow parked on this race replays to
                        // `InProgress` at the recorded-history frontier. The
                        // in-flight non-determinism decision is deliberately NOT
                        // made inline here (issue #1048). `match_child_or_timer`
                        // intentionally rewinds the matcher cursor to a
                        // concurrent bookkeeping sibling's still-unconsumed
                        // event. That sibling's own matcher can then consume it
                        // next. An inline `has_non_lifecycle_unconsumed` check
                        // would read that transient rewound cursor. It would
                        // fire a poll-order-dependent false positive. An example
                        // is a healthy parked race joined with an allowlisted
                        // bookkeeping sibling, e.g.
                        // `tokio::join!(spawn_child_workflow_timeout(...),
                        // async { ctx.side_effect(...) })`. Instead fall through
                        // to re-park (which suspends). The executor's
                        // end-of-cycle authority then decides. That is
                        // `history_has_unconsumed_events`, run once AFTER the
                        // whole `tokio::join!` is polled and every sibling
                        // matcher has consumed its rewound event. A clean parked
                        // race → `Suspended` (ReplaySucceeded under canary). A
                        // genuine leftover event → non-determinism. A genuine
                        // mid-history divergence never reaches this arm. It
                        // returns `Diverged`, which always errors. The report
                        // layer unconditionally maps a non-canary strict
                        // `Suspended` to non-determinism. So a genuinely-parked
                        // race under strict replay still errors.
                        Some(child_id)
                    }
                    _ => {
                        self.check_strict_replay_no_match(&format!(
                            "ChildOrTimer({workflow_name}, {timer_id})"
                        ))?;
                        None
                    }
                };

                // The top of this method already enforced the child-workflow
                // input payload cap, gated to a fresh dispatch via the
                // read-only `peek_child_start_at_cursor`. A NoMatch here has
                // already passed it. A re-park (InProgress) reuses the
                // already-recorded input. So no cap re-check is needed here.

                // First live run (NoMatch) or re-park after a spurious wake
                // (InProgress). Spawn the child and arm the deadline timer in a
                // SINGLE mixed batch, then park on both. The worker dedupes the
                // child row by `child_id` and the timer row by `timer_id`, so
                // re-emitting on a re-park is safe.
                //
                // Mint the fresh child id with the PARENT's shard (issue #779),
                // exactly as `spawn_child_workflow_detached_raw` does. The child
                // row goes into the parent's shard database:
                // `persist_child_timeout_race` uses the parent's `conn` and
                // stamps the parent `shard_id`. So its `ExecutionId` must
                // encode that shard. Otherwise a later shard-aware lookup by
                // `child_id.shard()` would route to the wrong database on a
                // non-default-shard parent. An unencoded sentinel maps to the
                // default shard. On replay the recorded id is reused verbatim
                // (`recorded_child_id`). So pre-fix in-flight children keep
                // their unencoded ids and replay unchanged.
                let child_id = match recorded_child_id {
                    Some(id) => id,
                    // Fresh dispatch: resolve placement (issue #956). The
                    // default keeps the pre-#956 `new_for_shard(parent)` mint.
                    None => self.mint_child_id(placement, workflow_name, placement_seq)?,
                };
                let (child_tx, child_rx) = oneshot::channel();
                let (timer_tx, timer_rx) = oneshot::channel();
                self.push_command(WorkflowCommand::StartChildWorkflow {
                    child_id,
                    workflow_name: workflow_name.to_string(),
                    input,
                    result_tx: child_tx,
                });
                self.push_command(WorkflowCommand::StartTimer {
                    timer_id: TimerId::new(&timer_id),
                    duration_secs,
                    result_tx: timer_tx,
                });

                ChildOrTimerRaceFut {
                    workflow_name: workflow_name.to_string(),
                    child_rx,
                    timer_rx,
                    child_gone: false,
                    timer_gone: false,
                }
                .await
            }
        }
    }

    /// Spawn a child workflow and await its result with a deadline, deserializing
    /// the winning output into `O` (issue #779).
    ///
    /// The typed alternative to
    /// [`spawn_child_workflow_timeout`](Self::spawn_child_workflow_timeout).
    /// Resolves to `Ok(Some(output))` when the child completes before the
    /// deadline and `Ok(None)` when the deadline fires first.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if the input cannot be serialized
    /// or the child output cannot be deserialized. Propagates all errors from
    /// [`spawn_child_workflow_timeout`](Self::spawn_child_workflow_timeout).
    pub async fn execute_child_workflow_timeout<O>(
        &self,
        info: &crate::info::WorkflowInfo,
        input: impl serde::Serialize,
        timeout: std::time::Duration,
    ) -> HarvestResult<Option<O>>
    where
        O: serde::de::DeserializeOwned,
    {
        self.execute_child_workflow_timeout_placed(
            info,
            input,
            timeout,
            &crate::shard::ChildPlacement::ParentShard,
        )
        .await
    }

    /// Typed wrapper around
    /// [`spawn_child_workflow_timeout_placed`](Self::spawn_child_workflow_timeout_placed)
    /// (issue #956).
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if the input cannot be serialized
    /// or the child output cannot be deserialized. Propagates all errors from
    /// [`spawn_child_workflow_timeout_placed`](Self::spawn_child_workflow_timeout_placed).
    pub async fn execute_child_workflow_timeout_placed<O>(
        &self,
        info: &crate::info::WorkflowInfo,
        input: impl serde::Serialize,
        timeout: std::time::Duration,
        placement: &crate::shard::ChildPlacement,
    ) -> HarvestResult<Option<O>>
    where
        O: serde::de::DeserializeOwned,
    {
        let json_input = serde_json::to_value(input)?;
        match self
            .spawn_child_workflow_timeout_placed(info.name, json_input, timeout, placement)
            .await?
        {
            Some(raw) => Ok(Some(serde_json::from_value(raw)?)),
            None => Ok(None),
        }
    }
}
