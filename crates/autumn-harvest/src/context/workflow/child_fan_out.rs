//! Child workflow fan-out.

use crate::context::WorkflowContext;
use crate::error::{HarvestError, HarvestResult, PayloadKind};
use serde_json::Value;

impl WorkflowContext {
    // ── Fan-out / parallel child workflows (issue #601) ──────────────────

    /// Validate every child's serialized input against the payload cap
    /// *before any child is dispatched*, on a fresh (first-time) fan-out
    /// dispatch only.
    ///
    /// `spawn_child_workflow_raw` checks the cap per child, lazily, inside its
    /// `NoMatch` branch. Without this pre-check, earlier children could push
    /// their `StartChildWorkflow` command and suspend. A later, oversized
    /// child would then abort the whole `try_join_all` with `PayloadTooLarge`.
    /// Checking every input up front makes the dispatch all-or-nothing.
    ///
    /// Called with the result of
    /// [`peek_fan_out_count`](Self::peek_fan_out_count). On a validation
    /// failure the caller must **not** call
    /// [`record_fan_out_marker`](Self::record_fan_out_marker). So a fresh
    /// dispatch that fails the cap check never persists a `fan_out:{n}`
    /// marker with no `ChildWorkflowStarted` events. A later replay then
    /// re-derives the same failure from scratch. It does not diverge against
    /// a marker that promised children which were never recorded.
    ///
    /// Run only when `fresh_dispatch` is `true`. A replayed fan-out group's
    /// children match already-recorded history. They must never re-derive a
    /// verdict from the *current* `payload_max_workflow_input`, which may
    /// have changed since the original run.
    fn validate_child_payload_caps(
        &self,
        fresh_dispatch: bool,
        children: &[(String, Value)],
    ) -> HarvestResult<()> {
        // Issue #1984: a scope that replays its cancel holds these dispatches.
        // The cap applied when the cancelling cycle made them.
        if fresh_dispatch && !self.replays_a_scope_cancel() {
            for (_, input) in children {
                self.check_payload_depth(PayloadKind::ChildWorkflowInput, None, input)?;
            }
        }
        if !fresh_dispatch || self.payload_max_workflow_input == 0 || self.replays_a_scope_cancel()
        {
            return Ok(());
        }
        for (_, input) in children {
            let observed = serde_json::to_string(input).map_or(0, |s| s.len() as u64);
            if observed > self.payload_max_workflow_input {
                return Err(HarvestError::PayloadTooLarge {
                    kind: PayloadKind::ChildWorkflowInput,
                    observed_bytes: observed,
                    cap_bytes: self.payload_max_workflow_input,
                    workflow_type: self.workflow_name.clone(),
                    activity_name: None,
                });
            }
        }
        Ok(())
    }

    /// Spawn N child workflows **in parallel** (fail-fast variant).
    ///
    /// Dispatches every `(workflow_name, input)` pair concurrently. All N
    /// children are scheduled before any is awaited, each with its own
    /// `ExecutionId` on the parent's shard. Returns a `Vec` of outputs in the
    /// **same order as the input slice**, regardless of completion order.
    /// Returns on the **first** child failure. Sibling children still complete
    /// and are recorded in history. The workflow function receives only the
    /// first error.
    ///
    /// # Replay safety
    ///
    /// A `MarkerRecorded { name: "fan_out:{n}", details: <count> }` event is
    /// appended immediately before the child events on the first live run —
    /// the identical marker mechanism used by
    /// [`execute_activity_fan_out_raw`](Self::execute_activity_fan_out_raw).
    /// Both share one sequence counter, so `fan_out:{n}` numbering stays
    /// deterministic when activity and child fan-outs are mixed in one
    /// workflow. Replay verifies the count. If the input collection grew or
    /// shrank since the original run, [`HarvestError::NonDeterministic`] is
    /// returned before any child is spawned.
    ///
    /// Derive the input collection **only** from already-recorded state:
    /// workflow input, prior activity outputs, signals. Never use
    /// non-deterministic sources such as the system clock or a random number.
    ///
    /// # Cancellation
    ///
    /// Checks `is_cancelled()` before dispatching. Returns
    /// [`HarvestError::Cancelled`] immediately when the workflow has been
    /// cancelled. Fanned-out children are **awaited**, not detached. So
    /// cancelling the parent after dispatch does **not** propagate to
    /// in-flight children. `ParentClosePolicy` (issue #347) applies to
    /// detached children only. An awaited child, from a fan-out or a plain
    /// `spawn_child_workflow_raw` call, can outlive a cancelled or
    /// terminated parent. Use
    /// [`spawn_child_workflow_detached_raw`](Self::spawn_child_workflow_detached_raw)
    /// with an explicit `ParentClosePolicy` if children must be torn down
    /// when the parent closes.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NonDeterministic`] if `children.len()` differs
    ///   from the count recorded in history.
    /// - [`HarvestError::Cancelled`] if the workflow was cancelled.
    /// - [`HarvestError::WorkflowFailed`] on the first failure in the group.
    ///   Its name is `child-workflow:{name}`, and it carries the child's
    ///   `error_type`/`details`/`non_retryable` (issue #767).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn spawn_child_workflow_fan_out_raw(
        &self,
        children: Vec<(String, Value)>,
    ) -> HarvestResult<Vec<Value>> {
        self.spawn_child_workflow_fan_out_raw_placed(
            children,
            &crate::shard::ChildPlacement::ParentShard,
        )
        .await
    }

    /// Spawn N child workflows in parallel, placing each one per `placement`
    /// (issue #956) — fail-fast variant.
    ///
    /// With [`ChildPlacement::Distributed`](crate::shard::ChildPlacement::Distributed),
    /// a large fan-out's children rendezvous-spread across `writable_shards`.
    /// The parent's database then does not hold every child's event log,
    /// task-queue row, timer and signal.
    ///
    /// Each child gets its own deterministic placement key. So the spread is
    /// uniform, *and* a decision cycle retried after a crash re-derives the
    /// identical placement for every slot.
    ///
    /// # Errors
    ///
    /// Everything
    /// [`spawn_child_workflow_fan_out_raw`](Self::spawn_child_workflow_fan_out_raw)
    /// returns, plus [`HarvestError::Config`] when a non-default placement
    /// cannot be resolved. A placement-configuration failure (no router,
    /// rejected pin) is raised before any child in the group is dispatched.
    /// So a misconfigured fan-out never half-dispatches.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn spawn_child_workflow_fan_out_raw_placed(
        &self,
        children: Vec<(String, Value)>,
        placement: &crate::shard::ChildPlacement,
    ) -> HarvestResult<Vec<Value>> {
        self.check_cancellation()?;
        let seq = self.next_fan_out_seq();
        let count = children.len();
        let fresh_dispatch = self.peek_fan_out_count(seq, count)?;
        self.validate_child_payload_caps(fresh_dispatch, &children)?;
        if fresh_dispatch {
            // Fresh dispatch only, and still before the marker — see
            // `preflight_placement` for both halves of that ordering.
            if let Some((name, _)) = children.first() {
                self.preflight_placement(placement, name)?;
            }
            self.record_fan_out_marker(seq, count);
        }

        if children.is_empty() {
            return Ok(Vec::new());
        }

        let futures: Vec<_> = children
            .into_iter()
            .map(|(workflow_name, input)| async move {
                self.spawn_child_workflow_raw_placed(&workflow_name, input, placement)
                    .await
            })
            .collect();

        futures::future::try_join_all(futures).await
    }

    /// Spawn N child workflows **in parallel** (collect-all variant).
    ///
    /// Dispatches every `(workflow_name, input)` pair concurrently and
    /// returns a `Vec<Result<Value, String>>` in the **same order as the
    /// input slice**. Unlike
    /// [`spawn_child_workflow_fan_out_raw`](Self::spawn_child_workflow_fan_out_raw),
    /// **all** children run to completion regardless of failures. The returned
    /// `Err` variants capture per-slot errors, and the fan-out does not abort
    /// early.
    ///
    /// # Replay safety
    ///
    /// Same count-marker semantics as the fail-fast variant.
    ///
    /// # Cancellation
    ///
    /// Checks `is_cancelled()` before dispatching. Returns
    /// `Err(HarvestError::Cancelled)` immediately when the workflow has been
    /// cancelled.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NonDeterministic`] if `children.len()` differs
    ///   from the count recorded in history.
    /// - [`HarvestError::Cancelled`] if the workflow was cancelled.
    ///
    /// Individual per-slot child failures are returned as `Err(String)`
    /// inside the `Vec`; the outer `Result` only fails for engine-level
    /// errors (non-determinism, cancellation).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn spawn_child_workflow_fan_out_collect_raw(
        &self,
        children: Vec<(String, Value)>,
    ) -> HarvestResult<Vec<Result<Value, String>>> {
        self.spawn_child_workflow_fan_out_collect_raw_placed(
            children,
            &crate::shard::ChildPlacement::ParentShard,
        )
        .await
    }

    /// Spawn N child workflows in parallel, placing each one per `placement`
    /// (issue #956) — collect-all variant.
    ///
    /// Same placement semantics as
    /// [`spawn_child_workflow_fan_out_raw_placed`](Self::spawn_child_workflow_fan_out_raw_placed);
    /// same per-slot failure capture as
    /// [`spawn_child_workflow_fan_out_collect_raw`](Self::spawn_child_workflow_fan_out_collect_raw).
    ///
    /// # Errors
    ///
    /// Everything
    /// [`spawn_child_workflow_fan_out_collect_raw`](Self::spawn_child_workflow_fan_out_collect_raw)
    /// returns, plus [`HarvestError::Config`] when a non-default placement
    /// cannot be resolved. A placement-configuration failure is an engine-level
    /// error (the outer `Result`), never a per-slot `Err(String)`: it means the
    /// deployment is misconfigured, not that one child failed.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn spawn_child_workflow_fan_out_collect_raw_placed(
        &self,
        children: Vec<(String, Value)>,
        placement: &crate::shard::ChildPlacement,
    ) -> HarvestResult<Vec<Result<Value, String>>> {
        self.check_cancellation()?;
        let seq = self.next_fan_out_seq();
        let count = children.len();
        let fresh_dispatch = self.peek_fan_out_count(seq, count)?;
        self.validate_child_payload_caps(fresh_dispatch, &children)?;
        if fresh_dispatch {
            // Fresh dispatch only, and still before the marker — see
            // `preflight_placement` for both halves of that ordering.
            if let Some((name, _)) = children.first() {
                self.preflight_placement(placement, name)?;
            }
            self.record_fan_out_marker(seq, count);
        }

        if children.is_empty() {
            return Ok(Vec::new());
        }

        let futures: Vec<_> = children
            .into_iter()
            .map(|(workflow_name, input)| async move {
                match self
                    .spawn_child_workflow_raw_placed(&workflow_name, input, placement)
                    .await
                {
                    Ok(v) => Ok(Ok(v)),
                    // A failed child surfaces as a typed `WorkflowFailed` (issue #767);
                    // it is the collect-all per-slot failure to capture rather than
                    // abort the whole batch on. `ActivityFailed | Timeout` match for
                    // defensive symmetry with the activity fan-out sibling.
                    // `spawn_child_workflow_raw` cannot currently produce `Timeout`:
                    // its `HistoryMatch::TimedOut` arm is `unreachable!()`. Matching
                    // them here makes a future child-level timeout a per-slot failure.
                    // It does not silently abort the whole collect-all batch.
                    Err(
                        e @ (HarvestError::WorkflowFailed { .. }
                        | HarvestError::ActivityFailed { .. }
                        | HarvestError::Timeout { .. }),
                    ) => Ok(Err(e.to_string())),
                    Err(e) => Err(e),
                }
            })
            .collect();

        futures::future::try_join_all(futures).await
    }

    /// Typed fail-fast fan-out: spawn the same child workflow type for every
    /// input in `inputs` in parallel and return the outputs in input order.
    ///
    /// All slots share the same `WorkflowInfo` (workflow name). Use
    /// [`spawn_child_workflow_fan_out_raw`](Self::spawn_child_workflow_fan_out_raw)
    /// for heterogeneous child workflow types.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if any input cannot be
    /// serialized. Propagates all errors from
    /// [`spawn_child_workflow_fan_out_raw`](Self::spawn_child_workflow_fan_out_raw).
    pub async fn spawn_child_workflow_fan_out<I, O>(
        &self,
        info: &crate::info::WorkflowInfo,
        inputs: Vec<I>,
    ) -> HarvestResult<Vec<O>>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        self.spawn_child_workflow_fan_out_placed(
            info,
            inputs,
            &crate::shard::ChildPlacement::ParentShard,
        )
        .await
    }

    /// Typed fail-fast fan-out with an explicit
    /// [`ChildPlacement`](crate::shard::ChildPlacement) (issue #956).
    ///
    /// The ergonomic form of the primitive this issue exists for:
    ///
    /// ```rust,ignore
    /// let results: Vec<Receipt> = ctx
    ///     .spawn_child_workflow_fan_out_placed(&process_one_info(), items, &ChildPlacement::Distributed)
    ///     .await?;
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if any input cannot be
    /// serialized. Propagates all errors from
    /// [`spawn_child_workflow_fan_out_raw_placed`](Self::spawn_child_workflow_fan_out_raw_placed).
    pub async fn spawn_child_workflow_fan_out_placed<I, O>(
        &self,
        info: &crate::info::WorkflowInfo,
        inputs: Vec<I>,
        placement: &crate::shard::ChildPlacement,
    ) -> HarvestResult<Vec<O>>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        let children = inputs
            .into_iter()
            .map(|i| {
                let json_input = serde_json::to_value(i)?;
                Ok((info.name.to_string(), json_input))
            })
            .collect::<Result<Vec<_>, serde_json::Error>>()?;

        let raw_results = self
            .spawn_child_workflow_fan_out_raw_placed(children, placement)
            .await?;
        raw_results
            .into_iter()
            .map(|v| serde_json::from_value(v).map_err(HarvestError::Serialization))
            .collect()
    }

    /// Typed collect-all fan-out: spawn the same child workflow type for
    /// every input in `inputs` in parallel and return per-slot
    /// `Result<O, String>` in input order.
    ///
    /// All slots share the same `WorkflowInfo`. Use
    /// [`spawn_child_workflow_fan_out_collect_raw`](Self::spawn_child_workflow_fan_out_collect_raw)
    /// for heterogeneous child workflow types.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if any input cannot be
    /// serialized. Propagates engine-level errors from
    /// [`spawn_child_workflow_fan_out_collect_raw`](Self::spawn_child_workflow_fan_out_collect_raw).
    pub async fn spawn_child_workflow_fan_out_collect<I, O>(
        &self,
        info: &crate::info::WorkflowInfo,
        inputs: Vec<I>,
    ) -> HarvestResult<Vec<Result<O, String>>>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        self.spawn_child_workflow_fan_out_collect_placed(
            info,
            inputs,
            &crate::shard::ChildPlacement::ParentShard,
        )
        .await
    }

    /// Typed collect-all fan-out with an explicit
    /// [`ChildPlacement`](crate::shard::ChildPlacement) (issue #956).
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if any input cannot be
    /// serialized. Propagates engine-level errors from
    /// [`spawn_child_workflow_fan_out_collect_raw_placed`](Self::spawn_child_workflow_fan_out_collect_raw_placed).
    pub async fn spawn_child_workflow_fan_out_collect_placed<I, O>(
        &self,
        info: &crate::info::WorkflowInfo,
        inputs: Vec<I>,
        placement: &crate::shard::ChildPlacement,
    ) -> HarvestResult<Vec<Result<O, String>>>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        let children = inputs
            .into_iter()
            .map(|i| {
                let json_input = serde_json::to_value(i)?;
                Ok((info.name.to_string(), json_input))
            })
            .collect::<Result<Vec<_>, serde_json::Error>>()?;

        let raw_results = self
            .spawn_child_workflow_fan_out_collect_raw_placed(children, placement)
            .await?;
        let typed: Vec<Result<O, String>> = raw_results
            .into_iter()
            .map(|slot| match slot {
                Ok(v) => serde_json::from_value::<O>(v)
                    .map(Ok)
                    .map_err(HarvestError::Serialization),
                Err(e) => Ok(Err(e)),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(typed)
    }
}
