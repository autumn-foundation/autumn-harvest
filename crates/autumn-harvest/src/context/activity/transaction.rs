//! Transactional activities.

use crate::context::ActivityContext;
#[cfg(feature = "db")]
use crate::error::HarvestError;
#[cfg(feature = "db")]
use std::sync::Arc;

impl ActivityContext {
    /// Run user domain writes and commit the `ActivityCompleted` event in a
    /// single atomic Postgres transaction.
    ///
    /// This is the primary API for transactional activities (issue #352). Use
    /// it when your activity body and harvest share one Postgres cluster. It
    /// removes the dual-write problem. A crash between "did the work" and
    /// "recorded the work" produces no duplicate effect on retry, even
    /// without idempotency keys.
    ///
    /// # How it works
    ///
    /// `f` receives a `&mut AsyncPgConnection` that is inside the same
    /// transaction harvest will use to append `ActivityCompleted` and mark the
    /// task complete.  If `f` returns `Ok(value)`:
    ///
    /// * harvest appends `ActivityCompleted { output: value }` within the same
    ///   transaction
    /// * the task row is set to `COMPLETED`
    /// * the workflow is woken
    /// * the transaction commits — user writes and the event are visible together
    ///
    /// If `f` returns `Err(e)` the transaction is rolled back: user writes are
    /// discarded and the activity's error propagates through the normal retry
    /// and `ActivityFailed` path.
    ///
    /// # Constraints
    ///
    /// * **Not supported for local activities.** Local activities run inline on
    ///   the workflow worker and do not have a dedicated DB connection.  Calling
    ///   `run_transactional` on a local activity context returns `Err`.
    /// * **DB must be the same cluster.** The connection comes from harvest's
    ///   own worker pool.  Cross-cluster atomicity is not possible — use the
    ///   traditional idempotency-key pattern for that case.
    /// * **Must be the final expression.** Once `run_transactional` returns
    ///   `Ok`, harvest has already committed `ActivityCompleted` and marked
    ///   the task `COMPLETED`.  Any fallible work done by the activity *after*
    ///   this call cannot roll back the committed event — if it fails, the
    ///   workflow still observes success.  Always return the result of
    ///   `run_transactional` directly; do not use `?` on it and then do more
    ///   work.
    /// * **Keep bodies short.** The Postgres row lock held during `f` blocks
    ///   concurrent event appends for the same workflow execution.  Long-running
    ///   bodies (> a few seconds) will delay other activities and should use
    ///   regular activities with idempotency keys instead.
    /// * **Heartbeating is unaffected** — `ctx.heartbeat()` still works
    ///   normally outside the `run_transactional` closure.
    /// * **An outer activity interceptor cannot transform the sealed outcome.**
    ///   The `ActivityCompleted` + task-COMPLETED seal happens inside this
    ///   transaction, before any interceptor regains control from `next.run`.
    ///   An interceptor may map the committed `Ok` to `Err` or to another
    ///   `Ok`. History silently discards that transform, and the workflow
    ///   observes the committed value. The engine keeps metrics and the
    ///   per-activity circuit breaker consistent with the committed success.
    ///   See the `interceptor` module docs.
    ///
    /// # Errors
    ///
    /// Returns `Err(String)` when:
    /// * this context has no transactional pool attached (e.g. test contexts
    ///   or local activities),
    /// * a DB connection cannot be acquired from the pool,
    /// * `f` returns `Err(e)` (the user error is propagated as-is),
    /// * the result nests more than
    ///   [`MAX_PAYLOAD_DEPTH`](crate::payload_depth::MAX_PAYLOAD_DEPTH) levels
    ///   (issue #2225). The transaction rolls back, and the error is a
    ///   non-retryable `PayloadTooDeep` failure, or
    /// * the harvest finalization (event append / task complete / workflow wake)
    ///   fails.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use autumn_harvest::prelude::*;
    ///
    /// #[activity(start_to_close = "30s")]
    /// async fn create_order(ctx: &ActivityContext, order: Order) -> Result<OrderId, String> {
    ///     ctx.run_transactional(|conn| Box::pin(async move {
    ///         diesel::insert_into(orders::table)
    ///             .values(&NewOrder::from(&order))
    ///             .execute(conn)
    ///             .await
    ///             .map_err(|e| e.to_string())?;
    ///         Ok(order.id)
    ///     })).await
    /// }
    /// ```
    #[cfg(feature = "db")]
    #[allow(clippy::too_many_lines)]
    pub async fn run_transactional<T, F>(&self, f: F) -> Result<T, String>
    where
        F: for<'conn> FnOnce(
                &'conn mut diesel_async::AsyncPgConnection,
            ) -> futures::future::BoxFuture<'conn, Result<T, String>>
            + Send,
        T: serde::Serialize + Send,
    {
        // Two-level error type so the user's original Err(String) propagates
        // unchanged.  Wrapping it in HarvestError::Config would stringify as
        // "invalid configuration: …" which breaks non_retryable_errors matching
        // and corrupts the ActivityFailed payload seen by the retry policy.
        // Defined before any statements to satisfy clippy::items_after_statements.
        enum TxError {
            /// User closure returned Err — propagated verbatim.
            User(String),
            /// Internal harvest error (lock, append, DB).
            Harvest(HarvestError),
            /// Structured `ActivityFailure` JSON payload (e.g. `PayloadTooLarge`)
            /// that must reach `handle_activity_result` as-is so the failure
            /// parser can mark it non-retryable.
            Payload(String),
        }
        impl From<HarvestError> for TxError {
            fn from(e: HarvestError) -> Self {
                Self::Harvest(e)
            }
        }
        impl From<diesel::result::Error> for TxError {
            fn from(e: diesel::result::Error) -> Self {
                Self::Harvest(crate::error::database_error(e))
            }
        }

        use diesel_async::AsyncConnection as _;

        let Some(txn) = &self.transactional_state else {
            return Err(
                "ctx.run_transactional() is not supported for this activity context: \
                 transactional activities require a regular (non-local) activity whose \
                 worker pool shares the harvest Postgres cluster; \
                 test contexts and local activities do not have a transactional pool attached"
                    .to_string(),
            );
        };

        let exec_id = txn.exec_id;
        let activity_id = txn.activity_id;
        let claim = txn.claim.clone();
        let task_id = claim.task_id;
        // Issue #1243: bound out here so the transaction closure owns a clone.
        // The registry's rotation state is shared across clones, so this still
        // observes a `set_active_key` that lands mid-activity.
        let codecs = self.payload_codecs.clone();
        let max_result_bytes = txn.max_result_bytes;
        let result_writer = txn.result_writer;
        let writer_store = txn
            .offloader
            .as_ref()
            .filter(|_| result_writer)
            .map(|offloader| Arc::clone(offloader.store()));

        let mut conn = crate::replication::fenced_checkout(&txn.pool)
            .await
            .map_err(|e| format!("transactional activity failed to acquire DB connection: {e}"))?;

        // Issue #1429: `wake_workflow_task` below raises a
        // dispatch hint. `buffered_checkpoint` ties its publish to this
        // transaction's own commit, even when nested inside the worker's
        // outer buffering scope. A plain `buffered_settled` call degrades
        // to a no-op passthrough when nested. So a nested transaction's
        // hint would flush with the outer task's outcome, instead of this
        // transaction's own.
        // Issue #1996: how many recorded LLM calls the commit writes.
        let committed_llm_calls = std::sync::atomic::AtomicUsize::new(0);
        // Issue #3073: how many staged write ledger entries the commit stores.
        let committed_writes = std::sync::atomic::AtomicUsize::new(0);
        let result = crate::dispatch::buffered_checkpoint(Box::pin(
            conn.transaction::<T, TxError, _>(async |conn| {
                let user_result = f(conn).await.map_err(TxError::User)?;

                let mut output =
                    serde_json::to_value(&user_result).map_err(HarvestError::Serialization)?;

                // Issue #2225: a result nested past the depth cap cannot be read
                // back from the history. Roll back before the upload and the
                // commit, so no user write commits and no blob is stored.
                if crate::payload_depth::nests_past_cap(&output) {
                    return Err(TxError::Payload(
                        crate::payload_depth::too_deep_failure_payload("transactional activity"),
                    ));
                }

                // Issue #1986: a fan-out row with the result writer records a
                // reference. The upload runs before the execution row lock.
                // Its reference row commits with the event, so retention can
                // delete the blob. A rollback leaves one blob without a row,
                // as a rolled-back offload does.
                let stored = match &writer_store {
                    Some(store) => Some(
                        crate::fan_out::StoredResult::write(
                            store.as_ref(),
                            &codecs,
                            activity_id,
                            &output,
                        )
                        .await?,
                    ),
                    None => None,
                };
                if result_writer
                    && stored.is_none()
                    && output.get(crate::fan_out::STORED_RESULT_KEY).is_some()
                {
                    use crate::failure::IntoActivityErrorString as _;
                    return Err(TxError::Payload(
                        crate::failure::ActivityFailure::non_retryable(
                            "ReservedResultKey",
                            format!(
                                "transactional activity result carries the reserved key \
                                 '{}' and this worker has no PayloadStore to write it",
                                crate::fan_out::STORED_RESULT_KEY
                            ),
                        )
                        .into_error_payload(),
                    ));
                }

                // Enforce the result-size cap before committing.  The worker's
                // post-handler cap check runs after the handler returns, which
                // is too late for transactional activities — the event would
                // already be committed.  Rolling back here ensures an oversized
                // result never lands in harvest_events.
                if max_result_bytes > 0 && stored.is_none() {
                    let observed = serde_json::to_string(&output).map_or(0, |s| s.len() as u64);
                    if observed > max_result_bytes {
                        use crate::failure::IntoActivityErrorString as _;
                        let payload = crate::failure::ActivityFailure::non_retryable(
                            "PayloadTooLarge",
                            format!(
                                "transactional activity result exceeds cap: \
                             {observed} bytes (cap {max_result_bytes} bytes)"
                            ),
                        )
                        .into_error_payload();
                        return Err(TxError::Payload(payload));
                    }
                }

                // Lock the execution row first, as the rest of the codebase
                // does: harvest_workflow_executions → harvest_task_queue.
                // History gives the next sequential event_id for the append.
                // Undecoded: this reads `next_event_id` only (see the helper's docs).
                let history = crate::store::lock_and_load_history_undecoded(conn, exec_id).await?;

                // Idempotency guard: confirm that this attempt still holds the
                // claim before the commit. The task can already be COMPLETED,
                // for example after a crash-recovery attempt whose first
                // transaction succeeded. The guard then rolls back the user
                // writes, so the caller sees a clean slate. This matches the
                // exactly-once contract. A later claim of the same row also
                // rolls back, because that attempt owns the outcome (issue
                // #1789).
                match crate::queue::lock_claim_for_update(conn, &claim).await? {
                    crate::queue::ClaimLock::Held => {}
                    crate::queue::ClaimLock::Lost { state: Some(other) } if other == "RUNNING" => {
                        return Err(TxError::Harvest(HarvestError::Config(format!(
                            "transactional activity task {task_id} is held by a later \
                         claim; rolling back user writes (the lease of this attempt \
                         was lost)"
                        ))));
                    }
                    crate::queue::ClaimLock::Lost { state: Some(other) } => {
                        return Err(TxError::Harvest(HarvestError::Config(format!(
                            "transactional activity task {task_id} is in state '{other}', \
                         not RUNNING; rolling back user writes (the ActivityCompleted \
                         event was already committed by a prior attempt)"
                        ))));
                    }
                    crate::queue::ClaimLock::Lost { state: None } => {
                        return Err(TxError::Harvest(HarvestError::Config(format!(
                            "transactional activity task {task_id} no longer exists; \
                         rolling back user writes"
                        ))));
                    }
                }

                if let Some(stored) = &stored {
                    crate::store::insert_payload_refs(
                        conn,
                        exec_id,
                        &[crate::payload_store::OffloadedRef {
                            blob_key: stored.key.clone(),
                            store_id: stored.store_id.clone(),
                            byte_len: stored.len,
                        }],
                    )
                    .await?;
                    output = stored.to_recorded_value();
                }

                // Append ActivityCompleted within the same transaction.
                let completion_event = crate::event::WorkflowEvent::ActivityCompleted {
                    activity_id,
                    output: output.clone(),
                };
                crate::store::append_events_with_codecs(
                    conn,
                    exec_id,
                    &[completion_event],
                    history.next_event_id,
                    &codecs,
                )
                .await?;

                // Issue #1996: the recorded LLM calls commit with the event.
                // A copy, so a rollback keeps them in the slot. The slot is
                // emptied only after the commit.
                let llm_calls = self.llm_calls();
                crate::llm_ledger::insert_ledger_rows(
                    conn,
                    exec_id,
                    history.next_event_id,
                    &self.identity.activity_type,
                    &llm_calls,
                )
                .await?;
                committed_llm_calls.store(llm_calls.len(), std::sync::atomic::Ordering::SeqCst);

                // Issue #3073: the staged write ledger entries commit with the
                // event too. A copy, so a rollback keeps them in the slot.
                if let Some(staged) = self.write_ledger.snapshot(exec_id) {
                    let count = staged.len();
                    crate::write_ledger::pg::insert_staged(conn, staged)
                        .await
                        .map_err(HarvestError::from)?;
                    committed_writes.store(count, std::sync::atomic::Ordering::SeqCst);
                }

                // Mark the task COMPLETED. The row lock above keeps the claim
                // current, so a lost lease here is a bug, and the error rolls
                // back.
                // The row stores the result in the column form (issue #2043).
                let row_output =
                    crate::queue::activity_row_output(&codecs, &output, stored.is_some())?;
                crate::queue::complete_claimed_task(conn, &claim, row_output)
                    .await?
                    .require_applied(task_id)?;

                // Wake the workflow so it can pick up the ActivityCompleted
                // result on its next execution cycle.
                crate::queue::wake_workflow_task(conn, exec_id).await?;

                Ok(user_result)
            }),
        ))
        .await;

        match result {
            Ok(value) => {
                // Commit succeeded (issue #680): the sealed ActivityCompleted +
                // task-COMPLETED are durable and immutable. Flag the self-commit
                // so the worker keeps metrics/circuit-breaker consistent with the
                // committed outcome, ignoring any post-`next` interceptor
                // transform. Set only here (committed-Ok path); a rolled-back txn
                // leaves it false so the failure flows through the normal path.
                self.transactional_commit_occurred
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                // The commit wrote the first calls of the slot (issue #1996).
                // A call recorded during the commit stays, so the worker logs
                // it as dropped.
                self.llm_calls
                    .remove_first(committed_llm_calls.load(std::sync::atomic::Ordering::SeqCst));
                self.write_ledger
                    .remove_first(committed_writes.load(std::sync::atomic::Ordering::SeqCst));
                Ok(value)
            }
            Err(e) => Err(match e {
                TxError::User(s) => s,
                TxError::Harvest(he) => he.to_string(),
                TxError::Payload(p) => p,
            }),
        }
    }
}
