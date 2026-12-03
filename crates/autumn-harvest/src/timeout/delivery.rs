//! Delivery route resolution and signal delivery of the external outbox.

use crate::error::HarvestError;
use crate::event::WorkflowEvent;
use crate::telemetry::MetricsRecorder;
use crate::types::ExecutionId;
use crate::types::ExternalTarget;
use diesel_async::AsyncPgConnection;

/// Where an outbox delivery attempt for one external target should run
/// (issue #1146).
///
/// Produced by [`resolve_delivery_route`], which is the single place the
/// engine decides which database owns an [`ExternalTarget`].
#[derive(Debug)]
pub(super) enum DeliveryRoute {
    /// Deliver on the caller's own connection — the target lives in the same
    /// database the sweep is already running against.
    Caller {
        /// See [`DeliveryRoute::CrossShard::expected_live`].
        expected_live: bool,
        /// See [`DeliveryRoute::CrossShard::may_assert_key_state`].
        may_assert_key_state: bool,
        /// See [`DeliveryRoute::CrossShard::reverify_after_cancel`].
        reverify_after_cancel: bool,
    },
    /// Deliver on a fresh connection from `shard`'s pool.
    CrossShard {
        /// The shard whose database holds the resolved run.
        shard: crate::types::ShardId,
        /// The cross-shard resolution found a **live** run on `shard`
        /// (issue #1146).
        ///
        /// The delivery attempt re-resolves shard-locally on `shard`. It must,
        /// to catch a continue-as-new that lands between resolution and
        /// delivery (issue #751). But a *shard-local* re-read cannot see the
        /// key move shards. The live run on `shard` can terminate while a new
        /// run of the same key starts on another shard in that window. That is
        /// reachable after writable-set drift or a placement change. The
        /// re-read then sees only the old terminal run. Its verdict would
        /// durably fail the signal `not_running`, or report a cancel as a
        /// no-op success, against a run that is alive elsewhere.
        ///
        /// So when this is `true` and the shard-local read comes back
        /// terminal-or-absent, the two views disagree. The delivery then stays
        /// **pending**, and the next sweep re-resolves globally and finds
        /// wherever the key went. This terminates. Once the key really is
        /// terminal everywhere, the global winner is terminal and this is
        /// `false`. The shard-local verdict is then recorded as before.
        ///
        /// `false` whenever no global resolution ran: `ExecutionId` targets,
        /// and the single-shard short-circuit (where "another shard" does not
        /// exist). Both then behave exactly as they did pre-#1146.
        expected_live: bool,
        /// May a terminal event assert something about the **whole business
        /// key** from this resolution (issue #1146)?
        ///
        /// `false` in the two cases that leave a live run of the key outside the
        /// answer. One is a shard that could not be inspected and **may** hold
        /// one. The other is a shard that was inspected and **does** hold one
        /// besides the winner. That is possible because
        /// `(workflow_name, workflow_id)` uniqueness is shard-local: pin a key
        /// to one shard while an unpinned start of it hashes to another.
        ///
        /// A signal is unaffected: it reports a *delivery*, and a live run in
        /// hand is a real recipient. Re-delivery is also not idempotent without
        /// an idempotency key, so staying pending would duplicate it.
        ///
        /// A cancel still **cancels** — that is idempotent progress — but must
        /// not record `ExternalCancelDelivered`, which claims nothing is running
        /// under the key. It stays pending, and converges: each sweep cancels a
        /// live copy, until an unambiguous answer can make the claim.
        ///
        /// `true` whenever no global resolution ran — `ExecutionId` targets and
        /// the single-shard short-circuit — since neither case can arise.
        may_assert_key_state: bool,
        /// This resolution came from a **cross-shard fan-out**, so a cancel
        /// that ends a live run must not report from it (issue #1313).
        ///
        /// The fan-out reads each shard on its own connection to its own
        /// database. Postgres offers no cross-shard transaction and this engine
        /// adds no coordinator, so the reads share no snapshot. A run of the key
        /// can start on a shard after that shard answered and before the merge
        /// completes. `may_assert_key_state` cannot see that run: every shard
        /// answered, and the selected run is live, so nothing disagrees.
        ///
        /// The gap only matters once the cancel changes the key's state.
        /// Cancelling the run it found makes that run terminal. The run that
        /// started during the fan-out then becomes the current run for the key,
        /// and `ExternalCancelDelivered` claims that nothing runs under the key.
        /// So the assertion is withheld and made by a LATER fan-out, which
        /// observes the whole window this one ran in. The cancel itself stands,
        /// exactly as it does for the other two withholding cases.
        ///
        /// A cancel that finds the goal already met changes nothing, so it
        /// reports at once. `false` whenever no fan-out ran: `ExecutionId`
        /// targets and the single-shard short-circuit.
        reverify_after_cancel: bool,
    },
    /// Every expected shard was inspected and none holds a run for this
    /// business key. The caller applies its not-found policy (leave pending
    /// inside the grace window, `target_unknown` once it elapses).
    NoRunAnywhere,
    /// Nothing can be concluded this sweep: leave the row pending and retry.
    Retry {
        /// Operator-facing explanation for the log line.
        reason: String,
        /// The shard(s) responsible, structured for metrics (issue #1307).
        ///
        /// Mirrors [`crate::external_target_location::TargetLocation::Indeterminate`]'s
        /// list when this came from an incomplete fan-out. When it came from
        /// the target shard's pool being unconfigured instead, this is a
        /// single synthetic entry naming that shard with
        /// [`crate::external_target_location::UninspectedReasonKind::NoPool`].
        /// Both are "why is this row stuck" instances the same counter cares
        /// about.
        uninspected: Vec<crate::external_target_location::UninspectedShard>,
    },
    /// A keyed signal already landed on some shard for this business key,
    /// found while resolving the target's location (issue #1318). No
    /// delivery attempt runs; the caller records `ExternalSignalDelivered`
    /// directly.
    ///
    /// Never produced for a cancel. Cancel carries no idempotency key, so
    /// `resolve_delivery_route`'s `idempotency_key` argument is always
    /// `None` on that path, and this variant requires `Some`.
    AlreadyDelivered,
}

/// Where the run behind an `ExecutionId` currently lives.
///
/// An id names the shard a run ORIGINATED on. Once a rebalance could move a
/// run, that stopped being where it lives (issue #964). The `WorkflowId` route
/// resolves residence by observation, fanning out across shards. An id gets
/// the cheaper equivalent: the durable forwarding pointer that the migration
/// left on the sealed source row. Without it, delivery goes to that seal and
/// reads it as terminal. It then records `target_terminal` in the history of
/// the SENDER for a workflow that is alive on another shard.
///
/// When the id enters on the same database, the pointer is read on the
/// connection the caller already holds. A second connection from the pool
/// that lent the first is the self-deadlock that this module documents. An
/// unresolvable residence degrades to the entry shard, the pre-#964 behaviour.
async fn execution_id_residence(
    conn: &mut AsyncPgConnection,
    pool: &crate::shard::ShardedDbPool,
    id: ExecutionId,
    caller_shard: crate::types::ShardId,
) -> crate::types::ShardId {
    let encoded = id.shard();
    let entry = if encoded.is_unencoded() {
        pool.default_shard()
    } else {
        encoded
    };
    if crate::external_target_location::same_underlying_pool(
        pool.pool_for(entry),
        pool.pool_for(caller_shard),
    ) {
        crate::shard_rebalance::forward_of_held_row(conn, id)
            .await
            .unwrap_or(entry)
    } else {
        // `_holding`, not the bare hop-walk (issue #1324). A
        // migration's forwarding pointer usually lands in one hop. But the
        // walk still checks out a connection to confirm no further hop
        // follows. A target rebalanced onto the caller's shard puts that
        // confirmation hop on `caller_shard`'s own pool. A bare checkout
        // there self-deadlocks a pool of size one.
        crate::shard_rebalance::resolve_execution_shard_holding(conn, pool, id, caller_shard)
            .await
            .unwrap_or(entry)
    }
}

/// Resolve which database an outbox delivery to `target` must run against
/// (issue #1146).
///
/// Shared by the signal and cancel outbox sweeps, which previously each
/// carried their own copy of this decision.
///
/// * An [`ExternalTarget::ExecutionId`] is authoritative. The id encodes the
///   shard the run started on. [`execution_id_residence`] follows the durable
///   forwarding pointer that a rebalance leaves there (issue #964).
/// * An [`ExternalTarget::WorkflowId`] is resolved by **observation**, not by
///   the rendezvous hash that a fresh start would use.
///   [`crate::external_target_location::resolve_location_by_workflow_id`]
///   fans out across every expected shard and merges the answers. The hash
///   predicts where *new* work goes. It is wrong for a workflow pinned by an
///   explicit [`crate::shard::ShardPlacement`] (issue #697). It is also wrong
///   for one left behind by a change to `writable_shards`. Both cases once
///   resolved to a shard the target does not live on. They failed the
///   request `target_unknown` while the target was running.
///
/// # Connection budget
///
/// `conn` is the connection the sweep already holds, from the caller's own
/// shard pool. It has an open transaction and a `FOR UPDATE` lock on the
/// outbox row. A pool may have no deadpool `Timeouts`. Then a bare
/// `pool.get()` from that same pool is an unbounded wait. It can park the
/// whole timeout checker. That is the hazard `codec_rotation.rs` and
/// `audit_export.rs` were both fixed for. Three things prevent it:
///
/// * A deployment expecting **one** shard short-circuits here with no fan-out
///   at all, so the single-shard default is exactly what it was pre-#1146.
/// * The caller's own shard is probed on `conn` itself, never re-acquired.
/// * Every other acquisition is bounded. A shard that fails becomes
///   `Indeterminate` (retry), memoized in `uninspectable`. So a backlog pays
///   the bound once per shard per sweep, not once per row.
///
/// The delivery attempt then re-resolves under the connection it delivers
/// on. A run that moves between resolution and delivery, such as a
/// continue-as-new, is caught there, not here.
///
/// With no sharded pool configured at all there is one database by definition,
/// so the route is always the caller's own connection.
#[allow(clippy::too_many_lines)]
pub(super) async fn resolve_delivery_route(
    conn: &mut AsyncPgConnection,
    sharded_pool: Option<&crate::shard::ShardedDbPool>,
    target: &ExternalTarget,
    caller_exec_id: ExecutionId,
    uninspectable: &crate::external_target_location::UninspectableShards,
    metrics: &(dyn MetricsRecorder + Send + Sync),
    // `Some` only on the signal path, and only when the caller opted into a
    // keyed delivery (issue #1318). Cancel always passes `None` — it has no
    // idempotency-key concept.
    idempotency_key: Option<&str>,
) -> DeliveryRoute {
    let Some(pool) = sharded_pool else {
        return DeliveryRoute::Caller {
            expected_live: false,
            may_assert_key_state: true,
            reverify_after_cancel: false,
        };
    };

    // The CURRENT residence of the caller, read off the connection this
    // transaction already holds (issue #964). An `ExecutionId` encodes where a
    // run ORIGINATED. A rebalanced caller would otherwise be compared against
    // the residence of the target below. Two connections to the same database
    // would then be judged "cross-shard". That branch acquires a second
    // connection from the pool that already drives this transaction. The held
    // connection is used on purpose. Re-entry into that pool is the
    // self-deadlock that the module doc comment warns about.
    let caller_shard = match crate::shard_rebalance::shard_of_held_row(conn, caller_exec_id).await {
        Some(shard) if !shard.is_unencoded() => shard,
        _ if caller_exec_id.shard().is_unencoded() => pool.default_shard(),
        _ => caller_exec_id.shard(),
    };

    // Belt-and-braces (issue #1324). Fail loud here, not with `pool_for`'s
    // silent default-shard fallback below. `conn` came from `caller_shard`'s
    // pool by construction. A missing entry for it means this process does
    // not know the shard `conn` actually serves.
    if pool.exact_pool_for(caller_shard).is_none() {
        return DeliveryRoute::Retry {
            reason: format!("caller shard {caller_shard} has no storage pool in this process"),
            uninspected: vec![crate::external_target_location::UninspectedShard {
                shard: caller_shard,
                reason: "caller shard has no storage pool in this process".to_string(),
                kind: crate::external_target_location::UninspectedReasonKind::NoPool,
            }],
        };
    }

    let (target_shard, expected_live, may_assert_key_state, reverify_after_cancel) = match target {
        ExternalTarget::ExecutionId(id) => {
            // Authoritative by construction: an id identifies exactly one run,
            // and the residence below is a durable fact, not a prediction. An
            // id names one run, never a business key, so no concurrent start
            // can invalidate the answer (issue #1313).
            (
                execution_id_residence(conn, pool, *id, caller_shard).await,
                false,
                true,
                false,
            )
        }
        ExternalTarget::WorkflowId {
            workflow_name,
            workflow_id,
        } => {
            let router = crate::external_target_location::global_router_snapshot();
            let expected =
                crate::external_target_location::fanout_shards(&pool.shard_ids(), router.as_ref());
            // One expected shard is the whole deployment. The target can only be
            // there, and the delivery attempt on `conn` already reports
            // `NoRunFound` when it is not. A fan-out would add a query on a
            // second connection from the pool that this transaction already
            // holds one from, for no information. Fall through to the pool
            // comparison below with that single shard. That reproduces the
            // pre-#1146 route exactly.
            if let [only] = expected.as_slice() {
                // No global resolution ran, so no live-run expectation exists
                // to compare a shard-local read against. With one shard, the
                // key has nowhere else to be. One shard also means one
                // snapshot, so the fan-out race of issue #1313 needs no second
                // look here.
                (*only, false, true, false)
            } else {
                match crate::external_target_location::resolve_location_by_workflow_id_with(
                    pool,
                    router.as_ref(),
                    workflow_name,
                    workflow_id,
                    Some((caller_shard, conn)),
                    Some(uninspectable),
                    idempotency_key,
                )
                .await
                {
                    ref found @ crate::external_target_location::TargetLocation::Found {
                        shard,
                        ref run,
                        ref uninspected,
                        ref other_live,
                        ..
                    } => {
                        // A live/terminal run was found, but not every
                        // expected shard could be inspected. A silently
                        // ambiguous SUCCESS, not a stall, since delivery
                        // still proceeds (issue #1307). The log line lives in
                        // `resolve_location_by_workflow_id_with`, next to the
                        // condition it counts. This is the metric twin.
                        if !uninspected.is_empty() {
                            metrics.record_external_by_id_found_over_incomplete_fanout(
                                crate::worker::shard_metric_label(shard),
                            );
                        }
                        // The fan-out was complete, and it still saw a
                        // second live run of this key (issue #1313). This
                        // cannot catch the race the issue names -- a run
                        // that starts mid fan-out is invisible to it by
                        // construction. It is evidence of the race's
                        // precondition: a key pinned to one shard while
                        // an unpinned start of it hashed to another.
                        if should_record_other_live_observed(
                            other_live.is_empty(),
                            uninspected.is_empty(),
                        ) {
                            metrics.record_external_by_id_other_live_observed(
                                crate::worker::shard_metric_label(shard),
                            );
                        }
                        (
                            shard,
                            !crate::erase::is_terminal_state(&run.state),
                            // Not merely "every shard answered". A complete fan-out
                            // can find a SECOND live run of this key. It then
                            // cannot assert that nothing runs under the key either.
                            found.is_authoritative_for_key(),
                            // A fan-out ran, so a cancel that ends a live run
                            // reports from a later one instead (issue #1313).
                            true,
                        )
                    }
                    crate::external_target_location::TargetLocation::NotFound => {
                        return DeliveryRoute::NoRunAnywhere;
                    }
                    // The key was already delivered — on this shard or
                    // another one, it does not matter which. No location
                    // resolution is needed at all: the caller must record
                    // delivery, never attempt a fresh insert (issue #1318).
                    crate::external_target_location::TargetLocation::AlreadyDelivered {
                        shard,
                        ..
                    } => {
                        tracing::info!(
                            workflow_name,
                            workflow_id,
                            %shard,
                            "by-id signal: idempotency key already delivered; skipping re-delivery"
                        );
                        return DeliveryRoute::AlreadyDelivered;
                    }
                    crate::external_target_location::TargetLocation::Indeterminate {
                        uninspected,
                    } => {
                        // NEVER `NoRunAnywhere`. That becomes a permanent
                        // `target_unknown` once the grace window elapses. A shard
                        // that could not be read is not a shard the target is
                        // absent from.
                        let named = uninspected
                            .iter()
                            .map(|u| format!("{} ({})", u.shard, u.reason))
                            .collect::<Vec<_>>()
                            .join(", ");
                        return DeliveryRoute::Retry {
                            reason: format!(
                                "could not inspect every shard for (workflow_name={workflow_name}, \
                                 workflow_id={workflow_id}): {named}"
                            ),
                            uninspected,
                        };
                    }
                }
            }
        }
    };

    // Identity of the two resolved pools decides inline-vs-cross-pool. Two
    // logical shards may share one physical pool. Delivery on the caller's
    // own connection then keeps the work inside its transaction.
    // More importantly, it avoids re-entry into a pool that this transaction
    // already holds a connection from.
    //
    // That comparison must be `same_underlying_pool`, NOT `std::ptr::eq` on the
    // two `&DbPool`s. `ShardedDbPool` stores the pool of each shard in its own
    // map slot. So pointer equality of the slots is really *shard-id*
    // equality, and it reports two aliases of one pool as different (issue
    // #1146). `external_target_location::same_underlying_pool` was extracted
    // for the same trap.
    // `caller_shard`, not `caller_exec_id` (issue #1324). The id's encoded
    // shard names where the run STARTED. A rebalanced caller now lives
    // elsewhere. `caller_shard` above already read the real one off `conn`.
    // Comparing pools by the id instead brings back the held-pool
    // mislabelling issue #964 fixed one level up.
    match (
        pool.exact_pool_for(target_shard),
        pool.exact_pool_for(caller_shard),
    ) {
        (Some(target_pool), Some(caller_pool))
            if crate::external_target_location::same_underlying_pool(target_pool, caller_pool) =>
        {
            DeliveryRoute::Caller {
                expected_live,
                may_assert_key_state,
                reverify_after_cancel,
            }
        }
        (Some(_), _) => DeliveryRoute::CrossShard {
            shard: target_shard,
            expected_live,
            may_assert_key_state,
            reverify_after_cancel,
        },
        (None, _) => DeliveryRoute::Retry {
            reason: format!("target shard {target_shard} has no storage pool in this process"),
            uninspected: vec![crate::external_target_location::UninspectedShard {
                shard: target_shard,
                reason: "target shard has no storage pool in this process".to_string(),
                kind: crate::external_target_location::UninspectedReasonKind::NoPool,
            }],
        },
    }
}

/// What to do with a shard-local by-id delivery outcome, once the cross-shard
/// resolution's view is taken into account (issue #1146).
///
/// A pure function for the same reason as
/// `worker::classify_cross_shard_continue_as_new` and `classify_successor_slot`.
/// The interesting cases form a matrix over two inputs. The window that
/// produces them is microseconds wide: the key moves shards between the
/// global resolution and the shard-local delivery read. That window has no
/// test seam. This classification makes the matrix exhaustively testable
/// without one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ByIdVerdict {
    /// Record the outcome the shard-local read reported.
    Record,
    /// The two views disagree, or the target is momentarily unresolvable.
    /// Leave the row pending so a later sweep re-resolves globally.
    LeavePending,
    /// No run found anywhere: apply the caller's grace-window policy.
    NotFoundPolicy,
}

/// The by-id verdict for one shard-local outcome.
///
/// `resolved_terminal`/`resolved_absent` describe what the *shard-local* read
/// found; `expected_live` is whether the cross-shard resolution had just seen a
/// **live** run on this same shard.
///
/// The one non-obvious row is `expected_live && (terminal || absent)`. The two
/// reads disagree, and only one of them can see across shards. So the
/// shard-local verdict is not evidence that the key is dead. It is evidence
/// that the key moved. Recording it would durably fail a signal `not_running`,
/// or report a cancel as a no-op success, against a run alive on another
/// shard. Retrying terminates. Once the key really is terminal everywhere, the
/// global winner is terminal too. `expected_live` is then `false`, and the
/// verdict is recorded.
pub(super) const fn classify_by_id_outcome(
    expected_live: bool,
    resolved_terminal: bool,
    resolved_absent: bool,
) -> ByIdVerdict {
    if expected_live && (resolved_terminal || resolved_absent) {
        return ByIdVerdict::LeavePending;
    }
    if resolved_absent {
        return ByIdVerdict::NotFoundPolicy;
    }
    ByIdVerdict::Record
}

/// Whether a by-id fan-out's `other_live` observation should be counted as
/// topology-drift evidence (issue #1313, review finding).
///
/// Pulled out as a pure predicate, for the same reason as
/// `classify_by_id_outcome`. The interesting case needs a fan-out that is
/// both partial and ambiguous. That window has no test seam in the
/// resolver itself.
///
/// A partial fan-out that also saw `other_live` is not this signal. It is
/// the ordinary partial-view case `by_id_found_over_incomplete_fanout`
/// already counts. Only a fan-out that reached every expected shard and
/// still saw a second live run is evidence the precondition, not the
/// view, produced the ambiguity.
pub(super) const fn should_record_other_live_observed(
    other_live_is_empty: bool,
    uninspected_is_empty: bool,
) -> bool {
    !other_live_is_empty && uninspected_is_empty
}

/// One pending outbox signal, bundled so [`attempt_signal_delivery`] stays under
/// clippy's argument-count ceiling — the same shape
/// [`CancelDeliveryAccumulators`] took for the cancel side (issue #751).
pub(super) struct SignalDeliveryRequest<'a> {
    pub(super) target: &'a ExternalTarget,
    /// The caller's correlation id, echoed into the terminal event.
    pub(super) signal_id: crate::types::ExternalSignalId,
    /// Signal name and payload as recorded on the `ExternalSignalRequested`.
    pub(super) signal_name: &'a str,
    pub(super) payload: serde_json::Value,
    pub(super) idempotency_key: Option<&'a str>,
    /// Whether the cross-shard resolution saw a **live** run on the shard this
    /// attempt is running against — see [`DeliveryRoute::CrossShard`].
    pub(super) expected_live: bool,
    /// The registry that encodes the stored payload (issue #1979).
    pub(super) codecs: &'a crate::payload_codec::PayloadCodecs,
}

/// Attempt one signal delivery to `target` on `conn` (issue #751).
///
/// Shared by the same-pool and cross-pool branches of
/// `enforce_external_signals_outbox`, so the `ExecutionId`-vs-`WorkflowId`
/// dispatch logic exists in exactly one place. A database error is logged and
/// reported as `None` ("leave pending, retry on the next sweep"). It is
/// not propagated. A transient failure on ONE row must not abort the scan of
/// every other pending row.
pub(super) async fn attempt_signal_delivery(
    conn: &mut AsyncPgConnection,
    request: SignalDeliveryRequest<'_>,
    not_found_terminal: impl Fn() -> Option<WorkflowEvent>,
) -> Option<WorkflowEvent> {
    let SignalDeliveryRequest {
        target,
        signal_id,
        signal_name,
        payload,
        idempotency_key,
        expected_live,
        codecs,
    } = request;
    match target {
        ExternalTarget::ExecutionId(target_id) => {
            match crate::signal::send_signal_idempotent_with_codecs(
                conn,
                *target_id,
                signal_name,
                payload,
                idempotency_key,
                codecs,
            )
            .await
            {
                // Delivered or deduped (idempotency-key collision): both
                // mean the signal landed exactly once.
                Ok(_delivered_or_deduped) => {
                    Some(WorkflowEvent::ExternalSignalDelivered { signal_id })
                }
                Err(HarvestError::NotFound(_)) => not_found_terminal(),
                Err(HarvestError::Database(e)) => {
                    tracing::error!(error = %e, "outbox sweep: db error during signal delivery");
                    None
                }
                // A codec failure says nothing about the target, so the
                // request stays pending for the next sweep (issue #2065).
                Err(error) if error.is_codec_failure() => {
                    tracing::warn!(
                        %signal_id,
                        "outbox sweep: signal left pending, the payload codec failed"
                    );
                    None
                }
                Err(_) => Some(WorkflowEvent::ExternalSignalFailed {
                    signal_id,
                    reason_code: "target_terminal".to_string(),
                }),
            }
        }
        ExternalTarget::WorkflowId {
            workflow_name,
            workflow_id,
        } => match crate::signal::resolve_and_signal_by_workflow_id_with_codecs(
            conn,
            workflow_name,
            workflow_id,
            signal_name,
            payload,
            idempotency_key,
            codecs,
        )
        .await
        {
            Ok(crate::signal::ByIdSignalOutcome::Delivered) => {
                Some(WorkflowEvent::ExternalSignalDelivered { signal_id })
            }
            // No run has ever existed for this business key. The same grace
            // window as for the `NotFound` of an `ExecutionId` applies, unless
            // the resolution just saw a live run here (see
            // `classify_by_id_outcome`).
            Ok(crate::signal::ByIdSignalOutcome::NoRunFound) => {
                match classify_by_id_outcome(expected_live, false, true) {
                    ByIdVerdict::NotFoundPolicy => not_found_terminal(),
                    ByIdVerdict::LeavePending | ByIdVerdict::Record => None,
                }
            }
            // The current run for this business key is already terminal. That
            // is a genuine, immediate failure, never gated by the grace window
            // (issue #751 AC4). Unlike a cancel, a terminal target never
            // already meets the goal of a signal.
            //
            // UNLESS the cross-shard resolution just saw a LIVE run here
            // (issue #1146). Then the two views disagree. The key moved shards
            // between the two reads, and this shard-local read cannot see where
            // it went. Leave the row pending, so the next sweep re-resolves
            // globally. Do not durably fail a signal whose target is alive
            // elsewhere.
            Ok(crate::signal::ByIdSignalOutcome::NotRunning) => {
                match classify_by_id_outcome(expected_live, true, false) {
                    ByIdVerdict::LeavePending => {
                        tracing::warn!(
                            workflow_name,
                            workflow_id,
                            "by-id signal: resolution saw a live run but the shard-local read \
                             found it terminal; re-resolving on the next sweep"
                        );
                        None
                    }
                    ByIdVerdict::Record | ByIdVerdict::NotFoundPolicy => {
                        Some(WorkflowEvent::ExternalSignalFailed {
                            signal_id,
                            reason_code: "not_running".to_string(),
                        })
                    }
                }
            }
            Err(HarvestError::Database(e)) => {
                tracing::error!(error = %e, "outbox sweep: db error during by-id signal delivery");
                None
            }
            // Raced to a CONTINUED_AS_NEW successor between resolution and
            // this delivery attempt: leave pending. NEVER convert it to a
            // grace-window failure. The target is alive, just momentarily
            // unresolvable (issue #751 AC2/AC3). Any other error is likewise
            // left unresolved.
            Ok(crate::signal::ByIdSignalOutcome::RacedToSuccessor) | Err(_) => None,
        },
    }
}

/// Age of the oldest pending by-id row a sweep left retrying, memoized for the
/// length of that sweep (issue #1307).
///
/// Mirrors [`crate::external_target_location::UninspectableShards`]'s shape:
/// an `Arc<Mutex<_>>` the per-row transaction closure can update by
/// reference. This avoids threading a value back through the step-outcome
/// tuple both sweeps already return.
///
/// Only ever grows during a sweep. So the maximum observed `age` at the end
/// IS the oldest pending row this sweep visited. The claim query orders by
/// `(timestamp, id)` ascending, so a backlog is drained oldest-first. A row
/// that resolves to [`DeliveryRoute::Retry`] is added to the sweep's own
/// exclusion list. It is not reclaimed this sweep, but it is not lost
/// either: the next full sweep tick reclaims it with a fresh, larger `age`.
#[derive(Clone, Debug, Default)]
pub(super) struct OldestPendingIndeterminateAge(
    std::sync::Arc<std::sync::Mutex<Option<jiff::SignedDuration>>>,
);

impl OldestPendingIndeterminateAge {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn observe(&self, age: jiff::SignedDuration) {
        if let Ok(mut guard) = self.0.lock() {
            *guard = Some(guard.map_or(age, |oldest| oldest.max(age)));
        }
    }

    /// Seconds, or `0.0` if this sweep left no row pending. Matches
    /// [`MetricsRecorder::record_queue_oldest_pending_age`]'s convention so a
    /// drained backlog does not leave a stale gauge value behind.
    #[allow(clippy::cast_precision_loss)] // millisecond age never approaches 2^53
    pub(super) fn seconds(&self) -> f64 {
        self.0
            .lock()
            .ok()
            .and_then(|guard| *guard)
            .map_or(0.0, |age| {
                crate::time::num_milliseconds(age) as f64 / 1000.0
            })
    }
}
