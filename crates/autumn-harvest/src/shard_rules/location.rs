//! Where a business key lives: the fan-out merge and its pure rules.
//!
//! [`crate::external_target_location`] holds the Postgres fan-out. It probes
//! each shard and merges the answers with the rules here.

use crate::shard::ShardRouter;
use crate::types::{ExecutionId, ExternalTarget, ShardId};

/// Why a shard could not be inspected, as a bounded label a metric can carry
/// (issue #1307).
///
/// `#[non_exhaustive]`: a probe fails in exactly these three ways today. A new
/// failure shape must slot in as a new variant. A caller must never have to
/// guess from the prose of `reason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum UninspectedReasonKind {
    /// This process has no configured pool for the shard.
    NoPool,
    /// A connection could not be acquired, or the probe did not answer, in
    /// time.
    AcquireTimeout,
    /// The connection was acquired but the resolution query itself failed.
    QueryError,
}

impl UninspectedReasonKind {
    /// The bounded metric-label value for this kind (issue #1307).
    ///
    /// Per ADR-0001 §7, only low-cardinality values may label a metric. This
    /// is that value. It stays separate from [`std::fmt::Display`], so a future
    /// operator-facing rendering of `self` cannot silently change a metric label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::NoPool => "no_pool",
            Self::AcquireTimeout => "acquire_timeout",
            Self::QueryError => "query_error",
        }
    }
}

/// A shard a by-business-key fan-out expected to inspect but could not.
///
/// Its presence in a [`TargetLocation::Indeterminate`] is the reason the
/// resolution is being reported as inconclusive rather than as an answer.
///
/// `#[non_exhaustive]` deliberately: `reason` is prose for an operator log
/// line. [`Self::kind`] is its machine-readable twin (issue #1307). A caller
/// that must act differently on a no-pool vs. a timed-out vs. a failed-query
/// shard uses `kind`. The log line still reads `reason`. Adding a third
/// field must not be a breaking change.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct UninspectedShard {
    /// The shard that could not be queried.
    pub shard: ShardId,
    /// Why it could not be queried (no configured pool, connection failure,
    /// query failure), for the operator-facing log line.
    pub reason: String,
    /// The bounded discriminant behind `reason`, for metrics (issue #1307).
    pub kind: UninspectedReasonKind,
}

impl UninspectedShard {
    /// A shard that a fan-out could not read, with the reason for the log
    /// line and its bounded kind.
    ///
    /// A backend outside this crate builds its fan-out answer with it. The
    /// struct is `#[non_exhaustive]`, so it has no literal form there.
    #[must_use]
    pub fn new(shard: ShardId, reason: impl Into<String>, kind: UninspectedReasonKind) -> Self {
        Self {
            shard,
            reason: reason.into(),
            kind,
        }
    }
}

/// Where a `(workflow_name, workflow_id)`-addressed target actually lives.
///
/// Named *location*, not *placement*. That distinction is the whole point of
/// this module. [`crate::shard::ShardPlacement`] is a policy for where **new**
/// work should go, decided before an execution exists. This is an observation
/// of where an **existing** run is. Issue #1146 is what happens when the first
/// answers the second.
///
/// `#[non_exhaustive]`: a design note, not a promise of future variants.
/// `Found` already carries "several live runs" as its `other_live` field
/// (issue #1146). A signal still needs one winner to
/// deliver to. Ranking therefore stays a field on `Found`, not a fork in
/// the enum.
///
/// The still-open gap is issue #1313's race: a run that starts on an
/// already-read shard, mid fan-out. No enum variant can name that. A
/// single fan-out cannot tell it apart from an ordinary complete answer.
/// Closing it needs cross-shard coordination, not a smarter classification
/// here.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TargetLocation {
    /// The key resolves to `run`, which lives on `shard`.
    ///
    /// `run` may be terminal. The caller applies its own semantics to that
    /// (issue #751). A terminal current run fails a signal `not_running` and
    /// satisfies a cancel as a no-op success.
    #[non_exhaustive]
    Found {
        /// The shard whose database holds `run`.
        shard: ShardId,
        /// The winning run under the [`select_resolved_run`] ranking.
        run: ResolvedRun,
        /// Shards that could not be inspected, if any. **Non-empty means this
        /// answer is a live run found over a partial view.** The caller must
        /// decide whether its operation may act on that (issue #1146).
        ///
        /// A **signal** may. Delivering to a live run in hand is real delivery.
        /// Re-delivery is not idempotent without an idempotency key. So
        /// "deliver but stay pending" would duplicate the signal on the retry.
        ///
        /// A **cancel** may act but must not *report*. `ExternalCancelDelivered`
        /// asserts "nothing is running under it" about the whole business key.
        /// `(workflow_name, workflow_id)` uniqueness is shard-local, so the
        /// unread shard may hold another live run. Cancelling is idempotent. The
        /// cancel path cancels what it found and leaves the request pending. A
        /// later **complete** fan-out then makes the assertion.
        uninspected: Vec<UninspectedShard>,
        /// Shards that hold a **further live run** of the same key, besides the
        /// one on `shard` (issue #1146).
        ///
        /// Empty in every healthy deployment. Non-empty is the state
        /// [`merge_locations`] warns about. `(workflow_name, workflow_id)`
        /// uniqueness is shard-local. A key pinned to one shard (#697) and an
        /// unpinned start of the same key on another shard give two live runs.
        /// No single shard's index can see both.
        ///
        /// `run` is still the most recently started of them. That is the
        /// documented "current run" rule, which a **signal** follows. A
        /// **cancel** must not report on a fan-out that saw more than one, for
        /// the same reason as a partial one. Cancelling the newest leaves the
        /// other live, and *that* run then becomes the current run for the key.
        /// So the cancel path cancels what it found, withholds the terminal, and
        /// retries. Each sweep removes one live copy, until none is left and the
        /// answer is unambiguous.
        other_live: Vec<ShardId>,
    },
    /// **Every** expected shard was inspected and none holds a run for this
    /// key. Only this outcome may become a permanent `target_unknown`.
    NotFound,
    /// At least one expected shard could not be inspected, and what *was*
    /// inspected does not settle the question. The caller must retry rather
    /// than conclude anything.
    Indeterminate {
        /// The shards that could not be inspected, ascending by shard id.
        uninspected: Vec<UninspectedShard>,
    },
    /// A keyed signal already landed on `shard`, found while fanning out for
    /// the current run (issue #1318).
    ///
    /// Only ever produced when the caller passed an `idempotency_key`. Each
    /// per-shard probe this fan-out already runs also checks for a prior
    /// delivery of that key. The check runs on the same connection, so it
    /// costs no extra connection. It short-circuits the fan-out at the first
    /// hit. Unlike [`Self::NotFound`], a positive answer does not need every
    /// shard to agree.
    ///
    /// `shard` names where the PRIOR delivery landed. It is deliberately not
    /// the shard of the current run, and that is the gap this closes. A
    /// continue-as-new or a terminate-and-restart can cross shards between
    /// two delivery attempts. That moves the current run, but a signal
    /// already queued under this key must still dedupe. The shard-local
    /// pre-check of [`crate::signal::resolve_and_signal_by_workflow_id`]
    /// cannot see across a shard boundary.
    #[non_exhaustive]
    AlreadyDelivered {
        /// The shard the earlier delivery's signal row lives on.
        shard: ShardId,
    },
}

impl TargetLocation {
    /// The shard holding the resolved run, if the resolution found one.
    #[must_use]
    pub const fn found_shard(&self) -> Option<ShardId> {
        match self {
            Self::Found { shard, .. } => Some(*shard),
            // `AlreadyDelivered` names where a PRIOR delivery landed, not a
            // shard to deliver to now (code review, issue #1318). Answering
            // `None` here keeps that distinction so a future caller of
            // `found_shard` cannot mistake it for a deliverable location.
            Self::AlreadyDelivered { .. } | Self::NotFound | Self::Indeterminate { .. } => None,
        }
    }

    /// May a caller assert something about the **whole business key** from this
    /// answer, as `ExternalCancelDelivered` does when it claims nothing runs
    /// under it?
    ///
    /// Two things can make an answer inauthoritative in that sense. One
    /// predicate covers both, because both have the same consequence: a live
    /// run of this key that the assertion would ignore.
    ///
    /// * a shard that could not be inspected, which **may** hold one; and
    /// * a shard that was inspected and **does** hold one, besides the winner.
    ///
    /// `true` for [`Self::NotFound`] (every shard answered, none holds the key)
    /// and for an unambiguous [`Self::Found`]; `false` for every
    /// [`Self::Indeterminate`].
    ///
    /// This says nothing about whether a caller may *act*. Cancelling the run
    /// in hand is idempotent progress either way. It governs only what may be
    /// recorded.
    ///
    /// # What `true` does not mean (issue #1146)
    ///
    /// It is authoritative over **the observations this fan-out made**, not over
    /// an instant in time. The shards are read sequentially, on separate
    /// connections to separate databases, with no shared snapshot. Postgres has
    /// no cross-shard transaction, and this engine deliberately adds no
    /// coordinator. So a run of the key can start on shard 0 *after* shard 0
    /// answered "nothing" and *before* shard 1 answers. The merge does not see
    /// it. A cancel can then report success while that run is live.
    ///
    /// Two things bound how much that matters. First, it needs two live runs of
    /// one business key. That needs a deployment that mixes pinned and unpinned
    /// starts of the same `workflow_id`. `docs/sharding.md` already asks
    /// operators to avoid that, because `(workflow_name, workflow_id)`
    /// uniqueness is shard-local. Second, it is strictly better than the
    /// pre-#1146 behaviour. That consulted exactly one hash-derived shard, so it
    /// missed a second live run always, not only under a race.
    ///
    /// The cancel path narrows it further, and that rule lives with the route
    /// rather than here. A cancel that ends a live run reports from a LATER
    /// fan-out, which observes the whole window this one ran in. See
    /// `timeout::DeliveryRoute::CrossShard::reverify_after_cancel` (issue
    /// #1313). This predicate is unchanged by that rule. A `true` from it still
    /// means only what the paragraph above says.
    ///
    /// Closing the window outright means cross-shard key uniqueness, which is an
    /// architectural addition rather than a fix — tracked as issue #1313.
    #[must_use]
    pub const fn is_authoritative_for_key(&self) -> bool {
        match self {
            Self::Found {
                uninspected,
                other_live,
                ..
            } => uninspected.is_empty() && other_live.is_empty(),
            Self::NotFound => true,
            // `AlreadyDelivered` answers a delivery-dedup question, not a
            // key-state one. The cancel path is the only caller of this method.
            // Cancel carries no idempotency key, so it never sees this variant.
            // `false` is the conservative default regardless.
            Self::Indeterminate { .. } | Self::AlreadyDelivered { .. } => false,
        }
    }
}

/// The shards a by-business-key resolution must inspect.
///
/// Every shard this process has a pool for, unioned with every shard the router
/// knows about (`readable_shards` plus `default_shard`), ascending and
/// deduplicated.
///
/// The union, not just the local pools, makes [`TargetLocation::Indeterminate`]
/// meaningful. During a shard-add rollout, the router widens `readable_shards`
/// before every process has a pool for the new shard. See the "add a shard"
/// procedure in `docs/sharding.md`. A fan-out that silently omitted such a
/// shard would report a confident `NotFound` for a key that lives there.
/// Naming it here instead turns that into an explicit uninspected shard.
///
/// Falls back to `[ShardId(0)]` when neither a pool nor a router is available,
/// matching the pre-sharding default every other lookup path uses.
#[must_use]
pub fn fanout_shards(pool_shards: &[ShardId], router: Option<&ShardRouter>) -> Vec<ShardId> {
    fanout_shards_from_parts(
        pool_shards,
        router.map(|r| (r.readable_shards(), r.default_shard())),
    )
}

/// [`fanout_shards`], taking the router's placement-relevant parts directly.
///
/// Same rule, same result. Some callers hold a `&ShardRouter` behind a guard or
/// a `Result` they cannot keep borrowed across the call. This form spares them
/// a `ShardRouter` clone. `ShardRouter` owns a `residency_map`, so a clone per
/// management-API request to answer a set question is pure waste.
#[must_use]
pub fn fanout_shards_from_parts(
    pool_shards: &[ShardId],
    router_parts: Option<(&[ShardId], ShardId)>,
) -> Vec<ShardId> {
    let mut shards: std::collections::BTreeSet<ShardId> = pool_shards.iter().copied().collect();
    if let Some((readable, default_shard)) = router_parts {
        shards.extend(readable.iter().copied());
        shards.insert(default_shard);
    }
    if shards.is_empty() {
        shards.insert(ShardId::new(0));
    }
    shards.into_iter().collect()
}

/// Merge a fan-out's per-shard candidates into a single placement (pure, no
/// DB).
///
/// Ranking is delegated to [`select_resolved_run`], the function that the by-id
/// resolution of the management API uses. So the engine and the HTTP surface
/// cannot drift about which run of a business key is "the current one".
///
/// The completeness rules on top of that ranking:
///
/// * A **live (non-terminal) winner is delivered to even when a shard was
///   missed.** Note what this does *not* rest on. `(workflow_name,
///   workflow_id)` uniqueness is shard-local. So two live runs of one key are
///   possible in exactly the topologies this module exists for. Example: pin
///   key K to shard 2 while an unpinned start of K hashes to shard 0. The
///   partial unique index of shard 0 cannot see shard 2. The rule is therefore
///   "deliver to the most recently started live run that was found". A shard
///   that could not be inspected may hold a newer one. That is deliberate and
///   conservative in the direction that matters. A live run in hand is a real
///   target. Withholding delivery because an *unrelated* shard is unreachable
///   would strand a signal whose recipient is right there.
///   [`resolve_location_by_workflow_id_with`] logs the incomplete fan-out, so
///   the ambiguity is visible, not silent.
/// * A **terminal winner with a shard missed is `Indeterminate`.** A terminal
///   run on an inspected shard does not rule out a live run on the shard that
///   was not inspected. The two lead to opposite outcomes for a signal
///   (`not_running` failure vs. delivery).
/// * **No candidates at all with a shard missed is `Indeterminate`**, never
///   `NotFound`.
/// * **A `keyed` request with a shard missed is always `Indeterminate`**,
///   live winner or not (issue #1318, code review on PR #1593). The
///   idempotency-key check this fan-out runs alongside run resolution only
///   covers the shards it actually reached. A shard it could not reach might
///   hold the prior delivery the key names. Delivering fresh to a live
///   winner found elsewhere would then double-deliver. `keyed` is `false` for
///   a cancel (no idempotency-key concept) and for an unkeyed signal. Neither
///   loses the live-winner-wins rule above.
///
/// [`resolve_location_by_workflow_id_with`]: crate::external_target_location::resolve_location_by_workflow_id_with
#[must_use]
pub fn merge_locations(
    candidates: Vec<(ShardId, ResolvedRun)>,
    uninspected: Vec<UninspectedShard>,
    keyed: bool,
) -> TargetLocation {
    let runs: Vec<ResolvedRun> = candidates.iter().map(|(_, run)| run.clone()).collect();
    let Some(winner) = select_resolved_run(runs) else {
        return if uninspected.is_empty() {
            TargetLocation::NotFound
        } else {
            TargetLocation::Indeterminate { uninspected }
        };
    };

    if !uninspected.is_empty() && (keyed || crate::erase::is_terminal_state(&winner.state)) {
        return TargetLocation::Indeterminate { uninspected };
    }

    // Any OTHER live run of this key that a shard answered with. It is
    // reachable only when the winner itself is live (the ranking prefers live).
    // It needs the topologies this module exists for: an explicit pin plus an
    // unpinned start of the same key. Shard-local uniqueness cannot see it, so
    // the fan-out is the first thing in the engine that can.
    let other_live: Vec<ShardId> = candidates
        .iter()
        .filter(|(_, run)| {
            run.exec_id != winner.exec_id && !crate::erase::is_terminal_state(&run.state)
        })
        .map(|(shard, _)| *shard)
        .collect();
    if !other_live.is_empty() {
        tracing::warn!(
            winner_shard = ?candidates
                .iter()
                .find(|(_, run)| run.exec_id == winner.exec_id)
                .map(|(shard, _)| *shard),
            ?other_live,
            "by-id resolution found more than one LIVE run of this business key; \
             (workflow_name, workflow_id) uniqueness is shard-local, so this is \
             reachable by pinning a key to one shard while an unpinned start of it \
             hashes to another"
        );
    }

    // `select_resolved_run` returns one of the candidates verbatim, so the
    // owning shard is the one that contributed it. Match on `exec_id`, a UUID
    // primary key unique across every shard, not on the whole struct. The
    // fallback is unreachable while `select_resolved_run` returns one of its
    // inputs. If that changes, the shard bits of the id are the closest answer.
    let shard = candidates
        .into_iter()
        .find(|(_, run)| run.exec_id == winner.exec_id)
        .map_or_else(|| winner.exec_id.shard(), |(shard, _)| shard);
    TargetLocation::Found {
        shard,
        run: winner,
        uninspected,
        other_live,
    }
}

/// Whether a `(workflow_name, workflow_id)` key is held by a live run
/// anywhere. For a caller deciding whether a cross-shard operation on that
/// key is safe (issue #1308).
///
/// Replaces a hash-based *prediction* of where the key would resolve. Uses an
/// *observation* of where it actually lives instead, via the same fan-out
/// [`resolve_location_by_workflow_id_with`] uses for by-id delivery.
///
/// `#[non_exhaustive]`: [`TargetLocation`] may grow an ambiguous-live-runs
/// verdict (see its own doc comment). A caller that must react to it
/// differently from [`Self::Occupied`] should not compile silently once it
/// does.
///
/// [`resolve_location_by_workflow_id_with`]: crate::external_target_location::resolve_location_by_workflow_id_with
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CrossShardOccupancy {
    /// No shard holds a run of the key in a state that still occupies it —
    /// see [`workflow_id_slot_is_released`]. The caller's
    /// operation may proceed.
    Free,
    /// A run of the key already occupies the uniqueness slot, on `shard`.
    /// Not only a live run: an ordinary terminal one (`COMPLETED`, `FAILED`,
    /// `CANCELLED`, `TIMED_OUT`) occupies it too, matching
    /// `resolve_successor_slot` and the re-run `RejectDuplicate` check. Only
    /// `CONTINUED_AS_NEW` and `TERMINATED` release it. The caller must not
    /// create a second row under this key.
    Occupied {
        /// The shard holding the occupying run.
        shard: ShardId,
    },
    /// A shard could not be inspected, so occupancy is unknown. The caller
    /// must fail closed — matching the pre-#1308 hash-based rejection —
    /// rather than risk two runs sharing one business key.
    Indeterminate {
        /// The shards that could not be inspected.
        uninspected: Vec<UninspectedShard>,
    },
}

/// Pure decision behind [`check_cross_shard_occupancy`], split out so it is
/// unit-testable without a database.
///
/// Deliberately does NOT go through [`merge_locations`]'s single-winner
/// ranking. Delivery asks "which run is the current one", so picking the
/// most recently started candidate is correct there. Occupancy asks a
/// different question: "does ANY candidate still occupy the key". Answering
/// that from the ranked winner alone is wrong. A newer *released* row on one
/// shard (issue #1308 review finding) can outrank an older *unreleased* one
/// on another. That hides the very occupant this check exists to find. So
/// this scans every candidate directly, using
/// [`workflow_id_slot_is_released`]. That is narrower than
/// [`crate::erase::is_terminal_state`], which governs replay and delivery,
/// not uniqueness.
///
/// An unreleased candidate settles the question immediately: `Occupied`, even
/// over an incomplete fan-out, since occupancy is already proven. Only when
/// every candidate found is released does an uninspected shard matter — it
/// might hold an unreleased one — so that case is `Indeterminate`.
///
/// [`check_cross_shard_occupancy`]: crate::external_target_location::check_cross_shard_occupancy
#[must_use]
pub fn classify_occupancy_from_candidates(
    candidates: &[(ShardId, ResolvedRun)],
    uninspected: Vec<UninspectedShard>,
) -> CrossShardOccupancy {
    if let Some(shard) = candidates
        .iter()
        .find(|(_, run)| !workflow_id_slot_is_released(&run.state))
        .map(|(shard, _)| *shard)
    {
        return CrossShardOccupancy::Occupied { shard };
    }
    if uninspected.is_empty() {
        CrossShardOccupancy::Free
    } else {
        CrossShardOccupancy::Indeterminate { uninspected }
    }
}

/// May a delivery to `target` be attempted **inline** (issue #1146)?
///
/// "Inline" means inside the caller's own decision transaction, on the caller's
/// own shard connection, rather than left to the cross-shard outbox.
///
/// * An [`ExternalTarget::ExecutionId`] may, exactly when its
///   encoded shard is the caller's. Unchanged from issue #492/#751: the id is
///   authoritative, so this comparison can never be wrong.
/// * An [`ExternalTarget::WorkflowId`] may only in a
///   **single-shard** deployment.
///
/// The `WorkflowId` rule is the deliberate part. Inline delivery resolves the
/// business key against the shard of the caller alone.
/// `(workflow_name, workflow_id)` uniqueness is *shard-local*. So in a
/// multi-shard deployment, the shard of the caller can hold a stale
/// **terminal** run of the key while the live run sits elsewhere. Inline
/// delivery from that view records
/// `ExternalSignalFailed { reason_code: "not_running" }` against a running
/// target. That record is permanent in the append-only history of the caller.
/// The previous rule compared the shard of the caller against the rendezvous
/// hash of the key. It did not prevent this. The hash lands on the shard of the
/// caller for 1-in-N keys, wherever the target was actually placed.
///
/// With one shard, the view of the caller *is* the whole deployment, so the
/// hazard cannot arise. Single-shard deployments keep inline delivery and are
/// byte-for-byte unchanged. That covers every pre-sharding deployment, and the
/// default. Multi-shard deployments defer to the outbox. That costs one sweep
/// of latency on an already-asynchronous path. Most of them went there
/// already. The pre-#1146 rule sent every key whose hash missed the shard of
/// the caller, `(N-1)/N` of them, down exactly this path.
#[must_use]
pub fn inline_delivery_allowed(
    target: &crate::types::ExternalTarget,
    caller_shard: ShardId,
    multi_shard: bool,
) -> bool {
    match target {
        ExternalTarget::ExecutionId(id) => id.shard() == caller_shard,
        ExternalTarget::WorkflowId { .. } => !multi_shard,
    }
}

/// A single candidate run resolved for a `(workflow_name, workflow_id)` pair
/// on one shard (issue #805).
///
/// Deliberately lightweight — only the fields the "latest run" ranking needs —
/// so business-id resolution never loads a full `WorkflowExecution`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRun {
    /// The internal execution id of the resolved run.
    pub exec_id: ExecutionId,
    /// The run's execution state (e.g. `RUNNING`, `COMPLETED`).
    pub state: String,
    /// When the run started; used to break ties among terminal runs.
    pub started_at: jiff::Timestamp,
}

/// Pick the single best "latest run" from per-shard candidates (issue #805).
///
/// Ranking, matching the business-id resolution rule:
/// 1. the **non-terminal** candidate with the greatest `started_at`. This is
///    an active run, and at most one should exist per
///    `(workflow_name, workflow_id)`.
/// 2. otherwise the **most recent terminal** run by `started_at`.
/// 3. otherwise `None`.
///
/// Pure and no-DB: the plugin resolver fans out across shards, collects each
/// shard's best candidate, and calls this to pick the global winner. Terminal
/// classification delegates to [`crate::erase::is_terminal_state`] so it cannot
/// drift from the rest of the engine.
#[must_use]
pub fn select_resolved_run(candidates: Vec<ResolvedRun>) -> Option<ResolvedRun> {
    if let Some(active) = candidates
        .iter()
        .filter(|c| !crate::erase::is_terminal_state(&c.state))
        .max_by_key(|c| c.started_at)
        .cloned()
    {
        return Some(active);
    }
    candidates.into_iter().max_by_key(|c| c.started_at)
}

/// Whether `state` releases the `(workflow_name, workflow_id)` uniqueness
/// slot (issue #1308).
///
/// Exactly `CONTINUED_AS_NEW` and `TERMINATED` — the two states the partial
/// unique index `harvest_we_workflow_name_workflow_id_active_key` excludes.
/// An ordinary terminal run (`COMPLETED`, `FAILED`, `CANCELLED`,
/// `TIMED_OUT`) still occupies the key: `worker::resolve_successor_slot` and
/// the re-run `RejectDuplicate` check both reject on it.
///
/// This is narrower than [`crate::erase::is_terminal_state`], which governs
/// replay and delivery semantics, not uniqueness. A cross-shard occupancy
/// check must use this definition, not that one. Otherwise it disagrees with
/// the same-shard checks it stands in for.
#[must_use]
pub fn workflow_id_slot_is_released(state: &str) -> bool {
    matches!(state, "CONTINUED_AS_NEW" | "TERMINATED")
}

/// The shard that owns `target` under `router`, as a placement prediction.
///
/// An [`ExternalTarget::ExecutionId`] carries its shard. An
/// [`ExternalTarget::WorkflowId`] gets the shard that a fresh unpinned start
/// of its key would take. That is not where the key lives. The Postgres
/// wrapper `crate::shard::external_target_owning_shard` documents the gap.
///
/// Returns `None` for a `WorkflowId` target when `router` is `None`.
#[must_use]
pub fn external_target_owning_shard(
    target: &ExternalTarget,
    router: Option<&ShardRouter>,
) -> Option<ShardId> {
    match target {
        ExternalTarget::ExecutionId(id) => Some(id.shard()),
        ExternalTarget::WorkflowId {
            workflow_name,
            workflow_id,
        } => router.map(|router| router.pick_for_new_workflow(workflow_name, workflow_id)),
    }
}
