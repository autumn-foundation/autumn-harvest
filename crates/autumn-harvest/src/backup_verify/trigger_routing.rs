//! Routes recorded completion-trigger fires to the shard that must hold their target.

use jiff::Timestamp;
use uuid::Uuid;

use super::MAX_FINDING_SAMPLES;

/// One completion-trigger fire the source shard recorded as delivered
/// (`harvest_completion_trigger_fires.outcome IS NULL`).
///
/// `target_shard` is `Some` when the fires row itself recorded the shard
/// the relay resolved at fire time (issue #1401 migration). It is `None`
/// for a fire predating that migration, in which case
/// [`route_trigger_fires`] falls back to re-deriving it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ResolvedFire {
    pub(super) source_exec_id: Uuid,
    pub(super) trigger_id: Uuid,
    pub(super) fired_at: Timestamp,
    pub(super) target_workflow_name: String,
    pub(super) target_shard: Option<i32>,
}

/// A [`ResolvedFire`] resolved to a concrete target shard, pending
/// adjudication. `target_shard == source_shard` for a RECORDED same-shard
/// fire (issue #1401). The trigger fire and the target start
/// commit atomically in that case. A restore containing the fire
/// necessarily contains the target's initial creation too. That fact
/// changes what adjudication means, not whether it happens.
/// `resolve_trigger_fires` routes such a fire to
/// `probes::adjudicate_same_shard_fires` instead of the cross-shard path,
/// since ordinary absence carries no relay-loss signal for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PendingTriggerFire {
    pub(super) source_shard: i32,
    pub(super) source_exec_id: Uuid,
    trigger_id: Uuid,
    pub(super) target_workflow_name: String,
    pub(super) target_workflow_id: String,
    pub(super) target_shard: i32,
    pub(super) fired_at: Timestamp,
}

/// Route each fire to its target shard and drop the same-shard ones.
///
/// `target_workflow_id` replicates `completion_trigger.rs` exactly:
/// `format!("completion-trigger-{trigger_id}-{source_exec_id}")`.
///
/// The target shard PREFERS `fire.target_shard` -- the shard the relay
/// itself resolved and persisted at fire time (issue #1401 migration).
/// That is the historical fact, not a reconstruction, so it is immune to a
/// shard drain or rebalance that happened after the fire.
///
/// For a fire predating that migration (`target_shard: None`), this falls
/// back to `router.pick_for_new_workflow(target_workflow_name,
/// target_workflow_id)`. This is the same rendezvous hash the live relay
/// used, re-derived rather than read.
///
/// `router` must cover every shard the live fleet can route to for that
/// fallback to be trustworthy. A router built from a partial fleet can
/// pick a different shard than production did. This is the same "supply
/// every shard" assumption the event-reference scan already carries (see
/// [`FindingClass::UninspectedShardReference`](super::FindingClass::UninspectedShardReference)).
///
/// The fallback also cannot see a HISTORICAL shard drain: readable, not
/// writable, at fire time but not now. This is the same
/// placement-vs-location caveat `shard::external_target_owning_shard`
/// documents. It is a residual limitation for pre-migration data only.
///
/// A RECORDED same-shard fire (`fire.target_shard == Some(source_shard)`)
/// is still adjudicated, not dropped outright (issue #1401). The
/// atomic-commit fact only proves the target was CREATED there. A shard
/// rebalance after the fire can move the live row elsewhere. It leaves a
/// `MIGRATED` seal under the same business key on `source_shard` -- the
/// same forwarding-seal shape `probes::matching_workflow_executions`
/// already guards against for cross-shard fires. Routing it through
/// `pending` like any other fire, with `target_shard` equal to
/// `source_shard`, gets it that same protection for free.
///
/// A RE-DERIVED pick that happens to equal `source_shard` is different
/// (issue #1401). The same historical-drain blind spot
/// can point the fallback at the wrong CROSS-shard target. It can just as
/// easily land the pick on `source_shard` by coincidence. That would
/// silently drop a fire that was actually lost. Unlike the RECORDED case,
/// this pick is not a historical fact, so adjudicating it against
/// `source_shard` would not even be checking the right place. Such a fire
/// goes to `uncertain` instead of being silently skipped or adjudicated
/// against a shard pick this function cannot vouch for.
pub(super) struct RoutedTriggerFires {
    pub(super) pending: Vec<PendingTriggerFire>,
    /// A pre-migration fire whose re-derived shard landed on its own
    /// source shard -- a same-shard conclusion this function cannot
    /// trust. Sample identifiers, for a [`FindingClass::CompletionTriggerFireUnproven`](super::FindingClass::CompletionTriggerFireUnproven).
    /// Bounded at [`MAX_FINDING_SAMPLES`] as it accumulates; `uncertain_count`
    /// stays exact regardless (issue #1401). This mirrors the bounded sample
    /// lists of `TriggerFireBuckets`.
    pub(super) uncertain: Vec<String>,
    pub(super) uncertain_count: u64,
}

pub(super) fn route_trigger_fires(
    fires: Vec<(i32, ResolvedFire)>,
    router: &crate::shard::ShardRouter,
) -> RoutedTriggerFires {
    let mut pending = Vec::new();
    let mut uncertain = Vec::new();
    let mut uncertain_count: u64 = 0;
    for (source_shard, fire) in fires {
        let target_workflow_id = crate::completion_trigger::target_workflow_id(
            fire.trigger_id,
            crate::types::ExecutionId::from_uuid(fire.source_exec_id),
        );
        let (target_shard, reconstructed) = match fire.target_shard {
            Some(shard) => (shard, false),
            None => (
                router
                    .pick_for_new_workflow(&fire.target_workflow_name, &target_workflow_id)
                    .as_i32(),
                true,
            ),
        };
        if target_shard == source_shard && reconstructed {
            if uncertain.len() < MAX_FINDING_SAMPLES {
                uncertain.push(format!(
                    "{target_workflow_id} (fired by {} on shard {source_shard}; \
                     pre-migration fire, re-derived shard pick cannot be trusted to \
                     rule out a cross-shard relay)",
                    fire.source_exec_id
                ));
            }
            uncertain_count += 1;
            continue;
        }
        // A RECORDED same-shard fire (`target_shard == source_shard`,
        // `!reconstructed`) falls through to here instead of being dropped
        // (issue #1401). It still needs the MIGRATED-seal check
        // below, in case the target has since rebalanced away.
        pending.push(PendingTriggerFire {
            source_shard,
            source_exec_id: fire.source_exec_id,
            trigger_id: fire.trigger_id,
            target_workflow_name: fire.target_workflow_name,
            target_workflow_id,
            target_shard,
            fired_at: fire.fired_at,
        });
    }
    RoutedTriggerFires {
        pending,
        uncertain,
        uncertain_count,
    }
}

/// Is an absent completion-trigger target a PROVEN loss, given the target
/// shard's own restore-point proxy?
///
/// The relay can only start the target AT OR AFTER `fired_at`. `fired_at`
/// is set when the source recorded the fire, before any relay attempt. So a
/// target shard whose newest event PREDATES `fired_at` cannot possibly
/// contain the delivery, PROVIDED that newest-event timestamp itself is
/// trustworthy.
///
/// `fired_at` and `target_latest_event_at` come from TWO DIFFERENT
/// Postgres hosts' clocks in a multi-shard deployment (issue #1401).
/// A raw `<` comparison would treat any clock skew between
/// them as proof of loss. `max_skew_secs` is the same operator-configured
/// tolerance [`FindingClass::RestorePointSkew`](super::FindingClass::RestorePointSkew) already uses to flag
/// excessive cross-shard skew. A gap smaller than that tolerance is never
/// trusted as proof here either. The gap must exceed the skew bound the
/// deployment already vouches for.
///
/// Otherwise, absence stays ambiguous: the target shard has progressed past
/// `fired_at`, or carries no event to compare at all. It may be ordinary
/// retention -- the run completed and was collected. The caller already
/// checked for a `harvest_execution_summaries` row (durable proof) before
/// reaching this function. This is the fallback for when no such row
/// exists, resolved from the fire's own `fired_at` instead (issue #1401).
/// This is the same evidentiary gap [`FindingClass::RetentionUnproven`](super::FindingClass::RetentionUnproven)
/// names for a recorded child terminal or delivered effect.
///
/// Residual limitation (issue #1401). A target that
/// ran, completed, and was retention-collected with no other traffic on
/// its shard afterward can itself have been the shard's newest event. Its
/// deletion then pulls the visible newest-event timestamp back to before
/// `fired_at`. This proxy then misreads a coherent restore as decisive
/// loss.
///
/// `harvest_execution_summaries` (checked by the caller first) closes
/// this, but only within its own retention horizon.
/// `retention::purge_expired_summaries` deletes a non-migration-target
/// summary once it ages past `summary_age`.
/// `retention::purge_expired_trigger_fires` deletes the fire row at the
/// same horizon (issue #1676). A fire never outlives its target's summary,
/// so this scan does not see it.
///
/// The gap remains when summaries are disabled. No summary then proves a
/// delivered fire, and no fire row is deleted. With unbounded summaries,
/// the summary check always wins, but fire rows also stay.
///
/// A fire also stays while its source execution row exists. That row can
/// outlive the summary when `summary_age` is not above the history horizon.
#[must_use]
pub(super) fn absence_is_decisive_loss(
    fired_at: Timestamp,
    target_latest_event_at: Option<Timestamp>,
    max_skew_secs: i64,
) -> bool {
    // `VerifyOptions::max_skew_secs` is a public, unvalidated field (issue
    // #1401). A negative value would flip this comparison's
    // direction. A target shard AHEAD of `fired_at` would then read as
    // decisive loss instead of proof of life. Floor it at zero: a
    // negative tolerance means "no tolerance", not "invert the check".
    let max_skew_secs = max_skew_secs.max(0);
    // A very large positive value overflowed `chrono::Duration::seconds`
    // and panicked (issue #1401). That aborted the whole verify run instead
    // of returning an undetermined report. `SignedDuration::from_secs` holds
    // every `i64`, so it cannot panic. A value past the span of two
    // timestamps means "tolerate anything", the safe reading of an
    // unbounded skew allowance.
    let max_skew = jiff::SignedDuration::from_secs(max_skew_secs);
    matches!(
        target_latest_event_at,
        Some(latest) if fired_at - latest > max_skew
    )
}
