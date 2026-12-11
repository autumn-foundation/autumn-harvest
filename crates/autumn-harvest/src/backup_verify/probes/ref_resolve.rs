//! Cross-shard adjudication of child and external references.

use diesel::OptionalExtension as _;
use diesel::sql_types::{Integer, Nullable, Text};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use uuid::Uuid;

use super::{
    EffectVerdict, ExistsRow, ExternalEffect, Finding, FindingClass, PendingRef, RefKind,
    ShardTarget, StateRow, SuccessorRow, connect_read_only,
};

/// The per-reference adjudication buckets for one owning shard.
#[derive(Default)]
pub(super) struct RefBuckets {
    missing_child: Vec<String>,
    rolled_back: Vec<String>,
    missing_external: Vec<String>,
    pending_external: Vec<String>,
    lookup_errors: Vec<String>,
    lost_effect: Vec<String>,
    unverifiable_effect: Vec<String>,
    retention_unproven: Vec<String>,
}

/// Which of the given execution ids have a `harvest_execution_summaries`
/// row, in ONE round trip (issue #1704 follow-up).
///
/// Proves retention collected a target: absence from the returned set
/// means the absence is unexplained. It could still be retention
/// (summaries are opt-in, issue #752), but nothing here proves it.
///
/// Mirrors [`matching_execution_states`]'s `= ANY($1)` shape, a few
/// lines above it in this same file. `adjudicate_refs`'s state lookup
/// was batched for issue #1704; this lookup, its sibling in the same
/// function, was left per-reference until now. The caller chunks at
/// [`WORKFLOW_KEY_LOOKUP_CHUNK`] -- this function does not chunk
/// internally, matching every other batched lookup in this file.
async fn matching_retention_summaries(
    conn: &mut AsyncPgConnection,
    targets: &[Uuid],
) -> Result<std::collections::HashSet<Uuid>, diesel::result::Error> {
    #[derive(diesel::QueryableByName)]
    struct ExecutionIdRow {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        execution_id: Uuid,
    }
    let rows: Vec<ExecutionIdRow> = diesel::sql_query(
        "SELECT execution_id FROM harvest_execution_summaries WHERE execution_id = ANY($1)",
    )
    .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(targets)
    .load(conn)
    .await?;
    Ok(rows.into_iter().map(|r| r.execution_id).collect())
}

/// One chunk's retention-summary proof, pre-fetched in a single batch
/// call (issue #1704 follow-up).
///
/// Targets are exactly the references [`adjudicate_refs`]'s retention
/// branch will look at: a `ChildTerminalRecorded` or
/// `ExternalEffectDelivered` kind, absent from `states`. Split out of
/// `adjudicate_refs` to keep that function's own line count under
/// clippy's `too_many_lines` bound; the split changes no behavior.
async fn retention_present_for_chunk(
    conn: &mut AsyncPgConnection,
    chunk: &[&PendingRef],
    states: &std::collections::HashMap<Uuid, String>,
) -> Result<std::collections::HashSet<Uuid>, diesel::result::Error> {
    let targets: Vec<Uuid> = chunk
        .iter()
        .filter(|r| {
            matches!(
                r.kind,
                RefKind::ChildTerminalRecorded | RefKind::ExternalEffectDelivered(_)
            ) && !states.contains_key(&r.target)
        })
        .map(|r| r.target)
        .collect();
    if targets.is_empty() {
        return Ok(std::collections::HashSet::new());
    }
    matching_retention_summaries(conn, &targets).await
}

/// One `(workflow_name, workflow_id)` business key, matched against a
/// batch of candidates via `UNNEST` (issue #1401).
#[derive(diesel::QueryableByName)]
struct WorkflowKeyRow {
    #[diesel(sql_type = Text)]
    workflow_name: String,
    #[diesel(sql_type = Text)]
    workflow_id: String,
}

/// Cap on fires [`adjudicate_trigger_fires`](super::trigger_resolve::adjudicate_trigger_fires) adjudicates per round trip
/// (issue #1401). With summaries disabled or
/// unbounded, `harvest_completion_trigger_fires` has no cleanup.
/// The preceding scan admits up to
/// [`MAX_TRIGGER_FIRE_SCAN_PAGES`](super::trigger_scan::MAX_TRIGGER_FIRE_SCAN_PAGES) pages. A shard whose fires are ALL
/// confirmed-delivered can put every one of them in a single batch.
/// Unbounded, a 255-byte-name fleet at that scale turns one `UNNEST`
/// call into a hundreds-of-megabytes request. It would also hold every
/// name, id, and matched key in memory at once. Chunking the CALLER's
/// batch, not just the query, bounds both.
pub(super) const WORKFLOW_KEY_LOOKUP_CHUNK: usize = 1_000;

/// One matched `harvest_workflow_executions` business key, along with
/// whether EVERY row under it is a `MIGRATED` forwarding seal (issue
/// #1401).
#[derive(diesel::QueryableByName)]
pub(super) struct WorkflowExecutionMatchRow {
    #[diesel(sql_type = Text)]
    pub(super) workflow_name: String,
    #[diesel(sql_type = Text)]
    pub(super) workflow_id: String,
    #[diesel(sql_type = diesel::sql_types::Bool)]
    pub(super) all_migrated: bool,
    /// The seal's forwarding shard, when `all_migrated`. A completion-
    /// trigger target's business key is a one-time id (issue #1401). In
    /// practice at most one row exists per key. `MAX` is a
    /// deterministic pick if that assumption is ever violated. `NULL`
    /// when `all_migrated` is false -- the caller never needs it then.
    #[diesel(sql_type = Nullable<Integer>)]
    pub(super) migrated_to_shard: Option<i32>,
}

/// Like [`matching_workflow_keys`] against `harvest_workflow_executions`,
/// but distinguishes a genuine row from a `MIGRATED` forwarding seal.
///
/// A completion-trigger fire's target shard is a historical fact
/// (persisted at relay time) or a reconstruction against CURRENT
/// topology (a pre-migration fire). Either way, it names the shard the
/// target STARTED on. A shard rebalance since then can move the live
/// row to a different shard. It leaves a `MIGRATED` seal behind under
/// the SAME business key -- present, but a forwarding pointer, not the
/// run. That seal proves the key was claimed. It does not prove the
/// runnable target survived THIS restore, since the actual row is not
/// on this shard's snapshot at all. UNLESS the reconciler already
/// observed the live copy reach a terminal state. That state is
/// `migrated_run_terminal_at IS NOT NULL` (issue #1401), and
/// is durable proof of delivery in its own right. Such a row then
/// counts as a genuine match here, not a seal still needing to be
/// chased. `all_migrated` is true only when every matched row under a
/// key is an UNRECONCILED seal. A key with at least one non-seal or
/// already-reconciled row (the common case) still reads as a genuine
/// match.
pub(super) async fn matching_workflow_executions(
    conn: &mut AsyncPgConnection,
    names: &[String],
    ids: &[String],
) -> Result<Vec<WorkflowExecutionMatchRow>, diesel::result::Error> {
    diesel::sql_query(
        "SELECT e.workflow_name, e.workflow_id, \
                 bool_and(e.state = 'MIGRATED' AND e.migrated_run_terminal_at IS NULL) \
                   AS all_migrated, \
                 MAX(e.migrated_to_shard) AS migrated_to_shard \
             FROM harvest_workflow_executions e \
             JOIN UNNEST($1::text[], $2::text[]) AS t(workflow_name, workflow_id) \
               ON e.workflow_name = t.workflow_name AND e.workflow_id = t.workflow_id \
             GROUP BY e.workflow_name, e.workflow_id",
    )
    .bind::<diesel::sql_types::Array<Text>, _>(names)
    .bind::<diesel::sql_types::Array<Text>, _>(ids)
    .load(conn)
    .await
}

/// Which of the given business keys exist in `table_name`, in ONE
/// round trip.
///
/// `table_name` is never caller input. Both call sites below pass a
/// fixed literal. String interpolation here carries no injection
/// surface, matching every other dynamic-SQL helper in this file.
///
/// `UNNEST($1::text[], $2::text[])` pairs `names[i]` with `ids[i]`
/// positionally. The caller is responsible for keeping `names`/`ids`
/// within [`WORKFLOW_KEY_LOOKUP_CHUNK`] -- this function does not
/// chunk internally. A completion-trigger fire has no target execution
/// id to look up by -- it is minted only at start time. The business
/// key is the only handle this tool has for either
/// `harvest_workflow_executions` or `harvest_execution_summaries`.
/// Both are keyed here the same way.
pub(super) async fn matching_workflow_keys(
    conn: &mut AsyncPgConnection,
    table_name: &str,
    names: &[String],
    ids: &[String],
) -> Result<std::collections::HashSet<(String, String)>, diesel::result::Error> {
    let rows: Vec<WorkflowKeyRow> = diesel::sql_query(format!(
        "SELECT DISTINCT e.workflow_name, e.workflow_id \
             FROM {table_name} e \
             JOIN UNNEST($1::text[], $2::text[]) AS t(workflow_name, workflow_id) \
               ON e.workflow_name = t.workflow_name AND e.workflow_id = t.workflow_id"
    ))
    .bind::<diesel::sql_types::Array<Text>, _>(names)
    .bind::<diesel::sql_types::Array<Text>, _>(ids)
    .load(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| (r.workflow_name, r.workflow_id))
        .collect())
}

/// One execution id's state, matched via `= ANY($1)` (issue #1704,
/// mirroring the completion-trigger-fire batching `matching_workflow_executions`
/// already established for issue #1401).
#[derive(diesel::QueryableByName)]
struct ExecutionStateRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: Uuid,
    #[diesel(sql_type = Text)]
    state: String,
}

/// Which of the given execution ids exist, and their state, in ONE round
/// trip (issue #1704).
///
/// The caller chunks at [`WORKFLOW_KEY_LOOKUP_CHUNK`] -- this function
/// does not chunk internally, matching [`matching_workflow_keys`]'s own
/// contract.
async fn matching_execution_states(
    conn: &mut AsyncPgConnection,
    ids: &[Uuid],
) -> Result<std::collections::HashMap<Uuid, String>, diesel::result::Error> {
    let rows: Vec<ExecutionStateRow> =
        diesel::sql_query("SELECT id, state FROM harvest_workflow_executions WHERE id = ANY($1)")
            .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(ids)
            .load(conn)
            .await?;
    Ok(rows.into_iter().map(|r| (r.id, r.state)).collect())
}

/// Look up every reference's target on its owning shard and bucket the
/// verdict. Split out of `resolve_refs` so the per-shard connection
/// handling and the per-reference verdict logic stay separately readable.
///
/// The state lookup itself is batched, `= ANY($1)` per
/// [`WORKFLOW_KEY_LOOKUP_CHUNK`]-sized chunk of `owned`, not one
/// `WHERE id = $1` round trip per reference (issue #1704). A restore
/// drill's cross-shard reference set can reach into the thousands for a
/// busy fan-out workflow. `adjudicate_trigger_fires` was already
/// rewritten to avoid this exact query class, for issue #1401. That fix
/// was never carried over to this, its older sibling. Chunking (rather
/// than one whole-shard batch) bounds request and result-set size the
/// same way it does there. Each chunk's state map is adjudicated and
/// discarded before the next chunk's lookup starts. This matches how
/// `adjudicate_trigger_fires` discards its own per-chunk keys. Otherwise
/// the chunk bound would cap round-trip size only.
/// It would not bound the aggregate map this function holds for the
/// whole reference set.
///
/// The retention-summary proof a few lines below is batched the same way
/// (issue #1704 follow-up). Every reference in the chunk whose target row
/// is absent resolves through one shared `= ANY($1)` call to
/// [`matching_retention_summaries`]. That replaces one `EXISTS` round
/// trip per such reference. A restore drill against a backup old enough
/// for retention to have already run is common, not rare. For a
/// `ChildTerminalRecorded` reference set, this branch is the ordinary
/// case, not an edge case.
pub(super) async fn adjudicate_refs(
    conn: &mut AsyncPgConnection,
    owned: &[&PendingRef],
) -> RefBuckets {
    let mut out = RefBuckets::default();

    for chunk in owned.chunks(WORKFLOW_KEY_LOOKUP_CHUNK) {
        let ids: Vec<Uuid> = chunk.iter().map(|r| r.target).collect();
        // A chunk-level failure marks every reference in that chunk as a
        // lookup error rather than aborting the whole batch, mirroring
        // `adjudicate_trigger_fire_chunk`'s per-chunk error handling.
        let states = match matching_execution_states(conn, &ids).await {
            Ok(found) => found,
            Err(e) => {
                for r in chunk {
                    out.lookup_errors
                        .push(format!("{} lookup failed: {e}", r.target));
                }
                continue;
            }
        };

        // Pre-resolve retention-summary proof for the whole chunk before
        // the per-reference match below. That match then only ever reads
        // an already-fetched set. It never awaits a query of its own.
        let retention_present = retention_present_for_chunk(conn, chunk, &states).await;

        for r in chunk {
            // Absent from `states` means zero rows matched -- the batched
            // equivalent of the old `.optional()` `None` branch.
            let state: Option<String> = states.get(&r.target).cloned();

            match (&r.kind, state) {
                (RefKind::AwaitedChild, None) => {
                    out.missing_child.push(format!(
                        "{} (awaited by {} on shard {})",
                        r.target, r.source_exec, r.source_shard
                    ));
                }
                (RefKind::ChildTerminalRecorded, Some(s))
                    if !crate::erase::is_terminal_state(&s) =>
                {
                    out.rolled_back.push(format!(
                        "{} is {s} on shard {} but {} on shard {} recorded its terminal",
                        r.target, r.owner_shard, r.source_exec, r.source_shard
                    ));
                }
                // A recorded child terminal whose execution row exists AND is
                // itself terminal matches what the owner recorded -- clean.
                (RefKind::ChildTerminalRecorded | RefKind::AwaitedChild, Some(_)) => {}
                // The execution row is gone entirely. Ordinary retention is
                // ONE explanation. A target shard restored to before the
                // execution ever existed is another. This tool cannot tell
                // them apart without a durable marker. A retention summary is
                // that marker. Present, it proves retention and the
                // reference stays silent exactly as before. Absent, the
                // absence is reported rather than assumed benign (issue
                // #1205).
                (RefKind::ChildTerminalRecorded | RefKind::ExternalEffectDelivered(_), None) => {
                    match &retention_present {
                        Ok(present) if present.contains(&r.target) => {}
                        Ok(_) => out.retention_unproven.push(format!(
                            "{} (referenced by {} on shard {}; absent with no \
                             retention summary on shard {})",
                            r.target, r.source_exec, r.source_shard, r.owner_shard
                        )),
                        Err(e) => out
                            .lookup_errors
                            .push(format!("{} retention-summary lookup failed: {e}", r.target)),
                    }
                }
                (RefKind::ExternalTarget, None) => {
                    out.missing_external.push(format!(
                        "{} (requested by {} on shard {})",
                        r.target, r.source_exec, r.source_shard
                    ));
                }
                (RefKind::ExternalTarget, Some(_)) => {
                    out.pending_external.push(format!(
                        "{} (requested by {} on shard {})",
                        r.target, r.source_exec, r.source_shard
                    ));
                }
                (RefKind::ExternalEffectDelivered(effect), Some(s)) => {
                    match effect_verdict(conn, r.target, effect, &s).await {
                        Ok(EffectVerdict::Survived) => {}
                        Ok(EffectVerdict::Unverifiable) => {
                            out.unverifiable_effect.push(format!(
                                "{} unkeyed signal delivered by {} on shard {} cannot be \
                                 identified on shard {} (a signal of that name is present, \
                                 but the engine records no per-delivery identity)",
                                r.target, r.source_exec, r.source_shard, r.owner_shard
                            ));
                        }
                        Ok(EffectVerdict::Lost) => out.lost_effect.push(format!(
                            "{} {} delivered by {} on shard {} left no trace on shard {} \
                             (target is {s})",
                            effect.label(),
                            r.target,
                            r.source_exec,
                            r.source_shard,
                            r.owner_shard
                        )),
                        Err(e) => out
                            .lookup_errors
                            .push(format!("{} effect check failed: {e}", r.target)),
                    }
                }
            }
        }
    }
    out
}

/// Does the target shard still show the effect the caller recorded as
/// delivered?
///
/// * `Cancel` — delivered either by cancelling the target or as a
///   documented no-op against an ALREADY-terminal one (issue #492). So any
///   terminal state on the restored shard is consistent with the delivery.
///   A non-terminal one means it was rolled back.
/// * `Await` — resolved only once the target's `CONTINUED_AS_NEW` CHAIN HEAD
///   is terminal, so a bare terminal check is not enough (see
///   [`await_verdict`]).
/// * `Signal` — the delivery inserts a `harvest_signals` row, which the
///   worker later promotes to a `SignalReceived` event. The row persists
///   after consumption (`consumed` is a flag, not a delete), so *neither*
///   present means the target was restored to before the delivery.
async fn effect_verdict(
    conn: &mut AsyncPgConnection,
    target: Uuid,
    effect: &ExternalEffect,
    state: &str,
) -> Result<EffectVerdict, diesel::result::Error> {
    match effect {
        ExternalEffect::Cancel => Ok(if crate::erase::is_terminal_state(state) {
            EffectVerdict::Survived
        } else {
            EffectVerdict::Lost
        }),
        ExternalEffect::Await => await_verdict(conn, target, state).await,
        ExternalEffect::Signal {
            name,
            idempotency_key,
        } => {
            // Walk the target's SUCCESSOR CHAIN, not just the target row.
            //
            // Both continue-as-new (`worker.rs`, unconsumed rows only) and
            // workflow-level retry (`signal::forward_signals_to_retry_attempt`,
            // issue #843 -- the WHOLE mailbox, re-arming `consumed`)
            // REASSIGN `harvest_signals.workflow_exec_id` to the successor.
            // An unconsumed signal produces no `SignalReceived` event. So
            // after either transition the original target carries no row
            // AND no event. Checking it alone reports a healthy restore as
            // rolled back and exits 1.
            //
            // `UNION` (not `UNION ALL`) makes the recursion terminate even
            // if a chain link were ever cyclic.
            const CHAIN: &str = "WITH RECURSIVE chain(id) AS ( \
                         SELECT $1::uuid \
                       UNION \
                         SELECT w.id FROM harvest_workflow_executions w \
                           JOIN chain c \
                             ON w.continued_from_exec_id = c.id \
                             OR w.retry_of_exec_id = c.id \
                     ) ";

            if let Some(key) = idempotency_key {
                // Exact: the key is per-delivery and travels with the row
                // through every reassignment (only `workflow_exec_id` and
                // `consumed` are rewritten).
                let row: ExistsRow = diesel::sql_query(format!(
                    "{CHAIN}SELECT EXISTS ( \
                             SELECT 1 FROM harvest_signals s \
                               JOIN chain c ON s.workflow_exec_id = c.id \
                             WHERE s.idempotency_key = $2 \
                           ) AS present"
                ))
                .bind::<diesel::sql_types::Uuid, _>(target)
                .bind::<diesel::sql_types::Text, _>(key)
                .get_result(conn)
                .await?;
                return Ok(if row.present {
                    EffectVerdict::Survived
                } else {
                    EffectVerdict::Lost
                });
            }

            // Unkeyed: the engine persists no per-delivery identity. So the
            // most that can be asked is whether ANY signal of this name
            // survives on the chain. Absence is still definitive: nothing
            // of this name survived. Presence is not proof that THIS
            // delivery did, since a repeated channel name matches an older
            // one. So it is reported as unverifiable, never clean.
            let row: ExistsRow = diesel::sql_query(format!(
                "{CHAIN}SELECT EXISTS ( \
                         SELECT 1 FROM harvest_signals s \
                           JOIN chain c ON s.workflow_exec_id = c.id \
                         WHERE s.signal_name = $2 \
                       ) OR EXISTS ( \
                         SELECT 1 FROM harvest_events e \
                           JOIN chain c ON e.workflow_exec_id = c.id \
                         WHERE e.event_type = 'SignalReceived' \
                           AND e.event_data->'data'->>'signal_name' = $2 \
                       ) AS present"
            ))
            .bind::<diesel::sql_types::Uuid, _>(target)
            .bind::<diesel::sql_types::Text, _>(name)
            .get_result(conn)
            .await?;
            Ok(if row.present {
                EffectVerdict::Unverifiable
            } else {
                EffectVerdict::Lost
            })
        }
    }
}

/// Bound on `CONTINUED_AS_NEW` hops the await chain walk follows -- mirrors
/// `execution::read_external_await_outcome`'s own bound.
const AWAIT_CHAIN_MAX_HOPS: usize = 128;

/// Does the target shard still hold the terminal an `ExternalAwait*` terminal
/// asserted?
///
/// `read_external_await_outcome` FOLLOWS a `CONTINUED_AS_NEW` target through
/// its successor chain. It resolves only once the chain HEAD is terminal.
/// So the ORIGINAL row reading `CONTINUED_AS_NEW` is not by itself proof
/// the await resolved: the successor may be back to `RUNNING`. Because
/// `is_terminal_state("CONTINUED_AS_NEW")` is true, a bare terminal check
/// reads exactly that rollback as coherent.
async fn await_verdict(
    conn: &mut AsyncPgConnection,
    target: Uuid,
    state: &str,
) -> Result<EffectVerdict, diesel::result::Error> {
    let mut current = target;
    let mut current_state = state.to_string();

    for _ in 0..AWAIT_CHAIN_MAX_HOPS {
        if current_state != "CONTINUED_AS_NEW" {
            return Ok(if crate::erase::is_terminal_state(&current_state) {
                EffectVerdict::Survived
            } else {
                EffectVerdict::Lost
            });
        }

        // Follow the link the engine reader itself follows: the
        // predecessor's own `WorkflowContinuedAsNew` event. The successor's
        // `continued_from_exec_id` back-link is the newer (issue #701)
        // encoding of the same edge. Pre-#701 rows lack it, so the event is
        // the safer source.
        let successor: Option<SuccessorRow> = diesel::sql_query(
            "SELECT e.event_data->'data'->>'new_exec_id' AS new_exec_id \
                 FROM harvest_events e \
                 WHERE e.workflow_exec_id = $1 \
                   AND e.event_type = 'WorkflowContinuedAsNew' \
                 ORDER BY e.event_id DESC LIMIT 1",
        )
        .bind::<diesel::sql_types::Uuid, _>(current)
        .get_result(conn)
        .await
        .optional()?;

        let Some(next) = successor
            .and_then(|row| row.new_exec_id)
            .and_then(|raw| Uuid::parse_str(&raw).ok())
        else {
            // The engine reader reports a `CONTINUED_AS_NEW` row with no
            // readable successor as still in flight. So the caller could
            // not have resolved against this shard's current state.
            return Ok(EffectVerdict::Lost);
        };

        let row: Option<StateRow> =
            diesel::sql_query("SELECT state FROM harvest_workflow_executions WHERE id = $1")
                .bind::<diesel::sql_types::Uuid, _>(next)
                .get_result(conn)
                .await
                .optional()?;

        let Some(row) = row else {
            // The successor row is gone. The predecessor's seal and the
            // successor's insert are one transaction. So an absent
            // successor is retention collecting a TERMINAL run, not a
            // restore point that predates it. Treated as ordinary
            // retention, exactly like an absent target row upstream.
            return Ok(EffectVerdict::Survived);
        };

        current = next;
        current_state = row.state;
    }

    // A chain longer than the engine's own reader follows. The visible
    // data supports neither verdict, so prefer the one that cannot fail a
    // healthy restore.
    Ok(EffectVerdict::Survived)
}

/// Resolve every cross-shard reference against the shard that owns it.
///
/// A reference to a shard whose DSN was not supplied cannot be adjudicated
/// either way. So it is reported as an advisory rather than silently
/// passing.
pub(super) async fn resolve_refs(refs: &[PendingRef], targets: &[ShardTarget]) -> Vec<Finding> {
    use std::collections::BTreeSet;

    let mut findings = Vec::new();
    let known: BTreeSet<i32> = targets.iter().map(|t| t.shard_id).collect();

    let uninspected: Vec<String> = refs
        .iter()
        .filter(|r| !known.contains(&r.owner_shard))
        .map(|r| format!("{} -> shard {}", r.target, r.owner_shard))
        .collect();
    if !uninspected.is_empty() {
        findings.push(Finding::new(
            FindingClass::UninspectedShardReference,
            None,
            uninspected.len() as u64,
            uninspected,
        ));
    }

    for target in targets {
        let owned: Vec<&PendingRef> = refs
            .iter()
            .filter(|r| r.owner_shard == target.shard_id)
            .collect();
        if owned.is_empty() {
            continue;
        }
        // This is a SECOND, independent connection: `verify_shard` opened
        // and dropped its own long before this point. So a failure now is
        // NOT "already reported by verify_shard". That shard is recorded
        // `reachable: true` and carries no unreachable finding. A silent
        // `continue` here drops every cross-shard check for it and still
        // reports exit 0. That is precisely the false-clean the
        // Undetermined tier exists to prevent.
        let mut conn = match connect_read_only(&target.dsn).await {
            Ok(conn) => conn,
            Err(e) => {
                findings.push(Finding::new(
                    FindingClass::ProbeFailed,
                    Some(target.shard_id),
                    1,
                    vec![format!(
                        "cross-shard reference resolution could not connect to \
                             shard {}: {e}",
                        target.shard_id
                    )],
                ));
                continue;
            }
        };

        let buckets = adjudicate_refs(&mut conn, &owned).await;
        let RefBuckets {
            missing_child,
            rolled_back,
            missing_external,
            pending_external,
            lookup_errors,
            lost_effect,
            unverifiable_effect,
            retention_unproven,
        } = buckets;

        for (class, samples) in [
            (FindingClass::ChildExecutionMissing, missing_child),
            (FindingClass::ChildTerminalRolledBack, rolled_back),
            (FindingClass::ExternalTargetMissing, missing_external),
            (FindingClass::PendingExternalRequest, pending_external),
            (FindingClass::ExternalEffectRolledBack, lost_effect),
            (
                FindingClass::ExternalEffectUnverifiable,
                unverifiable_effect,
            ),
            (FindingClass::RetentionUnproven, retention_unproven),
            // An unadjudicated reference is Undetermined, never a pass. The
            // row may be missing, or the query may simply have failed. This
            // check must not guess which.
            (FindingClass::ProbeFailed, lookup_errors),
        ] {
            if !samples.is_empty() {
                findings.push(Finding::new(
                    class,
                    Some(target.shard_id),
                    samples.len() as u64,
                    samples,
                ));
            }
        }
    }
    findings
}
