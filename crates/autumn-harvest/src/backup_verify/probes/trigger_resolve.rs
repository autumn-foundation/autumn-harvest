//! Cross-shard adjudication of completion-trigger fires.

use diesel_async::AsyncPgConnection;
use jiff::Timestamp;

use super::{
    Finding, FindingClass, MAX_FINDING_SAMPLES, ShardTarget, ShardVerifyReport,
    WORKFLOW_KEY_LOOKUP_CHUNK, connect_read_only, matching_workflow_executions,
    matching_workflow_keys,
};

/// Verdict buckets for one target shard's pending completion-trigger fires.
///
/// Each sample list is bounded at [`MAX_FINDING_SAMPLES`] as it
/// accumulates; the paired count stays exact regardless (issue #1401).
/// This mirrors the `undecodable_samples`/`undecodable_count` split of
/// `fold_reference_events`.
#[derive(Default)]
pub(super) struct TriggerFireBuckets {
    lost: Vec<String>,
    lost_count: u64,
    unproven: Vec<String>,
    unproven_count: u64,
    lookup_errors: Vec<String>,
    lookup_errors_count: u64,
}

impl TriggerFireBuckets {
    fn push_lost(&mut self, sample: String) {
        if self.lost.len() < MAX_FINDING_SAMPLES {
            self.lost.push(sample);
        }
        self.lost_count += 1;
    }

    fn push_unproven(&mut self, sample: String) {
        if self.unproven.len() < MAX_FINDING_SAMPLES {
            self.unproven.push(sample);
        }
        self.unproven_count += 1;
    }

    fn push_lookup_error(&mut self, sample: String) {
        if self.lookup_errors.len() < MAX_FINDING_SAMPLES {
            self.lookup_errors.push(sample);
        }
        self.lookup_errors_count += 1;
    }
}

/// Check every fire's target for existence and bucket the verdict.
/// Split out of `resolve_trigger_fires` so the per-shard connection
/// handling and the per-fire verdict logic stay separately readable,
/// mirroring `adjudicate_refs`.
///
/// Chunked at [`WORKFLOW_KEY_LOOKUP_CHUNK`] fires per round trip, not
/// per-fire and not as one whole-shard batch (issue #1401). With
/// summaries disabled or unbounded,
/// `harvest_completion_trigger_fires` has no cleanup.
/// A busy fleet's confirmed-delivered fire count can reach
/// into the hundreds of thousands. One query per fire, plus a second
/// for every absent target, would make a routine restore drill issue
/// up to two round trips per row. A single whole-shard batch, at the
/// opposite extreme, would hold every fire's name and id in memory at
/// once alongside the full match set. Chunking discards each chunk's
/// temporary keys before starting the next.
pub(super) async fn adjudicate_trigger_fires(
    conn: &mut AsyncPgConnection,
    owned: &[&crate::backup_verify::PendingTriggerFire],
    targets: &[ShardTarget],
    latest_by_shard: &std::collections::BTreeMap<i32, Option<Timestamp>>,
    max_skew_secs: i64,
) -> TriggerFireBuckets {
    let mut out = TriggerFireBuckets::default();
    for chunk in owned.chunks(WORKFLOW_KEY_LOOKUP_CHUNK) {
        adjudicate_trigger_fire_chunk(
            conn,
            chunk,
            targets,
            latest_by_shard,
            max_skew_secs,
            &mut out,
        )
        .await;
    }
    out
}

/// Adjudicate RECORDED same-shard fires (issue #1401).
/// `source_shard == target_shard`, so the trigger fire and the
/// target's initial creation share one transaction. A restore
/// containing the fire necessarily contains that creation too. There
/// is no cross-shard relay window to lose. Ordinary absence (no
/// `MIGRATED` seal) is never a relay loss the way it is for a
/// cross-shard fire. It is either a benign retention collection of a
/// completed run, or a target the engine legitimately never created
/// (an inline rejection such as `PayloadTooLarge`). Either way it is
/// silent here. A `MIGRATED`-seal-only match tries to confirm on its
/// forwarding shard first. Only an unconfirmed
/// seal is reported, as `completion_trigger_fire_unproven`: the live
/// run may have rebalanced to a shard this restore does not cover.
pub(super) async fn adjudicate_same_shard_fires(
    conn: &mut AsyncPgConnection,
    owned: &[&crate::backup_verify::PendingTriggerFire],
    targets: &[ShardTarget],
    out: &mut TriggerFireBuckets,
) {
    for chunk in owned.chunks(WORKFLOW_KEY_LOOKUP_CHUNK) {
        if chunk.is_empty() {
            continue;
        }
        let names: Vec<String> = chunk
            .iter()
            .map(|f| f.target_workflow_name.clone())
            .collect();
        let ids: Vec<String> = chunk.iter().map(|f| f.target_workflow_id.clone()).collect();

        let migrated_seal_only = match match_live_targets(conn, &names, &ids).await {
            Ok((_, migrated_seal_only)) => migrated_seal_only,
            Err(e) => {
                for fire in chunk {
                    out.push_lookup_error(format!(
                        "{} same-shard existence check failed: {e}",
                        fire.target_workflow_id
                    ));
                }
                continue;
            }
        };
        let confirmed = confirm_migrated_seals(targets, &migrated_seal_only).await;

        for fire in chunk {
            let key = (
                fire.target_workflow_name.clone(),
                fire.target_workflow_id.clone(),
            );
            if migrated_seal_only.contains_key(&key) && !confirmed.contains(&key) {
                out.push_unproven(format!(
                    "{} (fired by {} on shard {}) matches a MIGRATED forwarding \
                         seal only on shard {}; the live run may have rebalanced to a \
                         shard this restore does not cover",
                    fire.target_workflow_id,
                    fire.source_exec_id,
                    fire.source_shard,
                    fire.target_shard
                ));
            }
        }
    }
}

/// Match `chunk`'s targets against `harvest_workflow_executions`.
/// Split into keys backed by a genuine row and keys backed by
/// `MIGRATED` forwarding seals only (mapped to the seal's
/// `migrated_to_shard`). Split out of
/// [`adjudicate_trigger_fire_chunk`] to keep that function under the
/// line-count lint.
async fn match_live_targets(
    conn: &mut AsyncPgConnection,
    names: &[String],
    ids: &[String],
) -> Result<
    (
        std::collections::HashSet<(String, String)>,
        std::collections::HashMap<(String, String), Option<i32>>,
    ),
    diesel::result::Error,
> {
    let matches = matching_workflow_executions(conn, names, ids).await?;
    let mut existing = std::collections::HashSet::new();
    let mut migrated_seal_only = std::collections::HashMap::new();
    for row in matches {
        let key = (row.workflow_name, row.workflow_id);
        if row.all_migrated {
            migrated_seal_only.insert(key, row.migrated_to_shard);
        } else {
            existing.insert(key);
        }
    }
    Ok((existing, migrated_seal_only))
}

/// Try to confirm each `MIGRATED`-seal-only key by following its
/// forwarding chain, one round trip per distinct shard per hop (issue
/// #1401). `shard_rebalance.rs` explicitly supports A -> B
/// -> C chains. A destination that is ITSELF an unreconciled seal
/// keeps chasing its own `migrated_to_shard` rather than being
/// accepted on sight. Bounded at `targets.len()` hops. A legitimate
/// chain cannot revisit a shard, so needing more hops than shards
/// exist means a cycle, and this stops rather than looping forever.
///
/// A destination row genuinely absent still proves delivery via
/// `harvest_execution_summaries`. This mirrors the ordinary
/// absent-target path elsewhere in this module. A shard
/// outside the supplied `--shard` list, or unreachable, is left
/// unconfirmed at that hop. The caller keeps reporting the fire
/// `unproven`, same as before this function existed.
async fn confirm_migrated_seals(
    targets: &[ShardTarget],
    seals: &std::collections::HashMap<(String, String), Option<i32>>,
) -> std::collections::HashSet<(String, String)> {
    let mut confirmed = std::collections::HashSet::new();
    let mut pending: std::collections::HashMap<(String, String), i32> = seals
        .iter()
        .filter_map(|(key, dest)| dest.map(|shard| (key.clone(), shard)))
        .collect();

    for _ in 0..targets.len().max(1) {
        if pending.is_empty() {
            break;
        }
        let mut by_shard: std::collections::BTreeMap<i32, Vec<(String, String)>> =
            std::collections::BTreeMap::new();
        for (key, shard) in &pending {
            by_shard.entry(*shard).or_default().push(key.clone());
        }

        let mut next_pending = std::collections::HashMap::new();
        for (dest_shard, keys) in by_shard {
            let Some(target) = targets.iter().find(|t| t.shard_id == dest_shard) else {
                continue;
            };
            let Ok(mut dest_conn) = connect_read_only(&target.dsn).await else {
                continue;
            };
            let names: Vec<String> = keys.iter().map(|(n, _)| n.clone()).collect();
            let ids: Vec<String> = keys.iter().map(|(_, i)| i.clone()).collect();

            let Ok((existing, still_seals)) =
                match_live_targets(&mut dest_conn, &names, &ids).await
            else {
                continue;
            };
            confirmed.extend(keys.iter().filter(|k| existing.contains(*k)).cloned());

            let absent: Vec<(String, String)> = keys
                .into_iter()
                .filter(|k| !existing.contains(k) && !still_seals.contains_key(k))
                .collect();
            if !absent.is_empty() {
                let absent_names: Vec<String> = absent.iter().map(|(n, _)| n.clone()).collect();
                let absent_ids: Vec<String> = absent.iter().map(|(_, i)| i.clone()).collect();
                if let Ok(retained) = matching_workflow_keys(
                    &mut dest_conn,
                    "harvest_execution_summaries",
                    &absent_names,
                    &absent_ids,
                )
                .await
                {
                    confirmed.extend(retained);
                }
            }

            for (key, next_shard) in still_seals {
                if let Some(next_shard) = next_shard {
                    next_pending.insert(key, next_shard);
                }
            }
        }
        pending = next_pending;
    }
    confirmed
}

/// One bounded chunk of [`adjudicate_trigger_fires`]'s work, for
/// CROSS-shard fires only (`resolve_trigger_fires` routes same-shard
/// fires to [`adjudicate_same_shard_fires`] instead, issue #1401).
/// `chunk` is never larger than [`WORKFLOW_KEY_LOOKUP_CHUNK`], so
/// every vector built here is bounded the same way.
///
/// [`match_live_targets`] checks the whole chunk in one query against
/// `harvest_workflow_executions`. A genuine match is the same
/// ANY-STATE existence check `relay_gate_checked_start` itself runs
/// before starting the target, read-only against a restored snapshot.
/// A key matched by `MIGRATED` seals only is neither delivered nor
/// absent. It tries to confirm on the seal's forwarding shard first
/// (issue #1401). An unconfirmed one goes straight to
/// `unproven`, skipping the retention/timestamp checks below.
/// Everything genuinely absent is checked in one more
/// query against `harvest_execution_summaries`. That retention/timestamp
/// fallback is calibrated for a CROSS-shard relay's delivery window --
/// it does not apply to a same-shard fire, which never has one.
pub(super) async fn adjudicate_trigger_fire_chunk(
    conn: &mut AsyncPgConnection,
    chunk: &[&crate::backup_verify::PendingTriggerFire],
    targets: &[ShardTarget],
    latest_by_shard: &std::collections::BTreeMap<i32, Option<Timestamp>>,
    max_skew_secs: i64,
    out: &mut TriggerFireBuckets,
) {
    if chunk.is_empty() {
        return;
    }

    let names: Vec<String> = chunk
        .iter()
        .map(|f| f.target_workflow_name.clone())
        .collect();
    let ids: Vec<String> = chunk.iter().map(|f| f.target_workflow_id.clone()).collect();

    let (existing, migrated_seal_only) = match match_live_targets(conn, &names, &ids).await {
        Ok(sets) => sets,
        Err(e) => {
            for fire in chunk {
                out.push_lookup_error(format!(
                    "{} existence check failed: {e}",
                    fire.target_workflow_id
                ));
            }
            return;
        }
    };
    let confirmed = confirm_migrated_seals(targets, &migrated_seal_only).await;

    for fire in chunk {
        let key = (
            fire.target_workflow_name.clone(),
            fire.target_workflow_id.clone(),
        );
        if migrated_seal_only.contains_key(&key) && !confirmed.contains(&key) {
            out.push_unproven(format!(
                "{} (fired by {} on shard {}) matches a MIGRATED forwarding seal only \
                     on shard {}; the live run may have rebalanced to a shard this \
                     restore does not cover",
                fire.target_workflow_id, fire.source_exec_id, fire.source_shard, fire.target_shard
            ));
        }
    }

    let absent: Vec<&&crate::backup_verify::PendingTriggerFire> = chunk
        .iter()
        .filter(|f| {
            let key = (f.target_workflow_name.clone(), f.target_workflow_id.clone());
            !existing.contains(&key) && !migrated_seal_only.contains_key(&key)
        })
        .collect();
    if absent.is_empty() {
        return;
    }

    let absent_names: Vec<String> = absent
        .iter()
        .map(|f| f.target_workflow_name.clone())
        .collect();
    let absent_ids: Vec<String> = absent
        .iter()
        .map(|f| f.target_workflow_id.clone())
        .collect();

    // The execution row is gone entirely for every fire in `absent`. A
    // completed, retained run is one explanation; a genuinely lost
    // relay is another. Check the durable marker FIRST. Proven
    // retention stays silent regardless of what the timestamp
    // heuristic below would otherwise conclude. This mirrors
    // `RetentionUnproven` winning over a rolled-back verdict for
    // child/external refs.
    let retained = match matching_workflow_keys(
        conn,
        "harvest_execution_summaries",
        &absent_names,
        &absent_ids,
    )
    .await
    {
        Ok(keys) => keys,
        Err(e) => {
            for fire in absent {
                out.push_lookup_error(format!(
                    "{} retention-summary lookup failed: {e}",
                    fire.target_workflow_id
                ));
            }
            return;
        }
    };

    for fire in absent {
        if retained.contains(&(
            fire.target_workflow_name.clone(),
            fire.target_workflow_id.clone(),
        )) {
            continue;
        }
        let target_latest = latest_by_shard.get(&fire.target_shard).copied().flatten();
        let sample = format!(
            "{} (fired by {} on shard {} at {}) absent on shard {}",
            fire.target_workflow_id,
            fire.source_exec_id,
            fire.source_shard,
            crate::time::utc_display(fire.fired_at),
            fire.target_shard
        );
        if crate::backup_verify::absence_is_decisive_loss(
            fire.fired_at,
            target_latest,
            max_skew_secs,
        ) {
            out.push_lost(sample);
        } else {
            out.push_unproven(sample);
        }
    }
}

/// Cross-shard adjudication for [`crate::backup_verify::PendingTriggerFire`]s (issue
/// #1401). The source shard confirms the relay delivered. The target
/// execution is absent from the target shard's restored snapshot.
pub(super) async fn resolve_trigger_fires(
    pending: &[crate::backup_verify::PendingTriggerFire],
    targets: &[ShardTarget],
    shards: &[ShardVerifyReport],
    max_skew_secs: i64,
) -> Vec<Finding> {
    use std::collections::BTreeSet;

    let mut findings = Vec::new();
    let known: BTreeSet<i32> = targets.iter().map(|t| t.shard_id).collect();

    // Bounded like `TriggerFireBuckets`'s sample lists (issue #1401):
    // an exact count, with the joined sample text
    // capped at `MAX_FINDING_SAMPLES`. `pending` can hold up to the
    // scan's one-million-fire ceiling per source shard.
    let mut uninspected = Vec::new();
    let mut uninspected_count: u64 = 0;
    for p in pending {
        if known.contains(&p.target_shard) {
            continue;
        }
        if uninspected.len() < MAX_FINDING_SAMPLES {
            uninspected.push(format!(
                "{} (fired by {} on shard {}) -> shard {}",
                p.target_workflow_id, p.source_exec_id, p.source_shard, p.target_shard
            ));
        }
        uninspected_count += 1;
    }
    if uninspected_count > 0 {
        findings.push(Finding::new(
            FindingClass::UninspectedShardReference,
            None,
            uninspected_count,
            uninspected,
        ));
    }

    let latest_by_shard: std::collections::BTreeMap<i32, Option<Timestamp>> = shards
        .iter()
        .map(|s| (s.shard_id, s.latest_event_at))
        .collect();

    for target in targets {
        let owned: Vec<&crate::backup_verify::PendingTriggerFire> = pending
            .iter()
            .filter(|p| p.target_shard == target.shard_id)
            .collect();
        if owned.is_empty() {
            continue;
        }
        // Same-shard fires (issue #1401) get a narrower check.
        // Ordinary absence is never a relay loss for them, so they
        // must not reach the cross-shard retention/timestamp fallback
        // below. See `adjudicate_same_shard_fires`.
        let (owned_same_shard, owned_cross_shard): (Vec<_>, Vec<_>) = owned
            .into_iter()
            .partition(|f| f.source_shard == f.target_shard);

        // A SECOND, independent connection. `verify_shard` opened and
        // dropped its own long before we got here. A failure now must
        // still surface. Silently skipping would drop every
        // completion-trigger check for this shard at exit 0.
        let mut conn = match connect_read_only(&target.dsn).await {
            Ok(conn) => conn,
            Err(e) => {
                findings.push(Finding::new(
                    FindingClass::ProbeFailed,
                    Some(target.shard_id),
                    1,
                    vec![format!(
                        "completion-trigger fire resolution could not connect to \
                             shard {}: {e}",
                        target.shard_id
                    )],
                ));
                continue;
            }
        };

        let mut buckets = adjudicate_trigger_fires(
            &mut conn,
            &owned_cross_shard,
            targets,
            &latest_by_shard,
            max_skew_secs,
        )
        .await;
        adjudicate_same_shard_fires(&mut conn, &owned_same_shard, targets, &mut buckets).await;
        let TriggerFireBuckets {
            lost,
            lost_count,
            unproven,
            unproven_count,
            lookup_errors,
            lookup_errors_count,
        } = buckets;

        for (class, count, samples) in [
            (FindingClass::CompletionTriggerFireLost, lost_count, lost),
            (
                FindingClass::CompletionTriggerFireUnproven,
                unproven_count,
                unproven,
            ),
            (
                FindingClass::ProbeFailed,
                lookup_errors_count,
                lookup_errors,
            ),
        ] {
            if count > 0 {
                findings.push(Finding::new(class, Some(target.shard_id), count, samples));
            }
        }
    }
    findings
}
