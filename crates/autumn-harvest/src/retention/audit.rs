//! The audit-log purge across shard pools.

#[cfg(feature = "db")]
use crate::shard::ShardedDbPool;
use crate::types::ShardId;

use super::config::RetentionConfig;

/// Compute each pool group's combined `protect_unexported_audit` decision
/// (issue #1266).
///
/// Two logical shards may share one physical pool. See
/// `ShardedDbPool::pool_groups` for how that is detected.
///
/// `purge_old_audit_records` issues one unscoped `DELETE` per call. It
/// relies on the connection alone to identify which shard it purges.
/// Calling it once per logical shard would let two aliased shards apply
/// two different `protect_unexported_audit` decisions to one physical
/// audit table, within one tick. A less protective decision would commit
/// before a more protective one ever ran.
///
/// Combining each group's decision with `any` avoids that. The combined
/// decision is `true` when any aliased shard wants protection. Each
/// physical pool is purged once per tick with that one decision, already
/// accounting for every shard sharing it.
///
/// A list of shard ids travels with the decision for the same reason
/// (issue #1266). `purge_old_audit_records`'s pending check needs to
/// know which colocated shards should each have a cursor row, not only
/// whether the combined protection flag is set. A cursor-row count is
/// not enough. A decommissioned shard's row is retired, never deleted,
/// so a count can look complete even when a currently colocated shard
/// has none of its own. See `purge_old_audit_records`'s doc comment.
///
/// The list excludes only shards an operator has explicitly exempted,
/// not every shard that merely lacks today's `protect_unexported_audit`
/// flag. Those are different things. The flag can be unset for every
/// shard (`protect_unexported_audit: None`, the common case). That means
/// the operator never opted into it at all. Every shard's cursor still
/// matters exactly as it did before this flag existed.
/// [`RetentionConfig::protects_unexported_audit`] answers a different
/// question -- "does the flag protect this shard right now". It returns
/// `false` for every shard when the flag is off. Using it here would
/// silently empty this list and disable the check across the board. An
/// explicitly exempted shard (issue #1266) may never tick, and so may
/// have no cursor row at all. It is not a shard the guard needs to hear
/// from: exempting it is exactly how an operator says its progress no
/// longer matters. Naming it anyway would make the missing-cursor check
/// permanently true. That blocks purges of rows a still-protected shard
/// has genuinely already acknowledged, defeating the exemption's purpose.
///
/// A fourth element carries the exempted shards back out too (issue
/// #1266). `purge_old_audit_records`'s pending check still needs to hear
/// from an exempted shard's cursor while that cursor stays live. The
/// exemption is meant to take effect once `decommission_cursor` actually
/// retires the row, not from the moment the config change lands. See its
/// own doc comment.
#[cfg(feature = "db")]
pub(super) fn group_shards_by_pool<'a>(
    pools: &'a ShardedDbPool,
    config: &RetentionConfig,
) -> Vec<(&'a crate::worker::DbPool, bool, Vec<ShardId>, Vec<ShardId>)> {
    pools
        .pool_groups()
        .into_iter()
        .map(|(pool, shards)| {
            let protect = shards
                .iter()
                .any(|shard| config.protects_unexported_audit(*shard));
            let (expects_cursor, exempted): (Vec<ShardId>, Vec<ShardId>) =
                shards.into_iter().partition(|shard| {
                    !config
                        .protect_unexported_audit
                        .as_ref()
                        .is_some_and(|exempt| exempt.contains(shard))
                });
            (pool, protect, expects_cursor, exempted)
        })
        .collect()
}

#[cfg(feature = "db")]
pub(super) async fn purge_audit_records_across_shards(
    pools: &ShardedDbPool,
    config: &RetentionConfig,
) {
    for (pool, protect_unexported_audit, colocated_shards, exempted_shards) in
        group_shards_by_pool(pools, config)
    {
        if let Ok(mut conn) = crate::replication::fenced_checkout(pool).await {
            let colocated_shard_ids: Vec<i32> =
                colocated_shards.iter().map(|s| s.as_i32()).collect();
            let exempted_shard_ids: Vec<i32> = exempted_shards.iter().map(|s| s.as_i32()).collect();
            if let Err(err) = crate::audit::purge_old_audit_records(
                &mut conn,
                config.audit_retention_days,
                protect_unexported_audit,
                &colocated_shard_ids,
                &exempted_shard_ids,
            )
            .await
            {
                tracing::warn!(error = %err, "harvest audit log purge failed");
            }
        }
    }
}
