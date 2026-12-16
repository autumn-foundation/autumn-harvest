//! The claim of one task by its id.

use super::claim::ClaimFairness;
use super::claim_variants::claim_by_id_query_for;
use super::dr_fence::CachedClaimQuery;
use super::dr_fence::fence_binding;
use super::fairness::recheck_and_charge;
use super::owned_claim::owned_claim_by_execution_query;
use super::owned_claim::owned_claim_by_id_query;
use super::recheck::ClaimOutcome;
use crate::decision_owner::OwnedClaim;
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use uuid::Uuid;

/// Claim one **named** `harvest_task_queue` row (issue #1312).
///
/// The dispatch channel carries a reference to a row. This claims that row
/// with the full claim predicate. Every gate [`claim_task_on_shard`] applies
/// still applies. So do the authoritative post-claim re-checks and the
/// queue-pause advisory barrier. The query text, the transaction shape and the
/// isolation level are the same. A reference is a latency hint, never an
/// authorization.
///
/// Returns `None` when the row is gone, is not `PENDING`, is not yet due, or
/// fails any gate. The caller decides from [`dispatch_probe`] whether to
/// release the reference with backoff or to ack it.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[allow(clippy::too_many_arguments)]
pub async fn claim_task_by_id_on_shard(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    shard: Option<crate::types::ShardId>,
) -> HarvestResult<Option<TaskQueueItem>> {
    claim_task_by_id_with_fairness(
        conn,
        task_id,
        queues,
        worker_id,
        worker_build_id,
        priority_aging_secs,
        circuit_breaker_activities,
        ineligible_activities,
        shard,
        ClaimFairness::Off,
    )
    .await
}

/// [`claim_task_by_id_on_shard`] with a fairness mode (issue #1976).
///
/// A by-id claim names its row, so the key order does not apply. With
/// [`ClaimFairness::Keys`] the claim still charges the key of the row. The
/// poll path then sees the true share of each key.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure. With
/// [`ClaimFairness::Keys`], it returns [`crate::error::HarvestError::Config`]
/// for a queue name that the weight API cannot address, before any statement.
#[allow(clippy::too_many_arguments)]
pub async fn claim_task_by_id_with_fairness(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    shard: Option<crate::types::ShardId>,
    fairness: ClaimFairness,
) -> HarvestResult<Option<TaskQueueItem>> {
    claim_task_by_id_with_owner(
        conn,
        task_id,
        queues,
        worker_id,
        worker_build_id,
        priority_aging_secs,
        circuit_breaker_activities,
        ineligible_activities,
        shard,
        fairness,
        None,
    )
    .await
}

/// [`claim_task_by_id_with_fairness`] with an owned claim (issue #2252).
///
/// # Errors
///
/// As [`claim_task_by_id_with_fairness`].
#[allow(clippy::too_many_arguments)]
pub async fn claim_task_by_id_with_owner(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    shard: Option<crate::types::ShardId>,
    fairness: ClaimFairness,
    owned: Option<&OwnedClaim>,
) -> HarvestResult<Option<TaskQueueItem>> {
    if fairness == ClaimFairness::Keys {
        for queue in queues {
            crate::queue_fairness::validate_fairness_queue_name(queue)?;
        }
    }
    let aging_secs_i64: Option<i64> = priority_aging_secs.map(i64::from);

    let mut tx = conn.build_transaction().read_committed();
    let outcome: ClaimOutcome = tx
        .run(
            async |conn: &mut AsyncPgConnection| -> HarvestResult<ClaimOutcome> {
                // `CachedClaimQuery` binds without a boxed builder, so no
                // bind pays a heap allocation. The id binds after the fence.
                let fence = fence_binding(shard);
                let sql = match owned {
                    Some(_) => owned_claim_by_id_query(fence.is_some()),
                    None => claim_by_id_query_for(fence.is_some(), fairness),
                };
                let result: Vec<TaskQueueItem> = CachedClaimQuery {
                    sql,
                    ageing: false,
                    worker_id,
                    queues,
                    worker_build_id,
                    aging_secs: aging_secs_i64,
                    circuit_breaker_activities,
                    ineligible_activities,
                    fence,
                    by_id: Some(task_id),
                    owned: owned.map(|o| (o.holder.as_str(), o.mask())),
                }
                .load(conn)
                .await
                .map_err(crate::error::database_error)?;

                let Some(task) = result.into_iter().next() else {
                    return Ok(ClaimOutcome::Empty);
                };

                recheck_and_charge(conn, task, worker_id, fairness).await
            },
        )
        .await?;

    match outcome {
        ClaimOutcome::Claimed(task) => Ok(Some(*task)),
        // No hint on this path. The caller holds the dispatch reference for
        // this row and releases it with backoff. That is the reference the row
        // needs. A second one would only duplicate it.
        ClaimOutcome::Released(_) | ClaimOutcome::Empty => Ok(None),
    }
}

/// Take the workflow task of `exec_id` for its owner (issue #2255).
///
/// The owner decider calls this for an execution of an owned partition. It
/// learned of the row from an owner wake or from [`owner_scan`]. The take
/// reads no queue head. A fair worker charges the key after the rechecks,
/// as its owned claim did. It runs the owned by-execution claim, so every gate
/// of the claim, the claim guard and the post-claim rechecks apply. A row
/// that is not `PENDING` and due, or that a gate refuses, returns `None`.
///
/// # Errors
///
/// As [`claim_task_by_id_with_fairness`].
#[allow(clippy::too_many_arguments)]
pub async fn claim_workflow_task_of_execution(
    conn: &mut AsyncPgConnection,
    exec_id: Uuid,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    shard: Option<crate::types::ShardId>,
    fairness: ClaimFairness,
    owned: &OwnedClaim,
) -> HarvestResult<Option<TaskQueueItem>> {
    if fairness == ClaimFairness::Keys {
        for queue in queues {
            crate::queue_fairness::validate_fairness_queue_name(queue)?;
        }
    }
    let mut tx = conn.build_transaction().read_committed();
    let outcome: ClaimOutcome = tx
        .run(
            async |conn: &mut AsyncPgConnection| -> HarvestResult<ClaimOutcome> {
                let fence = fence_binding(shard);
                let result: Vec<TaskQueueItem> = CachedClaimQuery {
                    sql: owned_claim_by_execution_query(fence.is_some()),
                    ageing: false,
                    worker_id,
                    queues,
                    worker_build_id,
                    aging_secs: None,
                    circuit_breaker_activities,
                    ineligible_activities,
                    fence,
                    by_id: Some(exec_id),
                    owned: Some((owned.holder.as_str(), owned.mask())),
                }
                .load(conn)
                .await
                .map_err(crate::error::database_error)?;
                let Some(task) = result.into_iter().next() else {
                    return Ok(ClaimOutcome::Empty);
                };
                // A fair worker charges the key, as its owned claim did.
                recheck_and_charge(conn, task, worker_id, fairness).await
            },
        )
        .await?;
    match outcome {
        ClaimOutcome::Claimed(task) => Ok(Some(*task)),
        ClaimOutcome::Released(_) | ClaimOutcome::Empty => Ok(None),
    }
}
