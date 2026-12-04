//! The persist fence checks.

use diesel::sql_types::Integer;
use diesel_async::{AsyncPgConnection, RunQueryDsl};

use crate::error::{HarvestResult, database_error};
use crate::types::ShardId;

use super::super::{FenceRegistry, ShardGeneration};
use super::GenerationRow;

/// Assert that this process still holds write authority for `shard`.
///
/// Call at the top of a persist. Costs **nothing** — not even a round trip
/// — when this process pinned no generation. That is every process that
/// found no DR marker at startup (issue #1823).
///
/// When it does run it takes the fencing row `FOR SHARE`. Inside a
/// transaction that makes the check a commit-order barrier. The exclusive
/// `UPDATE` of [`bump_generation`](super::bump_generation) cannot commit while this transaction
/// holds the row. So a persist that passes this check commits *before* the
/// fence takes effect. A persist that starts after the fence commits
/// observes the new epoch and fails. Outside a transaction the lock is
/// released at statement end. The check is then a very tight read, not a
/// barrier. For work that has not started, the claim gate is the
/// structural guarantee, not this assert.
///
/// Inside a decision that pinned an owner tenure, it also fences the
/// owner row, after the generation row (issue #2251). A caller can hold
/// other row locks by now, so the owner lock waits at most 250 ms and
/// then fails closed. See [`assert_decision_fence`] for the check at the
/// start of a decision.
///
/// # Errors
///
/// [`crate::error::HarvestError::ShardFenced`] when the pinned epoch is not
/// the database's current one, **including when the row is absent** (fail
/// closed). [`crate::error::HarvestError::OwnershipLost`] when a pinned
/// owner tenure moved. [`crate::error::HarvestError::Database`] on query
/// failure.
pub async fn assert_fence(conn: &mut AsyncPgConnection, shard: ShardId) -> HarvestResult<()> {
    if start_fence_covers(conn, shard) {
        return Ok(());
    }
    assert_generation_fence(conn, shard).await?;
    crate::decision_owner::fence_pinned(conn).await
}

/// Whether the start fence of this transaction covers a fence of `shard`
/// (issue #2255).
///
/// It holds inside a [`crate::decision_owner::fenced_scope`] of `conn`.
/// The start fence locked the owner row, and the generation row that it
/// recorded. Both locks stay until the transaction ends. So a fence of
/// `shard` sends no query when `shard` has no DR pin. It sends none
/// either when `shard` resolves to the recorded row at the recorded
/// generation. A colocated shard with its own row still checks that row.
/// A pin that appears after the start fence still checks its row.
#[must_use]
pub fn start_fence_covers(conn: &AsyncPgConnection, shard: ShardId) -> bool {
    let Some(tenure) = crate::decision_owner::pinned_decision() else {
        return false;
    };
    let id = crate::decision_owner::conn_id(conn);
    if !crate::decision_owner::already_fenced(id, &tenure) {
        return false;
    }
    let Some(held) = crate::decision_owner::held_start_fence(id) else {
        return false;
    };
    let Some(pinned) = FenceRegistry::expected(shard) else {
        return true;
    };
    let resolved = FenceRegistry::resolve_shard(shard).unwrap_or(shard);
    held.generation() == Some((resolved, pinned.as_i64()))
}

/// The DR generation check of [`assert_fence`] alone.
///
/// The owner lease statements call it. They take the generation row
/// first, then the owner rows (ADR 0009 decision 6).
///
/// # Errors
///
/// As [`assert_fence`], with no owner check.
pub async fn assert_generation_fence(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
) -> HarvestResult<()> {
    let Some(pinned) = FenceRegistry::expected(shard) else {
        return Ok(());
    };
    let resolved = FenceRegistry::resolve_shard(shard).unwrap_or(shard);
    assert_generation(conn, resolved, pinned).await
}

/// The fence at the start of a decision transaction (issue #2251).
///
/// With an owner tenure pinned, it takes the DR generation row, then
/// the owner row `FOR KEY SHARE`. Both come before the execution row,
/// as ADR 0009 decision 6 orders them. With a DR pin, one statement
/// takes both rows (issue #2255). Call it first in each decision
/// transaction.
///
/// The generation check uses the shard of the pinned tenure. With no
/// tenure pinned, it does nothing and sends no query. The legacy persist
/// keeps its lock order.
///
/// # Errors
///
/// [`crate::error::HarvestError::ShardFenced`] as [`assert_fence`].
/// [`crate::error::HarvestError::OwnershipLost`] when the owner row
/// moved. [`crate::error::HarvestError::Database`] on query failure.
pub async fn assert_decision_fence(conn: &mut AsyncPgConnection) -> HarvestResult<()> {
    let Some(tenure) = crate::decision_owner::pinned_decision() else {
        return Ok(());
    };
    // Issue #2252: the first fence of this transaction holds both rows
    // until it ends, so a second fence would send a query that cannot fail.
    if crate::decision_owner::already_fenced(crate::decision_owner::conn_id(conn), &tenure) {
        return Ok(());
    }
    // Issue #2255: with a DR pin, one statement fences both rows. The
    // scope records the row that it locked.
    let shard = tenure.shard();
    let id = crate::decision_owner::conn_id(conn);
    let held = if let Some(pinned) = FenceRegistry::expected(shard) {
        let resolved = FenceRegistry::resolve_shard(shard).unwrap_or(shard);
        crate::decision_owner::fence_with_generation(conn, &tenure, resolved, pinned.as_i64())
            .await?;
        Some((resolved, pinned.as_i64()))
    } else {
        crate::decision_owner::fence(conn, &tenure).await?;
        None
    };
    crate::decision_owner::record_start_fence(id, crate::decision_owner::StartFence::new(held));
    Ok(())
}

/// Fail with `ShardFenced` unless `shard` is at `expected`.
///
/// The one check both the persist assert and the admin check run. It
/// takes the row `FOR SHARE`; see [`assert_fence`] for why. An absent row
/// fails closed.
pub(super) async fn assert_generation(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    expected: ShardGeneration,
) -> HarvestResult<()> {
    let _phase = crate::worker::PersistPhaseTimer::start(crate::telemetry::PersistPhase::Fence);
    let rows: Vec<GenerationRow> = diesel::sql_query(
        "SELECT generation FROM harvest_shard_generation WHERE shard_id = $1 FOR SHARE",
    )
    .bind::<Integer, _>(shard.as_i32())
    .load(conn)
    .await
    .map_err(database_error)?;

    let current = rows.into_iter().next().map(|r| r.generation);
    if current == Some(expected.as_i64()) {
        return Ok(());
    }
    Err(crate::error::HarvestError::ShardFenced {
        shard_id: shard.as_i32(),
        pinned: expected.as_i64(),
        current,
    })
}
