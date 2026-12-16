//! Read, provision and bump the generation row of a shard.

use diesel::sql_types::{BigInt, Integer, Text};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};

use crate::error::{HarvestResult, database_error};
use crate::types::ShardId;

use super::super::{BUMP_LOCK_TIMEOUT_MS, ShardGeneration};
use super::{
    BUMP_WRITER_GRACE, FENCE_PASS_LOCK_EXCLUSIVE, PROVISION_LOCK_KEY, fence_pass_lock_key,
};

#[derive(diesel::QueryableByName)]
pub(super) struct GenerationRow {
    #[diesel(sql_type = BigInt)]
    pub(super) generation: i64,
}

/// Read the shard's current write-authority epoch, if the row exists.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn current_generation(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
) -> HarvestResult<Option<ShardGeneration>> {
    let rows: Vec<GenerationRow> =
        diesel::sql_query("SELECT generation FROM harvest_shard_generation WHERE shard_id = $1")
            .bind::<Integer, _>(shard.as_i32())
            .load(conn)
            .await
            .map_err(database_error)?;
    Ok(rows
        .into_iter()
        .next()
        .map(|r| ShardGeneration(r.generation)))
}

/// Provision this shard's fencing row if it is absent, and return the
/// epoch now in force.
///
/// Idempotent, and idempotent in the direction that matters. With `ON
/// CONFLICT DO NOTHING`, re-provisioning an already-fenced shard
/// **returns** its epoch and does not reset it to zero. A reset would
/// silently hand write authority back to the region just fenced off. That
/// is the worst thing this function could do. Pinned by
/// `a_fresh_database_provisions_generation_zero_and_is_idempotent`.
///
/// The fallback read is a **separate statement**, not a `UNION ALL`
/// trailing the `INSERT` (finding 8). Under READ COMMITTED every part of
/// one statement shares the snapshot taken at that statement's start.
/// Two workers can race to provision the same shard. The loser's
/// `ON CONFLICT DO NOTHING` blocks on the winner's transaction and, once
/// it commits, inserts nothing. A fallback read in the SAME statement
/// still uses the pre-commit snapshot, though, and sees no row either.
/// The whole statement then returns empty, and this function spuriously
/// refuses to start. A fleet-wide first start, where every worker starts
/// at once, is exactly when this race bites hardest. A separate
/// statement takes a fresh snapshot and is guaranteed to see the
/// winner's now-committed row.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn ensure_generation_row(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
) -> HarvestResult<ShardGeneration> {
    // An existing row needs no write. A restart therefore never waits.
    if let Some(existing) = current_generation(conn, shard).await? {
        return Ok(existing);
    }
    // A new row waits for every fenced pass already running on this
    // database (issue #1823). See `PROVISION_LOCK_KEY`.
    let shard_id = shard.as_i32();
    let inserted: Vec<GenerationRow> = Box::pin(
        conn.transaction::<_, crate::error::HarvestError, _>(async move |conn| {
            diesel::sql_query(FENCE_PASS_LOCK_EXCLUSIVE)
                .bind::<BigInt, _>(PROVISION_LOCK_KEY)
                .execute(conn)
                .await
                .map_err(database_error)?;
            diesel::sql_query(
                "INSERT INTO harvest_shard_generation (shard_id, generation, fenced_reason) \
                 VALUES ($1, 0, 'provisioned') \
                 ON CONFLICT (shard_id) DO NOTHING \
                 RETURNING generation",
            )
            .bind::<Integer, _>(shard_id)
            .load(conn)
            .await
            .map_err(database_error)
        }),
    )
    .await?;
    if let Some(row) = inserted.into_iter().next() {
        return Ok(ShardGeneration(row.generation));
    }

    // This process's INSERT did not win the row: either it already
    // existed, or a concurrent first start just provisioned it.
    let existing: Vec<GenerationRow> =
        diesel::sql_query("SELECT generation FROM harvest_shard_generation WHERE shard_id = $1")
            .bind::<Integer, _>(shard.as_i32())
            .load(conn)
            .await
            .map_err(database_error)?;

    existing
        .into_iter()
        .next()
        .map(|r| ShardGeneration(r.generation))
        .ok_or_else(|| {
            crate::error::HarvestError::Database(format!(
                "harvest_shard_generation row for shard {} could not be provisioned",
                shard.as_i32()
            ))
        })
}

/// Revoke the old region's write authority: bump this shard's epoch.
///
/// **This is the fence.** Run it on the promoted primary. Every worker,
/// anywhere, still pinned to the previous epoch then cannot claim tasks or
/// append events against this database. It stops with
/// [`crate::error::HarvestError::ShardFenced`] and never forks a history.
///
/// It is also a **fleet-stopping** operation. Workers in the *new* region
/// pinned to the old epoch are fenced too. So the runbook order is
/// fence → promote → verify → **start workers**. Use on a healthy region
/// is a mistake. Recover from it by restarting the fleet, never by bumping
/// again.
///
/// The `UPDATE` takes the exclusive lock of the row. That makes the
/// `FOR SHARE` of [`assert_fence`](super::assert_fence) a commit-order barrier, not a racy read.
/// This cannot commit while an in-flight persist holds the row. Every
/// persist that starts afterwards sees the new epoch.
///
/// A bump takes at least six seconds. That wait lets a pass
/// that lost its guard stop before the bump commits. See
/// [`BUMP_WRITER_GRACE`].
///
/// The bump also ends every decision owner lease on the database, in
/// the same transaction (issue #2251, ADR 0009 decision 4). The holders
/// and epochs stay. Workers of the promoted region then acquire at once.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
/// Returns [`crate::error::HarvestError::NotFound`] when the shard has no
/// fencing row to bump. Provision it first. A bump of an unprovisioned
/// shard would fence nothing while it looks like it worked.
pub async fn bump_generation(
    conn: &mut AsyncPgConnection,
    shard: ShardId,
    reason: &str,
    actor: &str,
) -> HarvestResult<ShardGeneration> {
    let reason = reason.to_string();
    let actor = actor.to_string();
    let shard_id = shard.as_i32();
    let rows: Vec<GenerationRow> = Box::pin(conn.transaction::<_, crate::error::HarvestError, _>(
        async move |conn| {
            diesel::sql_query(format!(
                "SET LOCAL lock_timeout = '{BUMP_LOCK_TIMEOUT_MS}ms'"
            ))
            .execute(conn)
            .await
            .map_err(database_error)?;
            // Wait for every fenced pass in flight on this shard (issue
            // #1823). A pass holds this lock shared, so its writes commit
            // before the bump. The wait comes before the table lock, so a
            // pass's own `FOR SHARE` checks never queue behind this bump.
            diesel::sql_query(FENCE_PASS_LOCK_EXCLUSIVE)
                .bind::<BigInt, _>(fence_pass_lock_key(shard_id))
                .execute(conn)
                .await
                .map_err(database_error)?;
            // A lost guard frees the lock while its pass can still
            // write. Wait until that pass stops and its write commits.
            // The table lock comes after, so appends do not wait.
            tokio::time::sleep(BUMP_WRITER_GRACE).await;
            diesel::sql_query("LOCK TABLE harvest_shard_generation IN ACCESS EXCLUSIVE MODE")
                .execute(conn)
                .await
                .map_err(database_error)?;
            let rows: Vec<GenerationRow> = diesel::sql_query(
                "UPDATE harvest_shard_generation \
                 SET generation = generation + 1, fenced_at = NOW(), \
                     fenced_reason = $2, fenced_by = $3 \
                 WHERE shard_id = $1 \
                 RETURNING generation",
            )
            .bind::<Integer, _>(shard_id)
            .bind::<Text, _>(reason)
            .bind::<Text, _>(actor)
            .load(conn)
            .await
            .map_err(database_error)?;
            // A shard with no row bumps nothing. Roll back, so the
            // leases below stay too.
            if rows.is_empty() {
                return Err(crate::error::HarvestError::NotFound(format!(
                    "no harvest_shard_generation row for shard {shard_id} — provision it \
                     before fencing"
                )));
            }
            // ADR 0009 decision 4: end every owner lease in the same
            // transaction. The old region cannot commit past the new
            // generation, so the promoted region may acquire at once.
            // The owner rows serve the whole database, so a bump of one
            // shard ends the leases of its colocated shards too.
            crate::decision_owner::expire_all(conn).await?;
            Ok(rows)
        },
    ))
    .await?;

    rows.into_iter()
        .next()
        .map(|r| ShardGeneration(r.generation))
        .ok_or_else(|| {
            crate::error::HarvestError::NotFound(format!(
                "no harvest_shard_generation row for shard {} — provision it before fencing",
                shard.as_i32()
            ))
        })
}
