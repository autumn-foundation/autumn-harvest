//! Checked passes, the guard transaction and the row freeze.

use diesel::sql_types::BigInt;
use diesel_async::{AsyncPgConnection, RunQueryDsl};

use crate::error::{HarvestResult, database_error};
use crate::types::ShardId;

use super::super::{BUMP_LOCK_TIMEOUT_MS, ShardGeneration};
use super::{
    FENCE_GUARD_IDLE_SQL, FENCE_LOCK_WAIT_SQL, FENCE_PASS_CONNECT_TIMEOUT, FENCE_PASS_KEEPALIVE,
    FENCE_PASS_LOCK_SHARED, FENCE_PASS_PING_BOUND, FencePassGuard, GuardSlot, PROVISION_LOCK_KEY,
    TableRow, assert_generation, assert_no_unpinned_rows, fence_pass_lock_key, guard_slots,
    probe_dr_markers,
};

/// [`begin_fenced_pass`](super::begin_fenced_pass) at an explicit generation, for a process that
/// pins nothing (issue #1823). The CLI states the epoch an operator gave.
///
/// # Errors
///
/// As [`begin_fenced_pass`](super::begin_fenced_pass).
pub async fn begin_fenced_pass_at(
    pool: &crate::worker::DbPool,
    shard: ShardId,
    expected: ShardGeneration,
) -> HarvestResult<FencePassGuard> {
    begin_checked_pass(pool, &[(shard, expected)], &[]).await
}

/// One guard for every shard in `shards`, on one connection, and fail
/// when the database holds a row outside `allowed` (issue #1823). An
/// empty `allowed` skips that check. The check runs on the guard's own
/// connection, so it never waits for a pool connection.
///
/// The guard takes one slot of [`FENCE_GUARD_LIMIT`](super::FENCE_GUARD_LIMIT), however many shards
/// it covers. A group of any size therefore fits.
async fn begin_checked_pass(
    pool: &crate::worker::DbPool,
    shards: &[(ShardId, ShardGeneration)],
    allowed: &[(ShardId, ShardGeneration)],
) -> HarvestResult<FencePassGuard> {
    let slot = guard_slots(1).await?;
    open_checked_pass(pool, shards, allowed, slot).await
}

/// [`begin_checked_pass`] under a slot the caller already holds.
async fn open_checked_pass(
    pool: &crate::worker::DbPool,
    shards: &[(ShardId, ShardGeneration)],
    allowed: &[(ShardId, ShardGeneration)],
    slot: GuardSlot,
) -> HarvestResult<FencePassGuard> {
    let conn = connect_guard(pool).await?;
    lock_checked_pass(conn, shards, allowed, slot).await
}

/// Open the connection a fence guard owns (issue #1823). It takes no
/// lock. It waits at most [`FENCE_PASS_CONNECT_TIMEOUT`].
pub(super) async fn connect_guard(
    pool: &crate::worker::DbPool,
) -> HarvestResult<AsyncPgConnection> {
    use deadpool::managed::Manager as _;
    tokio::time::timeout(FENCE_PASS_CONNECT_TIMEOUT, pool.manager().create())
        .await
        .map_err(|_| {
            crate::error::HarvestError::Database(
                "timed out opening the DR fence connection".to_string(),
            )
        })?
        .map_err(|error| crate::error::HarvestError::Database(error.to_string()))
}

/// Take the pass locks on a connection from [`connect_guard`], under
/// `slot`. See [`begin_checked_pass`] for `allowed`.
pub(super) async fn lock_checked_pass(
    conn: AsyncPgConnection,
    shards: &[(ShardId, ShardGeneration)],
    allowed: &[(ShardId, ShardGeneration)],
    slot: GuardSlot,
) -> HarvestResult<FencePassGuard> {
    let mut guard = begin_pass_on(conn, shards, allowed).await?;
    guard.slot = Some(Box::new(slot));
    Ok(guard)
}

/// [`begin_fenced_pass_at`] on a connection the caller opened (issue
/// #1823). The guard owns it, and closes it on drop. The caller must
/// not run its own writes on this connection.
///
/// # Errors
///
/// As [`begin_fenced_pass`](super::begin_fenced_pass).
pub async fn begin_fenced_pass_on(
    conn: AsyncPgConnection,
    shard: ShardId,
    expected: ShardGeneration,
) -> HarvestResult<FencePassGuard> {
    begin_pass_on(conn, &[(shard, expected)], &[]).await
}

/// The guard itself: the pass lock of every shard in `shards`, on one
/// connection. See [`begin_checked_pass`] for `allowed`.
async fn begin_pass_on(
    mut conn: AsyncPgConnection,
    shards: &[(ShardId, ShardGeneration)],
    allowed: &[(ShardId, ShardGeneration)],
) -> HarvestResult<FencePassGuard> {
    use diesel_async::SimpleAsyncConnection as _;
    begin_guard_transaction(&mut conn).await?;
    // The locks and the check below wait at most `FENCE_LOCK_WAIT_SQL`. A
    // bump in progress on this database then fails the operation fast, and
    // its other guards drop. They cannot hold a bump off elsewhere.
    conn.batch_execute(FENCE_LOCK_WAIT_SQL)
        .await
        .map_err(database_error)?;
    // Taken in shard order. A bump takes one pass lock only, so no order
    // of these shared locks can deadlock with it.
    let mut ordered = shards.to_vec();
    ordered.sort_by_key(|(shard, _)| *shard);
    for (shard, _) in &ordered {
        diesel::sql_query(FENCE_PASS_LOCK_SHARED)
            .bind::<BigInt, _>(fence_pass_lock_key(shard.as_i32()))
            .execute(&mut conn)
            .await
            .map_err(database_error)?;
    }
    // A new row on this database waits for this pass. See
    // `PROVISION_LOCK_KEY`.
    diesel::sql_query(FENCE_PASS_LOCK_SHARED)
        .bind::<BigInt, _>(PROVISION_LOCK_KEY)
        .execute(&mut conn)
        .await
        .map_err(database_error)?;
    // The check reads the generation row, which locks the table. The
    // rollback to the savepoint frees that lock and keeps the pass lock.
    // A bump of another shard then does not wait for this pass.
    conn.batch_execute("SAVEPOINT harvest_fence_check")
        .await
        .map_err(database_error)?;
    for (shard, expected) in &ordered {
        assert_generation(&mut conn, *shard, *expected).await?;
    }
    if !allowed.is_empty() {
        assert_no_unpinned_rows(&mut conn, allowed).await?;
    }
    conn.batch_execute("ROLLBACK TO SAVEPOINT harvest_fence_check; SET LOCAL lock_timeout = 0")
        .await
        .map_err(database_error)?;
    let label = <[_]>::first(&ordered).map_or(-1, |(shard, _)| shard.as_i32());
    Ok(keep_guard_alive(conn, label))
}

/// Open a transaction on `conn` that a long guard holds (issue #1823).
/// A pass can run for a long time. A statement or transaction timeout
/// must not end the guard mid-pass, so this turns them off. PostgreSQL
/// 17 adds `transaction_timeout`; older servers do not know it.
///
/// The idle timeout stays on, at [`FENCE_GUARD_IDLE_SQL`]. The keepalive
/// pings each second, so a live guard is never idle that long.
async fn begin_guard_transaction(conn: &mut AsyncPgConnection) -> HarvestResult<()> {
    use diesel_async::SimpleAsyncConnection as _;
    conn.batch_execute("BEGIN").await.map_err(database_error)?;
    conn.batch_execute(FENCE_GUARD_IDLE_SQL)
        .await
        .map_err(database_error)?;
    conn.batch_execute(
        "SET LOCAL statement_timeout = 0; \
         SET LOCAL application_name = 'harvest_dr_fence_pass'; \
         DO $$ BEGIN \
           IF current_setting('server_version_num')::int >= 170000 THEN \
             PERFORM set_config('transaction_timeout', '0', true); \
           END IF; \
         END $$",
    )
    .await
    .map_err(database_error)?;
    Ok(())
}

/// Hand `conn` to a keepalive task and return its guard. The task pings
/// the session, and marks the guard lost when the session ends.
fn keep_guard_alive(mut conn: AsyncPgConnection, shard_id: i32) -> FencePassGuard {
    let lost = tokio_util::sync::CancellationToken::new();
    let flag = lost.clone();
    let keepalive = tokio::spawn(async move {
        loop {
            tokio::time::sleep(FENCE_PASS_KEEPALIVE).await;
            let ping = tokio::time::timeout(
                FENCE_PASS_PING_BOUND,
                diesel::sql_query("SELECT 1").execute(&mut conn),
            )
            .await;
            // The task ends on a failed or late ping. That drops the
            // connection, and the server's idle bound ends the session.
            if !matches!(ping, Ok(Ok(_))) {
                flag.cancel();
                tracing::error!(
                    shard_id,
                    "the DR fence guard lost its session; its pass stops writing"
                );
                return;
            }
        }
    });
    FencePassGuard {
        lost,
        keepalive,
        slot: None,
    }
}

/// Freeze the set of generation rows on a database while a command runs
/// (issue #1823).
///
/// A command that changes tables every logical shard shares must hold a
/// barrier for each shard there. A row provisioned during the command
/// would have none. So this guard takes `harvest_shard_generation` in
/// `SHARE` mode. That blocks a new row and every bump on this database
/// until the guard drops. Reads and the `FOR SHARE` fence checks still
/// run.
///
/// Take the per-shard barriers in `guarded` first. A bump takes its pass
/// lock before the table, so this order cannot deadlock with one.
///
/// # Errors
///
/// [`crate::error::HarvestError::Config`] when the database holds a row
/// outside `guarded`. [`crate::error::HarvestError::Database`] when the
/// lock is not granted within the bump's lock timeout, or a query fails.
pub async fn freeze_generation_rows_on(
    mut conn: AsyncPgConnection,
    guarded: &[ShardId],
) -> HarvestResult<FencePassGuard> {
    use diesel_async::SimpleAsyncConnection as _;
    begin_guard_transaction(&mut conn).await?;
    // A database migrated before the fence table has nothing to freeze.
    let present: Vec<TableRow> =
        diesel::sql_query("SELECT to_regclass('harvest_shard_generation') IS NOT NULL AS present")
            .load(&mut conn)
            .await
            .map_err(database_error)?;
    if !<[TableRow]>::first(&present).is_some_and(|row| row.present) {
        return Ok(keep_guard_alive(conn, -1));
    }
    conn.batch_execute(&format!(
        "SET LOCAL lock_timeout = '{BUMP_LOCK_TIMEOUT_MS}ms'; \
         LOCK TABLE harvest_shard_generation IN SHARE MODE"
    ))
    .await
    .map_err(database_error)?;
    let rows = probe_dr_markers(&mut conn, super::super::DEFAULT_DR_SLOT_PREFIX)
        .await?
        .generation_shards;
    let unguarded: Vec<i32> = rows
        .iter()
        .filter(|row| !guarded.contains(row))
        .map(|row| row.as_i32())
        .collect();
    if !unguarded.is_empty() {
        return Err(crate::error::HarvestError::Config(format!(
            "shard row(s) {unguarded:?} appeared on this database while the command \
             took its barriers. Run the command again, with --expect-generation for \
             every shard."
        )));
    }
    Ok(keep_guard_alive(conn, -1))
}
