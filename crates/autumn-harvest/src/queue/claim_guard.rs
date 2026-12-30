//! The guard that a claim is still held.

use super::claim_lock::claim_held;
use crate::error::HarvestResult;
use diesel::BoolExpressionMethods;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use uuid::Uuid;

/// Whether `task_id` is still `RUNNING` under **this exact claim**, taking the
/// row's lock so the answer stays true until the caller's transaction commits
/// (issue #804).
///
/// # Why the claim, not just the worker
///
/// A poison-pill requeue (`poison_pill::requeue_orphan`) sets the row back to
/// `PENDING` with `worker_id = NULL` and a bumped `crash_strikes`. Dispatch is
/// concurrent. So the **same** worker can re-claim the row while its
/// escalation coroutine for the *previous* attempt is still in flight. A guard
/// on `(state, worker_id)` alone then passes. It fails the task of the NEW
/// attempt terminally, on the evidence of the OLD attempt.
/// `poison_pill::quarantine_orphan` uses `crash_strikes` as the discriminator
/// for exactly this. So the guard is a claim token, not a worker token.
///
/// The stuck-running requeue (`poison_pill::requeue_stuck_task`) leaves
/// `crash_strikes` unchanged, so `crash_strikes` alone misses that path. The
/// guard therefore also checks `attempt`, which `claim_task` increments on
/// every claim. It does so through `claim_held`, the predicate that fences
/// activity writes (issues #1789 and #1806).
///
/// # Why `SKIP LOCKED` rather than a blocking wait
///
/// Deadlock avoidance, not throughput. The `harvest_task_queue` lock order of
/// this crate is **execution row → task row**. But
/// `poison_pill::quarantine_orphan` takes the task row first. It then reaches
/// the execution row through the dead-letter FK and `fail_owning_workflow`.
/// With a blocking `FOR UPDATE` here, an escalating dispatcher could hold the
/// execution row and wait for the task row. A quarantine could hold that task
/// row and wait for the execution row. That is a genuine ABBA cycle. It is on
/// precisely the pair of paths that race: a worker with a stale heartbeat
/// escalates a task that the reclaimer is quarantining.
///
/// `SKIP LOCKED` removes the waiting edge entirely. This transaction never
/// blocks on the task row, so it can never be part of a lock cycle. A row that
/// another transaction holds reads as "not held by this claim now". The caller
/// treats that exactly like a lost claim. It withdraws and releases, and the
/// next redelivery re-decides the escalation. Withdrawing is always the safe
/// direction.
///
/// # The bounded wait after a skip (issue #2252)
///
/// A skip is often not a transfer. A peer claim scans the queue head with
/// `FOR UPDATE SKIP LOCKED`. It can lock this row just after this claim
/// commits. Its recheck then drops the row, but Postgres keeps the lock until
/// that claim transaction ends. A terminal write that read this as a lost
/// claim rolled back a finished decision. The retry then replayed cold.
///
/// So a skip retries once with a blocking `FOR UPDATE` in a savepoint. The
/// savepoint sets `lock_timeout` to [`CLAIM_GUARD_LOCK_WAIT`]. A transfer
/// changes `worker_id`, `attempt` or `crash_strikes`. After the wait,
/// Postgres re-checks the predicate on the new row version, so a transfer
/// still reads as lost. The bound is far below the default
/// `deadlock_timeout` of 1 s. So in the ABBA cycle above, this wait ends
/// first and the guard withdraws as before. A timeout or a deadlock error
/// reads as "not held". It rolls back the savepoint only, so the caller's
/// transaction stays usable. The caller's `lock_timeout` is restored.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the query fails.
pub async fn claim_still_held_for_update(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    worker_id: &str,
    crash_strikes: i32,
    attempt: i32,
) -> HarvestResult<bool> {
    use diesel_async::AsyncConnection as _;

    let claim = HeldClaim {
        task_id,
        worker_id,
        crash_strikes,
        attempt,
    };
    if claim.lock(conn, true).await? {
        return Ok(true);
    }
    let waited = conn
        .transaction::<_, crate::error::HarvestError, _>(async |tx| {
            let prior: LockTimeoutSetting =
                diesel::sql_query("SELECT current_setting('lock_timeout') AS lock_timeout")
                    .get_result(tx)
                    .await
                    .map_err(crate::error::database_error)?;
            set_local_lock_timeout(tx, CLAIM_GUARD_LOCK_WAIT).await?;
            let held = claim.lock(tx, false).await?;
            set_local_lock_timeout(tx, &prior.lock_timeout).await?;
            Ok(held)
        })
        .await;
    match waited {
        Err(crate::error::HarvestError::Database(msg))
            if crate::partition::is_lock_timeout(&msg) || crate::partition::is_deadlock(&msg) =>
        {
            Ok(false)
        }
        other => other,
    }
}

/// The first try of [`claim_still_held_for_update`], for a pipeline.
///
/// `false` does not mean a lost claim, because a peer can hold the row for a
/// moment. Call [`claim_still_held_for_update`] then, for its bounded wait.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the query fails.
pub async fn try_lock_claim(
    shared: &AsyncPgConnection,
    task_id: Uuid,
    worker_id: &str,
    crash_strikes: i32,
    attempt: i32,
) -> HarvestResult<bool> {
    HeldClaim {
        task_id,
        worker_id,
        crash_strikes,
        attempt,
    }
    .lock(shared, true)
    .await
}

/// The longest wait of [`claim_still_held_for_update`] for a locked row
/// (issue #2252).
///
/// A peer claim transaction holds a stray lock for a few milliseconds. The
/// bound must stay far below `deadlock_timeout`.
pub const CLAIM_GUARD_LOCK_WAIT: &str = "100ms";

/// The claim token that [`claim_still_held_for_update`] checks.
#[derive(Clone, Copy)]
struct HeldClaim<'a> {
    task_id: Uuid,
    worker_id: &'a str,
    crash_strikes: i32,
    attempt: i32,
}

impl HeldClaim<'_> {
    /// Lock the row `FOR UPDATE` if this claim is current.
    ///
    /// `claim_held` is the claim-epoch predicate that activity writes use.
    async fn lock(self, shared: &AsyncPgConnection, skip_locked: bool) -> HarvestResult<bool> {
        use crate::schema::harvest_task_queue::dsl;

        let mut shared = shared;
        let query = dsl::harvest_task_queue
            .find(self.task_id)
            .filter(crate::row_guard::row_guard(
                claim_held(self.worker_id, self.attempt)
                    .and(dsl::crash_strikes.eq(self.crash_strikes)),
            ))
            .select(dsl::id)
            .for_update();
        let row = if skip_locked {
            query.skip_locked().first::<Uuid>(&mut shared).await
        } else {
            query.first::<Uuid>(&mut shared).await
        };
        row.optional()
            .map(|row| row.is_some())
            .map_err(crate::error::database_error)
    }
}

/// The session `lock_timeout`, as `current_setting` reports it.
#[derive(diesel::QueryableByName)]
struct LockTimeoutSetting {
    #[diesel(sql_type = diesel::sql_types::Text)]
    lock_timeout: String,
}

/// Set `lock_timeout` for the rest of the current transaction.
async fn set_local_lock_timeout(conn: &mut AsyncPgConnection, value: &str) -> HarvestResult<()> {
    diesel::sql_query("SELECT set_config('lock_timeout', $1, true)")
        .bind::<diesel::sql_types::Text, _>(value)
        .execute(conn)
        .await
        .map(drop)
        .map_err(crate::error::database_error)
}
