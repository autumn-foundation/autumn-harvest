//! The rechecks after a claim, and the release of a claim over its cap.

use super::task_type::TaskType;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use uuid::Uuid;

/// What one claim transaction concluded.
///
/// `Claimed` boxes its row on purpose. `TaskQueueItem` carries about forty
/// columns, so an unboxed variant would put a `clippy::large_enum_variant`
/// warning on every `Released` and `Empty` value the claim path moves. The box
/// is one allocation per successful claim and it is freed at the `match` in the
/// caller, which unwraps it into the returned `Option`.
#[derive(Debug)]
pub(super) enum ClaimOutcome {
    /// The row is claimed and held by this worker.
    Claimed(Box<TaskQueueItem>),
    /// A post-claim re-check gave the row back. It is `PENDING` again once
    /// this transaction commits.
    Released(Uuid),
    /// No row matched the claim predicate.
    Empty,
}

/// Execute one pre-built release-if-paused statement and report whether a
/// row was released (🪞 Echo clone-class merge, instances 4→1).
///
/// [`crate::queue_pause::release_claim_if_queue_paused`],
/// [`crate::queue_pause::release_claim`],
/// [`crate::activity_pause::release_claim_if_activity_paused`], and
/// [`crate::execution::release_claim_if_workflow_paused`] used to repeat
/// this exact body. Each bound `task_id`/`worker_id` into its own
/// statement, executed it, and mapped the row count to a bool.
///
/// `sql` is the one thing that legitimately varies between them: which
/// statement decides a hold is in force. This function never branches on
/// `sql`'s content. It carries no caller-identity or mode encoding.
///
/// Each of the four callers still owns its own statement text. Each still
/// owns its own barrier strategy. Each still owns its own doc comment on
/// the residual window that strategy accepts. See
/// [`apply_post_claim_rechecks`] below for how those strategies differ.
pub async fn release_claim_via(
    conn: &AsyncPgConnection,
    sql: &'static str,
    task_id: Uuid,
    worker_id: &str,
) -> HarvestResult<bool> {
    // Each caller passes a constant, so the cache holds one statement per
    // recheck (issue #2651). Two or three of them run on every claim.
    // A shared reference lets the claim pipeline the rechecks.
    let mut shared = conn;
    let released = diesel::sql_query(sql)
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .bind::<diesel::sql_types::Text, _>(worker_id)
        .cache_prepared()
        .execute(&mut shared)
        .await
        .map_err(crate::error::database_error)?;
    Ok(released > 0)
}

/// SQL for [`release_claim_if_over_cap`], exposed for shape tests.
///
/// One statement, so it takes a fresh `READ COMMITTED` snapshot. The count
/// includes the row that this transaction just claimed.
#[must_use]
pub const fn release_claim_if_over_cap_query() -> &'static str {
    concat!(
        "UPDATE harvest_task_queue \
         SET state = 'PENDING', \
             worker_id = NULL, \
             started_at = NULL, \
             attempt = GREATEST(attempt - 1, 0) \
         WHERE id = $1 AND ",
        crate::row_guard::row_guard_sql!(
            "state = 'RUNNING' AND worker_id = $2 \
             AND concurrency_key IS NOT NULL AND concurrency_cap IS NOT NULL"
        ),
        " AND ( \
           SELECT COUNT(*) FROM harvest_task_queue recheck \
           WHERE recheck.concurrency_key = harvest_task_queue.concurrency_key \
             AND recheck.task_type = harvest_task_queue.task_type \
             AND recheck.state = 'RUNNING' \
             AND recheck.worker_id IS NOT NULL \
       ) > harvest_task_queue.concurrency_cap"
    )
}

/// Releases a just-claimed task when its concurrency key is over its cap.
///
/// # Why a second statement is required
///
/// The claim takes the advisory lock of the key, then counts the `RUNNING`
/// rows of the key. Both happen in one statement, so the count reads the
/// snapshot from the start of the statement. A claim on the same key can
/// commit after that snapshot and before the lock. The count then misses
/// that claim. Several claimers can each miss earlier claims in turn, so the
/// key can run more than one task over its cap.
///
/// This statement takes a fresh snapshot while the transaction still holds
/// the advisory lock. Every claim on the key that committed before the lock
/// is visible. A later claim cannot take the lock until this transaction
/// commits. It skips the row, or it takes the lock after the commit and
/// sees this claim. So the cap holds through commit.
///
/// Every claim path runs this re-check: the default, the by-id and the
/// batched claim.
///
/// A released claim keeps its rate-limit debit, as the pause releases do.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
async fn release_claim_if_over_cap(
    conn: &AsyncPgConnection,
    task_id: Uuid,
    worker_id: &str,
) -> HarvestResult<bool> {
    release_claim_via(conn, release_claim_if_over_cap_query(), task_id, worker_id).await
}

/// What the claim does after its post-claim rechecks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecheckVerdict {
    /// The queue lock holds and no recheck gave the row back.
    Keep,
    /// A recheck gave the row back. It is `PENDING` again at commit.
    Released,
    /// The queue lock failed and the row is still claimed. The claim must
    /// give it back.
    Release,
}

/// The verdict of the post-claim rechecks.
///
/// `acquired` is the result of the queue lock. `released` is true when a
/// recheck gave the row back. The claim keeps a row only when the lock holds
/// and no recheck released it. `formal/verus/src/claim_recheck.rs` proves
/// that the pipeline keeps a row exactly when the sequential rechecks keep it.
/// The proof does not cover the order on the server. A DB test covers it.
#[must_use]
pub const fn recheck_verdict(acquired: bool, released: bool) -> RecheckVerdict {
    if released {
        RecheckVerdict::Released
    } else if acquired {
        RecheckVerdict::Keep
    } else {
        RecheckVerdict::Release
    }
}

/// The post-claim re-checks shared by [`claim_task_on_shard`] and
/// [`claim_task_by_id_on_shard`].
///
/// Runs inside the caller's `READ COMMITTED` transaction, after the claim
/// statement returned a row. See the long comment on [`claim_task_on_shard`]
/// for why each step exists.
///
/// # One pipeline
///
/// The queue lock and the rechecks go to the server in one pipeline, so they
/// cost one round trip, not three. The server runs them in the order that
/// they arrive, each with its own snapshot. The client sends them in the
/// order of the `join4` arguments:
///
/// - The driver sends a statement on the first poll of its future. `join4`
///   polls its futures in argument order.
/// - A statement that is not prepared yet holds the statement cache lock
///   while it prepares. That lock is fair, so the next statement waits for
///   it and sends after it.
///
/// The order also needs builtin bind types. A custom type makes the driver
/// look up its oid before the statement cache lock, and that lookup can let a
/// later statement send first. Each statement here binds a uuid, a text or an
/// int4 only.
///
/// `claim_recheck_pipeline_db_tests` proves the order on a cold, a warm and
/// a mixed connection. Each statement also runs when an earlier one gave the
/// row back. It then matches no row, because each release requires
/// `state = 'RUNNING'`. When the lock fails, the rechecks still run without
/// it. A recheck can only give the row back, so that is safe.
pub(super) async fn apply_post_claim_rechecks(
    shared: &AsyncPgConnection,
    task: TaskQueueItem,
    worker_id: &str,
) -> HarvestResult<ClaimOutcome> {
    // Commit-order barrier (issue #619). The re-check below reads a snapshot
    // taken *before* this transaction commits. On its own, it cannot stop a
    // pause that commits between that snapshot and this COMMIT. The operator
    // would also see that pause acknowledged. `pause_queue` takes the key
    // exclusively, and this takes its *shared* mode. That makes the window
    // impossible. A pause cannot commit while any claim holds the key. So a
    // claim can only commit *before* the hold is acknowledged.
    //
    // It must be the `try` variant, and it must be here, not before the
    // claim. The queue is unknown until a task is in hand. So this path holds
    // task rows and then wants the lock. That is the inverse of the
    // advisory-then-rows order of `resume_queue`. A blocking acquire would be
    // an ABBA deadlock. A failed `try` means a pause or resume is committing
    // now. The claim goes back, and the next poll re-decides against committed
    // state. See `queue_pause::try_lock_queue_for_claim`.
    let lock = crate::queue_pause::try_lock_queue_for_claim(shared, &task.queue_name);

    // Authoritative queue-pause re-check (issue #619). The anti-join in the
    // claim above reads the snapshot of that statement. It cannot see a pause
    // that commits while the claim is in flight. The task would then go into
    // the very outage the hold exists to ride out. This is a *separate
    // statement*, so it takes a fresh snapshot. The pinned `READ COMMITTED`
    // above guarantees that. It releases the claim back to `PENDING` if the
    // queue is now held. The shared queue lock above makes its verdict
    // authoritative *through commit*, not only as of its own snapshot.
    // `queue_pause::release_claim_if_queue_paused` says why an exclusive lock
    // inside the claim was rejected. It would serialize all claims for a
    // queue and defeat `SKIP LOCKED`.
    let queue_paused =
        crate::queue_pause::release_claim_if_queue_paused(shared, task.id, worker_id);

    // Authoritative activity-pause re-check (issue #807). The reasoning
    // matches the queue-pause re-check above. The `paused_activities`
    // pre-filter in the claim reads the snapshot of that statement. It cannot
    // see a pause that commits while the claim is in flight. This is a
    // separate statement and therefore takes a fresh snapshot.
    //
    // Gated on `task_type`. An activity pause never holds a workflow task, so
    // a workflow task pays no extra statement on the hot claim path. The
    // guard is not merely an optimization: it makes the added cost fall only on
    // the rows the feature can actually hold.
    //
    // Unlike the queue-pause path there is no advisory-lock barrier here, so
    // this verdict is authoritative as of its own snapshot rather than through
    // commit. See the "Residual window" section on
    // `activity_pause::release_claim_if_activity_paused` for the precise bound
    // and why it is accepted.
    //
    // Authoritative workflow-pause re-check (issue #1640). The reasoning
    // matches the two re-checks above. The claim's own anti-join against
    // `harvest_workflow_executions` is evaluated against that statement's
    // snapshot. A `pause_workflow_execution` commit while the claim was in
    // flight stays invisible to it.
    //
    // Gated on `task_type` and a non-null `workflow_exec_id`. An activity
    // claim can never be held by a workflow pause, so it pays no extra
    // statement. See `execution::release_claim_if_workflow_paused` for the
    // residual-window trade-off this re-check accepts.
    let activity = task.task_type == crate::activity_pause::ACTIVITY_TASK_TYPE;
    let workflow = task.task_type == TaskType::Workflow.as_str() && task.workflow_exec_id.is_some();
    let kind_paused = async {
        if activity {
            crate::activity_pause::release_claim_if_activity_paused(shared, task.id, worker_id)
                .await
        } else if workflow {
            crate::execution::release_claim_if_workflow_paused(shared, task.id, worker_id).await
        } else {
            Ok(false)
        }
    };

    // Authoritative concurrency-cap re-check. The claim counts the key under
    // the snapshot of its own statement. See `release_claim_if_over_cap`.
    // Gated on a capped key, so other claims pay no extra statement.
    let capped = task.concurrency_key.is_some() && task.concurrency_cap.is_some();
    let over_cap = async {
        if capped {
            release_claim_if_over_cap(shared, task.id, worker_id).await
        } else {
            Ok(false)
        }
    };

    // `join4` waits for every reply, so no statement is in flight on return.
    let (acquired, queue_paused, kind_paused, over_cap) =
        futures::future::join4(lock, queue_paused, kind_paused, over_cap).await;
    // The first error is the cause. A later statement fails only because the
    // transaction is aborted.
    let acquired = acquired?;
    let released = queue_paused? | kind_paused? | over_cap?;
    match recheck_verdict(acquired, released) {
        RecheckVerdict::Keep => Ok(ClaimOutcome::Claimed(Box::new(task))),
        RecheckVerdict::Released => Ok(ClaimOutcome::Released(task.id)),
        RecheckVerdict::Release => {
            crate::queue_pause::release_claim(shared, task.id, worker_id).await?;
            Ok(ClaimOutcome::Released(task.id))
        }
    }
}

/// [`apply_post_claim_rechecks`] for a test. Returns `true` when the claim
/// keeps its row.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[doc(hidden)]
pub async fn apply_post_claim_rechecks_for_test(
    conn: &mut AsyncPgConnection,
    task: TaskQueueItem,
    worker_id: &str,
) -> HarvestResult<bool> {
    let outcome = apply_post_claim_rechecks(conn, task, worker_id).await?;
    Ok(matches!(outcome, ClaimOutcome::Claimed(_)))
}
