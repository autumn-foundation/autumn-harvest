//! The claim of a running task: its fence, locks and timed-out claims.

use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use crate::schema::harvest_task_queue_ext;
use crate::table_split::SetExt;
use diesel::BoolExpressionMethods;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use uuid::Uuid;

/// The claim epoch of one activity attempt (issue #1789).
///
/// `claim_task` sets `worker_id` and increments `attempt` on every claim. The
/// pair therefore identifies one claim of a row, like a fencing token. See
/// `docs/architecture.md`, section "Activity claim epoch", for the protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskClaim {
    /// The claimed task queue row.
    pub task_id: Uuid,
    /// The worker that holds the claim.
    pub worker_id: String,
    /// The row's `attempt` value that this claim wrote.
    pub attempt: i32,
}

impl TaskClaim {
    /// Build a claim from its parts.
    #[must_use]
    pub fn new(task_id: Uuid, worker_id: impl Into<String>, attempt: i32) -> Self {
        Self {
            task_id,
            worker_id: worker_id.into(),
            attempt,
        }
    }

    /// The claim that a claimed task snapshot carries.
    ///
    /// Returns `None` when the snapshot has no `worker_id`. Such a row is not
    /// claimed, so no write can be fenced to it.
    #[must_use]
    pub fn of(task: &TaskQueueItem) -> Option<Self> {
        task.worker_id
            .as_deref()
            .map(|worker_id| Self::new(task.id, worker_id, task.attempt))
    }
}

/// The result of a write fenced by a [`TaskClaim`].
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimWrite {
    /// The claim was current, and the write took effect.
    Applied,
    /// The claim was not current, and the write changed nothing.
    LeaseLost,
}

impl ClaimWrite {
    /// Turn a lost lease into an error.
    ///
    /// Use it only after [`lock_claim_for_update`] returned
    /// [`ClaimLock::Held`] in the same transaction. The lock keeps the claim
    /// current, so a lost lease there is a bug, and the error rolls back.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::HarvestError::NotFound`] for
    /// [`ClaimWrite::LeaseLost`].
    pub(crate) fn require_applied(self, task_id: Uuid) -> HarvestResult<()> {
        match self {
            Self::Applied => Ok(()),
            Self::LeaseLost => Err(crate::error::HarvestError::NotFound(format!(
                "task queue item {task_id} lost its claim under the row lock"
            ))),
        }
    }
}

/// The result of [`lock_claim_for_update`].
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimLock {
    /// The claim is current. The row stays locked until the transaction ends.
    Held,
    /// The claim is not current. `state` is the row's state, or `None` when
    /// the row does not exist.
    Lost {
        /// The row's current state.
        state: Option<String>,
    },
}

/// The claim-epoch predicate (issue #1789).
///
/// Every write fenced by a [`TaskClaim`] adds this predicate to its own
/// statement. Only the holder of the current claim can then match the row.
/// A `WHERE` clause wraps it in `row_guard::row_guard`. A select
/// list reads it plain.
#[diesel::dsl::auto_type(no_type_alias)]
pub fn claim_held<'a>(worker_id: &'a str, attempt: i32) -> _ {
    let running: &'static str = "RUNNING";
    crate::schema::harvest_task_queue::state
        .eq(running)
        .and(crate::schema::harvest_task_queue::worker_id.eq(worker_id))
        .and(crate::schema::harvest_task_queue::attempt.eq(attempt))
}

/// An `UPDATE harvest_task_queue` with a boxed `WHERE` clause.
type TaskUpdate<'a, V, Ret> = diesel::query_builder::BoxedUpdateStatement<
    'a,
    diesel::pg::Pg,
    crate::schema::harvest_task_queue::table,
    V,
    Ret,
>;

/// Add the claim-epoch predicate to `update` when `claim` is set.
///
/// This is the one place that fences a task row write. `None` keeps the
/// unfenced behavior for writers that are not the claim owner, for example
/// timeouts and operator actions.
///
/// Every caller marks the result with `cache_prepared` (issue #2651). A
/// boxed update is unsafe to cache for diesel, because a caller can build
/// its text at run time. Each caller here builds one fixed text, and the
/// fence adds one more. So each task row write has two texts at most. Keep
/// it so: do not pass an update whose text follows a runtime value.
pub fn fence<'a, V, Ret>(
    update: TaskUpdate<'a, V, Ret>,
    claim: Option<&'a TaskClaim>,
) -> TaskUpdate<'a, V, Ret> {
    match claim {
        Some(claim) => update.filter(crate::row_guard::row_guard(claim_held(
            &claim.worker_id,
            claim.attempt,
        ))),
        None => update,
    }
}

pub(super) const fn claim_write(updated: bool) -> ClaimWrite {
    if updated {
        ClaimWrite::Applied
    } else {
        ClaimWrite::LeaseLost
    }
}

/// Lock the claimed row `FOR UPDATE` and report whether `claim` is current.
///
/// Call it after the execution row lock. A path whose first write is
/// fenced does not need it: that write is the lock.
/// While the transaction lives, no other writer can move the claim.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn lock_claim_for_update(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
) -> HarvestResult<ClaimLock> {
    use crate::schema::harvest_task_queue::dsl;

    let row = dsl::harvest_task_queue
        .find(claim.task_id)
        .for_update()
        .select((dsl::state, claim_held(&claim.worker_id, claim.attempt)))
        .first::<(String, Option<bool>)>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(match row {
        Some((_, Some(true))) => ClaimLock::Held,
        Some((state, _)) => ClaimLock::Lost { state: Some(state) },
        None => ClaimLock::Lost { state: None },
    })
}

/// A task row's `state` and `error`, read without a lock, and whether
/// `claim` is current.
///
/// Returns `None` when the row does not exist.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn task_status_for_claim(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
) -> HarvestResult<Option<(String, Option<String>, bool)>> {
    use crate::schema::harvest_task_queue::dsl;

    let row = dsl::harvest_task_queue
        .find(claim.task_id)
        .select((
            dsl::state,
            dsl::error,
            claim_held(&claim.worker_id, claim.attempt),
        ))
        .first::<(String, Option<String>, Option<bool>)>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(row.map(|(state, error, held)| (state, error, held == Some(true))))
}

/// A task row's `error`, whether `claim` is current, and the current
/// `schedule_to_close_at`, read without a lock (issue #1836).
///
/// A resume after a pause moves `schedule_to_close_at` forward while an
/// attempt runs. This read gives the moved value.
///
/// Returns `None` when the row does not exist.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn task_deadline_for_claim(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
) -> HarvestResult<Option<TaskDeadline>> {
    use crate::schema::harvest_task_queue::dsl;

    let row = dsl::harvest_task_queue
        .find(claim.task_id)
        .select((
            dsl::error,
            claim_held(&claim.worker_id, claim.attempt),
            dsl::schedule_to_close_at,
        ))
        .first::<(
            Option<String>,
            Option<bool>,
            Option<crate::time::sql::SqlTimestamp>,
        )>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(row.map(|(error, held, schedule_to_close_at)| TaskDeadline {
        error,
        claim_held: held == Some(true),
        schedule_to_close_at: schedule_to_close_at.map(crate::time::sql::SqlTimestamp::to_jiff),
    }))
}

/// The row state that [`task_deadline_for_claim`] reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskDeadline {
    /// The row's `error`.
    pub(crate) error: Option<String>,
    /// Whether the claim is current.
    pub(crate) claim_held: bool,
    /// The row's current `schedule_to_close_at`.
    pub(crate) schedule_to_close_at: Option<Timestamp>,
}

/// Whether `claim` is current, read without a lock.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn claim_is_current(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
) -> HarvestResult<bool> {
    let status = task_status_for_claim(conn, claim).await?;
    Ok(status.is_some_and(|(_, _, held)| held))
}

/// Lock the row `FOR UPDATE SKIP LOCKED` when `claim` is current.
///
/// Returns `false` when the claim is lost, or when another transaction holds
/// the row lock. The caller treats both the same way, as in
/// [`claim_still_held_for_update`].
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn claim_held_for_update_skip_locked(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
) -> HarvestResult<bool> {
    use crate::schema::harvest_task_queue::dsl;

    dsl::harvest_task_queue
        .find(claim.task_id)
        .filter(crate::row_guard::row_guard(claim_held(
            &claim.worker_id,
            claim.attempt,
        )))
        .select(dsl::id)
        .for_update()
        .skip_locked()
        .first::<Uuid>(conn)
        .await
        .optional()
        .map(|row| row.is_some())
        .map_err(crate::error::database_error)
}

/// Whether a later claim of the same worker holds the row with the same
/// `crash_strikes` (issue #1789).
///
/// Such a claim passes a guard on `(worker_id, crash_strikes)` alone, but it
/// is not `claim`. The read takes no lock.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn later_claim_shares_strikes(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    crash_strikes: i32,
) -> HarvestResult<bool> {
    use crate::schema::harvest_task_queue::dsl;

    dsl::harvest_task_queue
        .find(claim.task_id)
        .filter(crate::row_guard::row_guard(
            dsl::state
                .eq("RUNNING")
                .and(dsl::worker_id.eq(claim.worker_id.as_str()))
                .and(dsl::crash_strikes.eq(crash_strikes))
                .and(dsl::attempt.ne(claim.attempt)),
        ))
        .select(dsl::id)
        .first::<Uuid>(conn)
        .await
        .optional()
        .map(|row| row.is_some())
        .map_err(crate::error::database_error)
}

/// The `timed_out_claims` entry of the claim `(attempt, started_at)` (issue
/// #1809).
///
/// The entry names the claim by both values, as the breaker's `ClaimKey`
/// does. Some claim paths stamp `started_at` with `NOW()`, the start of
/// their transaction. Two claims of one task can then share `started_at`,
/// but each claim has its own `attempt`.
///
/// The format is `<attempt>@<started_at>`, with `started_at` in UTC at
/// microsecond precision, the precision of `TIMESTAMPTZ`.
#[doc(hidden)]
#[must_use]
pub fn timed_out_claim_key(attempt: i32, started_at: Timestamp) -> String {
    format!(
        "{attempt}@{}",
        crate::time::rfc3339_opts(started_at, crate::time::SecondsFormat::Micros, true)
    )
}

/// Record that the timeout enforcer timed out the claim `(attempt,
/// started_at)` (issue #1809).
///
/// The enforcer calls this inside its transaction, after its write applied.
/// The entry stays until the owner of the claim takes it with
/// [`take_timed_out_claim`]. A worker whose handler outlives several retries
/// can then still find its own claim.
///
/// The list has no cap, because a cap could drop the entry of a live owner.
/// Each timed-out claim used one attempt, and the enforcer never lowers
/// `attempt`. So a row holds at most `max_attempts` entries. Only an owner
/// that never settles, such as a crashed process, leaves one behind.
///
/// # Errors
///
/// Returns a database error if the update fails.
pub async fn record_timed_out_claim(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    attempt: i32,
    started_at: Timestamp,
) -> HarvestResult<()> {
    diesel::sql_query(
        "UPDATE harvest_task_queue \
         SET timed_out_claims = array_append(timed_out_claims, $2) \
         WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .bind::<diesel::sql_types::Text, _>(timed_out_claim_key(attempt, started_at))
    .cache_prepared()
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;
    Ok(())
}

/// Whether the timeout enforcer timed out the claim `(attempt, started_at)`
/// of `task_id`, and remove that record (issue #1809).
///
/// Only the owner of the claim calls this, once, after it loses the claim.
/// The removal keeps the list to owners that have not settled. Any other
/// loss of the claim is not a timeout.
///
/// # Errors
///
/// Returns a database error if the update fails. The record then stays, and
/// the answer is unknown.
pub async fn take_timed_out_claim(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    attempt: i32,
    started_at: Timestamp,
) -> HarvestResult<bool> {
    diesel::sql_query(
        "UPDATE harvest_task_queue \
         SET timed_out_claims = array_remove(timed_out_claims, $2) \
         WHERE id = $1 AND $2 = ANY(timed_out_claims)",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .bind::<diesel::sql_types::Text, _>(timed_out_claim_key(attempt, started_at))
    .cache_prepared()
    .execute(conn)
    .await
    .map(|rows| rows > 0)
    .map_err(crate::error::database_error)
}

/// Record that the handler of `claim` started (issue #1809).
///
/// The write sets `handler_started_attempt` to the claim's `attempt`. The
/// timeout enforcer feeds the circuit breaker only when the two are equal.
/// It also sets `handler_started_at`, from which the enforcer measures the
/// attempt duration. `clock_timestamp()`, not `NOW()`: the start transaction
/// can wait on the execution row lock first.
/// In the start transaction it runs before the `ActivityStarted` append and
/// is the claim lock: `LeaseLost` means the claim is lost. A WASM activity
/// calls it after its module resolves instead. The claim fence then makes it
/// wait for a timeout in flight, and change nothing after one.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn mark_claim_handler_started(
    conn: &AsyncPgConnection,
    claim: &TaskClaim,
) -> HarvestResult<ClaimWrite> {
    use crate::schema::harvest_task_queue::dsl;
    let mut shared = conn;

    let update = diesel::update(dsl::harvest_task_queue.find(claim.task_id))
        .set((
            dsl::handler_started_attempt.eq(claim.attempt),
            SetExt(
                harvest_task_queue_ext::handler_started_at.eq(diesel::dsl::sql::<
                    diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>,
                >(
                    "clock_timestamp()"
                )),
            ),
        ))
        .into_boxed();
    let updated = fence(update, Some(claim))
        .cache_prepared()
        .execute(&mut shared)
        .await
        .map_err(crate::error::database_error)?;
    Ok(claim_write(updated == 1))
}

/// Whether `claim` is current and its handler start is recorded, read
/// without a lock (issue #1809).
///
/// It tells whether a start marker whose connection was lost committed.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn claim_handler_started(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
) -> HarvestResult<bool> {
    use crate::schema::harvest_task_queue::dsl;

    let row = dsl::harvest_task_queue
        .find(claim.task_id)
        .select((
            claim_held(&claim.worker_id, claim.attempt),
            dsl::handler_started_attempt,
        ))
        .first::<(Option<bool>, Option<i32>)>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    Ok(row.is_some_and(|(held, started)| held == Some(true) && started == Some(claim.attempt)))
}
