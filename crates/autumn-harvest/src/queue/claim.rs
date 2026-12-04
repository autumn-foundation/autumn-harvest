//! The public claim entry points and the claim slots.

use super::claim_statement::claim_task_one_statement;
use super::claim_window::LeanSkips;
use super::task_type::TaskType;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::decision_owner::OwnedClaim;
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use diesel::OptionalExtension;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

/// Atomically claim the highest-priority pending task from the given queues.
///
/// Uses `FOR UPDATE SKIP LOCKED` so concurrent workers never contend on the
/// same row. Returns `None` if no eligible task is available.
///
/// # Priority and anti-starvation
///
/// Tasks are ordered `priority DESC`, then by due time, so higher-priority work
/// is claimed first.  When `priority_aging_secs` is `Some(K)`, each task's
/// effective priority is boosted by `+1` for every `K` seconds it has been
/// waiting in `PENDING` state.  This bounds the maximum starvation time for
/// `Low` priority tasks even under sustained high-priority load.
///
/// # Continuations before new starts
///
/// Within one priority level, continuations of running workflows go first
/// (issue #1824). A new start sorts as if it were due
/// [`NEW_START_HANDICAP_SECS`] later, so it cannot starve. See
/// [`CLAIM_ORDER_DUE_SQL`].
///
/// # Run deadline
///
/// The claim skips a task whose run is past its deadline (issue #1824). The
/// task stays `PENDING`, and the claim takes the next eligible row. The
/// timeout scanner then fails it with [`DEADLINE_EXCEEDED_ERROR`]. See
/// [`EXPIRED_RUN_GATE_SQL`].
///
/// # Sticky routing
///
/// When a row has `sticky_worker_id` set and `sticky_until > NOW()`, only that
/// worker may claim it. Once `sticky_until` elapses, any worker becomes
/// eligible, so a crashed or slow sticky worker never blocks progress.
/// Within the eligible set, rows pinned to the caller are sorted ahead of
/// unpinned rows to maximize cache locality.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn claim_task(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
) -> HarvestResult<Option<TaskQueueItem>> {
    claim_task_on_shard(
        conn,
        queues,
        worker_id,
        worker_build_id,
        priority_aging_secs,
        circuit_breaker_activities,
        ineligible_activities,
        None,
    )
    .await
}

/// [`claim_task`], told which shard this connection belongs to so the
/// cross-region DR write-authority fence can be applied (issue #954).
///
/// `shard` is the shard the caller's pool serves. `None` means "unknown" and
/// resolves through [`crate::replication::FenceRegistry`]'s default shard,
/// which is what a legacy single-pool worker and every non-worker caller pass.
///
/// A process with no pin for the resolved shard issues the byte-for-byte
/// unchanged pre-#954 statement. That is every process that found no DR
/// marker at startup. With a pin, the fenced form applies. A worker pinned to
/// a superseded epoch selects zero candidates, so it cannot claim. The rows it
/// did not claim are untouched: no `attempt` burned, no state change. A worker
/// in the region that actually holds authority picks them up.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[allow(clippy::too_many_arguments)]
pub async fn claim_task_on_shard(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    shard: Option<crate::types::ShardId>,
) -> HarvestResult<Option<TaskQueueItem>> {
    claim_task_of_kind_on_shard(
        conn,
        queues,
        worker_id,
        worker_build_id,
        priority_aging_secs,
        circuit_breaker_activities,
        ineligible_activities,
        shard,
        None,
    )
    .await
}

/// [`claim_task_on_shard`], limited to one task kind when `kind` is set
/// (issue #1787).
///
/// `None` issues the unchanged statement. `Some` adds one literal predicate.
/// See [`claim_task_query_for_kind`].
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[allow(clippy::too_many_arguments)]
pub async fn claim_task_of_kind_on_shard(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    shard: Option<crate::types::ShardId>,
    kind: Option<TaskType>,
) -> HarvestResult<Option<TaskQueueItem>> {
    claim_task_with_fairness(
        conn,
        queues,
        worker_id,
        worker_build_id,
        priority_aging_secs,
        circuit_breaker_activities,
        ineligible_activities,
        shard,
        kind,
        ClaimFairness::Off,
    )
    .await
}

/// How a claim orders rows across fairness keys (issue #1976).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ClaimFairness {
    /// The claim ignores fairness keys. The statement is the unchanged one.
    #[default]
    Off,
    /// The claim rotates across the fairness keys of each queue in weighted
    /// round robin, and charges the key it claims. See
    /// [`crate::queue_fairness::FairClock`].
    Keys,
}

/// The claim slots of one task-queue table.
///
/// A claim with slots first takes one of `slots` advisory locks of its
/// table. It holds that lock until its transaction ends. A claim that gets
/// no slot sends no claim statement. So at most `slots` claim statements run
/// at once on one table, across every worker.
///
/// # Why the table, not the shard
///
/// Contention is on the `harvest_task_queue` table. Shards that share one
/// database share that table, and a claim through any of them scans it. So
/// the slots belong to the table. Every worker then keys one table the same
/// way, whatever its shard assignments.
///
/// # The lock key
///
/// See [`claim_slot_lock_key`]. Advisory locks belong to one database. The
/// table tag separates two schemas in one database, each with its own table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimSlots {
    slots: std::num::NonZeroU16,
}

/// The high word of each claim slot key: ASCII `slot`.
pub const CLAIM_SLOT_LOCK_CLASS: i64 = 0x736C_6F74;

impl ClaimSlots {
    /// `slots` claim slots.
    #[must_use]
    pub const fn new(slots: std::num::NonZeroU16) -> Self {
        Self { slots }
    }

    /// The number of slots.
    #[must_use]
    pub const fn slots(self) -> std::num::NonZeroU16 {
        self.slots
    }
}

/// The advisory-lock key of slot `slot` of the table with tag `table`.
///
/// The key uses the single-argument `bigint` form, because `queue_pause`
/// owns the two-argument form. [`CLAIM_SLOT_LOCK_CLASS`] fills the high
/// word. `table` fills bits 16 to 31. The slot fills bits 0 to 15.
/// [`take_claim_slot_query`] builds the same key in SQL. There, `table` is
/// the low 16 bits of the oid of `harvest_task_queue`.
///
/// The concurrency-key locks use `hashtext(key)::bigint`, so they stay in
/// the `int4` range. The high word puts every slot key outside that range.
/// It also differs from the high word of each other tagged engine key. A
/// `hashtextextended` key spans all 64 bits, so a collision with one is
/// improbable but possible. Such a collision costs one slot miss.
#[must_use]
pub const fn claim_slot_lock_key(table: u16, slot: u16) -> i64 {
    (CLAIM_SLOT_LOCK_CLASS << 32) | ((table as i64) << 16) | slot as i64
}

/// [`claim_task_of_kind_on_shard`] with a fairness mode (issue #1976).
///
/// [`ClaimFairness::Off`] issues the unchanged statement.
/// [`ClaimFairness::Keys`] issues the fair form, one queue per statement.
///
/// # One queue at a time
///
/// A key's lag is relative to its own queue's clock, so lags of two queues do
/// not compare. A queue with one active key keeps a lag of `1 / w`, while a
/// queue with several keys always has one at lag 0. One statement over both
/// queues would thus starve the first. So a fair claim over several queues
/// tries them one at a time, in a random order, as queue weights do.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure. With
/// [`ClaimFairness::Keys`], it returns [`crate::error::HarvestError::Config`]
/// for a queue name that the weight API cannot address, before any statement.
/// The queues of a fair claim, each once, in first-seen order.
///
/// The fair claim polls the queues in a random order. A name listed twice
/// would get two places in that order, and so a larger share. The plain
/// claim matches `= ANY($2)`, where a repeated name counts once.
pub(super) fn distinct_queues(queues: &[String]) -> Vec<&String> {
    let mut seen = std::collections::HashSet::new();
    queues.iter().filter(|q| seen.insert(q.as_str())).collect()
}

#[allow(clippy::too_many_arguments)]
pub async fn claim_task_with_fairness(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    shard: Option<crate::types::ShardId>,
    kind: Option<TaskType>,
    fairness: ClaimFairness,
) -> HarvestResult<Option<TaskQueueItem>> {
    claim_task_with_owner(
        conn,
        queues,
        worker_id,
        worker_build_id,
        priority_aging_secs,
        circuit_breaker_activities,
        ineligible_activities,
        shard,
        kind,
        fairness,
        None,
    )
    .await
}

/// [`claim_task_with_fairness`] with an owned claim (issue #2252).
///
/// `None` issues the legacy statement. `Some` issues the owned form of the
/// same statement: see [`owned_claim_query_for`]. A worker passes `Some`
/// only while owner mode is on for the shard of `conn`.
///
/// # Errors
///
/// As [`claim_task_with_fairness`].
#[allow(clippy::too_many_arguments)]
pub async fn claim_task_with_owner(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    shard: Option<crate::types::ShardId>,
    kind: Option<TaskType>,
    fairness: ClaimFairness,
    owned: Option<&OwnedClaim>,
) -> HarvestResult<Option<TaskQueueItem>> {
    claim_task_with_slots(
        conn,
        queues,
        worker_id,
        worker_build_id,
        priority_aging_secs,
        circuit_breaker_activities,
        ineligible_activities,
        shard,
        kind,
        fairness,
        owned,
        None,
    )
    .await
    .map(SlottedClaim::into_task)
}

/// What a claim with claim slots returned.
#[derive(Debug)]
pub enum SlottedClaim {
    /// The claim took a task. The box keeps the variant small.
    Claimed(Box<TaskQueueItem>),
    /// The claim found no task.
    Empty,
    /// Every slot of the shard was held, so no claim statement ran.
    NoSlot,
}

impl SlottedClaim {
    /// The claimed task, or `None` for an empty claim or a miss.
    #[must_use]
    pub fn into_task(self) -> Option<TaskQueueItem> {
        match self {
            Self::Claimed(task) => Some(*task),
            Self::Empty | Self::NoSlot => None,
        }
    }
}

/// [`claim_task_with_owner`] with the claim slots of the shard of `conn`.
///
/// `None` takes no slot and issues the unchanged statements. `Some` first
/// takes one slot in each claim transaction, with [`take_claim_slot`]. A
/// transaction that gets no slot sends no claim statement and returns
/// [`SlottedClaim::NoSlot`]. A fair claim over several queues runs one
/// transaction per queue. It stops at the first miss, because every queue
/// shares the slots of the shard.
///
/// # Errors
///
/// As [`claim_task_with_fairness`].
#[allow(clippy::too_many_arguments)]
pub async fn claim_task_with_slots(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    shard: Option<crate::types::ShardId>,
    kind: Option<TaskType>,
    fairness: ClaimFairness,
    owned: Option<&OwnedClaim>,
    slots: Option<ClaimSlots>,
) -> HarvestResult<SlottedClaim> {
    claim_task_with_lean(
        conn,
        queues,
        worker_id,
        worker_build_id,
        priority_aging_secs,
        circuit_breaker_activities,
        ineligible_activities,
        shard,
        kind,
        fairness,
        owned,
        slots,
        None,
    )
    .await
}

/// [`claim_task_with_slots`] with the lean form in front (issue #2680).
///
/// `lean` is the skip state of the calling claim loop. Each claim loop holds
/// its own [`LeanSkips`] and passes it to each of its claims. The state
/// holds one skip for each claim kind, and a claim reads and changes the
/// skip of `kind` only. A loop that claims queue by queue holds one state
/// for each queue. The claim sends [`lean_claim_query_for`] first when the
/// skip allows it. A lean statement can take a row, or find an empty
/// window. Either one ends the claim as the window form does: the same
/// rechecks, the same hints and the same result.
///
/// A lean statement that sets its flag claimed no row and changed no row.
/// The claim then sends the unchanged window form in the same transaction.
/// The next claims of `kind` send the window form first. See [`LeanSkips`].
///
/// A window with a row that is not plain locks no row. A peer can commit a
/// change of a window row before the row lock of the lean statement. The
/// claim then keeps its lock on the row that it skipped, until the
/// transaction ends. The window form does the same.
///
/// `None` is a caller with no claim loop. Its claim sends the window form
/// first, as [`claim_task_with_slots`] does. An ageing claim and a fair
/// claim send neither form, and leave `lean` as it is.
///
/// Only this claim has a lean form. The batch claim
/// ([`claim_task_batch_with_slots`]), the by-id claim and the by-execution
/// claim keep their texts and send no lean statement.
///
/// A lean statement that fails leaves `lean` as it was. The error rolls the
/// claim transaction back, as an error of the window form does.
///
/// # Errors
///
/// As [`claim_task_with_fairness`].
#[allow(clippy::too_many_arguments)]
pub async fn claim_task_with_lean(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    shard: Option<crate::types::ShardId>,
    kind: Option<TaskType>,
    fairness: ClaimFairness,
    owned: Option<&OwnedClaim>,
    slots: Option<ClaimSlots>,
    mut lean: Option<&mut LeanSkips>,
) -> HarvestResult<SlottedClaim> {
    if fairness == ClaimFairness::Keys {
        for queue in queues {
            crate::queue_fairness::validate_fairness_queue_name(queue)?;
        }
    }
    if fairness == ClaimFairness::Keys && queues.len() > 1 {
        use rand::seq::SliceRandom as _;
        let mut order = distinct_queues(queues);
        order.shuffle(&mut rand::rng());
        for queue in order {
            let claimed = claim_task_one_statement(
                conn,
                std::slice::from_ref(queue),
                worker_id,
                worker_build_id,
                priority_aging_secs,
                circuit_breaker_activities,
                ineligible_activities,
                shard,
                kind,
                fairness,
                owned,
                slots,
                lean.as_deref_mut(),
            )
            .await?;
            if !matches!(claimed, SlottedClaim::Empty) {
                return Ok(claimed);
            }
        }
        return Ok(SlottedClaim::Empty);
    }
    claim_task_one_statement(
        conn,
        queues,
        worker_id,
        worker_build_id,
        priority_aging_secs,
        circuit_breaker_activities,
        ineligible_activities,
        shard,
        kind,
        fairness,
        owned,
        slots,
        lean,
    )
    .await
}

/// SQL for [`take_claim_slot`], exposed for shape tests.
///
/// `$1` is [`CLAIM_SLOT_LOCK_CLASS`], `$2` the slot count and `$3` the
/// first slot to try. The key is [`claim_slot_lock_key`]. The table tag is
/// an uncorrelated subquery, so Postgres reads it once per statement. The
/// statement tries each slot once, from `$3`, and stops at the first lock that
/// it gets. So it holds at most one slot. It returns that slot.
///
/// The lock call is in `WHERE`, with `LIMIT 1` and no `ORDER BY`. The
/// executor then tests rows one at a time and stops after the first match.
/// A lock call in the select list would run before the limit applies.
#[must_use]
pub const fn take_claim_slot_query() -> &'static str {
    "SELECT ((s.slot + $3) % $2)::int4 AS slot \
     FROM generate_series(0, $2 - 1) AS s(slot) \
     WHERE pg_try_advisory_xact_lock( \
         ($1::int8 << 32) \
         | ((SELECT to_regclass('harvest_task_queue')::oid::int8 & 65535) << 16) \
         | ((s.slot + $3) % $2)) \
     LIMIT 1"
}

/// Take one claim slot of `slots` in the open transaction of `conn`.
///
/// Returns the slot, or `None` when every slot is held. The lock is
/// transaction-scoped, so commit and rollback both free it. The first slot
/// to try is random, so the claimers spread over the slots.
///
/// The lock never waits, and no path waits for it. So it adds no wait edge
/// to the claim transaction. See the lock-order table in
/// `docs/architecture.md`.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn take_claim_slot(
    conn: &mut AsyncPgConnection,
    slots: ClaimSlots,
) -> HarvestResult<Option<u16>> {
    #[derive(diesel::QueryableByName)]
    struct Slot {
        #[diesel(sql_type = diesel::sql_types::Integer)]
        slot: i32,
    }

    let count = slots.slots().get();
    let start = rand::random_range(0..count);
    let taken: Option<Slot> = diesel::sql_query(take_claim_slot_query())
        .bind::<diesel::sql_types::BigInt, _>(CLAIM_SLOT_LOCK_CLASS)
        .bind::<diesel::sql_types::Integer, _>(i32::from(count))
        .bind::<diesel::sql_types::Integer, _>(i32::from(start))
        .cache_prepared()
        .get_result(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    taken
        .map(|row| {
            u16::try_from(row.slot).map_err(|_| {
                crate::error::HarvestError::Database(format!(
                    "the claim slot statement returned slot {}",
                    row.slot
                ))
            })
        })
        .transpose()
}
