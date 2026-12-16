//! The fair claim: the lag order and the fairness charge.

use super::claim::ClaimFairness;
use super::claim_sql::claim_task_query;
use super::claim_variants::splice_kind_predicate;
use super::dr_fence::claim_task_query_fenced;
use super::recheck::ClaimOutcome;
use super::recheck::apply_post_claim_rechecks;
use super::task_type::TaskType;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

/// The lag of a candidate row's key: `max(pass - V, 0)` (issue #1976).
///
/// An uncorrelated subquery maps each queue to its keys in debt, with their
/// lags. A key is in debt when its `pass` is above the queue clock `V`, the
/// largest `last_start`. A key not in the map has lag 0. See
/// [`crate::queue_fairness::fair_lag`].
///
/// The subquery runs once per claim, as an `InitPlan`. Each candidate row then
/// does one map lookup, so the plan does not depend on row estimates.
///
/// Two earlier forms did depend on them. The claim filters estimate one
/// candidate row. The planner then joined a lag table as a nested loop and
/// read it again for each row. At 10,000 rows that cost about 0.6 s per claim.
/// A map in a CTE copied the whole map for each row.
///
/// The lag goes through `float8::text`, which round-trips exactly under the
/// default `extra_float_digits`. A lower setting changes only the sort, by at
/// most one unit in the last place.
pub const FAIR_LAG_SQL: &str = "COALESCE((( \
         SELECT COALESCE(jsonb_object_agg(fq.queue_name, fq.lags), '{}'::jsonb) \
         FROM ( \
             SELECT s.queue_name, \
                 jsonb_object_agg(s.fairness_key, (s.pass - c.v)::text) AS lags \
             FROM harvest_fairness_state s \
             JOIN ( \
                 SELECT queue_name, MAX(last_start) AS v \
                 FROM harvest_fairness_state \
                 WHERE queue_name = ANY($2) \
                 GROUP BY queue_name \
             ) c ON c.queue_name = s.queue_name \
             WHERE s.pass > c.v \
             GROUP BY s.queue_name \
         ) fq \
     ) -> harvest_task_queue.queue_name \
       ->> COALESCE(harvest_task_queue.fairness_key, ''))::float8, 0)";

/// The weight of the key `(q, k)`: its override, else the default `1`.
macro_rules! fair_weight_sql {
    ($q:literal, $k:literal) => {
        concat!(
            "COALESCE((SELECT fw.weight FROM harvest_fairness_weights fw \
              WHERE fw.queue_name = ",
            $q,
            " AND fw.fairness_key = ",
            $k,
            "), 1.0)"
        )
    };
}

/// Charge one claim to the key of a claimed row (issue #1976).
///
/// Binds `$1` queue and `$2` key. A key with no row starts at the queue's
/// clock `V`. An existing key starts at `max(pass, V)`. The new `pass` is the
/// start plus `1 / weight`. This is [`crate::queue_fairness::FairClock::charge`]
/// in SQL.
///
/// The claim runs it in its own transaction, after the post-claim rechecks
/// accept the row. A recheck that gives the row back thus charges nothing.
/// The upsert waits for a concurrent charge of the same key, then starts from
/// the current `pass`. Two charges thus never share one slot.
///
/// The claim locks the task row first, then the state row. No other writer
/// locks a state row first, so the order cannot deadlock.
pub const FAIR_CHARGE_SQL: &str = concat!(
    "INSERT INTO harvest_fairness_state AS fs \
         (queue_name, fairness_key, pass, last_start, updated_at) \
     SELECT $1, $2, clock.v + 1.0 / ",
    fair_weight_sql!("$1", "$2"),
    ", clock.v, NOW() \
     FROM (SELECT COALESCE(MAX(last_start), 0) AS v \
           FROM harvest_fairness_state WHERE queue_name = $1) clock \
     ON CONFLICT (queue_name, fairness_key) DO UPDATE \
     SET last_start = GREATEST(fs.pass, EXCLUDED.last_start), \
         pass = GREATEST(fs.pass, EXCLUDED.last_start) + 1.0 / ",
    fair_weight_sql!("$1", "$2"),
    ", updated_at = NOW()"
);

/// Charge the key of `task` (issue #1976). See [`FAIR_CHARGE_SQL`].
async fn charge_fairness_key(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
) -> HarvestResult<()> {
    diesel::sql_query(FAIR_CHARGE_SQL)
        .bind::<diesel::sql_types::Text, _>(&task.queue_name)
        .bind::<diesel::sql_types::Text, _>(
            task.fairness_key
                .as_deref()
                .unwrap_or(crate::queue_fairness::DEFAULT_FAIRNESS_KEY),
        )
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(())
}

/// Run the post-claim rechecks, then charge the key of a row they accept.
pub(super) async fn recheck_and_charge(
    conn: &mut AsyncPgConnection,
    task: TaskQueueItem,
    worker_id: &str,
    fairness: ClaimFairness,
) -> HarvestResult<ClaimOutcome> {
    let outcome = apply_post_claim_rechecks(conn, task, worker_id).await?;
    if fairness == ClaimFairness::Keys
        && let ClaimOutcome::Claimed(task) = &outcome
    {
        charge_fairness_key(conn, task).await?;
    }
    Ok(outcome)
}

/// Anchors of [`splice_fairness`].
///
/// The order anchor appears in each candidate scan. The other two appear
/// once each. One gate empties the seek window under ageing. The other runs
/// the full scan under ageing (issue #1971).
pub(super) const FAIR_ORDER_ANCHOR: &str = concat!("END DESC, ", claim_order_due_sql!(), " ASC");
const FAIR_SEEK_WINDOW_ANCHOR: &str = "WHERE $4::BIGINT IS NULL OR $4::BIGINT <= 0 ";
const FAIR_FULL_SCAN_ANCHOR: &str = "OR ($4::BIGINT IS NOT NULL AND $4::BIGINT > 0)) ";

/// Splice the fair claim into a claim statement (issue #1976).
///
/// Three edits:
///
/// 1. Each candidate scan sorts on the lag ([`FAIR_LAG_SQL`]) after the
///    effective priority and before the due time. Sticky rank and priority
///    keep their meaning. Within one key the order is the old order.
/// 2. The seek window is empty, as under priority ageing. The window guard
///    proves a pick from priority and due time only. The lag can put any row
///    of the backlog first, so the window cannot prove a fair pick.
/// 3. The full scan always runs, as under ageing.
///
/// The statement does not charge the key. The claim does that after the
/// post-claim rechecks. See [`FAIR_CHARGE_SQL`].
///
/// No bind, join or lock changes, so the fenced binds keep their numbers.
/// `fair_claim_query_preserves_every_gate_and_bind` pins that.
///
/// # Panics
///
/// Panics at first use if an anchor is missing, or a single anchor appears
/// more than once. That makes a future edit of the base query fail loudly,
/// not claim unfairly.
#[must_use]
pub fn splice_fairness(base: &str) -> String {
    assert!(
        base.contains(FAIR_ORDER_ANCHOR),
        "fair claim anchor {FAIR_ORDER_ANCHOR:?} must appear"
    );
    for anchor in [FAIR_SEEK_WINDOW_ANCHOR, FAIR_FULL_SCAN_ANCHOR] {
        assert_eq!(
            base.matches(anchor).count(),
            1,
            "fair claim anchor {anchor:?} must appear exactly once"
        );
    }
    base.replace(
        FAIR_ORDER_ANCHOR,
        &format!(
            "END DESC, {FAIR_LAG_SQL} ASC, {} ASC",
            claim_order_due_sql!()
        ),
    )
    .replace(FAIR_SEEK_WINDOW_ANCHOR, "WHERE FALSE ")
    .replace(FAIR_FULL_SCAN_ANCHOR, "OR TRUE) ")
}

/// [`claim_task_query`] limited to one task kind (issue #1787).
///
/// A worker with a free permit for one kind only claims through this form.
/// The predicate is a literal, so the binds do not change. With `fenced`, the
/// base is [`claim_task_query_fenced`], which binds `$7` and `$8`.
#[must_use]
pub fn claim_task_query_for_kind(kind: TaskType, fenced: bool) -> &'static str {
    use std::sync::LazyLock;
    static WORKFLOW: LazyLock<String> =
        LazyLock::new(|| splice_kind_predicate(claim_task_query(), TaskType::Workflow));
    static ACTIVITY: LazyLock<String> =
        LazyLock::new(|| splice_kind_predicate(claim_task_query(), TaskType::Activity));
    static WORKFLOW_FENCED: LazyLock<String> =
        LazyLock::new(|| splice_kind_predicate(claim_task_query_fenced(), TaskType::Workflow));
    static ACTIVITY_FENCED: LazyLock<String> =
        LazyLock::new(|| splice_kind_predicate(claim_task_query_fenced(), TaskType::Activity));
    match (kind, fenced) {
        (TaskType::Workflow, false) => &WORKFLOW,
        (TaskType::Activity, false) => &ACTIVITY,
        (TaskType::Workflow, true) => &WORKFLOW_FENCED,
        (TaskType::Activity, true) => &ACTIVITY_FENCED,
    }
}
