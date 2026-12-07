//! The by-id, kind, window, lean and batch variants of the claim statement.

use super::claim::ClaimFairness;
use super::claim::ClaimSlots;
use super::claim::take_claim_slot;
use super::claim_sql::CLAIM_BEGIN_WITH_SETTINGS_SQL;
use super::claim_sql::claim_task_full_scan_query;
use super::claim_sql::claim_task_query;
use super::claim_statement::begin_claim_transaction;
use super::claim_statement::finish_claim_transaction;
use super::claim_window;
use super::dispatch_hints::record_pending_hints;
use super::dr_fence::CachedClaimQuery;
use super::dr_fence::claim_task_query_fenced;
use super::dr_fence::fence_binding;
use super::dr_fence::splice_dr_fence;
use super::fairness::claim_task_query_for_kind;
use super::fairness::splice_fairness;
use super::owned_claim::owned_claim_query_for;
use super::recheck::ClaimOutcome;
use super::recheck::apply_post_claim_rechecks;
use super::task_type::TaskType;
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Dispatch channel support (issue #1312)
// ---------------------------------------------------------------------------

/// The `candidate` CTE predicate that the by-id claim adds.
///
/// The anchor is the queue-pause array test. It appears once in each
/// candidate scan, so once in the full-scan form. Splicing after it keeps the
/// added predicate inside `candidate` and leaves every other gate as the same
/// text.
const BY_ID_ANCHOR: &str = "AND NOT (harvest_task_queue.queue_name = ANY(paused_queues.names)) ";

/// The `concurrency_pending_keys` predicate that the by-id claim adds.
///
/// The anchor is the last test of that CTE. It appears exactly once in the
/// full-scan form.
const BY_ID_KEYS_ANCHOR: &str = "AND concurrency_cap IS NOT NULL ";

/// The queue and state test of `candidate` and of `concurrency_pending_keys`.
///
/// It appears once in each of the two scans of the full-scan form.
pub(super) const BY_ID_STATE_ANCHOR: &str = "queue_name = ANY($2) AND state = 'PENDING' ";

/// [`BY_ID_STATE_ANCHOR`] with the state test hidden from the planner.
///
/// Each partial index on `PENDING` rows matches the plain state test. After
/// an idle analyze each such index looks empty. The plan then reads each
/// live entry of that index, not one entry of a full index. A one-row claim
/// finds its row through a full index: the primary key for a task id, and
/// `idx_harvest_tq_workflow` for an execution id. So `row_guard_sql!`
/// applies. See `docs/performance-claim-by-id-guard.md`.
pub(super) const BY_ID_STATE_GUARD: &str = concat!(
    "queue_name = ANY($2) AND ",
    crate::row_guard::row_guard_sql!("state = 'PENDING'"),
    " "
);

/// Splice the by-id predicates into `base`.
///
/// Two predicates go in, both binding the same task id. The first restricts
/// `candidate` to the named row, which is what makes the claim a by-id claim.
/// The second restricts `concurrency_pending_keys` to the named row. The
/// state test of both scans also goes into a row guard.
/// [`splice_one_row_predicates`] does the splice.
///
/// # Why the CTE needs its own predicate
///
/// `concurrency_pending_keys` collects the `(concurrency_key, task_type)` pairs
/// of every due `PENDING` row on the worker's queues. In the base query that
/// set is the right one: the claim may select any of those rows. A by-id claim
/// can select exactly one row, so every other pair it collects is work that no
/// gate reads. On a deployment with a large due backlog the CTE would scan that
/// whole backlog once per reference. That scan is the cost the dispatch path
/// exists to avoid. The gate itself is unchanged: `concurrency_running_counts`
/// still
/// aggregates the `RUNNING` population for the named row's key, and the
/// authoritative advisory-locked recheck inside `claimed` is untouched.
fn splice_by_id_predicate(base: &str, bind: &str) -> String {
    splice_one_row_predicates(
        base,
        &format!("AND harvest_task_queue.id = {bind} "),
        &format!("AND id = {bind} "),
    )
}

/// Splice the predicates of a one-row claim into `base`.
///
/// `candidate` goes into the `candidate` CTE and `keys` into
/// `concurrency_pending_keys`. Each must find few rows through a full index.
/// The state test of both scans then goes into a row guard, as
/// [`BY_ID_STATE_GUARD`] explains.
///
/// The assertions make an edit that breaks an anchor panic at first use.
/// Without them, a one-row claim could silently claim some other row.
pub(super) fn splice_one_row_predicates(base: &str, candidate: &str, keys: &str) -> String {
    assert_eq!(
        base.matches(BY_ID_ANCHOR).count(),
        1,
        "claim query by-id anchor must appear exactly once"
    );
    assert_eq!(
        base.matches(BY_ID_KEYS_ANCHOR).count(),
        1,
        "claim query concurrency-keys anchor must appear exactly once"
    );
    assert_eq!(
        base.matches(BY_ID_STATE_ANCHOR).count(),
        2,
        "claim query state anchor must appear once in each one-row scan"
    );
    base.replace(BY_ID_ANCHOR, &format!("{BY_ID_ANCHOR}{candidate}"))
        .replace(BY_ID_KEYS_ANCHOR, &format!("{BY_ID_KEYS_ANCHOR}{keys}"))
        .replace(BY_ID_STATE_ANCHOR, BY_ID_STATE_GUARD)
}

/// [`claim_task_query`] restricted to one named row (issue #1312).
///
/// The full-scan form of the claim query with two predicates on the row id:
/// one in the `candidate` CTE and one in `concurrency_pending_keys`. A row
/// guard hides the state test of both scans, so each scan reads the primary
/// key. The full-scan form has no seek window (issue #1971), because a window
/// cannot help a claim of one row. Every one of the
/// thirteen claim gates still applies. A dispatch reference names a row; it
/// never authorizes a claim. Binds `$7` task id on top of the base query's
/// `$1..$6`.
///
/// # Why a splice rather than a second literal
///
/// The base query is the engine's hottest statement and every gate in it is
/// pinned by a test. A copy would fork those guarantees the first time either
/// copy is edited. See [`claim_task_query_fenced`] for the same argument.
#[must_use]
pub fn claim_task_by_id_query() -> &'static str {
    static BY_ID: std::sync::LazyLock<String> =
        std::sync::LazyLock::new(|| splice_by_id_predicate(claim_task_full_scan_query(), "$7"));
    &BY_ID
}

/// [`claim_task_by_id_query`] with the cross-region DR fence spliced in.
///
/// The fence binds `$7` shard id and `$8` pinned generation, so both by-id
/// predicates bind `$9`.
#[must_use]
pub fn claim_task_by_id_query_fenced() -> &'static str {
    static BY_ID_FENCED: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        splice_by_id_predicate(
            &splice_dr_fence(claim_task_full_scan_query(), "$7", "$8", 1),
            "$9",
        )
    });
    &BY_ID_FENCED
}

/// The by-id claim statement for one `(fenced, fairness)` choice.
///
/// Both choices return the unchanged by-id statement. A by-id claim names
/// one row, so the lag sort cannot change its pick. A fair by-id claim still
/// charges the key after the rechecks (issue #1976).
#[must_use]
pub fn claim_by_id_query_for(fenced: bool, fairness: ClaimFairness) -> &'static str {
    let _ = fairness;
    if fenced {
        claim_task_by_id_query_fenced()
    } else {
        claim_task_by_id_query()
    }
}

/// The pin-head predicate that the kind splice extends (issue #1971).
///
/// It appears once, in the pin head of the seek window. The other scans
/// spell the state test without the table name, so they never match it.
pub(super) const SEEK_HEAD_ANCHOR: &str = "AND harvest_task_queue.state = 'PENDING' ";

/// The queue-head predicate that the kind splice extends (issue #1971).
///
/// It appears once, after the queue heads. A kind filter there drops the
/// heads of the other kind before their index scans run.
pub(super) const SEEK_QUEUE_HEADS_ANCHOR: &str = "WHERE NOT (q.name = ANY(paused_queues.names)) ";

/// Splice a literal task-kind predicate into every scan of `base`.
///
/// The predicate goes into each gated scan and the pin head. The queue
/// heads get a filter on their kind instead, so the heads of the other kind
/// never run. The window then holds only rows of this kind. The deep window
/// reads only heads of window rows, so it holds only rows of this kind too. The assertions
/// make an edit that breaks an anchor panic at first use.
pub(super) fn splice_kind_predicate(base: &str, kind: TaskType) -> String {
    let anchors = [
        (BY_ID_ANCHOR, 4, "harvest_task_queue.task_type"),
        (SEEK_HEAD_ANCHOR, 1, "harvest_task_queue.task_type"),
        (SEEK_QUEUE_HEADS_ANCHOR, 1, "k.head_kind"),
    ];
    let mut spliced = base.to_owned();
    for (anchor, count, column) in anchors {
        assert_eq!(
            spliced.matches(anchor).count(),
            count,
            "claim query kind anchor {anchor:?} must appear {count} time(s)"
        );
        spliced = spliced.replace(
            anchor,
            &format!("{anchor}AND {column} = '{}' ", kind.as_str()),
        );
    }
    spliced
}

/// The claim statement for one `(kind, fenced, fairness)` choice.
///
/// [`ClaimFairness::Off`] returns the unchanged statement for `kind` and
/// `fenced`.
#[must_use]
pub fn claim_query_for(
    kind: Option<TaskType>,
    fenced: bool,
    fairness: ClaimFairness,
) -> &'static str {
    let base = match (kind, fenced) {
        (None, false) => claim_task_query(),
        (None, true) => claim_task_query_fenced(),
        (Some(kind), fenced) => claim_task_query_for_kind(kind, fenced),
    };
    match fairness {
        ClaimFairness::Off => base,
        ClaimFairness::Keys => fair_variant(kind, fenced),
    }
}

/// The fair form of each `(kind, fenced)` claim statement (issue #1976).
fn fair_variant(kind: Option<TaskType>, fenced: bool) -> &'static str {
    use std::sync::LazyLock;
    static FAIR: [LazyLock<String>; 6] = [
        LazyLock::new(|| splice_fairness(claim_task_query())),
        LazyLock::new(|| splice_fairness(claim_task_query_fenced())),
        LazyLock::new(|| splice_fairness(claim_task_query_for_kind(TaskType::Workflow, false))),
        LazyLock::new(|| splice_fairness(claim_task_query_for_kind(TaskType::Workflow, true))),
        LazyLock::new(|| splice_fairness(claim_task_query_for_kind(TaskType::Activity, false))),
        LazyLock::new(|| splice_fairness(claim_task_query_for_kind(TaskType::Activity, true))),
    ];
    let slot = match kind {
        None => 0,
        Some(TaskType::Workflow) => 2,
        Some(TaskType::Activity) => 4,
    } + usize::from(fenced);
    &FAIR[slot]
}

/// The window form of the default claim; see `claim_window`.
#[must_use]
pub fn window_claim_query_for(kind: Option<TaskType>, fenced: bool, owned: bool) -> &'static str {
    use std::sync::LazyLock;
    static WINDOW: LazyLock<Vec<String>> = LazyLock::new(|| {
        let mut variants = Vec::with_capacity(12);
        for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
            for fenced in [false, true] {
                for owned in [false, true] {
                    let full = if owned {
                        owned_claim_query_for(kind, fenced, ClaimFairness::Off)
                    } else {
                        claim_query_for(kind, fenced, ClaimFairness::Off)
                    };
                    variants.push(claim_window::window_claim_sql(full));
                }
            }
        }
        variants
    });
    &WINDOW[windowed_claim_slot(kind, fenced, owned)]
}

/// The place of one `(kind, fenced, owned)` choice in a list of the twelve
/// windowed claim texts.
fn windowed_claim_slot(kind: Option<TaskType>, fenced: bool, owned: bool) -> usize {
    let kind = match kind {
        None => 0,
        Some(TaskType::Workflow) => 4,
        Some(TaskType::Activity) => 8,
    };
    kind + 2 * usize::from(fenced) + usize::from(owned)
}

/// The lean form of the default claim; see `claim_window::lean_claim_sql`.
///
/// It is exact for a window of plain rows. In every other case it claims
/// no row and sets `claim_fallback`, and the caller sends
/// [`window_claim_query_for`] in the same transaction. It returns the columns
/// of the window form and takes the same binds.
#[must_use]
pub fn lean_claim_query_for(kind: Option<TaskType>, fenced: bool, owned: bool) -> &'static str {
    use std::sync::LazyLock;
    static LEAN: LazyLock<Vec<String>> = LazyLock::new(|| {
        let mut variants = Vec::with_capacity(12);
        for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
            for fenced in [false, true] {
                for owned in [false, true] {
                    variants.push(claim_window::lean_claim_sql(window_claim_query_for(
                        kind, fenced, owned,
                    )));
                }
            }
        }
        variants
    });
    &LEAN[windowed_claim_slot(kind, fenced, owned)]
}

/// The most rows that one batch claim may take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimBatch {
    /// Two rows.
    Two,
    /// Four rows.
    Four,
    /// Eight rows.
    Eight,
}

impl ClaimBatch {
    /// The row count.
    #[must_use]
    pub const fn rows(self) -> usize {
        match self {
            Self::Two => 2,
            Self::Four => 4,
            Self::Eight => 8,
        }
    }

    /// The largest batch of at most `rows` rows, or `None` below two.
    #[must_use]
    pub const fn at_most(rows: usize) -> Option<Self> {
        match rows {
            0 | 1 => None,
            2 | 3 => Some(Self::Two),
            4..=7 => Some(Self::Four),
            _ => Some(Self::Eight),
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Two => 0,
            Self::Four => 1,
            Self::Eight => 2,
        }
    }
}

/// The batch form of the window claim. See [`claim_task_batch_with_slots`].
#[must_use]
pub fn batch_claim_query_for(
    kind: Option<TaskType>,
    fenced: bool,
    batch: ClaimBatch,
) -> &'static str {
    use std::sync::LazyLock;
    const BATCHES: [ClaimBatch; 3] = [ClaimBatch::Two, ClaimBatch::Four, ClaimBatch::Eight];
    static BATCH: LazyLock<Vec<String>> = LazyLock::new(|| {
        let mut variants = Vec::with_capacity(18);
        for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
            for fenced in [false, true] {
                for batch in BATCHES {
                    variants.push(claim_window::batch_claim_sql(
                        window_claim_query_for(kind, fenced, false),
                        batch.rows(),
                    ));
                }
            }
        }
        variants
    });
    let slot = match kind {
        None => 0,
        Some(TaskType::Workflow) => 6,
        Some(TaskType::Activity) => 12,
    } + 3 * usize::from(fenced)
        + batch.index();
    &BATCH[slot]
}

/// What a batch claim returned.
#[derive(Debug)]
pub enum SlottedBatch {
    /// The claim took one task or more.
    Claimed(Vec<TaskQueueItem>),
    /// The claim found no task.
    Empty,
    /// Every slot of the shard was held, so no claim statement ran.
    NoSlot,
}

/// [`claim_task_with_slots`] for up to `batch` rows in one statement.
///
/// Only the default claim has a batch form: no priority ageing, no fair
/// claim and no owned claim. A claim with any of them goes through
/// [`claim_task_with_slots`].
///
/// Each row passes the post-claim rechecks of a single claim. A row that
/// they give back is hinted after the commit. When the batch finds no row
/// and sets the fallback flag, the full statement runs and takes one row
/// at most.
///
/// The batch claim has no lean form. Its text derives from the window form,
/// and it sends no lean statement. See [`claim_task_with_lean`].
///
/// # Errors
///
/// As [`claim_task_with_fairness`].
#[allow(clippy::too_many_arguments)]
pub async fn claim_task_batch_with_slots(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    shard: Option<crate::types::ShardId>,
    kind: Option<TaskType>,
    slots: Option<ClaimSlots>,
    batch: ClaimBatch,
) -> HarvestResult<SlottedBatch> {
    begin_claim_transaction(conn, CLAIM_BEGIN_WITH_SETTINGS_SQL).await?;
    let body: HarvestResult<Option<Vec<ClaimOutcome>>> = async {
        if let Some(slots) = slots
            && take_claim_slot(conn, slots).await?.is_none()
        {
            return Ok(None);
        }
        let fence = fence_binding(shard);
        let query = |sql| CachedClaimQuery {
            sql,
            ageing: false,
            worker_id,
            queues,
            worker_build_id,
            aging_secs: None,
            circuit_breaker_activities,
            ineligible_activities,
            fence: fence.clone(),
            by_id: None,
            owned: None,
        };
        let rows: Vec<WindowClaimRow> = query(batch_claim_query_for(kind, fence.is_some(), batch))
            .load(conn)
            .await
            .map_err(crate::error::database_error)?;
        let fallback = <[WindowClaimRow]>::first(&rows).is_some_and(|row| row.fallback);
        let mut tasks: Vec<TaskQueueItem> = rows.into_iter().filter_map(|row| row.task).collect();
        if claim_window::window_step(!tasks.is_empty(), fallback)
            == claim_window::WindowStep::Fallback
        {
            tasks = query(claim_query_for(kind, fence.is_some(), ClaimFairness::Off))
                .load(conn)
                .await
                .map_err(crate::error::database_error)?;
        }
        let pipeline: &AsyncPgConnection = conn;
        futures::future::join_all(
            tasks
                .into_iter()
                .map(|task| apply_post_claim_rechecks(pipeline, task, worker_id)),
        )
        .await
        .into_iter()
        .collect::<HarvestResult<Vec<_>>>()
        .map(Some)
    }
    .await;
    let Some(outcomes) = finish_claim_transaction(conn, body).await? else {
        return Ok(SlottedBatch::NoSlot);
    };
    let mut claimed = Vec::with_capacity(outcomes.len());
    let mut released = Vec::new();
    for outcome in outcomes {
        match outcome {
            ClaimOutcome::Claimed(task) => claimed.push(*task),
            ClaimOutcome::Released(id) => released.push(id),
            ClaimOutcome::Empty => {}
        }
    }
    if !released.is_empty() {
        record_pending_hints(conn, &released).await;
    }
    Ok(if claimed.is_empty() {
        SlottedBatch::Empty
    } else {
        SlottedBatch::Claimed(claimed)
    })
}

pub(super) struct WindowClaimRow {
    pub(super) task: Option<TaskQueueItem>,
    pub(super) fallback: bool,
}

impl diesel::deserialize::QueryableByName<diesel::pg::Pg> for WindowClaimRow {
    fn build<'a>(
        row: &impl diesel::row::NamedRow<'a, diesel::pg::Pg>,
    ) -> diesel::deserialize::Result<Self> {
        let fallback = diesel::row::NamedRow::get::<diesel::sql_types::Bool, bool>(
            row,
            claim_window::WINDOW_FALLBACK_COLUMN,
        )?;
        let id = diesel::row::NamedRow::get::<
            diesel::sql_types::Nullable<diesel::sql_types::Uuid>,
            Option<Uuid>,
        >(row, "id")?;
        let task = match id {
            Some(_) => Some(TaskQueueItem::build(row)?),
            None => None,
        };
        Ok(Self { task, fallback })
    }
}
