//! Scan lanes, the scan cursor and the batched timeout refill.

use super::classify::TimeoutReason;
use super::queries::heartbeat_timeout_query;
use super::queries::schedule_to_close_timeout_query;
use super::queries::schedule_to_start_timeout_query;
use super::queries::start_to_close_timeout_query;
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use std::collections::HashSet;

/// Find all tasks that have exceeded their timeout limits.
///
/// Runs all four timeout queries and returns the matched tasks along with
/// their timeout reason.
///
/// This scan has no bound. The spawned checker uses
/// [`find_timed_out_tasks_batch`] instead (issue #1795).
///
/// # Errors
///
/// Returns [`HarvestError::Database`] on query failure.
pub async fn find_timed_out_tasks(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<Vec<(TaskQueueItem, TimeoutReason)>> {
    let mut results = Vec::new();
    let mut seen = HashSet::new();

    for (reason, predicate) in task_timeout_scans() {
        let tasks: Vec<TaskQueueItem> = diesel::sql_query(predicate)
            .load(conn)
            .await
            .map_err(crate::error::database_error)?;
        for task in tasks {
            if seen.insert(task.id) {
                results.push((task, reason.clone()));
            }
        }
    }

    Ok(results)
}

/// The four task-timeout scans, in enforcement order.
///
/// [`find_timed_out_tasks`] and [`find_timed_out_tasks_batch`] both read this
/// list, so the two cannot disagree on a predicate.
pub(super) const fn task_timeout_scans() -> [(TimeoutReason, &'static str); 4] {
    [
        (TimeoutReason::Heartbeat, heartbeat_timeout_query()),
        (TimeoutReason::StartToClose, start_to_close_timeout_query()),
        (
            TimeoutReason::ScheduleToStart,
            schedule_to_start_timeout_query(),
        ),
        (
            TimeoutReason::ScheduleToClose,
            schedule_to_close_timeout_query(),
        ),
    ]
}

/// The sort key of a live row in a timeout sweep (issue #1795).
///
/// It is the row's creation time. Rows enqueued before migration
/// `20260619000000` have no `created_at`, so they sort first. The partial
/// index `idx_harvest_tq_live_created` holds live rows in `(key, id)` order.
/// The text must match the index expression, or Postgres cannot use it.
pub(super) const LIVE_ROW_KEY: &str = "COALESCE(created_at, TIMESTAMPTZ '1970-01-01 00:00:00+00')";

/// One refill of the task-timeout queues of `group` (issues #1795, #2126).
///
/// The refill reads one page of live rows in `(key, id)` order, where the
/// key is [`LIVE_ROW_KEY`]. A live row is `PENDING` or `RUNNING`. The page
/// reads only rows created at or before the sweep's clock. The index scan
/// applies that bound and the keyset bound itself. So the page reads at most
/// `LIMIT` index entries, and rows created later are never visited.
///
/// `group` holds the lanes that read this page, in scan order. They share one
/// cursor and one sweep clock. So one read of the page serves all of them.
///
/// The page holds the columns the predicates read. Each predicate then reads
/// the page, not the table, so no predicate can fall back to its own index
/// and scan past the page. A row is left to an earlier reason only when that
/// reason's lane can still claim it. The query returns the expired ids with
/// their lanes, oldest first in each lane. It also returns the key and id of
/// the last row of the page, and the number of rows read. So the work of a
/// refill does not grow with the backlog. One sweep reads once each row that
/// was live at its start.
///
/// Each predicate compares against the sweep's clock, not `NOW()`. So the
/// sweep queues only rows that had expired when it started. The predicate
/// consts stay plain, because the backup drill `UNION`s them.
///
/// With `after`, `$1` and `$2` are the key and id of the last row of the
/// previous page. Then `$3` is the page size and `$4` is the sweep's clock.
/// Without it, `$1` is the page size and `$2` is the clock. The next five
/// params describe each lane before the last lane of `group`, in lane order.
/// They hold the clocks, the cursor keys, the cursor ids, the ids that the
/// lanes hold, and the lane of each held id.
///
/// An earlier lane matches each row at its own clock. A row ahead of its
/// cursor is left to it. A row that it holds is left to it whatever it
/// matches, because the row can have moved there after that clock. A row
/// that it has already passed goes to this lane.
///
/// An earlier lane of `group` has the same clock and has just read the page.
/// So a later lane leaves to it each row that it matches or holds. Each lane
/// of `group` tests its predicate once, in its own `m<lane>` CTE. A second
/// test of the costly schedule-to-start predicate can raise the plan cost of
/// a full page over the JIT inline threshold. JIT then makes a refill take
/// seconds.
pub(super) fn timeout_refill_query(group: &[usize], after: bool) -> String {
    use std::fmt::Write as _;

    // The row comparison implies the plain key bound. The planner cannot
    // estimate the row comparison. Without the plain bound, it can sort a
    // bitmap scan of every later row, and not stop at the page.
    let (keyset, limit, clock, first) = if after {
        (
            format!(" AND {LIVE_ROW_KEY} >= $1 AND ({LIVE_ROW_KEY}, id) > ($1, $2)"),
            "$3",
            "$4",
            5,
        )
    } else {
        (String::new(), "$1", "$2", 3)
    };
    let [clocks, keys, ids, held, owners] =
        std::array::from_fn::<_, 5, _>(|i| format!("${}", first + i));
    let predicates = task_timeout_scans().map(|(_, predicate)| predicate);
    let on_page = |sql: &str, at: &str| on_refill_page(sql).replace("NOW()", at);
    let mut matches = String::new();
    let mut due = Vec::with_capacity(group.len());
    for &lane in group {
        let _ = write!(
            matches,
            "m{lane} AS (SELECT q.id, q.row_key FROM ({}) q), ",
            on_page(predicates[lane], clock)
        );
        // `EXCEPT` leaves a row to an earlier reason. A set operation stays
        // near linear in the page. A correlated `NOT EXISTS` on the page can
        // run as a nested loop, because the planner cannot estimate the
        // page's rows.
        let mut expired = format!("SELECT id, row_key FROM m{lane}");
        for (index, earlier) in predicates[..lane].iter().enumerate() {
            if group.contains(&index) {
                let _ = write!(expired, " EXCEPT SELECT id, row_key FROM m{index}");
                continue;
            }
            let k = index + 1;
            let at = format!("({clocks})[{k}]");
            let _ = write!(
                expired,
                " EXCEPT SELECT h.id, h.row_key FROM ({}) h WHERE h.row_key <= {at} \
                 AND (({keys})[{k}] IS NULL OR (h.row_key, h.id) > (({keys})[{k}], ({ids})[{k}]))",
                on_page(earlier, &at)
            );
        }
        if lane > 0 {
            let _ = write!(
                expired,
                " EXCEPT SELECT p.id, p.row_key FROM page p \
                 WHERE p.id IN (SELECT u.id FROM unnest({held}, {owners}) AS u(id, lane) \
                 WHERE u.lane < {lane})"
            );
        }
        due.push(format!(
            "SELECT {lane} AS lane, e.id, e.row_key FROM ({expired}) e"
        ));
    }
    format!(
        "WITH page AS MATERIALIZED (SELECT {TIMEOUT_PAGE_COLUMNS}, {LIVE_ROW_KEY} AS row_key \
         FROM harvest_task_queue \
         WHERE state IN ('PENDING', 'RUNNING') AND {LIVE_ROW_KEY} <= {clock}{keyset} \
         ORDER BY {LIVE_ROW_KEY}, id LIMIT {limit}), \
         tail AS (SELECT row_key, id FROM page ORDER BY row_key DESC, id DESC LIMIT 1), \
         {matches}due AS ({}) \
         SELECT (SELECT row_key FROM tail) AS last_key, (SELECT id FROM tail) AS last_id, \
         (SELECT COUNT(*) FROM page) AS rows_read, \
         ARRAY(SELECT d.lane FROM due d ORDER BY d.lane, d.row_key, d.id) AS lanes, \
         ARRAY(SELECT d.id FROM due d ORDER BY d.lane, d.row_key, d.id) AS expired",
        due.join(" UNION ALL ")
    )
}

/// The columns of a refill page (issue #1795).
///
/// These are the id and the columns that the four predicates read. Payload
/// columns stay out, so a refill does not copy task inputs. The bounded
/// batch query loads whole rows. A unit test checks the list against the
/// predicates.
pub(super) const TIMEOUT_PAGE_COLUMNS: &str = "id, state, queue_name, task_type, activity_name, \
     workflow_exec_id, scheduled_at, started_at, last_heartbeat_at, heartbeat_timeout, \
     start_to_close, schedule_to_start, schedule_to_close_at";

/// Points a timeout predicate at the refill page instead of the table.
///
/// Every predicate reads `harvest_task_queue` once, at its top level. Its
/// subqueries read other tables only. A unit test holds both facts.
pub(super) fn on_refill_page(predicate: &str) -> String {
    predicate.replacen("FROM harvest_task_queue", "FROM page", 1)
}

/// The start of a sweep (issue #1795): the database clock.
///
/// The sweep reads the rows created at or before this time, and tests
/// expiry against it. See [`timeout_refill_query`].
pub(super) const TIMEOUT_SWEEP_START_SQL: &str = "SELECT NOW() AS as_of";

/// The rows of one batch of queued ids (issue #1795).
///
/// `$1` is the batch of ids. A primary-key lookup finds them, so the work is
/// bounded by the batch. The predicate is checked again, because a queued
/// row can stop matching before its turn.
///
/// The batch keeps the reason that the refill gave each row. An earlier
/// reason that starts to match later does not drop the row. That reason's
/// sweep has already passed it, so the row would wait for the next sweep.
///
/// The ids load through the primary key in a materialized CTE. The predicate
/// then tests those rows only. So no partial index that matches its `state`
/// test can replace the key lookup.
pub fn timeout_batch_query(predicate: &str) -> String {
    format!(
        "WITH batch AS MATERIALIZED (SELECT * FROM harvest_task_queue WHERE id = ANY($1)) \
         SELECT q.* FROM ({}) q ORDER BY q.id",
        on_batch(predicate)
    )
}

/// The ids among `$1` that match `predicate` now (issue #1795).
///
/// It selects ids only. A probe of a large batch then loads no payloads. It
/// reads the batch as [`timeout_batch_query`] does, but its CTE holds the
/// predicate columns only.
pub fn timeout_probe_query(predicate: &str) -> String {
    format!(
        "WITH batch AS MATERIALIZED (SELECT {TIMEOUT_PAGE_COLUMNS} FROM harvest_task_queue \
         WHERE id = ANY($1)) SELECT q.id FROM ({}) q",
        on_batch(predicate)
    )
}

/// Points a timeout predicate at the `batch` CTE of a re-read.
///
/// The CTE is not named `page`, so a re-read is not counted as a refill
/// page read.
pub(super) fn on_batch(predicate: &str) -> String {
    predicate.replacen("FROM harvest_task_queue", "FROM batch", 1)
}

/// The batch and probe statements of each task timeout scan, for the plan
/// test in `row_guard`.
#[cfg(feature = "db")]
pub fn timeout_batch_statements() -> Vec<(TimeoutReason, String, String)> {
    task_timeout_scans()
        .into_iter()
        .map(|(reason, predicate)| {
            (
                reason,
                timeout_batch_query(predicate),
                timeout_probe_query(predicate),
            )
        })
        .collect()
}

/// One id from [`timeout_probe_query`].
#[derive(diesel::QueryableByName)]
struct ProbedId {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: uuid::Uuid,
}

/// What an earlier lane can still claim in its current sweep (issue #1795).
///
/// A later lane leaves a row to this lane only if this lane can still claim
/// it. The row is then ahead of the cursor of this lane, or held by it.
pub(super) struct LaneClaim {
    /// The lane's sweep clock. `None` when its sweep is over, so its next
    /// sweep starts later with a newer clock.
    pub(super) clock: Option<jiff::Timestamp>,
    /// The last row the lane has read. `None` means every row is ahead.
    read_to: Option<(jiff::Timestamp, uuid::Uuid)>,
    /// The ids in the lane's queue, moved list and retry list. The lane
    /// holds them also after its sweep is over.
    pub(super) held: Vec<uuid::Uuid>,
}

impl TimeoutScanLane {
    /// What this lane can still claim after a batch of `limit`.
    pub(super) fn claim(&self, limit: usize) -> LaneClaim {
        let (_, _, queued_taken) = self.batch_split(limit);
        let open = self.after.is_some() || self.queued.len() > queued_taken;
        let as_of = self.as_of.filter(|_| open);
        LaneClaim {
            clock: as_of,
            // A lane on its last page has read every row of its sweep.
            read_to: as_of.map(|as_of| self.after.unwrap_or((as_of, uuid::Uuid::max()))),
            held: self.held_ids().collect(),
        }
    }

    /// What this lane shows a later lane of its shared refill (issue #2126).
    ///
    /// The refill leaves to this lane each page row that this lane matches,
    /// through its match CTE. So the refill reads only the held ids of this
    /// claim, not its clock or cursor. The queue is empty before a refill,
    /// so the held ids are the moved and retried ones.
    fn page_claim(&self) -> LaneClaim {
        LaneClaim {
            clock: self.as_of,
            read_to: None,
            held: self.held_ids().collect(),
        }
    }

    /// The ids in this lane's queue, moved list and retry list.
    fn held_ids(&self) -> impl Iterator<Item = uuid::Uuid> + '_ {
        self.queued
            .iter()
            .chain(&self.moved)
            .copied()
            .chain(self.retry.iter().map(|(id, _)| *id))
    }

    /// Whether this lane starts a new sweep in this pass.
    fn starts_sweep(&self) -> bool {
        self.queued.is_empty() && self.after.is_none()
    }
}

/// Batches of live rows in one refill page.
///
/// A refill reads one page of live rows and queues the expired ones. A
/// larger page means fewer refills per sweep. Each refill still reads a
/// bounded number of rows.
pub(super) const REFILL_BATCHES: i64 = 64;

/// Most live rows that one refill reads, whatever the batch size.
pub(super) const MAX_PAGE_ROWS: i64 = 100_000;

/// The batch limit and the refill page size for a requested `limit`.
///
/// The limit is kept within 1 and [`MAX_PAGE_ROWS`]. So no setting can make
/// a refill read more than [`MAX_PAGE_ROWS`] rows.
pub(super) fn timeout_scan_bounds(limit: i64) -> (i64, i64) {
    let limit = limit.clamp(1, MAX_PAGE_ROWS);
    let page_rows = limit.saturating_mul(REFILL_BATCHES).min(MAX_PAGE_ROWS);
    (limit, page_rows)
}

/// One timeout reason's place in its sweep.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct TimeoutScanLane {
    /// The key and id of the last row of the last full page. `None` starts
    /// the sweep from its first row.
    pub(super) after: Option<(jiff::Timestamp, uuid::Uuid)>,
    /// The database clock when the current sweep started. It stays until the
    /// next sweep starts. Refills read rows created by then, and test expiry
    /// against it.
    pub(super) as_of: Option<jiff::Timestamp>,
    /// Expired ids from the last refill, not yet handed out.
    pub(super) queued: std::collections::VecDeque<uuid::Uuid>,
    /// Ids that failed to enforce, with the tries each has had. The next
    /// batch loads them first.
    pub(super) retry: Vec<(uuid::Uuid, u32)>,
    /// The retried ids of the last loaded batch, with their tries.
    pub(super) loaded_retries: std::collections::HashMap<uuid::Uuid, u32>,
    /// Ids that moved here from another reason. They stay out of `queued`,
    /// so moves never hold back a refill. At most one batch of them waits.
    pub(super) moved: std::collections::VecDeque<uuid::Uuid>,
    /// Which of moved and queued ids gets the odd slot of the next batch.
    /// It flips each pass that has both, so neither can starve the other.
    pub(super) favor_moved: bool,
}

/// Most passes in a row that try one failing row.
///
/// It matches the failed passes after which a leader gives up its lease.
/// After that, the row waits for the next sweep. So rows that keep failing
/// cannot hold the batch forever on a checker without a lease.
const MAX_ROW_TRIES: u32 = 3;

impl TimeoutScanLane {
    /// The ids of the next batch, without taking them.
    ///
    /// Retried ids come first. Moved and queued ids share the rest. All
    /// three share one `limit`, so the load of a pass stays bounded.
    pub(super) fn next_batch(&self, limit: usize) -> Vec<uuid::Uuid> {
        let (retries, moved, queued) = self.batch_split(limit);
        self.retry[..retries]
            .iter()
            .map(|(id, _)| *id)
            .chain(self.moved.iter().take(moved).copied())
            .chain(self.queued.iter().take(queued).copied())
            .collect()
    }

    /// Takes the ids of [`Self::next_batch`] after the batch loads.
    ///
    /// Ids that the batch did not load stay for the next pass.
    pub(super) fn commit_batch(&mut self, limit: usize) {
        let (retries, moved, queued) = self.batch_split(limit);
        if !self.moved.is_empty() && !self.queued.is_empty() {
            self.favor_moved = !self.favor_moved;
        }
        self.loaded_retries = self.retry.drain(..retries).collect();
        self.moved.drain(..moved);
        self.queued.drain(..queued);
    }

    /// The retried, moved and queued ids that a batch of `limit` takes.
    ///
    /// When both have ids, moved and queued ids split the slots after the
    /// retries. A slot one of them leaves unused goes to the other.
    pub(super) fn batch_split(&self, limit: usize) -> (usize, usize, usize) {
        let retries = limit.min(self.retry.len());
        let rest = limit - retries;
        let share = if self.favor_moved {
            rest.div_ceil(2)
        } else {
            rest / 2
        };
        let mut moved = self.moved.len().min(share);
        let queued = self.queued.len().min(rest - moved);
        moved = self.moved.len().min(rest - queued);
        (retries, moved, queued)
    }

    /// Queues the expired ids of a refill.
    ///
    /// An id that waits for a retry is left out. A second, queued copy would
    /// count as a first try, so the row could hold the batch past
    /// [`MAX_ROW_TRIES`].
    pub(super) fn queue_refill(&mut self, expired: impl IntoIterator<Item = uuid::Uuid>) {
        let held: HashSet<uuid::Uuid> = self
            .retry
            .iter()
            .map(|(id, _)| *id)
            .chain(self.moved.iter().copied())
            .collect();
        self.queued
            .extend(expired.into_iter().filter(|id| !held.contains(id)));
    }

    /// Tries `id` again on the next pass, unless it has had its tries.
    fn retry(&mut self, id: uuid::Uuid) {
        let tries = self.loaded_retries.get(&id).map_or(1, |tries| tries + 1);
        if tries < MAX_ROW_TRIES {
            self.retry.push((id, tries));
        }
    }
}

/// Where the next batched task-timeout scan starts (issue #1795).
///
/// One lane per timeout reason. A sweep starts by fixing a clock: the
/// database time at that moment. When a lane runs empty, one refill reads
/// the next page of live rows created by then, in creation order. It queues
/// the rows of that page that had expired by the clock. Each pass then takes
/// one batch from the queue and loads it by primary key. A full page moves
/// the position to its last row. A short page ends the sweep, so the next
/// sweep starts again with a new clock.
///
/// A sweep reads each row that was live at its start once. It queues each
/// such row that had expired by its clock and still matches. A row created
/// after the sweep starts, or that expires later, waits for the next sweep.
/// So new rows cannot stretch a sweep or push an older row out of it. A
/// queued row that stops matching moves to the first other reason that
/// matches when its batch loads. It waits in that lane's moved list, which
/// holds at most one batch and shares each batch with the queue. A row that
/// matches none is dropped.
///
/// Each refill reads at most one page of index entries, and each pass loads
/// at most one batch. So the work of a pass does not grow with the backlog.
///
/// Lanes at one clock and one position read their page in one refill (issue
/// #2126). Lanes that start a sweep in one pass take one clock. So lanes that
/// start in step stay in step while no lane has a backlog, and a pass reads
/// the page once. A lane that falls behind refills on its own. On a sweep of
/// one page it joins the others again at its next sweep.
///
/// A row that fails to enforce is tried again first in the next batch, for
/// at most three passes in a row. So a leader that fails on it keeps failing
/// until it gives up its lease. After that, the row waits for the next sweep,
/// so rows that keep failing cannot block the rows behind them. A replica
/// starts a new sweep after a tick without a pass, as a standby or without
/// a connection.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TimeoutScanCursor {
    pub(super) lanes: [TimeoutScanLane; 4],
}

impl TimeoutScanCursor {
    /// Tries `id` again on the next pass, in the lane of `reason`.
    pub(crate) fn retry(&mut self, reason: &TimeoutReason, id: uuid::Uuid) {
        self.lanes[timeout_lane(reason)].retry(id);
    }

    /// Prepares the cursor for a tick that runs the pass.
    ///
    /// After a tick that did not run the pass, for example as a standby, the
    /// cursor starts a new sweep. The old sweep's clock and queue are stale,
    /// and another replica may have done its work.
    pub(crate) fn resume(&mut self, ran_last_tick: bool) {
        if !ran_last_tick {
            *self = Self::default();
        }
    }
}

/// The lane of `reason` in [`task_timeout_scans`] order.
pub(super) const fn timeout_lane(reason: &TimeoutReason) -> usize {
    match reason {
        TimeoutReason::Heartbeat => 0,
        TimeoutReason::StartToClose => 1,
        TimeoutReason::ScheduleToStart => 2,
        TimeoutReason::ScheduleToClose => 3,
    }
}

/// The refills of one pass, as groups of lanes in scan order (issue #2126).
///
/// A lane with an empty queue refills. Lanes at one sweep clock and one
/// cursor read the same page, so one refill serves them. A lane that does
/// not refill can sit between them. Its claim does not change in the pass.
///
/// A lane that refills at another position ends the group. A later lane
/// needs that lane's claim after its refill, and the group reads first.
pub(super) fn refill_groups(lanes: &[TimeoutScanLane; 4]) -> Vec<Vec<usize>> {
    let at = |lane: &TimeoutScanLane| (lane.as_of, lane.after);
    let mut groups: Vec<Vec<usize>> = Vec::new();
    for (index, lane) in lanes.iter().enumerate() {
        if !lane.queued.is_empty() {
            continue;
        }
        match groups.last_mut() {
            Some(group) if at(&lanes[group[0]]) == at(lane) => group.push(index),
            _ => groups.push(vec![index]),
        }
    }
    groups
}

#[derive(diesel::QueryableByName)]
struct SweepStart {
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    as_of: jiff::Timestamp,
}

#[derive(diesel::QueryableByName)]
struct Refill {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    last_key: Option<jiff::Timestamp>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Uuid>)]
    last_id: Option<uuid::Uuid>,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    rows_read: i64,
    /// The lane of each id in `expired`.
    #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Integer>)]
    lanes: Vec<i32>,
    #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Uuid>)]
    expired: Vec<uuid::Uuid>,
}

/// Reads the next page for the lanes of `group`, and queues their expired
/// rows (issue #2126).
///
/// The lanes of `group` share one cursor and one clock. `claims` describes
/// the lanes before the first of them, in scan order. `limit` is the batch
/// limit, for the claims of the queued lanes between group members.
async fn refill_lanes(
    conn: &mut AsyncPgConnection,
    lanes: &mut [TimeoutScanLane; 4],
    group: &[usize],
    claims: &[LaneClaim],
    limit: usize,
    page_rows: i64,
) -> HarvestResult<()> {
    use diesel::sql_types::{Array, BigInt, Integer, Nullable, Timestamptz, Uuid};

    let (Some(&first), Some(&last)) = (group.first(), group.last()) else {
        return Ok(());
    };
    let Some(as_of) = lanes[first].as_of else {
        return Ok(());
    };
    // The claims of the lanes between the first and the last of the group.
    let between: Vec<LaneClaim> = (first..last)
        .map(|lane| {
            if group.contains(&lane) {
                lanes[lane].page_claim()
            } else {
                lanes[lane].claim(limit)
            }
        })
        .collect();
    let earlier = || claims[..first].iter().chain(&between);
    let clocks: Vec<_> = earlier()
        .map(|c| c.clock.unwrap_or(as_of).to_diesel())
        .collect();
    let keys: Vec<_> = earlier()
        .map(|c| c.read_to.map(|r| r.0.to_diesel()))
        .collect();
    let ids: Vec<_> = earlier().map(|c| c.read_to.map(|r| r.1)).collect();
    let (held, owners): (Vec<uuid::Uuid>, Vec<i32>) = (0_i32..)
        .zip(earlier())
        .flat_map(|(lane, c)| c.held.iter().map(move |id| (*id, lane)))
        .unzip();
    let refill: Vec<Refill> = match lanes[first].after {
        Some((after_key, after_id)) => {
            diesel::sql_query(timeout_refill_query(group, true))
                .bind::<Timestamptz, _>(after_key.to_diesel())
                .bind::<Uuid, _>(after_id)
                .bind::<BigInt, _>(page_rows)
                .bind::<Timestamptz, _>(as_of.to_diesel())
                .bind::<Array<Timestamptz>, _>(&clocks)
                .bind::<Array<Nullable<Timestamptz>>, _>(&keys)
                .bind::<Array<Nullable<Uuid>>, _>(&ids)
                .bind::<Array<Uuid>, _>(&held)
                .bind::<Array<Integer>, _>(&owners)
                .load(conn)
                .await
        }
        None => {
            diesel::sql_query(timeout_refill_query(group, false))
                .bind::<BigInt, _>(page_rows)
                .bind::<Timestamptz, _>(as_of.to_diesel())
                .bind::<Array<Timestamptz>, _>(&clocks)
                .bind::<Array<Nullable<Timestamptz>>, _>(&keys)
                .bind::<Array<Nullable<Uuid>>, _>(&ids)
                .bind::<Array<Uuid>, _>(&held)
                .bind::<Array<Integer>, _>(&owners)
                .load(conn)
                .await
        }
    }
    .map_err(crate::error::database_error)?;
    let refill = refill.into_iter().next();
    // A full page moves the position. A short page ends the sweep.
    let next = refill
        .as_ref()
        .filter(|r| r.rows_read >= page_rows)
        .and_then(|r| r.last_key.zip(r.last_id));
    let mut expired: [Vec<uuid::Uuid>; 4] = Default::default();
    for (lane, id) in refill
        .into_iter()
        .flat_map(|r| r.lanes.into_iter().zip(r.expired))
    {
        if let Some(ids) = usize::try_from(lane).ok().and_then(|l| expired.get_mut(l)) {
            ids.push(id);
        }
    }
    for &lane in group {
        lanes[lane].after = next;
        lanes[lane].queue_refill(std::mem::take(&mut expired[lane]));
    }
    Ok(())
}

/// The ids of `batch` that its load did not return.
///
/// A set keeps this linear, also at a batch of 100,000.
pub(super) fn lapsed_ids(
    batch: &[uuid::Uuid],
    loaded: impl Iterator<Item = uuid::Uuid>,
) -> Vec<uuid::Uuid> {
    let loaded: HashSet<uuid::Uuid> = loaded.collect();
    batch
        .iter()
        .filter(|id| !loaded.contains(id))
        .copied()
        .collect()
}

/// The lanes of other reasons that match `lapsed` now, in scan order.
///
/// `lapsed` holds the ids that stopped matching the reason of lane `index`.
/// Each id goes to the first other reason that matches it. An id that
/// matches none is left out.
async fn lapsed_moves(
    conn: &mut AsyncPgConnection,
    index: usize,
    mut lapsed: Vec<uuid::Uuid>,
) -> HarvestResult<Vec<(usize, uuid::Uuid)>> {
    let mut moves = Vec::new();
    for (other, (_, predicate)) in task_timeout_scans().into_iter().enumerate() {
        if other == index || lapsed.is_empty() {
            continue;
        }
        let matched: Vec<ProbedId> = diesel::sql_query(timeout_probe_query(predicate))
            .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(&lapsed)
            .load(conn)
            .await
            .map_err(crate::error::database_error)?;
        let matched_ids: HashSet<uuid::Uuid> = matched.iter().map(|row| row.id).collect();
        lapsed.retain(|id| !matched_ids.contains(id));
        moves.extend(matched.iter().map(|row| (other, row.id)));
    }
    Ok(moves)
}

/// Bounded form of [`find_timed_out_tasks`] (issue #1795).
///
/// Returns at most `limit` rows per timeout reason, from `cursor` onward, and
/// moves `cursor`. The `limit` is kept within 1 and 100,000.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] on query failure.
pub async fn find_timed_out_tasks_batch(
    conn: &mut AsyncPgConnection,
    cursor: &mut TimeoutScanCursor,
    limit: i64,
) -> HarvestResult<Vec<(TaskQueueItem, TimeoutReason)>> {
    let (limit, page_rows) = timeout_scan_bounds(limit);
    let mut results = Vec::new();
    let mut seen = HashSet::new();

    let take = usize::try_from(limit).unwrap_or(usize::MAX);
    // A new sweep fixes its clock. Lanes that start a sweep in one pass take
    // one clock, so they read one page together (issue #2126).
    if cursor.lanes.iter().any(TimeoutScanLane::starts_sweep) {
        let start: Vec<SweepStart> = diesel::sql_query(TIMEOUT_SWEEP_START_SQL)
            .load(conn)
            .await
            .map_err(crate::error::database_error)?;
        let as_of = start.into_iter().next().map(|r| r.as_of);
        for lane in cursor.lanes.iter_mut().filter(|lane| lane.starts_sweep()) {
            lane.as_of = as_of;
        }
    }
    let mut groups = refill_groups(&cursor.lanes).into_iter().peekable();
    // What each lane done in this pass can still claim.
    let mut claims: Vec<LaneClaim> = Vec::with_capacity(4);
    // Rows whose queued reason lapsed, with the lane of a reason that
    // matches now. They join that lane's queue after the pass.
    let mut moves: Vec<Move> = Vec::new();
    for (index, (reason, predicate)) in task_timeout_scans().into_iter().enumerate() {
        // A group refills at the turn of its first lane, before any of its
        // lanes loads a batch.
        if let Some(group) = groups.next_if(|group| group.starts_with(&[index])) {
            refill_lanes(conn, &mut cursor.lanes, &group, &claims, take, page_rows).await?;
        }
        let lane = &cursor.lanes[index];
        claims.push(lane.claim(take));

        let batch = lane.next_batch(take);
        if batch.is_empty() {
            continue;
        }
        let page: Vec<TaskQueueItem> = diesel::sql_query(timeout_batch_query(predicate))
            .bind::<diesel::sql_types::Array<diesel::sql_types::Uuid>, _>(&batch)
            .load(conn)
            .await
            .map_err(crate::error::database_error)?;
        let lapsed = lapsed_ids(&batch, page.iter().map(|task| task.id));
        for task in page {
            if seen.insert(task.id) {
                results.push((task, reason.clone()));
            }
        }
        // A row whose queued reason stopped matching can match another one
        // now. The other lanes may have left it to this reason. It moves to
        // the first one that matches, and counts against that lane's limit.
        // The move is reserved for the rest of the pass, so no later lane
        // hands the row out under its own reason.
        if !lapsed.is_empty() {
            let reserved = lapsed_moves(conn, index, lapsed).await?;
            seen.extend(reserved.iter().map(|(_, id)| *id));
            moves.extend(reserved.into_iter().map(|(to, id)| Move {
                from: index,
                to,
                id,
            }));
        }
    }

    // The lanes give up their ids only after every load succeeds. So a
    // failed load loses no id, in this lane or an earlier one.
    for lane in &mut cursor.lanes {
        lane.commit_batch(take);
    }
    admit_moves(&mut cursor.lanes, moves, take);
    Ok(results)
}

/// A row whose queued reason lapsed, with the lane it came from and the lane
/// of a reason that matches it now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Move {
    pub(super) from: usize,
    pub(super) to: usize,
    pub(super) id: uuid::Uuid,
}

/// Hands each moved row to the lane of its new reason.
///
/// Moved rows wait in their own list, first in, first out. The list keeps
/// the row reserved for its new reason across passes. A later lane never
/// takes a held row, so it cannot record the wrong reason.
///
/// A lane holds at most `limit` moved rows. Three other lanes can each move
/// a full batch here in one pass. A move past the cap is not dropped. It goes
/// back to the front of its source lane's queue, so that lane still holds it
/// and probes it again next pass. That is backpressure: a source whose moves
/// do not fit stops taking new rows until the lane drains. The moved list
/// gives up at least half a batch each pass, so the source always resumes.
/// No list grows, because a deferred id only changes lists.
pub(super) fn admit_moves(lanes: &mut [TimeoutScanLane; 4], moves: Vec<Move>, limit: usize) {
    if moves.is_empty() {
        return;
    }
    let mut held: Vec<HashSet<uuid::Uuid>> =
        lanes.iter().map(|lane| lane.held_ids().collect()).collect();
    let mut deferred: [Vec<uuid::Uuid>; 4] = Default::default();
    for Move { from, to, id } in moves {
        if held[to].contains(&id) {
            continue;
        }
        if lanes[to].moved.len() < limit {
            held[to].insert(id);
            lanes[to].moved.push_back(id);
        } else if held[from].insert(id) {
            deferred[from].push(id);
        }
    }
    for (lane, ids) in lanes.iter_mut().zip(deferred) {
        for id in ids.into_iter().rev() {
            lane.queued.push_front(id);
        }
    }
}
