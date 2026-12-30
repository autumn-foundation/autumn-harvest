//! The sweep of terminal task rows.

use crate::error::HarvestResult;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

/// Task states that end a task row (issue #1811).
///
/// The state check constraint also allows `PENDING` and `RUNNING`. No code
/// path moves a row out of `COMPLETED`, `FAILED` or `CANCELLED`.
pub const TERMINAL_TASK_STATES: &[&str] = &["COMPLETED", "FAILED", "CANCELLED"];

/// Largest `LIMIT` one terminal-task sweep statement uses (issue #1811).
///
/// `batch_size` also sizes history retention, and it has no upper bound. The
/// cap keeps one statement, and the row locks it holds, small.
pub const MAX_TERMINAL_TASK_SWEEP_BATCH: usize = 10_000;

/// Maximum `DELETE` batches the terminal-task sweep issues per shard per tick
/// (issue #1811).
///
/// It equals [`MAX_RATE_LIMIT_SWEEP_BATCHES_PER_TICK`]. A bounded budget stops
/// one tick from holding a pooled connection for an open-ended delete loop.
/// At the default `batch_size` of 1000, one tick deletes at most 50k rows per
/// shard. The next tick continues.
pub const MAX_TERMINAL_TASK_SWEEP_BATCHES_PER_TICK: usize = 50;

/// The keyset bound for every page after the first, on `(completed_at, id)`.
const TERMINAL_TASK_CURSOR: &str = "AND (t.completed_at, t.id) > ($3, $4) ";

/// Candidate predicates for the terminal-task sweep and its preview (issue
/// #1811), on the task table aliased `t`.
///
/// - **State.** A positive list of terminal states. The sweep never deletes
///   a new state until someone adds it to [`TERMINAL_TASK_STATES`].
/// - **Age.** `completed_at` is before the cutoff `$1`. Every terminal write
///   sets `completed_at`. A row with a NULL `completed_at` never matches, so
///   it stays.
/// - **Live execution.** A terminal `workflow` row stays while its execution
///   is not terminal. The concurrency supersede scan finds a live execution
///   through that row, in any row state.
/// - **Dead letter.** A terminal `workflow` row also stays while a dead
///   letter exists for its execution. A DLQ redrive can move a `FAILED`
///   execution back to `RUNNING`, and the supersede scan then needs the row.
///   A `FAILED` `activity` row stays for the same time. The redrive opens
///   the closed rows of the run again (issue #3095). No other engine path
///   reads an old activity row.
/// - **Timeout record.** A row stays while `timed_out_claims` holds an entry
///   (issue #1809). Its owner takes the entry after its cancellation grace,
///   which can outlast the shortest window. Without it, the owner misses a
///   timeout that another process enforced. An owner that crashed never
///   takes its entry, so the row goes 7 days after the cutoff. The grace is
///   at most [`crate::worker::MAX_CANCELLATION_GRACE_PERIOD`], so a live
///   owner always takes its entry first.
/// - **Fork hold.** A race loser that a recorded fork holds stays while its
///   execution is live (issue #2000). The race finds the hold mark when its
///   winner fires. A timer winner can fire after the window.
#[must_use]
pub(super) fn terminal_task_predicates() -> String {
    let terminal = crate::erase::sql_literal_list(TERMINAL_TASK_STATES);
    let execution_terminal = crate::erase::sql_literal_list(crate::erase::TERMINAL_STATES);
    let hold = crate::erase::sql_literal_list(&[crate::fork::FORK_HOLD_ERROR]);
    format!(
        "t.state IN ({terminal}) \
         AND t.completed_at < $1 \
         AND (COALESCE(cardinality(t.timed_out_claims), 0) = 0 \
              OR t.completed_at < $1 - INTERVAL '7 days') \
         AND (t.error IS DISTINCT FROM {hold} OR NOT EXISTS ( \
             SELECT 1 FROM harvest_workflow_executions e \
              WHERE e.id = t.workflow_exec_id \
                AND e.state NOT IN ({execution_terminal}) \
         )) \
         AND (t.task_type = 'activity' OR NOT EXISTS ( \
             SELECT 1 FROM harvest_workflow_executions e \
              WHERE e.id = t.workflow_exec_id \
                AND e.state NOT IN ({execution_terminal}) \
         )) \
         AND ((t.task_type = 'activity' AND t.state <> 'FAILED') OR NOT EXISTS ( \
             SELECT 1 FROM harvest_dead_letters dl \
              WHERE dl.workflow_exec_id = t.workflow_exec_id \
         ))"
    )
}

/// The batched `DELETE` behind [`sweep_terminal_tasks`] (issue #1811).
///
/// - `ORDER BY t.completed_at, t.id` reads the partial index
///   `idx_harvest_tq_terminal_completed_at` in order.
/// - `FOR UPDATE OF t SKIP LOCKED` never waits on a row that another
///   transaction holds. The next tick takes that row.
/// - `DELETE ... USING victims` deletes each victim by primary key. The
///   `IN (SELECT ... LIMIT)` form can make the planner scan the whole table.
/// - The outer `ORDER BY` returns the page in key order. The caller takes the
///   next cursor from the last row.
///
/// `after_cursor` adds the keyset bound for every page after the first. The
/// cursor skips rows that `SKIP LOCKED` left behind in this tick.
///
/// Public only so `task_queue_hygiene_bench` can EXPLAIN it.
#[doc(hidden)]
#[must_use]
pub fn terminal_task_sweep_sql(after_cursor: bool) -> String {
    let predicates = terminal_task_predicates();
    let cursor = if after_cursor {
        TERMINAL_TASK_CURSOR
    } else {
        ""
    };
    format!(
        "WITH victims AS ( \
             SELECT t.id FROM harvest_task_queue t \
              WHERE {predicates} \
                {cursor}\
              ORDER BY t.completed_at, t.id \
              LIMIT $2 \
              FOR UPDATE OF t SKIP LOCKED \
         ), deleted AS ( \
             DELETE FROM harvest_task_queue d \
              USING victims v \
              WHERE d.id = v.id \
             RETURNING d.id, d.state, d.completed_at \
         ) \
         SELECT id, state, completed_at FROM deleted ORDER BY completed_at, id"
    )
}

/// The read-only twin of [`terminal_task_sweep_sql`], for `dry_run` (issue
/// #1811).
///
/// It uses the same predicates and the same order. It has no lock and no
/// `DELETE`. It needs the cursor for every page, because it removes nothing.
#[must_use]
pub(super) fn terminal_task_preview_sql(after_cursor: bool) -> String {
    let predicates = terminal_task_predicates();
    let cursor = if after_cursor {
        TERMINAL_TASK_CURSOR
    } else {
        ""
    };
    format!(
        "SELECT t.id, t.state, t.completed_at FROM harvest_task_queue t \
          WHERE {predicates} \
            {cursor}\
          ORDER BY t.completed_at, t.id \
          LIMIT $2"
    )
}

/// Delete terminal task rows that finished before `cutoff`, on one shard
/// (issue #1811).
///
/// See [`terminal_task_predicates`] for which rows qualify. The sweep runs in
/// `batch_size` batches, up to [`MAX_TERMINAL_TASK_SWEEP_BATCHES_PER_TICK`].
/// The next call continues from the oldest remaining row. Each batch is its
/// own statement, so no transaction spans the pass.
///
/// With `preview` set, nothing is deleted. The counts then show what a real
/// pass with the same budget would delete. `dry_run` uses this.
///
/// Returns the count per state. State names are a bounded metric label.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure. Use
/// [`sweep_terminal_tasks_into`] to keep the counts of batches that
/// committed before the failure.
pub async fn sweep_terminal_tasks(
    conn: &mut AsyncPgConnection,
    cutoff: Timestamp,
    batch_size: usize,
    preview: bool,
) -> HarvestResult<std::collections::BTreeMap<String, u64>> {
    let mut counts = std::collections::BTreeMap::new();
    sweep_terminal_tasks_into(conn, cutoff, batch_size, preview, &mut counts).await?;
    Ok(counts)
}

/// [`sweep_terminal_tasks`], adding each batch's counts to `counts` as it
/// commits (issue #1811).
///
/// Each batch commits on its own. When a later batch fails, `counts` still
/// holds the rows that earlier batches deleted, so the caller can report
/// them.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn sweep_terminal_tasks_into(
    conn: &mut AsyncPgConnection,
    cutoff: Timestamp,
    batch_size: usize,
    preview: bool,
    counts: &mut std::collections::BTreeMap<String, u64>,
) -> HarvestResult<()> {
    #[derive(diesel::QueryableByName)]
    struct SweptRow {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        id: Uuid,
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
        completed_at: Timestamp,
    }

    // A `batch_size` of 0 would make `LIMIT 0` delete nothing forever.
    #[expect(clippy::expect_used, reason = "a constant caps the batch size")]
    let batch = i64::try_from(batch_size.clamp(1, MAX_TERMINAL_TASK_SWEEP_BATCH))
        .expect("the cap fits in i64");
    let (first_sql, next_sql) = if preview {
        (
            terminal_task_preview_sql(false),
            terminal_task_preview_sql(true),
        )
    } else {
        (
            terminal_task_sweep_sql(false),
            terminal_task_sweep_sql(true),
        )
    };
    let mut cursor: Option<(Timestamp, Uuid)> = None;

    for _ in 0..MAX_TERMINAL_TASK_SWEEP_BATCHES_PER_TICK {
        let query = diesel::sql_query(if cursor.is_some() {
            &next_sql
        } else {
            &first_sql
        })
        .bind::<diesel::sql_types::Timestamptz, _>(cutoff.to_diesel())
        .bind::<diesel::sql_types::BigInt, _>(batch);
        let rows: Vec<SweptRow> = match cursor {
            Some((at, id)) => {
                query
                    .bind::<diesel::sql_types::Timestamptz, _>(at.to_diesel())
                    .bind::<diesel::sql_types::Uuid, _>(id)
                    .load(conn)
                    .await
            }
            None => query.load(conn).await,
        }
        .map_err(crate::error::database_error)?;

        if let Some(last) = rows.last() {
            cursor = Some((last.completed_at, last.id));
        }
        let page = rows.len();
        for row in rows {
            *counts.entry(row.state).or_insert(0) += 1;
        }
        // A short page means no candidate is left.
        if i64::try_from(page).unwrap_or(i64::MAX) < batch {
            break;
        }
    }
    Ok(())
}
