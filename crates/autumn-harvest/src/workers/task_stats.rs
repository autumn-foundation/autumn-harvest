//! Task-stats snapshots: capture, write, prune and load.

use super::outlier::{
    LiveWorkerTaskStats, SNAPSHOT_SEQ, WORKER_TASK_STATS_RETENTION, next_snapshot_seq,
    observe_snapshot_seq,
};
use super::status::WorkerStatus;
use crate::error::HarvestResult;
use crate::worker_outlier::{TaskOutcomeWindow, WorkerTaskStats};
use diesel::prelude::*;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use std::sync::Mutex;
use std::sync::atomic::Ordering;

/// What one task-stats write did (issue #1815).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotWrite {
    /// The snapshot is stored.
    Stored,
    /// A newer snapshot of this process is already stored, so this one is
    /// dropped. Two heartbeats of one worker can write one row, when
    /// colocated shards share a database.
    Superseded,
    /// A row that this process did not write holds a higher sequence, for
    /// example from the worker's previous process. The counter now runs above
    /// it, so a fresh snapshot written next is stored.
    Foreign,
}

/// Read the cohort key, capture `window` for it and give it the next
/// snapshot sequence, as one step (issue #1815).
///
/// Two heartbeats of one worker then cannot pair an older window with a newer
/// sequence. A new cohort starts the window empty.
///
/// `cohort_key` runs inside the step too. A codec reload can change the key
/// between two shard heartbeats. A heartbeat that read the old key could
/// otherwise capture after the one that read the new key. It would move the
/// window back to the old cohort and publish it with the higher sequence.
///
/// A codec write does not take this step's lock. So a change can also land
/// between the key read and the snapshot. A task dispatched under the new key
/// would then be published under the old one. The step therefore reads the
/// key again after each snapshot, and captures again until the key holds.
///
/// Returns `None` when the key changes after every snapshot. Each snapshot
/// that the step returns is confirmed by a later key read. A snapshot with no
/// such read could hold tasks of a newer cohort, so it is not published.
pub fn capture_task_stats(
    window: &TaskOutcomeWindow,
    cohort_key: impl Fn() -> (String, crate::worker_outlier::CohortEpoch),
) -> Option<(String, WorkerTaskStats, i64)> {
    // Codec changes are operator actions, so a few reads always settle. The
    // bound only stops a pathological writer from holding the heartbeat.
    const MAX_CAPTURES: usize = 5;
    static CAPTURE: Mutex<()> = Mutex::new(());
    let _capture = CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (mut cohort, mut epoch) = cohort_key();
    for _ in 0..MAX_CAPTURES {
        let stats = window.snapshot_in_cohort_at(&cohort, epoch);
        let (now, now_epoch) = cohort_key();
        if now == cohort && now_epoch == epoch {
            return Some((cohort, stats, next_snapshot_seq()));
        }
        (cohort, epoch) = (now, now_epoch);
    }
    None
}

/// Write one worker's task stats snapshot with sequence `seq` (issue #1815).
///
/// The write is an upsert. It fails on the foreign key when the worker row is
/// missing. The next heartbeat heals the worker row and then retries.
///
/// The upsert replaces only a row with a lower sequence, so a snapshot that
/// arrives late never replaces a newer one. A rejected write reads the stored
/// sequence and moves the counter above it.
///
/// # Errors
///
/// Returns [`HarvestError`](crate::error::HarvestError) on database failure.
pub async fn write_task_stats_snapshot(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    cohort: &str,
    stats: &WorkerTaskStats,
    seq: i64,
) -> HarvestResult<SnapshotWrite> {
    let to_i32 = |n: u32| i32::try_from(n).unwrap_or(i32::MAX);
    let stored = diesel::sql_query(
        "INSERT INTO harvest_worker_task_stats \
             (worker_id, window_tasks, window_failures, p99_latency_ms, snapshot_seq, \
              cohort, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, NOW()) \
         ON CONFLICT (worker_id) DO UPDATE SET \
             cohort = EXCLUDED.cohort, \
             window_tasks = EXCLUDED.window_tasks, \
             window_failures = EXCLUDED.window_failures, \
             p99_latency_ms = EXCLUDED.p99_latency_ms, \
             snapshot_seq = EXCLUDED.snapshot_seq, \
             updated_at = EXCLUDED.updated_at \
         WHERE harvest_worker_task_stats.snapshot_seq < EXCLUDED.snapshot_seq \
         RETURNING snapshot_seq",
    )
    .bind::<diesel::sql_types::Text, _>(worker_id)
    .bind::<diesel::sql_types::Integer, _>(to_i32(stats.tasks))
    .bind::<diesel::sql_types::Integer, _>(to_i32(stats.failures))
    .bind::<diesel::sql_types::Nullable<diesel::sql_types::BigInt>, _>(
        stats
            .p99_latency_ms
            .map(|ms| i64::try_from(ms).unwrap_or(i64::MAX)),
    )
    .bind::<diesel::sql_types::BigInt, _>(seq)
    .bind::<diesel::sql_types::Text, _>(cohort)
    .get_result::<StoredSnapshotSeq>(conn)
    .await
    .optional()
    .map_err(crate::error::database_error)?;
    if stored.is_some() {
        return Ok(SnapshotWrite::Stored);
    }
    let existing: StoredSnapshotSeq = diesel::sql_query(
        "SELECT snapshot_seq FROM harvest_worker_task_stats WHERE worker_id = $1",
    )
    .bind::<diesel::sql_types::Text, _>(worker_id)
    .get_result(conn)
    .await
    .map_err(crate::error::database_error)?;
    // This process has issued every sequence below its counter. A stored
    // sequence at or above the counter came from another process.
    let issued = std::sync::atomic::AtomicI64::load(&SNAPSHOT_SEQ, Ordering::Relaxed);
    let foreign = existing.snapshot_seq >= issued;
    observe_snapshot_seq(existing.snapshot_seq);
    Ok(if foreign {
        SnapshotWrite::Foreign
    } else {
        SnapshotWrite::Superseded
    })
}

/// Write one worker's current task stats (issue #1815).
///
/// The snapshot takes the next sequence. A row from a previous process of the
/// same worker can hold a higher one. The write then retries once, above it.
///
/// # Errors
///
/// Returns [`HarvestError`](crate::error::HarvestError) on database failure.
pub async fn upsert_worker_task_stats(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    cohort: &str,
    stats: &WorkerTaskStats,
) -> HarvestResult<()> {
    for _ in 0..2 {
        let seq = next_snapshot_seq();
        if write_task_stats_snapshot(conn, worker_id, cohort, stats, seq).await?
            != SnapshotWrite::Foreign
        {
            break;
        }
    }
    Ok(())
}

#[derive(diesel::QueryableByName)]
struct StoredSnapshotSeq {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    snapshot_seq: i64,
}

/// Delete task-stats rows older than [`WORKER_TASK_STATS_RETENTION`] (issue
/// #1815). Returns the number of rows deleted.
///
/// A slow cohort can count a row as live for longer than the retention. Each
/// row therefore keeps its own cohort's `peer_stale_secs` when that is longer.
/// A worker with a fast heartbeat then cannot delete a slow peer's live row. A
/// key without the field falls back to `fallback_stale_secs`.
///
/// The threshold of a row is never shorter than the retention. So the first
/// predicate holds for each row that the second predicate deletes. It is the
/// only predicate that `harvest_worker_task_stats_updated_at_idx` can serve.
/// Without it, each heartbeat reads and parses every key in the table. See
/// `docs/performance-worker-task-stats-prune.md`.
///
/// # Errors
///
/// Returns [`HarvestError`](crate::error::HarvestError) on database failure, or when the cohort key
/// of a row older than the retention is not JSON.
pub async fn prune_worker_task_stats(
    conn: &mut AsyncPgConnection,
    fallback_stale_secs: i64,
) -> HarvestResult<usize> {
    let retention = i64::try_from(WORKER_TASK_STATS_RETENTION.as_secs()).unwrap_or(i64::MAX);
    diesel::sql_query(format!(
        "DELETE FROM harvest_worker_task_stats s \
         WHERE s.updated_at < NOW() - ($1::bigint * INTERVAL '1 second') \
           AND s.updated_at < NOW() - (GREATEST($1::bigint, {}) * INTERVAL '1 second')",
        cohort_stale_secs_sql("$2")
    ))
    .bind::<diesel::sql_types::BigInt, _>(retention)
    .bind::<diesel::sql_types::BigInt, _>(
        fallback_stale_secs.clamp(0, crate::poison_pill::MAX_WORKER_STALE_SECS),
    )
    .execute(conn)
    .await
    .map_err(crate::error::database_error)
}

/// The SQL for the `peer_stale_secs` of row `s`'s cohort, bounded to
/// `0..=MAX_WORKER_STALE_SECS` (issue #1815). A key without the field uses
/// the bind parameter `fallback`.
fn cohort_stale_secs_sql(fallback: &str) -> String {
    format!(
        "LEAST(GREATEST(COALESCE((s.cohort::jsonb ->> 'peer_stale_secs')::bigint, {fallback}), 0), {})",
        crate::poison_pill::MAX_WORKER_STALE_SECS
    )
}

#[derive(diesel::QueryableByName)]
struct TaskStatsRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    worker_id: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    cohort: String,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    window_tasks: i32,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    window_failures: i32,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::BigInt>)]
    p99_latency_ms: Option<i64>,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    snapshot_seq: i64,
}

/// The task stats of every `Active` worker with a fresh heartbeat and fresh
/// stats (issue #1815), ordered by worker id.
///
/// A draining, stopped or stale worker is left out. So is a frozen stats row,
/// for example from a worker that a rollback took back to an older build. Old
/// stats then cannot move the peer median.
///
/// With `cohort`, only the rows of that cohort are read. A heartbeat compares
/// its worker only with its cohort, so it reads only those rows. Without it,
/// every cohort is read.
///
/// # Errors
///
/// Returns [`HarvestError`](crate::error::HarvestError) on database failure.
pub async fn load_live_worker_task_stats(
    conn: &mut AsyncPgConnection,
    worker_stale_secs: i64,
    cohort: Option<&str>,
) -> HarvestResult<Vec<LiveWorkerTaskStats>> {
    load_task_stats(conn, worker_stale_secs, cohort, false).await
}

/// [`load_live_worker_task_stats`] for every cohort, each with its own
/// freshness limit (issue #1815).
///
/// Each cohort key records `peer_stale_secs`, which follows that cohort's
/// heartbeat interval. A row counts as fresh for as long as its own cohort's
/// heartbeat counts it, so `GET /admin/status` sees the same peer set as the
/// workers. A key without the field falls back to `fallback_stale_secs`.
///
/// # Errors
///
/// Returns [`HarvestError`](crate::error::HarvestError) on database failure, or when a stored
/// cohort key is not JSON.
pub async fn load_live_worker_task_stats_per_cohort(
    conn: &mut AsyncPgConnection,
    fallback_stale_secs: i64,
) -> HarvestResult<Vec<LiveWorkerTaskStats>> {
    load_task_stats(conn, fallback_stale_secs, None, true).await
}

/// The query behind [`load_live_worker_task_stats`] and
/// [`load_live_worker_task_stats_per_cohort`].
async fn load_task_stats(
    conn: &mut AsyncPgConnection,
    worker_stale_secs: i64,
    cohort: Option<&str>,
    per_cohort_freshness: bool,
) -> HarvestResult<Vec<LiveWorkerTaskStats>> {
    let stale = worker_stale_secs.clamp(0, crate::poison_pill::MAX_WORKER_STALE_SECS);
    // A plain equality, not `$3 IS NULL OR ...`, so the cohort index applies.
    let cohort_filter = if cohort.is_some() {
        "AND s.cohort = $3 "
    } else {
        ""
    };
    let limit = if per_cohort_freshness {
        cohort_stale_secs_sql("$2")
    } else {
        "$2::bigint".to_owned()
    };
    let query = diesel::sql_query(format!(
        "SELECT s.worker_id, s.cohort, s.window_tasks, s.window_failures, s.p99_latency_ms, \
                s.snapshot_seq \
         FROM harvest_worker_task_stats s \
         JOIN harvest_workers w ON w.worker_id = s.worker_id \
         WHERE w.status = $1 \
           AND w.last_heartbeat_at > NOW() - ({limit} * INTERVAL '1 second') \
           AND s.updated_at > NOW() - ({limit} * INTERVAL '1 second') \
           {cohort_filter}\
         ORDER BY s.worker_id"
    ))
    .into_boxed::<diesel::pg::Pg>()
    .bind::<diesel::sql_types::Text, _>(WorkerStatus::Active.as_str())
    .bind::<diesel::sql_types::BigInt, _>(stale);
    let query = match cohort {
        Some(cohort) => query.bind::<diesel::sql_types::Text, _>(cohort.to_owned()),
        None => query,
    };
    let rows: Vec<TaskStatsRow> = query
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(rows
        .into_iter()
        .map(|r| LiveWorkerTaskStats {
            cohort: r.cohort,
            worker_id: r.worker_id,
            stats: WorkerTaskStats {
                tasks: u32::try_from(r.window_tasks).unwrap_or(0),
                failures: u32::try_from(r.window_failures).unwrap_or(0),
                p99_latency_ms: r.p99_latency_ms.and_then(|ms| u64::try_from(ms).ok()),
            },
            snapshot_seq: r.snapshot_seq,
        })
        .collect())
}
