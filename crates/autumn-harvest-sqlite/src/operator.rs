//! The operator reads of the management API (issue #2468).
//!
//! The SQLite plugin serves `count`, `children`, `tree`, `timeline` and
//! `stack` from these reads. Each read is one query on the file. The plugin
//! then calls the same pure step as the Postgres route, so both backends
//! answer with one shape.
//!
//! These reads expect the current schema. The plugin opens the file with a
//! runtime first, and the runtime migrates it.

use autumn_harvest::{ExecutionId, WorkflowEvent};
use jiff::Timestamp;
use rusqlite::{Connection, params};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::remote_task::RemoteKey;

/// Which runs a count reads. All set filters combine with AND.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CountFilter {
    /// Only runs of this workflow.
    pub workflow_name: Option<String>,
    /// Only runs in one of these states. An empty list matches every state.
    pub states: Vec<String>,
    /// Only runs that started at or after this time.
    pub started_after: Option<Timestamp>,
    /// Only runs that started at or before this time.
    pub started_before: Option<Timestamp>,
}

/// The number of runs of one `(state, workflow_name)` group.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExecutionCount {
    /// The state of the group.
    pub state: String,
    /// The workflow name of the group.
    pub workflow_name: String,
    /// The number of runs.
    pub count: i64,
}

/// The activity task counts of one queue, as the Postgres scaling signal
/// counts them.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct QueueTaskCounts {
    /// The queue name.
    pub queue: String,
    /// The `PENDING` tasks that are due now.
    pub backlog: i64,
    /// The `RUNNING` tasks that the driver of the file runs. A task that
    /// the task market holds is left out. Its market row says who holds it.
    /// See [`RemoteTaskRow`].
    pub in_flight: i64,
    /// The `PENDING` tasks that are due later.
    pub scheduled: i64,
}

/// The `PENDING` activity tasks of one queue, as the Postgres queue
/// coverage read gives them.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct QueueDemand {
    /// The queue name.
    pub queue: String,
    /// The `PENDING` tasks of the queue.
    pub pending_count: i64,
    /// The ids of the first tasks in due order, at most
    /// [`QUEUE_DEMAND_SAMPLE_CAP`].
    pub sample_task_ids: Vec<String>,
    /// The run ids of the same tasks.
    pub sample_exec_ids: Vec<String>,
}

/// One activity task that the driver of the file handed to the task market
/// of a slot fleet.
///
/// The file keeps such a task `RUNNING`. Only its market row says whether a
/// process holds it, so a read route maps it through that row.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RemoteTaskRow {
    /// The fence of the task in its market row.
    pub key: RemoteKey,
    /// The run of the task.
    pub exec_id: String,
    /// The activity name.
    pub name: String,
    /// The queue of the task.
    pub queue: String,
    /// When the task became due.
    pub run_at: Timestamp,
    /// Whether a claim may start the task now. Its close deadline has not
    /// passed, no operator hold covers it, and its run is not `PAUSED`.
    pub claimable: bool,
}

/// The most sample ids that one [`QueueDemand`] names. It is the Postgres
/// sample cap.
pub const QUEUE_DEMAND_SAMPLE_CAP: u32 = 5;

/// One child run.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChildRun {
    /// The child's execution id.
    pub exec_id: ExecutionId,
    /// The parent that spawned it.
    pub parent: ExecutionId,
    /// The child's workflow name.
    pub workflow_name: String,
    /// The child's business id.
    pub workflow_id: String,
    /// The child's state.
    pub state: String,
    /// When the child started. A row from before issue #2027 has none.
    pub started_at: Option<Timestamp>,
    /// When the child closed. An open child has none.
    pub closed_at: Option<Timestamp>,
    /// The failure, cancel or terminate reason.
    pub error: Option<String>,
    /// `true` for a detached child.
    pub detached: bool,
    /// The parent-close policy of a detached child, such as `abandon`.
    pub parent_close_policy: Option<String>,
}

/// The run of a child, read by its id.
///
/// A children page reads it for a relay row whose child no child read of
/// the page listed. The relay can create a child after the child read of
/// its file. See [`SqliteReader::child_runs_by_id`](crate::SqliteReader::child_runs_by_id).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HeldChildRun {
    /// The child's execution id.
    pub exec_id: ExecutionId,
    /// The child's workflow name.
    pub workflow_name: String,
    /// The child's state.
    pub state: String,
    /// When the child started. A row from before issue #2027 has none.
    pub started_at: Option<Timestamp>,
    /// When the child closed. An open child has none.
    pub closed_at: Option<Timestamp>,
    /// The failure, cancel or terminate reason.
    pub error: Option<String>,
    /// The parent-close policy of a detached child, such as `abandon`.
    pub parent_close_policy: Option<String>,
}

/// A child that a parent of this file placed in another file, whose start
/// the relay has not run yet.
///
/// The file of the parent holds only the relay row of the child. No file
/// holds a run of it until the relay creates the child in its target file.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PendingChildStart {
    /// The id of the child. It names the file of the child.
    pub child: ExecutionId,
    /// The parent, in this file.
    pub parent: ExecutionId,
    /// The workflow type of the child.
    pub workflow_name: String,
    /// The shard of the file that the relay creates the child in.
    pub target_shard: i32,
    /// The close policy of a detached child, such as `abandon`. An awaited
    /// child has none.
    pub parent_close_policy: Option<String>,
    /// When the parent recorded the child.
    pub recorded_at: Timestamp,
}

/// One event with its append time.
#[derive(Debug, Clone)]
pub struct TimedEvent {
    /// When the event was appended. An event from before issue #2489 has
    /// none.
    pub recorded_at: Option<Timestamp>,
    /// The event.
    pub event: WorkflowEvent,
}

/// One activity task that has not finished.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingTask {
    /// The scheduled activity id.
    pub activity_id: String,
    /// The activity name.
    pub name: String,
    /// The task queue.
    pub queue: String,
    /// `PENDING` or `RUNNING`.
    pub state: String,
    /// The attempts consumed so far, as on Postgres.
    pub attempt: i64,
    /// The attempt cap. `None` until the first claim resolves it.
    pub max_attempts: Option<i64>,
    /// The earliest time that the next attempt may run.
    pub run_at: Timestamp,
    /// When the workflow scheduled the activity.
    pub scheduled_at: Timestamp,
    /// The start-to-close budget of one attempt.
    pub start_to_close: Option<jiff::SignedDuration>,
    /// The deadline over all attempts.
    pub schedule_to_close_at: Option<Timestamp>,
    /// The activity input, as stored. With column encoding on it holds the
    /// column form, as the Postgres task row does.
    pub input: Value,
    /// The latest heartbeat payload, as stored.
    pub heartbeat_details: Option<Value>,
    /// The error of the previous attempt.
    pub last_error: Option<String>,
    /// The fence of a task that the task market holds. See
    /// [`RemoteTaskRow`].
    pub remote: Option<RemoteKey>,
}

/// One durable timer that has not fired.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingTimer {
    /// The timer id.
    pub timer_id: String,
    /// When the timer fires.
    pub fire_at: Timestamp,
}

/// The undelivered signals of one name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BufferedSignal {
    /// The signal name.
    pub name: String,
    /// The number of undelivered signals.
    pub count: i64,
    /// When the oldest one arrived.
    pub oldest_received_at: Timestamp,
}

/// The work that a run waits on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PendingWork {
    /// The open activity tasks, in schedule order.
    pub tasks: Vec<PendingTask>,
    /// The unfired timers, in arm order.
    pub timers: Vec<PendingTimer>,
    /// The undelivered signals, by name.
    pub signals: Vec<BufferedSignal>,
}

/// A time column in epoch microseconds. A value past the jiff range clamps.
fn micros(value: Option<i64>) -> Option<Timestamp> {
    value.map(autumn_harvest::time::from_microsecond_clamped)
}

/// A time column in epoch milliseconds. A value past the jiff range clamps.
fn millis(value: i64) -> Timestamp {
    autumn_harvest::time::from_millisecond_clamped(value)
}

/// The count query of [`count`].
const COUNT_SQL: &str = "SELECT state, workflow_name, count(*) FROM harvest_executions \
     WHERE substr(workflow_name, 1, 22) <> '__harvest_canary_probe' \
       AND (?1 IS NULL OR cast(workflow_name as blob) = cast(?1 as blob)) \
       AND (json_array_length(?2) = 0 \
            OR cast(state as blob) IN (SELECT cast(value as blob) FROM json_each(?2))) \
       AND (?3 IS NULL OR (typeof(started_at) = 'integer' AND started_at >= ?3)) \
       AND (?4 IS NULL OR (typeof(started_at) = 'integer' AND started_at <= ?4)) \
     GROUP BY state, workflow_name";

/// See [`SqliteReader::count_executions`](crate::SqliteReader::count_executions).
///
/// The filters compare as the listing does: by bytes, and a time bound
/// matches only an integer time. A damaged row then counts as it lists.
///
/// The count never holds a canary run, as on Postgres. The last term names
/// the literal prefix, and a test holds it equal to the core constant.
pub fn count(conn: &Connection, filter: &CountFilter) -> SqliteResult<Vec<ExecutionCount>> {
    let mut statement = conn.prepare_cached(COUNT_SQL)?;
    let rows = statement.query_map(
        params![
            filter.workflow_name,
            serde_json::to_string(&filter.states)?,
            filter.started_after.map(jiff::Timestamp::as_microsecond),
            filter.started_before.map(jiff::Timestamp::as_microsecond),
        ],
        |row| {
            Ok(ExecutionCount {
                state: row.get(0)?,
                workflow_name: row.get(1)?,
                count: row.get(2)?,
            })
        },
    )?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The statement of [`queue_task_counts`]. `?1` is the current epoch
/// millisecond. The `WHERE` clause is the predicate of the partial index
/// `idx_harvest_tasks_live_queue`, so the planner walks that index.
const QUEUE_TASK_COUNTS_SQL: &str = "SELECT queue, \
            sum(state = 'PENDING' AND run_at <= ?1), \
            sum(state = 'RUNNING' AND remote_at IS NULL), \
            sum(state = 'PENDING' AND run_at > ?1) \
     FROM harvest_tasks \
     WHERE state IN ('PENDING', 'RUNNING') \
     GROUP BY queue ORDER BY queue";

/// See [`SqliteReader::queue_task_counts`](crate::SqliteReader::queue_task_counts).
///
/// The statement is the Postgres one over `harvest_tasks`. Each count needs
/// a `PENDING` or `RUNNING` row, so the `WHERE` clause changes no count. A
/// queue with no such task has no row. A remote task counts nowhere here.
/// The caller counts it by its market row.
pub fn queue_task_counts(conn: &Connection, now: Timestamp) -> SqliteResult<Vec<QueueTaskCounts>> {
    let mut statement = conn.prepare_cached(QUEUE_TASK_COUNTS_SQL)?;
    let rows = statement.query_map(params![now.as_millisecond()], |row| {
        Ok(QueueTaskCounts {
            queue: row.get(0)?,
            backlog: row.get(1)?,
            in_flight: row.get(2)?,
            scheduled: row.get(3)?,
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The claimable tasks of each queue. A claimable task is `PENDING` and due.
/// Its close deadline has not passed. No operator hold covers it, and its
/// run is not `PAUSED`. These are the gates of the Postgres demand read.
const CLAIMABLE_PENDING_SQL: &str = concat!(
    "SELECT t.queue, count(*) FROM harvest_tasks t \
     WHERE t.state = 'PENDING' AND t.run_at <= ?1 \
     AND (t.schedule_to_close_at IS NULL OR t.schedule_to_close_at > ?1) \
     AND NOT ",
    crate::dispatch_pause::held_task_sql!("t"),
    " AND NOT EXISTS (SELECT 1 FROM harvest_executions e \
     WHERE e.exec_id = t.exec_id AND e.state = 'PAUSED') \
     GROUP BY t.queue ORDER BY t.queue"
);

/// See [`SqliteReader::claimable_pending_by_queue`](crate::SqliteReader::claimable_pending_by_queue).
///
/// A queue with no claimable task has no row.
pub fn claimable_pending_by_queue(
    conn: &Connection,
    now: Timestamp,
) -> SqliteResult<Vec<(String, i64)>> {
    let mut statement = conn.prepare_cached(CLAIMABLE_PENDING_SQL)?;
    let rows = statement.query_map(params![now.as_millisecond()], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The oldest due row of each claim group of the queues in `?2`. `?1` is
/// the current epoch millisecond, and `?2` is a JSON array of queue names.
///
/// A row counts when a process may take it now. It is a `PENDING` row of
/// this file, or a market row that waits for a claim. It is due, inside its
/// close deadline and not held, and its run is not `PAUSED`. These are the
/// gates of [`CLAIMABLE_PENDING_SQL`]. The group keys hold the concurrency
/// key and the rate limit key, so the caller checks those gates once for
/// each group.
const OLDEST_PENDING_SQL: &str = concat!(
    "SELECT t.queue, t.name, t.concurrency_key, t.concurrency_cap, t.rate_limit_key, \
            min(max(t.run_at, t.scheduled_at)) \
     FROM harvest_tasks t \
     WHERE t.queue IN (SELECT value FROM json_each(?2)) \
     AND (t.state = 'PENDING' \
          OR (t.state = 'RUNNING' AND t.remote_at IS NOT NULL \
              AND t.remote_started_at IS NULL)) \
     AND t.run_at <= ?1 \
     AND (t.schedule_to_close_at IS NULL OR t.schedule_to_close_at > ?1) \
     AND NOT ",
    crate::dispatch_pause::held_task_sql!("t"),
    " AND NOT EXISTS (SELECT 1 FROM harvest_executions e \
     WHERE e.exec_id = t.exec_id AND e.state = 'PAUSED') \
     GROUP BY t.queue, t.name, t.concurrency_key, t.concurrency_cap, t.rate_limit_key"
);

/// See [`SqliteReader::oldest_pending_ages`](crate::SqliteReader::oldest_pending_ages).
///
/// The SQL applies the gates of [`CLAIMABLE_PENDING_SQL`]. This function
/// then drops each group whose concurrency key is at its cap, and each
/// group whose bucket holds less than one token. A retried row counts from
/// its retry time. A row that the rate gate moved to its next token counts
/// from that time. The ages are seconds, at least 0.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if a query fails.
pub fn oldest_pending_ages(
    conn: &Connection,
    now: Timestamp,
    queues: &[String],
    circuit_breaker_activities: &[String],
) -> SqliteResult<Vec<(String, f64)>> {
    struct Group {
        queue: String,
        name: String,
        concurrency: Option<(String, i64)>,
        rate_limit_key: Option<String>,
        oldest: i64,
    }
    if queues.is_empty() {
        return Ok(Vec::new());
    }
    let now_ms = now.as_millisecond();
    let mut statement = conn.prepare_cached(OLDEST_PENDING_SQL)?;
    let groups = statement.query_map(params![now_ms, serde_json::to_string(queues)?], |row| {
        let key: Option<String> = row.get(2)?;
        let cap: Option<i64> = row.get(3)?;
        Ok(Group {
            queue: row.get(0)?,
            name: row.get(1)?,
            concurrency: key.zip(cap),
            rate_limit_key: row.get(4)?,
            oldest: row.get(5)?,
        })
    })?;
    let groups: Vec<Group> = groups.collect::<Result<_, _>>()?;
    let mut oldest: std::collections::BTreeMap<String, i64> = std::collections::BTreeMap::new();
    for group in groups {
        if let Some((key, cap)) = &group.concurrency
            && crate::dispatch::running_with_key(conn, key)? >= *cap
        {
            continue;
        }
        let breaker = circuit_breaker_activities.contains(&group.name);
        if let Some(key) = group.rate_limit_key.as_deref().filter(|_| !breaker)
            && crate::dispatch::stored_bucket(conn, key)?
                .is_some_and(|bucket| !bucket.has_token(now_ms))
        {
            continue;
        }
        let slot = oldest.entry(group.queue).or_insert(group.oldest);
        *slot = (*slot).min(group.oldest);
    }
    #[allow(clippy::cast_precision_loss)] // a span of milliseconds
    Ok(oldest
        .into_iter()
        .map(|(queue, at)| (queue, (now_ms.saturating_sub(at).max(0) as f64) / 1000.0))
        .collect())
}

/// The statement of the counts of [`pending_queue_demand`]. `?1` is the
/// queue filter, or NULL for each queue. The partial index
/// `idx_harvest_tasks_pending_queue` holds the `PENDING` rows by queue.
const PENDING_DEMAND_SQL: &str = "SELECT queue, count(*) FROM harvest_tasks \
     WHERE state = 'PENDING' AND (?1 IS NULL OR queue = ?1) \
     GROUP BY queue ORDER BY queue";

/// The statement of the samples of one queue of [`pending_queue_demand`].
/// The order is the due order of the Postgres read: due time, then id.
const PENDING_DEMAND_SAMPLES_SQL: &str = "SELECT task_id, exec_id FROM harvest_tasks \
     WHERE state = 'PENDING' AND queue = ?1 \
     ORDER BY run_at, task_id LIMIT ?2";

/// See [`SqliteReader::pending_queue_demand`](crate::SqliteReader::pending_queue_demand).
///
/// Each queue with a `PENDING` task has one row, in queue order. The count
/// has no claim gate, as on Postgres: a held or late task counts too.
pub fn pending_queue_demand(
    conn: &Connection,
    queue: Option<&str>,
) -> SqliteResult<Vec<QueueDemand>> {
    let mut counts = conn.prepare_cached(PENDING_DEMAND_SQL)?;
    let rows = counts.query_map(params![queue], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
    })?;
    let rows: Vec<(String, i64)> = rows.collect::<Result<_, _>>()?;
    let mut samples = conn.prepare_cached(PENDING_DEMAND_SAMPLES_SQL)?;
    let mut demand = Vec::with_capacity(rows.len());
    for (queue, pending_count) in rows {
        let ids = samples.query_map(params![queue, QUEUE_DEMAND_SAMPLE_CAP], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let ids: Vec<(String, String)> = ids.collect::<Result<_, _>>()?;
        let (sample_task_ids, sample_exec_ids) = ids.into_iter().unzip();
        demand.push(QueueDemand {
            queue,
            pending_count,
            sample_task_ids,
            sample_exec_ids,
        });
    }
    Ok(demand)
}

/// The statement of [`remote_tasks`]. `?1` is the current epoch
/// millisecond. The partial index `idx_harvest_tasks_remote_running` holds
/// the rows. The `claimable` column is the gate of [`CLAIMABLE_PENDING_SQL`].
const REMOTE_TASKS_SQL: &str = concat!(
    "SELECT t.task_id, t.attempt, t.reclaims, t.exec_id, t.name, t.queue, t.run_at, \
            (t.schedule_to_close_at IS NULL OR t.schedule_to_close_at > ?1) \
            AND NOT ",
    crate::dispatch_pause::held_task_sql!("t"),
    " AND NOT EXISTS (SELECT 1 FROM harvest_executions e \
            WHERE e.exec_id = t.exec_id AND e.state = 'PAUSED') \
     FROM harvest_tasks t WHERE t.state = 'RUNNING' AND t.remote_at IS NOT NULL \
     ORDER BY t.seq"
);

/// See [`SqliteReader::remote_tasks`](crate::SqliteReader::remote_tasks).
pub fn remote_tasks(conn: &Connection, now: Timestamp) -> SqliteResult<Vec<RemoteTaskRow>> {
    let mut statement = conn.prepare_cached(REMOTE_TASKS_SQL)?;
    let rows = statement.query_map(params![now.as_millisecond()], |row| {
        Ok(RemoteTaskRow {
            key: RemoteKey {
                task_id: row.get(0)?,
                attempt: u32::try_from(row.get::<_, i64>(1)?).unwrap_or(u32::MAX),
                reclaims: u32::try_from(row.get::<_, i64>(2)?).unwrap_or(u32::MAX),
            },
            exec_id: row.get(3)?,
            name: row.get(4)?,
            queue: row.get(5)?,
            run_at: millis(row.get(6)?),
            claimable: row.get(7)?,
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The ids of the `RUNNING` activity tasks that the driver of the file
/// runs, in id order, at most `limit`.
///
/// The worker detail route names them as `active_task_ids`, as Postgres
/// names the claimed rows of a worker. A remote task is not a task of the
/// driver. Its claimant holds it.
pub fn running_task_ids(conn: &Connection, limit: u32) -> SqliteResult<Vec<String>> {
    let mut statement = conn.prepare_cached(
        "SELECT task_id FROM harvest_tasks WHERE state = 'RUNNING' AND remote_at IS NULL \
         ORDER BY task_id LIMIT ?1",
    )?;
    let rows = statement.query_map(params![limit], |row| row.get(0))?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// A JSON array of execution ids, bound as one parameter.
fn id_array(ids: &[ExecutionId]) -> SqliteResult<String> {
    let ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
    Ok(serde_json::to_string(&ids)?)
}

/// See [`SqliteReader::children`](crate::SqliteReader::children).
pub fn children(
    conn: &Connection,
    parents: &[ExecutionId],
    limit: Option<u32>,
) -> SqliteResult<Vec<ChildRun>> {
    if parents.is_empty() {
        return Ok(Vec::new());
    }
    let mut statement = conn.prepare_cached(
        "SELECT exec_id, parent_exec_id, workflow_name, workflow_id, state, started_at, \
                closed_at, error, parent_close_policy \
         FROM harvest_executions \
         WHERE parent_exec_id IN (SELECT value FROM json_each(?1)) \
         ORDER BY started_at, rowid LIMIT ?2",
    )?;
    let limit = limit.map_or(-1, i64::from);
    let rows = statement.query_map(params![id_array(parents)?, limit], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, Option<i64>>(5)?,
            row.get::<_, Option<i64>>(6)?,
            row.get::<_, Option<String>>(7)?,
            row.get::<_, Option<String>>(8)?,
        ))
    })?;
    rows.map(|row| {
        let (exec, parent, workflow_name, workflow_id, state, started, closed, error, policy) =
            row?;
        Ok(ChildRun {
            exec_id: exec.parse().map_err(|_| SqliteError::corrupt("exec_id"))?,
            parent: parent
                .parse()
                .map_err(|_| SqliteError::corrupt("parent_exec_id"))?,
            workflow_name,
            workflow_id,
            state,
            started_at: micros(started),
            closed_at: micros(closed),
            error,
            detached: policy.is_some(),
            parent_close_policy: policy,
        })
    })
    .collect()
}

/// See [`SqliteReader::pending_child_starts`](crate::SqliteReader::pending_child_starts).
pub fn pending_child_starts(
    conn: &Connection,
    parents: &[ExecutionId],
    limit: Option<u32>,
) -> SqliteResult<Vec<PendingChildStart>> {
    if parents.is_empty() || limit == Some(0) {
        return Ok(Vec::new());
    }
    let mut statement = conn.prepare_cached(
        "SELECT child_exec_id, parent_exec_id, workflow_name, target_shard, \
                parent_close_policy, created_at \
         FROM harvest_cross_shard_children \
         WHERE status = 'PENDING_START' \
           AND parent_exec_id IN (SELECT value FROM json_each(?1)) \
         ORDER BY created_at, child_exec_id LIMIT ?2",
    )?;
    let limit = limit.map_or(-1, i64::from);
    let rows = statement.query_map(
        params![id_array(parents)?, limit],
        pending_child_start_columns,
    )?;
    rows.map(|row| pending_child_start(row?)).collect()
}

/// One window of the children that wait for their start in another file,
/// for a children page. See [`SqliteReader::pending_child_starts_page`](crate::SqliteReader::pending_child_starts_page).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PendingChildStartPage {
    /// The workflow type of each row, if the page filters by type.
    pub workflow_name: Option<String>,
    /// Each row comes before this key: an earlier record time, or the same
    /// time and a lower child id.
    pub before: Option<(Timestamp, ExecutionId)>,
    /// The most rows of the window.
    pub limit: u32,
}

/// See [`SqliteReader::pending_child_starts_page`](crate::SqliteReader::pending_child_starts_page).
pub fn pending_child_starts_page(
    conn: &Connection,
    parents: &[ExecutionId],
    page: &PendingChildStartPage,
) -> SqliteResult<Vec<PendingChildStart>> {
    if parents.is_empty() || page.limit == 0 {
        return Ok(Vec::new());
    }
    // A row keeps its record time in milliseconds. A cursor has
    // microseconds, so the read compares in microseconds.
    let mut statement = conn.prepare_cached(
        "SELECT child_exec_id, parent_exec_id, workflow_name, target_shard, \
                parent_close_policy, created_at \
         FROM harvest_cross_shard_children \
         WHERE status = 'PENDING_START' \
           AND parent_exec_id IN (SELECT value FROM json_each(?1)) \
           AND (?2 IS NULL OR workflow_name = ?2) \
           AND (?3 IS NULL OR created_at * 1000 < ?3 \
                OR (created_at * 1000 = ?3 AND child_exec_id < ?4)) \
         ORDER BY created_at DESC, child_exec_id DESC LIMIT ?5",
    )?;
    let (before_at, before_child) = page.before.map_or((None, None), |(at, child)| {
        (Some(at.as_microsecond()), Some(child.to_string()))
    });
    let rows = statement.query_map(
        params![
            id_array(parents)?,
            page.workflow_name,
            before_at,
            before_child,
            i64::from(page.limit)
        ],
        pending_child_start_columns,
    )?;
    rows.map(|row| pending_child_start(row?)).collect()
}

/// The columns of one relay row of [`PendingChildStart`].
type PendingChildStartColumns = (String, String, String, i32, Option<String>, i64);

/// Read the columns of one relay row.
fn pending_child_start_columns(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<PendingChildStartColumns> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
    ))
}

/// A [`PendingChildStart`] from the columns of its relay row.
fn pending_child_start(
    (child, parent, workflow_name, target_shard, policy, created_at): PendingChildStartColumns,
) -> SqliteResult<PendingChildStart> {
    Ok(PendingChildStart {
        child: child
            .parse()
            .map_err(|_| SqliteError::corrupt("harvest_cross_shard_children.child_exec_id"))?,
        parent: parent
            .parse()
            .map_err(|_| SqliteError::corrupt("harvest_cross_shard_children.parent_exec_id"))?,
        workflow_name,
        target_shard,
        parent_close_policy: policy,
        recorded_at: autumn_harvest::time::from_millisecond_clamped(created_at),
    })
}

/// See [`SqliteReader::parents_with_pending_child_starts`](crate::SqliteReader::parents_with_pending_child_starts).
pub fn parents_with_pending_child_starts(
    conn: &Connection,
    parents: &[ExecutionId],
) -> SqliteResult<Vec<ExecutionId>> {
    if parents.is_empty() {
        return Ok(Vec::new());
    }
    let mut statement = conn.prepare_cached(
        "SELECT DISTINCT parent_exec_id FROM harvest_cross_shard_children \
         WHERE status = 'PENDING_START' \
           AND parent_exec_id IN (SELECT value FROM json_each(?1))",
    )?;
    let rows = statement.query_map([id_array(parents)?], |row| row.get::<_, String>(0))?;
    rows.map(|row| {
        row?.parse()
            .map_err(|_| SqliteError::corrupt("harvest_cross_shard_children.parent_exec_id"))
    })
    .collect()
}

/// See [`SqliteReader::parents_with_summary_children`](crate::SqliteReader::parents_with_summary_children).
pub fn parents_with_summary_children(
    conn: &Connection,
    parents: &[ExecutionId],
) -> SqliteResult<Vec<ExecutionId>> {
    if parents.is_empty() {
        return Ok(Vec::new());
    }
    let mut statement = conn.prepare_cached(
        "SELECT DISTINCT parent_exec_id FROM harvest_execution_summaries \
         WHERE parent_exec_id IN (SELECT value FROM json_each(?1))",
    )?;
    let rows = statement.query_map([id_array(parents)?], |row| row.get::<_, String>(0))?;
    rows.map(|row| {
        row?.parse()
            .map_err(|_| SqliteError::corrupt("harvest_execution_summaries.parent_exec_id"))
    })
    .collect()
}

/// See [`SqliteReader::parents_with_children`](crate::SqliteReader::parents_with_children).
pub fn parents_with_children(
    conn: &Connection,
    parents: &[ExecutionId],
) -> SqliteResult<Vec<ExecutionId>> {
    if parents.is_empty() {
        return Ok(Vec::new());
    }
    let mut statement = conn.prepare_cached(
        "SELECT DISTINCT parent_exec_id FROM harvest_executions \
         WHERE parent_exec_id IN (SELECT value FROM json_each(?1))",
    )?;
    let rows = statement.query_map([id_array(parents)?], |row| row.get::<_, String>(0))?;
    rows.map(|row| {
        row?.parse()
            .map_err(|_| SqliteError::corrupt("parent_exec_id"))
    })
    .collect()
}

/// See [`SqliteReader::child_runs_by_id`](crate::SqliteReader::child_runs_by_id).
pub fn child_runs_by_id(
    conn: &Connection,
    exec_ids: &[ExecutionId],
) -> SqliteResult<Vec<HeldChildRun>> {
    if exec_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut statement = conn.prepare_cached(
        "SELECT exec_id, workflow_name, state, started_at, closed_at, error, \
                parent_close_policy \
         FROM harvest_executions \
         WHERE exec_id IN (SELECT value FROM json_each(?1))",
    )?;
    let rows = statement.query_map([id_array(exec_ids)?], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<i64>>(3)?,
            row.get::<_, Option<i64>>(4)?,
            row.get::<_, Option<String>>(5)?,
            row.get::<_, Option<String>>(6)?,
        ))
    })?;
    rows.map(|row| {
        let (exec, workflow_name, state, started, closed, error, policy) = row?;
        Ok(HeldChildRun {
            exec_id: exec
                .parse()
                .map_err(|_| SqliteError::corrupt("harvest_executions.exec_id"))?,
            workflow_name,
            state,
            started_at: micros(started),
            closed_at: micros(closed),
            error,
            parent_close_policy: policy,
        })
    })
    .collect()
}

/// See [`SqliteReader::existing_executions`](crate::SqliteReader::existing_executions).
pub fn existing_executions(
    conn: &Connection,
    exec_ids: &[ExecutionId],
) -> SqliteResult<Vec<ExecutionId>> {
    if exec_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut statement = conn.prepare_cached(
        "SELECT exec_id FROM harvest_executions \
         WHERE exec_id IN (SELECT value FROM json_each(?1))",
    )?;
    let rows = statement.query_map([id_array(exec_ids)?], |row| row.get::<_, String>(0))?;
    rows.map(|row| {
        row?.parse()
            .map_err(|_| SqliteError::corrupt("harvest_executions.exec_id"))
    })
    .collect()
}

/// See [`SqliteReader::timed_history`](crate::SqliteReader::timed_history).
pub fn timed_history(conn: &Connection, exec: ExecutionId) -> SqliteResult<Vec<TimedEvent>> {
    let mut statement = conn.prepare_cached(
        "SELECT event_json, recorded_at FROM harvest_events WHERE exec_id = ?1 ORDER BY seq",
    )?;
    let rows = statement.query_map([exec.to_string()], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?))
    })?;
    let events = rows
        .map(|row| {
            let (json, at) = row?;
            Ok(TimedEvent {
                recorded_at: micros(at),
                event: serde_json::from_str(&json)?,
            })
        })
        .collect::<SqliteResult<Vec<_>>>()?;
    if events.is_empty() && !crate::store::execution_exists(conn, exec)? {
        return Err(SqliteError::ExecutionNotFound(exec));
    }
    Ok(events)
}

/// See [`SqliteReader::pending_work`](crate::SqliteReader::pending_work).
pub fn pending_work(conn: &Connection, exec: ExecutionId) -> SqliteResult<PendingWork> {
    if !crate::store::execution_exists(conn, exec)? {
        return Err(SqliteError::ExecutionNotFound(exec));
    }
    let id = exec.to_string();
    Ok(PendingWork {
        tasks: pending_tasks(conn, &id)?,
        timers: pending_timers(conn, &id)?,
        signals: buffered_signals(conn, &id)?,
    })
}

/// The open activity tasks of the run `id`, in schedule order.
fn pending_tasks(conn: &Connection, id: &str) -> SqliteResult<Vec<PendingTask>> {
    let mut tasks = conn.prepare_cached(
        "SELECT activity_id, name, queue, state, attempt, max_attempts, run_at, scheduled_at, \
                start_to_close_ms, schedule_to_close_at, heartbeat_details, last_error, \
                input_json, task_id, attempt, reclaims, remote_at \
         FROM harvest_tasks WHERE exec_id = ?1 AND state IN ('PENDING', 'RUNNING') \
         ORDER BY scheduled_at, seq",
    )?;
    tasks
        .query_map([id], |row| {
            Ok((
                (
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ),
                (
                    row.get::<_, i64>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, i64>(7)?,
                ),
                (
                    row.get::<_, Option<i64>>(8)?,
                    row.get::<_, Option<i64>>(9)?,
                    row.get::<_, Option<String>>(10)?,
                    row.get::<_, Option<String>>(11)?,
                ),
                row.get::<_, String>(12)?,
                remote_key(row, 13)?,
            ))
        })?
        .map(|row| {
            let (
                (activity_id, name, queue, state),
                (attempt, max_attempts, run_at, scheduled_at),
                (start_to_close_ms, schedule_to_close_at, heartbeat, last_error),
                input,
                remote,
            ) = row?;
            Ok(PendingTask {
                activity_id,
                name,
                queue,
                state,
                attempt,
                max_attempts,
                run_at: millis(run_at),
                scheduled_at: millis(scheduled_at),
                start_to_close: start_to_close_ms.map(jiff::SignedDuration::from_millis),
                schedule_to_close_at: schedule_to_close_at.map(millis),
                input: serde_json::from_str(&input)?,
                heartbeat_details: heartbeat
                    .map(|text| serde_json::from_str(&text))
                    .transpose()?,
                last_error,
                remote,
            })
        })
        .collect()
}

/// The market fence of a task row. The columns `task_id`, `attempt`,
/// `reclaims` and `remote_at` start at `first`, in that order. `None` for a
/// task that the driver of the file runs.
pub fn remote_key(row: &rusqlite::Row<'_>, first: usize) -> rusqlite::Result<Option<RemoteKey>> {
    let remote_at: Option<i64> = row.get(first + 3)?;
    if remote_at.is_none() {
        return Ok(None);
    }
    Ok(Some(RemoteKey {
        task_id: row.get(first)?,
        attempt: u32::try_from(row.get::<_, i64>(first + 1)?).unwrap_or(u32::MAX),
        reclaims: u32::try_from(row.get::<_, i64>(first + 2)?).unwrap_or(u32::MAX),
    }))
}

/// The unfired timers of the run `id`, in arm order. The deadline of an
/// external activity is a timer row too, but the body armed no such timer.
/// So the read leaves it out.
fn pending_timers(conn: &Connection, id: &str) -> SqliteResult<Vec<PendingTimer>> {
    let mut timers = conn.prepare_cached(
        "SELECT timer_id, fire_at FROM harvest_timers \
         WHERE exec_id = ?1 AND fired = 0 \
           AND timer_id NOT GLOB '__external_deadline:*' \
         ORDER BY arm_seq",
    )?;
    timers
        .query_map([id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?
        .map(|row| {
            let (timer_id, fire_at) = row?;
            Ok(PendingTimer {
                timer_id,
                fire_at: millis(fire_at),
            })
        })
        .collect()
}

/// The undelivered signals of the run `id`, by name.
fn buffered_signals(conn: &Connection, id: &str) -> SqliteResult<Vec<BufferedSignal>> {
    let mut signals = conn.prepare_cached(
        "SELECT name, count(*), min(received_at) FROM harvest_signals \
         WHERE exec_id = ?1 AND delivered = 0 GROUP BY name ORDER BY name",
    )?;
    signals
        .query_map([id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?
        .map(|row| {
            let (name, count, oldest) = row?;
            Ok(BufferedSignal {
                name,
                count,
                oldest_received_at: millis(oldest),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;
    use rusqlite::Connection;

    use super::{
        COUNT_SQL, ExecutionId, HeldChildRun, PendingChildStart, PendingChildStartPage,
        QUEUE_TASK_COUNTS_SQL, QueueTaskCounts, REMOTE_TASKS_SQL, child_runs_by_id,
        existing_executions, parents_with_pending_child_starts, pending_child_starts,
        pending_child_starts_page, queue_task_counts, remote_tasks, running_task_ids,
    };
    use crate::schema::SCHEMA;

    /// Add one relay row of `parent` that waits for its start, recorded at
    /// `created_at`.
    fn relay_row(conn: &Connection, parent: ExecutionId, created_at: i64) -> ExecutionId {
        let child = ExecutionId::new();
        conn.execute(
            "INSERT INTO harvest_cross_shard_children (child_exec_id, parent_exec_id, \
             target_shard, workflow_name, child_spec, created_at) \
             VALUES (?1, ?2, 1, 'child', '{}', ?3)",
            rusqlite::params![child.to_string(), parent.to_string(), created_at],
        )
        .unwrap();
        child
    }

    /// A tree read passes its fetch window. The read gives the oldest rows
    /// of the window, in a stable order, and no more. The leaf probe names
    /// each parent once, however long its backlog.
    #[test]
    fn the_pending_start_read_stops_at_its_window() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let parent = ExecutionId::new();
        let other = ExecutionId::new();
        let mut backlog: Vec<ExecutionId> = (0..6).map(|n| relay_row(&conn, parent, n)).collect();
        backlog.push(relay_row(&conn, other, 100));

        let window = pending_child_starts(&conn, &[parent, other], Some(3)).unwrap();
        let read: Vec<ExecutionId> = window.iter().map(|start| start.child).collect();
        assert_eq!(read, backlog[..3], "the oldest three rows, in record order");
        assert_eq!(
            pending_child_starts(&conn, &[parent, other], Some(0)).unwrap(),
            [] as [PendingChildStart; 0]
        );
        assert_eq!(
            pending_child_starts(&conn, &[parent, other], None)
                .unwrap()
                .len(),
            7
        );

        let parents = parents_with_pending_child_starts(&conn, &[parent, other]).unwrap();
        assert_eq!(parents.len(), 2, "{parents:?}");
        assert!(parents.contains(&parent) && parents.contains(&other));
    }

    /// The child ids of one window of the children page relay read.
    fn page_ids(
        conn: &Connection,
        parent: ExecutionId,
        workflow_name: Option<&str>,
        before: Option<(i64, ExecutionId)>,
        limit: u32,
    ) -> Vec<ExecutionId> {
        let page = PendingChildStartPage {
            workflow_name: workflow_name.map(str::to_owned),
            before: before
                .map(|(millis, child)| (Timestamp::from_millisecond(millis).unwrap(), child)),
            limit,
        };
        pending_child_starts_page(conn, &[parent], &page)
            .unwrap()
            .into_iter()
            .map(|start| start.child)
            .collect()
    }

    /// A children page reads one window of relay rows, newest record first,
    /// then by child id, past its key, with its name filter. Twin of the
    /// Postgres `the_pending_start_page_read_stops_at_its_window`.
    #[test]
    fn the_pending_start_page_read_stops_at_its_window() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let parent = ExecutionId::new();
        let other = ExecutionId::new();
        let backlog: Vec<ExecutionId> = (0..4).map(|n| relay_row(&conn, parent, n)).collect();
        let mut tied = [relay_row(&conn, parent, 10), relay_row(&conn, parent, 10)];
        tied.sort_by_key(ExecutionId::as_uuid);
        relay_row(&conn, other, 100);

        let first = page_ids(&conn, parent, None, None, 3);
        assert_eq!(first, [tied[1], tied[0], backlog[3]], "newest first, by id");
        let tie = page_ids(&conn, parent, None, Some((10, tied[1])), 3);
        assert_eq!(tie, [tied[0], backlog[3], backlog[2]], "past the tied key");
        let past = page_ids(&conn, parent, None, Some((3, backlog[3])), 2);
        assert_eq!(past, [backlog[2], backlog[1]]);
        assert_eq!(page_ids(&conn, parent, Some("child"), None, 10).len(), 6);
        assert_eq!(
            page_ids(&conn, parent, Some("other"), None, 10),
            [] as [ExecutionId; 0]
        );
        assert_eq!(
            page_ids(&conn, parent, None, None, 0),
            [] as [ExecutionId; 0]
        );
    }

    /// The existence read names the runs of its ids that the file holds,
    /// each once, and the row read gives those runs. Twin of the existence
    /// read and the row read in the Postgres
    /// `the_pending_start_page_read_stops_at_its_window`.
    #[test]
    fn the_existence_read_names_the_runs_that_the_file_holds() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let held = [ExecutionId::new(), ExecutionId::new()];
        for exec in held {
            conn.execute(
                "INSERT INTO harvest_executions (exec_id, workflow_name, input_json, state) \
                 VALUES (?1, 'child', 'null', 'RUNNING')",
                [exec.to_string()],
            )
            .unwrap();
        }
        let absent = relay_row(&conn, held[0], 1);

        let mut found = existing_executions(&conn, &[held[1], absent, held[0], held[1]]).unwrap();
        found.sort_by_key(ExecutionId::as_uuid);
        let mut expected = held;
        expected.sort_by_key(ExecutionId::as_uuid);
        assert_eq!(found, expected, "only the runs that the file holds");
        assert_eq!(
            existing_executions(&conn, &[]).unwrap(),
            [] as [ExecutionId; 0]
        );

        // The row read of a children page gives the run of each held id
        // once, whatever its parent.
        let mut runs = child_runs_by_id(&conn, &[held[1], absent, held[0], held[1]]).unwrap();
        runs.sort_by_key(|run| run.exec_id.as_uuid());
        assert_eq!(
            runs.iter().map(|run| run.exec_id).collect::<Vec<_>>(),
            expected,
            "only the runs that the file holds"
        );
        assert!(
            runs.iter()
                .all(|run| run.workflow_name == "child" && run.state == "RUNNING"),
            "{runs:?}"
        );
        assert_eq!(
            child_runs_by_id(&conn, &[]).unwrap(),
            [] as [HeldChildRun; 0]
        );
    }

    /// Add one task of `queue` in `state`, due at `run_at`.
    fn task(conn: &Connection, id: &str, queue: &str, state: &str, run_at: i64) {
        conn.execute(
            "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, queue, \
             state, attempt, run_at, seq, scheduled_at) \
             VALUES (?1, 'e1', ?1, 'act', 'null', ?2, ?3, 0, ?4, \
                     (SELECT coalesce(max(seq), 0) + 1 FROM harvest_tasks), ?4)",
            rusqlite::params![id, queue, state, run_at],
        )
        .unwrap();
    }

    /// The count names the core canary prefix as a literal, so a renamed
    /// prefix fails here and not on a count that holds probe runs.
    #[test]
    fn the_count_names_the_core_canary_prefix() {
        let prefix = autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX;
        let term = format!("substr(workflow_name, 1, {}) <> '{prefix}'", prefix.len());
        assert!(COUNT_SQL.contains(&term), "{COUNT_SQL}");
        assert_eq!(crate::visibility::NOT_A_CANARY, term);
    }

    /// The counts split the live tasks of each queue as Postgres does. A
    /// `DONE` task counts nowhere, and a queue with no live task has no row.
    #[test]
    fn the_counts_split_the_live_tasks_of_each_queue() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let now = Timestamp::from_millisecond(10_000).unwrap();
        task(&conn, "a1", "a", "PENDING", 10_000);
        task(&conn, "a2", "a", "PENDING", 20_000);
        task(&conn, "a3", "a", "RUNNING", 0);
        task(&conn, "b1", "b", "RUNNING", 0);
        task(&conn, "c1", "c", "DONE", 0);
        assert_eq!(
            queue_task_counts(&conn, now).unwrap(),
            [
                QueueTaskCounts {
                    queue: "a".into(),
                    backlog: 1,
                    in_flight: 1,
                    scheduled: 1,
                },
                QueueTaskCounts {
                    queue: "b".into(),
                    backlog: 0,
                    in_flight: 1,
                    scheduled: 0,
                },
            ]
        );
    }

    /// A task that the task market holds counts nowhere in the counts of
    /// the file. Its market row says who holds it. The read of the remote
    /// tasks names it, and the worker detail does not name it as a task of
    /// the driver.
    #[test]
    fn a_remote_task_counts_only_through_its_market_row() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        crate::schema::migrate(&conn).unwrap();
        let now = Timestamp::from_millisecond(10_000).unwrap();
        task(&conn, "local", "a", "RUNNING", 0);
        task(&conn, "away", "a", "RUNNING", 0);
        conn.execute(
            "UPDATE harvest_tasks SET remote_at = 5 WHERE task_id = 'away'",
            [],
        )
        .unwrap();
        assert_eq!(
            queue_task_counts(&conn, now).unwrap(),
            [QueueTaskCounts {
                queue: "a".into(),
                backlog: 0,
                in_flight: 1,
                scheduled: 0,
            }]
        );
        let remote = remote_tasks(&conn, now).unwrap();
        assert_eq!(remote.len(), 1, "{remote:?}");
        assert_eq!(remote[0].key.task_id, "away");
        assert_eq!(remote[0].queue, "a");
        assert!(remote[0].claimable, "no hold covers it");
        conn.execute(
            "INSERT INTO harvest_queue_pauses (queue_name, reason, paused_by, paused_at) \
             VALUES ('a', 'test', 'test', 0)",
            [],
        )
        .unwrap();
        assert!(!remote_tasks(&conn, now).unwrap()[0].claimable, "held");
        assert_eq!(running_task_ids(&conn, 10).unwrap(), ["local"]);
    }

    /// The read of the remote tasks seeks their partial index.
    #[test]
    fn the_remote_read_seeks_its_partial_index() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        crate::schema::migrate(&conn).unwrap();
        let mut statement = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {REMOTE_TASKS_SQL}"))
            .unwrap();
        let plan: Vec<String> = statement
            .query_map([0], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let plan = plan.join("\n");
        assert!(plan.contains("idx_harvest_tasks_remote_running"), "{plan}");
    }

    /// The count walks the index of the live tasks. A scan of the table
    /// would read every `DONE` task that retention has not removed yet.
    #[test]
    fn the_counts_read_the_live_index_only() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let mut statement = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {QUEUE_TASK_COUNTS_SQL}"))
            .unwrap();
        let plan: Vec<String> = statement
            .query_map([0], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let plan = plan.join("\n");
        assert!(plan.contains("idx_harvest_tasks_live_queue"), "{plan}");
        assert!(!plan.contains("TEMP B-TREE"), "{plan}");
    }
}
