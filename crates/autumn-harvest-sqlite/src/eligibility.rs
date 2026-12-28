//! The file facts of the queue and task eligibility routes.
//!
//! The plugin reads one [`EligibilityFacts`] for each file. It adds the
//! worker registry and the circuit breakers of the driver, and then calls
//! the same rule as the Postgres route. So both backends answer with one
//! reason code for one fact.
//!
//! A task counts as pending when it is `PENDING`, due, and inside its close
//! deadline, as the Postgres route counts it. An operator hold does not
//! hide a task: the rule reports the hold as a reason.

use std::collections::BTreeSet;

use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, params};

use crate::error::SqliteResult;
use crate::remote_task::RemoteKey;

/// The most pending tasks that one read gives, as on Postgres.
pub const ELIGIBILITY_TASK_LIMIT: i64 = 1000;

/// One task, as the eligibility rule reads it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EligibilityTaskRow {
    /// The fence of the task. A remote task names its market row with it.
    pub key: RemoteKey,
    /// The queue of the task.
    pub queue: String,
    /// `PENDING`, `RUNNING` or a terminal state.
    pub state: String,
    /// The activity type.
    pub name: String,
    /// When the task becomes due.
    pub run_at: Timestamp,
    /// The close deadline of the task.
    pub schedule_to_close_at: Option<Timestamp>,
    /// The build of the run. Postgres copies it into the task row.
    pub required_build_id: Option<String>,
    /// The concurrency key and its cap.
    pub concurrency_cap: Option<(String, i64)>,
    /// The rate limit key.
    pub rate_limit_key: Option<String>,
    /// The `requires` string of the activity.
    pub required_capabilities: Option<String>,
    /// Whether the driver handed the task to the task market.
    pub remote: bool,
}

impl EligibilityTaskRow {
    /// Whether a claim may take the task at `now`, as the Postgres route
    /// decides it. A remote task is `RUNNING` in its file. Its market row
    /// says whether it waits.
    #[must_use]
    pub fn due(&self, now: Timestamp) -> bool {
        self.run_at <= now && self.schedule_to_close_at.is_none_or(|at| at > now)
    }
}

/// The facts of one file for one queue or one task.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EligibilityFacts {
    /// The pending tasks, highest priority first, then the oldest first.
    /// A task read gives the one task in any state.
    pub tasks: Vec<EligibilityTaskRow>,
    /// The count of the pending tasks of the queue. A task read counts 0.
    pub pending_count: i64,
    /// The due time of the oldest pending task of the queue.
    pub oldest_pending_at: Option<Timestamp>,
    /// The remote tasks of the queue that are due. The plugin keeps each
    /// task that waits in the market.
    pub remote: Vec<EligibilityTaskRow>,
    /// The fence and the due time of each due remote task of the queue,
    /// with no limit. The plugin counts the backlog from it, so the limit
    /// of `remote` changes only the assessed sample.
    pub remote_backlog: Vec<(RemoteKey, Timestamp)>,
    /// The claimed `RUNNING` count of each concurrency key of `tasks` and
    /// `remote`.
    pub running: Vec<(String, i64)>,
    /// The rate limit keys of `tasks` and `remote` that hold less than one
    /// token at the read.
    pub saturated_rate_limits: Vec<String>,
    /// The held queues of the file.
    pub paused_queues: Vec<String>,
    /// The held activity types of the file.
    pub paused_activities: Vec<String>,
    /// The compat pairs of the file: the worker build, then the run build.
    pub compat: Vec<(String, String)>,
}

/// The columns of a task row. `?1` binds the current epoch millisecond.
const TASK_COLUMNS: &str = "t.task_id, t.attempt, t.reclaims, t.queue, t.state, t.name, \
     t.run_at, t.schedule_to_close_at, e.assigned_build_id, t.concurrency_key, \
     t.concurrency_cap, t.rate_limit_key, t.required_capabilities, t.remote_at IS NOT NULL";

/// The filter of a pending task of queue `?2` at `?1`.
const PENDING_FILTER: &str = "t.queue = ?2 AND t.state = 'PENDING' AND t.run_at <= ?1 \
     AND (t.schedule_to_close_at IS NULL OR t.schedule_to_close_at > ?1)";

/// The filter of a due remote task of queue `?2` at `?1`.
const REMOTE_FILTER: &str = "t.queue = ?2 AND t.state = 'RUNNING' AND t.remote_at IS NOT NULL \
     AND t.remote_started_at IS NULL AND t.run_at <= ?1 \
     AND (t.schedule_to_close_at IS NULL OR t.schedule_to_close_at > ?1)";

/// One task row of [`TASK_COLUMNS`].
fn task_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EligibilityTaskRow> {
    let key: Option<String> = row.get(9)?;
    let cap: Option<i64> = row.get(10)?;
    Ok(EligibilityTaskRow {
        key: RemoteKey {
            task_id: row.get(0)?,
            attempt: u32::try_from(row.get::<_, i64>(1)?).unwrap_or(u32::MAX),
            reclaims: u32::try_from(row.get::<_, i64>(2)?).unwrap_or(u32::MAX),
        },
        queue: row.get(3)?,
        state: row.get(4)?,
        name: row.get(5)?,
        run_at: crate::dispatch::millis(row.get(6)?),
        schedule_to_close_at: row.get::<_, Option<i64>>(7)?.map(crate::dispatch::millis),
        required_build_id: row.get(8)?,
        concurrency_cap: key.zip(cap),
        rate_limit_key: row.get(11)?,
        required_capabilities: row.get(12)?,
        remote: row.get(13)?,
    })
}

/// The pending tasks of `queue`, at most [`ELIGIBILITY_TASK_LIMIT`].
fn pending_tasks(
    conn: &Connection,
    queue: &str,
    now: i64,
) -> SqliteResult<Vec<EligibilityTaskRow>> {
    let sql = format!(
        "SELECT {TASK_COLUMNS} FROM harvest_tasks t \
         LEFT JOIN harvest_executions e ON e.exec_id = t.exec_id \
         WHERE {PENDING_FILTER} ORDER BY t.priority DESC, t.run_at, t.seq LIMIT ?3"
    );
    let mut statement = conn.prepare_cached(&sql)?;
    let rows = statement.query_map(params![now, queue, ELIGIBILITY_TASK_LIMIT], task_row)?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The count and the oldest due time of the pending tasks of `queue`.
fn pending_summary(conn: &Connection, queue: &str, now: i64) -> SqliteResult<(i64, Option<i64>)> {
    let sql = format!("SELECT COUNT(*), MIN(t.run_at) FROM harvest_tasks t WHERE {PENDING_FILTER}");
    Ok(conn
        .prepare_cached(&sql)?
        .query_row(params![now, queue], |row| Ok((row.get(0)?, row.get(1)?)))?)
}

/// The due remote tasks of `queue`.
fn remote_tasks(conn: &Connection, queue: &str, now: i64) -> SqliteResult<Vec<EligibilityTaskRow>> {
    let sql = format!(
        "SELECT {TASK_COLUMNS} FROM harvest_tasks t \
         LEFT JOIN harvest_executions e ON e.exec_id = t.exec_id \
         WHERE {REMOTE_FILTER} ORDER BY t.priority DESC, t.run_at, t.seq LIMIT ?3"
    );
    let mut statement = conn.prepare_cached(&sql)?;
    let rows = statement.query_map(params![now, queue, ELIGIBILITY_TASK_LIMIT], task_row)?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The fence and the due time of each due remote task of `queue`.
fn remote_backlog(
    conn: &Connection,
    queue: &str,
    now: i64,
) -> SqliteResult<Vec<(RemoteKey, Timestamp)>> {
    let mut statement = conn.prepare_cached(&format!(
        "SELECT t.task_id, t.attempt, t.reclaims, t.run_at FROM harvest_tasks t WHERE {REMOTE_FILTER}"
    ))?;
    let rows = statement.query_map(params![now, queue], |row| {
        Ok((
            RemoteKey {
                task_id: row.get(0)?,
                attempt: u32::try_from(row.get::<_, i64>(1)?).unwrap_or(u32::MAX),
                reclaims: u32::try_from(row.get::<_, i64>(2)?).unwrap_or(u32::MAX),
            },
            crate::dispatch::millis(row.get(3)?),
        ))
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The task `task_id` in any state, or `None`.
fn one_task(conn: &Connection, task_id: &str) -> SqliteResult<Option<EligibilityTaskRow>> {
    let sql = format!(
        "SELECT {TASK_COLUMNS} FROM harvest_tasks t \
         LEFT JOIN harvest_executions e ON e.exec_id = t.exec_id WHERE t.task_id = ?1"
    );
    Ok(conn
        .prepare_cached(&sql)?
        .query_row(params![task_id], task_row)
        .optional()?)
}

/// Add the shared facts of `tasks` and the file to `facts`.
fn add_shared(conn: &Connection, facts: &mut EligibilityFacts, now: i64) -> SqliteResult<()> {
    let rows = facts.tasks.iter().chain(&facts.remote);
    let keys: BTreeSet<&str> = rows
        .clone()
        .filter_map(|task| task.concurrency_cap.as_ref().map(|(key, _)| key.as_str()))
        .collect();
    for key in keys {
        let running = crate::dispatch::running_with_key(conn, key)?;
        facts.running.push((key.to_owned(), running));
    }
    let buckets: BTreeSet<&str> = rows
        .filter_map(|task| task.rate_limit_key.as_deref())
        .collect();
    for key in buckets {
        let saturated =
            crate::dispatch::stored_bucket(conn, key)?.is_some_and(|bucket| !bucket.has_token(now));
        if saturated {
            facts.saturated_rate_limits.push(key.to_owned());
        }
    }
    let held = |hold| -> SqliteResult<Vec<String>> {
        Ok(crate::dispatch_pause::list(conn, hold, now)?
            .into_iter()
            .map(|(row, _)| row.name)
            .collect())
    };
    facts.paused_queues = held(crate::dispatch_pause::Hold::Queue)?;
    facts.paused_activities = held(crate::dispatch_pause::Hold::Activity)?;
    facts.compat = crate::build_routing::list_compat(conn)?
        .into_iter()
        .map(|entry| (entry.build_id, entry.compatible_with))
        .collect();
    Ok(())
}

/// See [`SqliteReader::queue_eligibility_facts`](crate::SqliteReader::queue_eligibility_facts).
pub fn queue_facts(
    conn: &Connection,
    queue: &str,
    now: Timestamp,
) -> SqliteResult<EligibilityFacts> {
    let now = now.as_millisecond();
    let (pending_count, oldest) = pending_summary(conn, queue, now)?;
    let mut facts = EligibilityFacts {
        tasks: pending_tasks(conn, queue, now)?,
        pending_count,
        oldest_pending_at: oldest.map(crate::dispatch::millis),
        remote: remote_tasks(conn, queue, now)?,
        remote_backlog: remote_backlog(conn, queue, now)?,
        ..EligibilityFacts::default()
    };
    add_shared(conn, &mut facts, now)?;
    Ok(facts)
}

/// See [`SqliteReader::task_eligibility_facts`](crate::SqliteReader::task_eligibility_facts).
pub fn task_facts(
    conn: &Connection,
    task_id: &str,
    now: Timestamp,
) -> SqliteResult<Option<EligibilityFacts>> {
    let Some(task) = one_task(conn, task_id)? else {
        return Ok(None);
    };
    let mut facts = EligibilityFacts::default();
    if task.remote && task.state == "RUNNING" {
        facts.remote.push(task);
    } else {
        facts.tasks.push(task);
    }
    add_shared(conn, &mut facts, now.as_millisecond())?;
    Ok(Some(facts))
}

impl crate::SqliteReader {
    /// The eligibility facts of `queue` in this file. See the module docs.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if a read fails.
    pub fn queue_eligibility_facts(
        &self,
        queue: &str,
        now: Timestamp,
    ) -> SqliteResult<EligibilityFacts> {
        queue_facts(&self.conn, queue, now)
    }

    /// The eligibility facts of the task `task_id`, or `None` when the file
    /// has no such task.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if a read fails.
    pub fn task_eligibility_facts(
        &self,
        task_id: &str,
        now: Timestamp,
    ) -> SqliteResult<Option<EligibilityFacts>> {
        task_facts(&self.conn, task_id, now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file with `count` due remote tasks in `default`.
    fn remote_file(count: i64) -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        for n in 0..count {
            conn.execute(
                "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, \
                 queue, state, attempt, run_at, seq, scheduled_at, remote_at) \
                 VALUES (?1, 'e', ?1, 'act', 'null', 'default', 'RUNNING', 0, ?2, ?2, 0, 1)",
                params![format!("t{n}"), n],
            )
            .unwrap();
        }
        conn
    }

    #[test]
    fn the_remote_backlog_has_every_due_task_past_the_sample_limit() {
        let count = ELIGIBILITY_TASK_LIMIT + 5;
        let conn = remote_file(count);
        let facts = queue_facts(
            &conn,
            "default",
            Timestamp::from_millisecond(count).unwrap(),
        )
        .unwrap();
        assert_eq!(
            i64::try_from(facts.remote.len()).unwrap(),
            ELIGIBILITY_TASK_LIMIT
        );
        assert_eq!(i64::try_from(facts.remote_backlog.len()).unwrap(), count);
        let oldest = facts.remote_backlog.iter().map(|(_, at)| *at).min();
        assert_eq!(oldest, Some(Timestamp::UNIX_EPOCH));
    }

    #[test]
    fn the_remote_backlog_skips_a_task_that_is_not_due() {
        let conn = remote_file(3);
        let facts = queue_facts(&conn, "default", Timestamp::from_millisecond(1).unwrap()).unwrap();
        let ids: Vec<&str> = facts
            .remote_backlog
            .iter()
            .map(|(key, _)| key.task_id.as_str())
            .collect();
        assert_eq!(ids, ["t0", "t1"]);
    }
}
