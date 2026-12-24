//! Activity tasks that run on another process of a fleet.
//!
//! A Postgres worker claims only the tasks of the queues that it polls. A
//! `SQLite` runtime with a served queue list runs only those tasks inline.
//! See [`SqliteRuntime::set_served_queues`](crate::SqliteRuntime::set_served_queues).
//! Each other task goes to the task market of the fleet:
//!
//! 1. [`publish_remote_tasks`](crate::SqliteRuntime::publish_remote_tasks)
//!    takes the ready tasks of the other queues. It freezes their defaults,
//!    marks them `RUNNING` with a set `remote_at`, and returns them.
//! 2. A serving process runs the body with [`run_remote_task`](crate::run_remote_task)
//!    and posts a [`RemoteResult`].
//! 3. [`apply_remote_result`](crate::SqliteRuntime::apply_remote_result)
//!    finalizes the result in one fenced finalize, as the Postgres worker
//!    finalizes its claim.
//!
//! A [`RemoteKey`] fences each step. It holds the task, the attempt and the
//! reclaim count. A return adds one reclaim, so the result of a returned
//! claim no longer matches, and it changes nothing.
//!
//! A session task never goes to the market. Its session lives on the worker
//! of this runtime, as a Postgres session member is pinned to its worker.

use autumn_harvest::{ActivityExecId, ExecutionId};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::queue::{ClaimRow, ClaimedTask, claimed_task, read_claim_row};

/// The fence of one remote claim.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RemoteKey {
    /// The id of the task row.
    pub task_id: String,
    /// The attempts that the task consumed before this claim.
    pub attempt: u32,
    /// The reclaims of the task before this claim.
    pub reclaims: u32,
}

/// One activity task that the market hands to a serving process.
///
/// It holds what the body and its `ActivityContext` need. The serving
/// process does not read the file of the run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteTask {
    /// The id of the task row.
    pub task_id: String,
    /// The run of the task.
    pub exec_id: ExecutionId,
    /// The activity id of the task in the history of its run.
    pub activity_id: ActivityExecId,
    /// The activity name.
    pub name: String,
    /// The queue of the task.
    pub queue: String,
    /// The input of the body.
    pub input: Value,
    /// The attempts that the task consumed before this claim.
    pub attempt: u32,
    /// The reclaims of the task before this claim.
    pub reclaims: u32,
    /// The resolved retry cap.
    pub max_attempts: u32,
    /// The start-to-close budget in milliseconds, if any.
    pub start_to_close_ms: Option<i64>,
    /// The total deadline in epoch milliseconds, if any.
    pub schedule_to_close_at: Option<i64>,
    /// The start deadline in epoch milliseconds, if any. A publish from an
    /// older process has none.
    #[serde(default)]
    pub schedule_to_start_at: Option<i64>,
    /// The heartbeat timeout in milliseconds, if any.
    pub heartbeat_timeout_ms: Option<i64>,
    /// The last stored heartbeat of the task.
    pub heartbeat_details: Option<Value>,
    /// The error of the previous attempt.
    pub last_error: Option<String>,
    /// The business workflow id of the run.
    pub workflow_id: String,
    /// The workflow type of the run.
    pub workflow_type: String,
    /// The verified tenant of the run, if any.
    pub tenant: Option<String>,
    /// The stored cell of the ambient context headers of the run, as the
    /// file holds it. The serving process decodes it before the body runs.
    #[serde(default)]
    pub context_headers: Option<Value>,
    /// When the publish marked the task, in epoch milliseconds.
    pub published_at: i64,
    /// The worker builds that may run the task: the build of its run and
    /// each build that a compat pair names for it. `None` for a task that
    /// any build runs. A publish from an older process has none.
    #[serde(default)]
    pub builds: Option<Vec<String>>,
}

impl RemoteTask {
    /// The claimed task that the body of a serving process sees.
    pub(crate) fn to_claimed(&self) -> ClaimedTask {
        ClaimedTask {
            task_id: self.task_id.clone(),
            activity_id: self.activity_id,
            name: self.name.clone(),
            input: self.input.clone(),
            attempt: self.attempt,
            max_attempts: Some(self.max_attempts),
            retry_policy: None,
            start_to_close_ms: self.start_to_close_ms,
            scheduled_at: self.published_at,
            schedule_to_close_at: self.schedule_to_close_at,
            defaults_frozen: true,
            queue: self.queue.clone(),
            heartbeat_details: self.heartbeat_details.clone(),
            last_error: self.last_error.clone(),
            session_id: None,
            session_worker_id: None,
            schedule_to_start_at: self.schedule_to_start_at,
            reclaims: self.reclaims,
            start_credit_ms: 0,
            close_credit_ms: 0,
            dispatch: crate::dispatch::TaskDispatch {
                heartbeat_timeout_ms: self.heartbeat_timeout_ms,
                ..crate::dispatch::TaskDispatch::default()
            },
            held: false,
            result_writer: false,
        }
    }

    /// The fence of this claim.
    #[must_use]
    pub fn key(&self) -> RemoteKey {
        RemoteKey {
            task_id: self.task_id.clone(),
            attempt: self.attempt,
            reclaims: self.reclaims,
        }
    }
}

/// The outcome of one remote attempt.
///
/// On the market, the outcome and the heartbeat are sealed, as
/// [`remote_wire`](crate::remote_wire) describes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteResult {
    /// The id of the task row.
    pub task_id: String,
    /// The attempts that the task consumed before this claim.
    pub attempt: u32,
    /// The reclaims of the task before this claim.
    pub reclaims: u32,
    /// The worker that ran the body. Its `ActivityStarted` names it.
    pub worker_id: String,
    /// The result of the body, or its encoded failure.
    pub outcome: Result<Value, String>,
    /// The last heartbeat of the attempt, if any.
    pub heartbeat: Option<Value>,
    /// The real runtime of the body in milliseconds.
    pub elapsed_ms: u64,
    /// `true` when the attempt broke its heartbeat timeout.
    pub silent: bool,
}

impl RemoteResult {
    /// The fence of the claim that produced this result.
    #[must_use]
    pub fn key(&self) -> RemoteKey {
        RemoteKey {
            task_id: self.task_id.clone(),
            attempt: self.attempt,
            reclaims: self.reclaims,
        }
    }
}

/// One remote task that is `RUNNING`, with its publish time and its
/// deadlines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteRunning {
    /// The fence of the claim.
    pub key: RemoteKey,
    /// When the publish marked the task, in epoch milliseconds.
    pub published_at: i64,
    /// The start deadline in epoch milliseconds, if any.
    pub schedule_to_start_at: Option<i64>,
    /// The total deadline in epoch milliseconds, if any.
    pub schedule_to_close_at: Option<i64>,
}

impl RemoteRunning {
    /// Whether a deadline of the task passed at `now`. A `claimed` task
    /// started, so only its total deadline applies.
    ///
    /// The market reads it to pick the tasks that it hands to
    /// [`expire_remote_task`](crate::SqliteRuntime::expire_remote_task),
    /// which applies the timeout rule of the inline claim.
    #[must_use]
    pub const fn past_deadline(&self, now: i64, claimed: bool) -> bool {
        crate::worker::schedule_to_close_exceeded(now, self.schedule_to_close_at)
            || (!claimed
                && crate::worker::schedule_to_close_exceeded(now, self.schedule_to_start_at))
    }
}

/// The ready tasks of the unserved queues of the running runs, oldest
/// first.
///
/// `?1` is the clock, `?2` the served queue list as a JSON array and `?3`
/// the limit. `?4` is the worker build, and `?5` the last `seq` that the
/// publish read. The readiness rules are those of the inline claim. A
/// session task and a reserved session step never match.
const CANDIDATES_SQL: &str = concat!(
    "SELECT ",
    crate::queue::claim_columns_sql!(),
    ", exec_id FROM harvest_tasks \
     WHERE state = 'PENDING' AND seq > ?5 AND run_at <= ?1 \
     AND (parked = 0 OR schedule_to_start_at <= ?1 OR schedule_to_close_at <= ?1) \
     AND (schedule_to_close_at <= ?1 OR NOT ",
    crate::dispatch_pause::held_task_sql!("harvest_tasks"),
    ") AND session_id IS NULL \
     AND name NOT IN ('__harvest_session_acquire', '__harvest_session_release', \
                      '__harvest_session_drop_release') \
     AND exec_id IN (SELECT exec_id FROM harvest_executions \
                     WHERE cast(state as blob) = cast('RUNNING' as blob)) \
     AND (queue NOT IN (SELECT value FROM json_each(?2)) \
          OR exec_id IN (SELECT e.exec_id FROM harvest_executions e \
                         WHERE cast(e.state as blob) = cast('RUNNING' as blob) AND NOT ",
    crate::build_routing::eligible_build_sql!("?4", "e.assigned_build_id"),
    ")) ORDER BY seq LIMIT ?3"
);

/// The task row of a remote claim, read by its fence. The run must be
/// live. A closed or erased run takes no late result and no late
/// heartbeat. A Postgres claim of a terminated run fails its fence too.
const FENCED_SQL: &str = concat!(
    "SELECT ",
    crate::queue::claim_columns_sql!(),
    ", exec_id FROM harvest_tasks \
     WHERE task_id = ?1 AND state = 'RUNNING' AND remote_at IS NOT NULL \
     AND attempt = ?2 AND reclaims = ?3 \
     AND EXISTS (SELECT 1 FROM harvest_executions e \
                 WHERE e.exec_id = harvest_tasks.exec_id \
                 AND e.state IN ('RUNNING', 'PAUSED'))"
);

/// The error text of a remote task whose run closed while it ran.
pub(crate) const CLOSED_RUN_ERROR: &str = "the run closed while its remote attempt ran";

/// One page of candidates of a publish.
pub(crate) struct Page<'a> {
    /// The served queue list as a JSON array.
    pub served: &'a str,
    /// The worker build of this runtime.
    pub build: &'a str,
    /// The clock.
    pub now: i64,
    /// The last `seq` that the publish read. The page starts after it.
    pub after: i64,
    /// The most rows of the page.
    pub limit: usize,
}

/// Read one page of the ready tasks of the unserved queues, with their
/// runs and their `seq`. A task of a run that the worker build may not
/// run is a candidate too.
///
/// A publish reads page after page, so a task that a gate skips never
/// hides a later task. The inline claim reads after a `seq` the same way.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt row.
pub(crate) fn candidates(
    conn: &Connection,
    page: &Page<'_>,
) -> SqliteResult<Vec<(ExecutionId, i64, ClaimedTask)>> {
    let limit = i64::try_from(page.limit).unwrap_or(i64::MAX);
    let mut stmt = conn.prepare_cached(CANDIDATES_SQL)?;
    let rows = stmt
        .query_map(
            params![page.now, page.served, limit, page.build, page.after],
            read_row,
        )?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|row| {
            let (exec, seq, task) = parse_seq_row(row)?;
            Ok((exec, seq, task))
        })
        .collect()
}

/// Read the task row of the remote claim `key`, if the claim is current.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt row.
pub(crate) fn fenced(
    conn: &Connection,
    key: &RemoteKey,
) -> SqliteResult<Option<(ExecutionId, ClaimedTask)>> {
    let row = conn
        .prepare_cached(FENCED_SQL)?
        .query_row(params![key.task_id, key.attempt, key.reclaims], read_row)
        .optional()?;
    row.map(parse_row).transpose()
}

/// Read a claim row and its run id.
fn read_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<(ClaimRow, String)> {
    Ok((read_claim_row(row)?, row.get(29)?))
}

/// Parse a claim row and its run id.
fn parse_row(row: (ClaimRow, String)) -> SqliteResult<(ExecutionId, ClaimedTask)> {
    let (exec, _, task) = parse_seq_row(row)?;
    Ok((exec, task))
}

/// Parse a claim row and its run id, with its `seq`.
fn parse_seq_row((row, exec): (ClaimRow, String)) -> SqliteResult<(ExecutionId, i64, ClaimedTask)> {
    let exec = exec.parse().map_err(|_| SqliteError::corrupt("exec_id"))?;
    let (seq, task) = claimed_task(row)?;
    Ok((exec, seq, task))
}

/// Mark the task `task_id` `RUNNING` as a remote task published at `now`.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn mark_remote(conn: &Connection, task_id: &str, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_tasks SET state = 'RUNNING', rate_deferred = 0, remote_at = ?2 \
         WHERE task_id = ?1",
    )?
    .execute(params![task_id, now])?;
    Ok(())
}

/// The remote tasks of live runs that are `RUNNING`, with their publish
/// times. A task of a closed run is not listed, so the market sync deletes
/// its row.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn running(conn: &Connection) -> SqliteResult<Vec<RemoteRunning>> {
    let mut stmt = conn.prepare_cached(
        "SELECT task_id, attempt, reclaims, remote_at, schedule_to_start_at, \
         schedule_to_close_at FROM harvest_tasks \
         WHERE state = 'RUNNING' AND remote_at IS NOT NULL \
         AND EXISTS (SELECT 1 FROM harvest_executions e \
                     WHERE e.exec_id = harvest_tasks.exec_id \
                     AND e.state IN ('RUNNING', 'PAUSED')) \
         ORDER BY seq",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, i64>(3)?,
            row.get::<_, Option<i64>>(4)?,
            row.get::<_, Option<i64>>(5)?,
        ))
    })?;
    let mut running = Vec::new();
    for row in rows {
        let (task_id, attempt, reclaims, published_at, start_at, close_at) = row?;
        running.push(RemoteRunning {
            key: RemoteKey {
                task_id,
                attempt: u32::try_from(attempt).map_err(|_| SqliteError::corrupt("attempt"))?,
                reclaims: u32::try_from(reclaims).map_err(|_| SqliteError::corrupt("reclaims"))?,
            },
            published_at,
            schedule_to_start_at: start_at,
            schedule_to_close_at: close_at,
        });
    }
    Ok(running)
}

/// Whether `exec_id` has a remote task that is `RUNNING`.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn has_running(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM harvest_tasks \
             WHERE exec_id = ?1 AND state = 'RUNNING' AND remote_at IS NOT NULL)",
        )?
        .query_row(params![exec_id.to_string()], |row| row.get(0))?)
}

/// Fail each remote task of `exec_id` that is `RUNNING`, inside the
/// transaction of a close. Returns the count of tasks that it failed.
///
/// Each close of a run calls it, as each Postgres close calls
/// `fail_open_tasks_for_execution`. The task leaves the market, so the
/// next sync deletes its row. The checkpoint goes too, so no late write
/// restores a payload.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn close_running(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_tasks SET state = 'FAILED', last_error = ?2, \
             heartbeat_details = NULL, remote_at = NULL \
             WHERE exec_id = ?1 AND state = 'RUNNING' AND remote_at IS NOT NULL",
        )?
        .execute(params![exec_id.to_string(), CLOSED_RUN_ERROR])?)
}

/// Put the remote task of `key` back to `PENDING` with one more reclaim.
/// Returns `false` when the claim is no longer current, or the run is no
/// longer live.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn give_back(conn: &Connection, key: &RemoteKey) -> SqliteResult<bool> {
    let changed = conn
        .prepare_cached(
            "UPDATE harvest_tasks SET state = 'PENDING', reclaims = reclaims + 1, \
             remote_at = NULL \
             WHERE task_id = ?1 AND state = 'RUNNING' AND remote_at IS NOT NULL \
             AND attempt = ?2 AND reclaims = ?3 \
             AND EXISTS (SELECT 1 FROM harvest_executions e \
                         WHERE e.exec_id = harvest_tasks.exec_id \
                         AND e.state IN ('RUNNING', 'PAUSED'))",
        )?
        .execute(params![key.task_id, key.attempt, key.reclaims])?;
    Ok(changed > 0)
}

/// Write the activity dead letter of the task `task_id`, with `error` at
/// `failed_at` epoch microseconds. The row copies the triage tags, the type
/// and the quota key of the run, as a run dead letter does.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn dead_letter(
    conn: &Connection,
    task_id: &str,
    error: &str,
    failed_at: i64,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO harvest_dead_letters \
           (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
            input_json, error, attempts, failed_at, owner, severity, workflow_name, \
            quota_key) \
         SELECT ?2, t.task_id, t.queue, 'activity', t.exec_id, t.name, t.input_json, ?3, \
                t.attempt + 1, ?4, e.owner, e.severity, e.workflow_name, e.quota_key \
           FROM harvest_tasks t JOIN harvest_executions e ON e.exec_id = t.exec_id \
          WHERE t.task_id = ?1",
    )?
    .execute(params![
        task_id,
        uuid::Uuid::new_v4().to_string(),
        error,
        failed_at
    ])?;
    Ok(())
}

/// The business id, the type, the tenant and the stored context header cell
/// of a run.
pub(crate) type RunFacts = (String, String, Option<String>, Option<Value>);

/// The run facts that a remote task carries: the business id, the type,
/// the tenant and the context header cell as stored.
///
/// The cell stays in its column form, and the task carries it so. The
/// publish checks that it decodes for each task, so a cell that does not
/// decode fails only the attempt of its own task.
///
/// # Errors
///
/// Returns [`SqliteError::ExecutionNotFound`] for an unknown run, or a
/// persistence error.
pub(crate) fn run_facts(conn: &Connection, exec_id: ExecutionId) -> SqliteResult<RunFacts> {
    let (workflow_id, workflow_type, tenant): (String, String, Option<String>) = conn
        .prepare_cached(
            "SELECT workflow_id, workflow_name, tenant FROM harvest_executions \
             WHERE exec_id = ?1",
        )?
        .query_row(params![exec_id.to_string()], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()?
        .ok_or(SqliteError::ExecutionNotFound(exec_id))?;
    let headers = crate::store::stored_context_headers(conn, exec_id)?;
    Ok((workflow_id, workflow_type, tenant, headers))
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    /// The query plan of `sql` with `params`, one step per line.
    fn plan_of(conn: &Connection, sql: &str, params: impl rusqlite::Params) -> String {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let steps: Vec<String> = stmt
            .query_map(params, |row| row.get(3))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        steps.join(" | ")
    }

    /// A fresh file with the full schema.
    fn open() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        crate::schema::migrate(&conn).unwrap();
        conn
    }

    /// The publish seeks the pending tasks of each running run, and the
    /// in-flight read seeks the partial index. Neither scans the task table.
    #[test]
    fn the_market_reads_seek_their_indexes() {
        let conn = open();
        let plan = plan_of(
            &conn,
            super::CANDIDATES_SQL,
            rusqlite::params![0, r#"["default"]"#, 8, "v1", -1],
        );
        assert!(
            plan.contains("USING INDEX idx_harvest_tasks_exec_state_seq (exec_id=? AND state=?"),
            "expected a seek on the run and the state: {plan}"
        );
        assert!(
            !plan.contains("SCAN harvest_tasks"),
            "expected no scan: {plan}"
        );
        let plan = plan_of(
            &conn,
            "SELECT task_id, attempt, reclaims, remote_at FROM harvest_tasks \
             WHERE state = 'RUNNING' AND remote_at IS NOT NULL ORDER BY seq",
            [],
        );
        assert!(
            plan.contains("idx_harvest_tasks_remote_running"),
            "expected the partial index: {plan}"
        );
    }

    /// The served filter and the publish name the reserved session steps
    /// by literal. They must match the core constants.
    #[test]
    fn the_reserved_names_match_the_core() {
        for name in [
            autumn_harvest::context::SESSION_ACQUIRE_ACTIVITY_NAME,
            autumn_harvest::context::SESSION_RELEASE_ACTIVITY_NAME,
            autumn_harvest::context::SESSION_DROP_RELEASE_ACTIVITY_NAME,
        ] {
            assert!(
                super::CANDIDATES_SQL.contains(&format!("'{name}'")),
                "{name}"
            );
            assert!(
                crate::queue::served_task_sql!().contains(&format!("'{name}'")),
                "{name}"
            );
        }
    }
}
