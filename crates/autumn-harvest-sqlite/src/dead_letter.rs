//! The dead letters of the runs in one file, as on Postgres.
//!
//! The table has the columns of the Postgres `harvest_dead_letters`. Each
//! file holds the dead letters of its own runs, so a fleet file and the
//! control file each answer for their runs alone.
//!
//! A history cap is the one run writer here. The seal of the run writes the
//! row in the transaction that appends `WorkflowFailed`, as the Postgres
//! worker does. The run has no workflow task row on this backend. So the row
//! takes a fresh `original_task_id`, the `default` queue and one attempt.
//!
//! The completion delivery pump writes the other rows, in
//! [`crate::completion_callback`]. Such a `CALLBACK` row names its delivery
//! in `original_task_id`. A replay or a redrive of it redrives the delivery,
//! and never touches the run.
//!
//! The filters and the cause classifiers are the shared ones of
//! [`autumn_harvest::dlq_model`]. The SQL here selects rows, and the shared
//! code classifies them, so the two backends agree on each match.

use std::collections::HashMap;

use autumn_harvest::ExecutionId;
use autumn_harvest::dlq_model::{
    AggregateRow, BulkDlqFilter, DlqAggregateParams, RedriveFilter, escape_like,
};
use jiff::Timestamp;
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, OptionalExtension, Row, params, params_from_iter};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::error::{SqliteError, SqliteResult};

/// The `task_type` of a dead letter that a run writes. It is the Postgres
/// value of a workflow task.
pub const WORKFLOW_TASK_TYPE: &str = "workflow";

/// One stored dead letter.
///
/// The fields and their order are those of the Postgres `DeadLetter`, so
/// both backends serialize a row to the same JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadLetter {
    /// The id of the dead letter.
    pub id: Uuid,
    /// The id of the task that failed. A run here has no task row, so the
    /// write mints a fresh id.
    pub original_task_id: Uuid,
    /// The queue of the task. Each run here has the `default` queue.
    pub queue_name: String,
    /// `workflow` or `activity`.
    pub task_type: String,
    /// The run of the task.
    pub workflow_exec_id: Option<Uuid>,
    /// The activity of an activity task. `None` for a workflow task.
    pub activity_name: Option<String>,
    /// The input of the task in its stored form. A payload codec can wrap
    /// it in an envelope.
    pub input: Value,
    /// Why the task failed. A history cap stores its typed reason as JSON.
    pub error: String,
    /// The attempts of the task.
    pub attempts: i32,
    /// When the row was written.
    pub failed_at: Timestamp,
    /// The triage owner of the run when the row was written.
    pub owner: Option<String>,
    /// The triage severity of the run when the row was written.
    pub severity: Option<String>,
    /// The workflow type of the run. Quota accounting reads it.
    pub workflow_name: Option<String>,
    /// The resolved quota key of the run. Quota accounting reads it.
    pub quota_key: Option<String>,
}

/// The columns of [`DeadLetter`], in its field order.
const COLUMNS: &str = "id, original_task_id, queue_name, task_type, exec_id, activity_name, \
     input_json, error, attempts, failed_at, owner, severity, workflow_name, quota_key";

/// Write the dead letter of the run `exec`, with `error` at `failed_at`
/// epoch microseconds. Returns the id of the row.
///
/// The row copies the stored input, the triage tags, the type and the
/// quota key of the run. Quota accounting then never reads the run row,
/// which retention can remove first on Postgres. The row also copies the
/// queue of the run, as Postgres stores the queue of the workflow task.
///
/// # Errors
///
/// Returns [`SqliteError::ExecutionNotFound`] for an unknown run, or a
/// persistence error.
pub fn write_for_run(
    conn: &Connection,
    exec: ExecutionId,
    error: &str,
    failed_at: i64,
) -> SqliteResult<Uuid> {
    let id = Uuid::new_v4();
    let written = conn
        .prepare_cached(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
                input_json, error, attempts, failed_at, owner, severity, workflow_name, \
                quota_key) \
             SELECT ?2, ?3, queue_name, ?4, exec_id, NULL, input_json, ?5, 1, ?6, owner, \
                    severity, workflow_name, quota_key \
               FROM harvest_executions WHERE exec_id = ?1",
        )?
        .execute(params![
            exec.to_string(),
            id.to_string(),
            Uuid::new_v4().to_string(),
            WORKFLOW_TASK_TYPE,
            error,
            failed_at,
        ])?;
    if written == 0 {
        return Err(SqliteError::ExecutionNotFound(exec));
    }
    Ok(id)
}

/// Write the dead letter `entry` of the run `exec` at `failed_at` epoch
/// microseconds, with `input` as the row stores it. Returns the id of the
/// row.
///
/// The triage tags come from `entry`, as on Postgres. The type and the
/// quota key come from the run, and stay `NULL` when the run is gone.
///
/// # Errors
///
/// Returns a persistence error.
pub fn write_entry(
    conn: &Connection,
    exec: ExecutionId,
    entry: &autumn_harvest::dlq_model::NewDeadLetterEntry,
    input: &Value,
    failed_at: i64,
) -> SqliteResult<Uuid> {
    let id = Uuid::new_v4();
    conn.prepare_cached(
        "INSERT INTO harvest_dead_letters \
           (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
            input_json, error, attempts, failed_at, owner, severity, workflow_name, \
            quota_key) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, \
                 (SELECT workflow_name FROM harvest_executions WHERE exec_id = ?5), \
                 (SELECT quota_key FROM harvest_executions WHERE exec_id = ?5))",
    )?
    .execute(params![
        id.to_string(),
        entry.original_task_id.to_string(),
        entry.queue_name,
        entry.task_type,
        exec.to_string(),
        entry.activity_name,
        input.to_string(),
        entry.error,
        entry.attempts,
        failed_at,
        entry.owner,
        entry.severity,
    ])?;
    Ok(id)
}

/// Read a dead letter row in the order of [`COLUMNS`].
fn read_row(row: &Row<'_>) -> rusqlite::Result<DeadLetter> {
    let uuid = |i: usize| -> rusqlite::Result<Uuid> {
        let text: String = row.get(i)?;
        text.parse::<Uuid>().map_err(|e| corrupt(i, e))
    };
    let exec: Option<String> = row.get(4)?;
    let workflow_exec_id = exec
        .map(|text| text.parse::<ExecutionId>().map(|exec| exec.as_uuid()))
        .transpose()
        .map_err(|e| corrupt(4, e))?;
    let input: String = row.get(6)?;
    let failed_at: i64 = row.get(9)?;
    Ok(DeadLetter {
        id: uuid(0)?,
        original_task_id: uuid(1)?,
        queue_name: row.get(2)?,
        task_type: row.get(3)?,
        workflow_exec_id,
        activity_name: row.get(5)?,
        input: serde_json::from_str(&input).map_err(|e| corrupt(6, e))?,
        error: row.get(7)?,
        attempts: row.get(8)?,
        failed_at: Timestamp::from_microsecond(failed_at).map_err(|e| corrupt(9, e))?,
        owner: row.get(10)?,
        severity: row.get(11)?,
        workflow_name: row.get(12)?,
        quota_key: row.get(13)?,
    })
}

/// A conversion error for column `index`.
fn corrupt(index: usize, error: impl std::error::Error + Send + Sync + 'static) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(index, rusqlite::types::Type::Text, Box::new(error))
}

/// The dead letters, newest first, at most `limit`. `owner` keeps the rows
/// of one triage owner.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt stored value.
pub fn list(conn: &Connection, limit: i64, owner: Option<&str>) -> SqliteResult<Vec<DeadLetter>> {
    let sql = format!(
        "SELECT {COLUMNS} FROM harvest_dead_letters \
         WHERE ?2 IS NULL OR owner = ?2 \
         ORDER BY failed_at DESC, id DESC LIMIT ?1"
    );
    let rows = conn
        .prepare_cached(&sql)?
        .query_map(params![limit, owner], read_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// The dead letter `id`, if it is stored.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt stored value.
pub fn get(conn: &Connection, id: Uuid) -> SqliteResult<Option<DeadLetter>> {
    let sql = format!("SELECT {COLUMNS} FROM harvest_dead_letters WHERE id = ?1");
    Ok(conn
        .prepare_cached(&sql)?
        .query_row(params![id.to_string()], read_row)
        .optional()?)
}

/// The number of stored dead letters.
///
/// # Errors
///
/// Returns a persistence error.
pub fn count(conn: &Connection) -> SqliteResult<i64> {
    Ok(conn
        .prepare_cached("SELECT COUNT(*) FROM harvest_dead_letters")?
        .query_row([], |r| r.get(0))?)
}

/// The age in whole seconds at `now` of the newest stored dead letter,
/// rounded up as the Postgres `DLQ_NEWEST_AGE_SQL` rounds it. `None` when
/// the table is empty. A row stamped after `now` has a negative age.
///
/// # Errors
///
/// Returns a persistence error.
pub fn newest_age_secs(conn: &Connection, now: Timestamp) -> SqliteResult<Option<i64>> {
    let newest: Option<i64> = conn
        .prepare_cached("SELECT MAX(failed_at) FROM harvest_dead_letters")?
        .query_row([], |r| r.get(0))?;
    Ok(newest.map(|failed_at| {
        let micros = now.as_microsecond().saturating_sub(failed_at);
        micros.div_euclid(1_000_000) + i64::from(micros.rem_euclid(1_000_000) > 0)
    }))
}

/// Delete the dead letter `id`. Returns `true` when a row went.
///
/// # Errors
///
/// Returns a persistence error.
pub fn delete(conn: &Connection, id: Uuid) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached("DELETE FROM harvest_dead_letters WHERE id = ?1")?
        .execute(params![id.to_string()])?
        > 0)
}

/// Delete the dead letters `ids` in one statement. Returns the ids that
/// went. An id that is gone already is not in the result.
///
/// # Errors
///
/// Returns a persistence error. The statement is atomic, so no row goes.
pub fn delete_many(conn: &Connection, ids: &[Uuid]) -> SqliteResult<Vec<Uuid>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let list = serde_json::to_string(&ids.iter().map(Uuid::to_string).collect::<Vec<_>>())?;
    let deleted = conn
        .prepare_cached(
            "DELETE FROM harvest_dead_letters \
             WHERE id IN (SELECT value FROM json_each(?1)) RETURNING id",
        )?
        .query_map(params![list], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    deleted
        .iter()
        .map(|id| {
            id.parse()
                .map_err(|_| SqliteError::corrupt("dead letter id"))
        })
        .collect()
}

/// A `WHERE` clause and its arguments.
#[derive(Default)]
struct Predicate {
    terms: Vec<&'static str>,
    args: Vec<SqlValue>,
}

impl Predicate {
    fn push(&mut self, term: &'static str, arg: impl Into<SqlValue>) {
        self.terms.push(term);
        self.args.push(arg.into());
    }

    fn sql(&self) -> String {
        if self.terms.is_empty() {
            "1 = 1".to_string()
        } else {
            self.terms.join(" AND ")
        }
    }
}

/// The workflow name term. It reads the run rows, as the Postgres filter
/// does, not the copied `workflow_name` column.
const WORKFLOW_NAME_TERM: &str =
    "exec_id IN (SELECT exec_id FROM harvest_executions WHERE workflow_name = ?)";

/// The rows of one bulk call, as the Postgres bulk routes select them.
///
/// The shared filter holds most criteria. A route can also select one row
/// by id, and the rows of one task type, as the Postgres selector does.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct DeadLetterSelection {
    /// The shared bulk filter.
    pub filter: BulkDlqFilter,
    /// The one row to select, if any.
    pub dead_letter_id: Option<Uuid>,
    /// The task type of the rows, compared without case.
    pub task_type: Option<String>,
}

impl From<BulkDlqFilter> for DeadLetterSelection {
    fn from(filter: BulkDlqFilter) -> Self {
        Self {
            filter,
            ..Self::default()
        }
    }
}

/// The SQL terms of a bulk selection. The cause dimensions are not SQL
/// terms: the caller classifies each loaded error.
fn bulk_predicate(selection: &DeadLetterSelection) -> Predicate {
    let filter = &selection.filter;
    let mut p = Predicate::default();
    if let Some(id) = selection.dead_letter_id {
        p.push("id = ?", id.to_string());
    }
    if let Some(task_type) = &selection.task_type {
        p.push("lower(task_type) = lower(?)", task_type.clone());
    }
    if let Some(name) = &filter.activity_name {
        p.push("activity_name = ?", name.clone());
    }
    if let Some(name) = &filter.workflow_name {
        p.push(WORKFLOW_NAME_TERM, name.clone());
    }
    if let Some(queue) = &filter.queue_name {
        p.push("queue_name = ?", queue.clone());
    }
    if let Some(min) = filter.min_attempts {
        p.push("attempts >= ?", i64::from(min));
    }
    if let Some(after) = filter.failed_after {
        p.push("failed_at >= ?", after.as_microsecond());
    }
    if let Some(before) = filter.failed_before {
        p.push("failed_at < ?", before.as_microsecond());
    }
    p
}

/// The SQL terms of a redrive filter. `error_contains` matches without
/// case, as the Postgres `ILIKE` does. `SQLite` folds the case of ASCII
/// letters only.
fn redrive_predicate(filter: &RedriveFilter) -> SqliteResult<Predicate> {
    let mut p = Predicate::default();
    if let Some(queue) = &filter.queue {
        p.push("queue_name = ?", queue.clone());
    }
    if let Some(name) = &filter.workflow_name {
        p.push(WORKFLOW_NAME_TERM, name.clone());
    }
    if let Some(after) = filter.dead_lettered_after {
        p.push("failed_at >= ?", after.as_microsecond());
    }
    if let Some(before) = filter.dead_lettered_before {
        p.push("failed_at < ?", before.as_microsecond());
    }
    if let Some(needle) = &filter.error_contains {
        p.push(
            "error LIKE ? ESCAPE '\\'",
            format!("%{}%", escape_like(needle)),
        );
    }
    if let Some(ids) = &filter.dead_letter_ids {
        let list = serde_json::to_string(&ids.iter().map(Uuid::to_string).collect::<Vec<_>>())?;
        p.push("id IN (SELECT value FROM json_each(?))", list);
    }
    Ok(p)
}

/// The `(id, error)` of each row that matches the SQL terms of
/// `selection`, oldest first.
///
/// A bulk filter with a cause dimension classifies each error, so it reads
/// every SQL match, as on Postgres. The caller counts and clips them.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt stored id.
pub fn bulk_candidates(
    conn: &Connection,
    selection: &DeadLetterSelection,
) -> SqliteResult<Vec<(Uuid, String)>> {
    let p = bulk_predicate(selection);
    let sql = format!(
        "SELECT id, error FROM harvest_dead_letters WHERE {} ORDER BY failed_at, id",
        p.sql()
    );
    id_text_rows(conn, &sql, &p.args)
}

/// The rows that `selection` matches, newest first, at most `limit`.
///
/// The Vantage dead-letter page reads one page of rows with the filters of
/// a bulk call, as the Postgres page does. A cause dimension is not a SQL
/// term, so the page sets none.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt stored value.
pub fn list_selected(
    conn: &Connection,
    selection: &DeadLetterSelection,
    limit: i64,
) -> SqliteResult<Vec<DeadLetter>> {
    let p = bulk_predicate(selection);
    let sql = format!(
        "SELECT {COLUMNS} FROM harvest_dead_letters WHERE {} \
         ORDER BY failed_at DESC, id DESC LIMIT ?",
        p.sql()
    );
    let mut args = p.args;
    args.push(SqlValue::Integer(limit));
    let rows = conn
        .prepare(&sql)?
        .query_map(params_from_iter(args.iter()), read_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// The `(id, queue_name)` of each row that matches `filter`, oldest first.
/// A redrive reports its metric by queue.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt stored id.
pub fn redrive_candidates(
    conn: &Connection,
    filter: &RedriveFilter,
) -> SqliteResult<Vec<(Uuid, String)>> {
    let p = redrive_predicate(filter)?;
    let sql = format!(
        "SELECT id, queue_name FROM harvest_dead_letters WHERE {} ORDER BY failed_at, id",
        p.sql()
    );
    id_text_rows(conn, &sql, &p.args)
}

/// Run `sql`, which selects an id and one text column.
fn id_text_rows(
    conn: &Connection,
    sql: &str,
    args: &[SqlValue],
) -> SqliteResult<Vec<(Uuid, String)>> {
    let rows = conn
        .prepare(sql)?
        .query_map(params_from_iter(args.iter()), |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter()
        .map(|(id, text)| {
            id.parse()
                .map(|id| (id, text))
                .map_err(|_| SqliteError::corrupt("dead letter id"))
        })
        .collect()
}

/// The total row count and the rows that match the filters of `params`, in
/// the shape that the shared grouping reads.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt stored value.
pub fn aggregate_rows(
    conn: &Connection,
    params: &DlqAggregateParams,
) -> SqliteResult<(i64, Vec<AggregateRow>)> {
    let total = count(conn)?;
    let mut p = Predicate::default();
    if let Some(name) = &params.activity_name {
        p.push("activity_name = ?", name.clone());
    }
    if let Some(queue) = &params.queue_name {
        p.push("queue_name = ?", queue.clone());
    }
    if let Some(task_type) = &params.task_type {
        p.push("lower(task_type) = lower(?)", task_type.clone());
    }
    if let Some(since) = params.since {
        p.push("failed_at >= ?", since.as_microsecond());
    }
    if let Some(until) = params.until {
        p.push("failed_at < ?", until.as_microsecond());
    }
    if let Some(min) = params.min_attempts {
        p.push("attempts >= ?", i64::from(min));
    }
    if let Some(name) = &params.workflow_name {
        p.push(WORKFLOW_NAME_TERM, name.clone());
    }
    let sql = format!(
        "SELECT id, exec_id, activity_name, queue_name, task_type, failed_at, error \
         FROM harvest_dead_letters WHERE {}",
        p.sql()
    );
    let rows = conn
        .prepare(&sql)?
        .query_map(params_from_iter(p.args.iter()), |r| {
            let id: String = r.get(0)?;
            let exec: Option<String> = r.get(1)?;
            let failed_at: i64 = r.get(5)?;
            Ok((
                id.parse::<Uuid>().map_err(|e| corrupt(0, e))?,
                exec.map(|e| e.parse::<ExecutionId>().map(|e| e.as_uuid()))
                    .transpose()
                    .map_err(|e| corrupt(1, e))?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                Timestamp::from_microsecond(failed_at).map_err(|e| corrupt(5, e))?,
                r.get(6)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<AggregateRow>>>()?;
    Ok((total, rows))
}

/// The workflow type of each stored run in `execs`.
///
/// # Errors
///
/// Returns a persistence error.
pub fn workflow_names(conn: &Connection, execs: &[Uuid]) -> SqliteResult<HashMap<Uuid, String>> {
    if execs.is_empty() {
        return Ok(HashMap::new());
    }
    let list = serde_json::to_string(
        &execs
            .iter()
            .map(|id| ExecutionId::from_uuid(*id).to_string())
            .collect::<Vec<_>>(),
    )?;
    let rows = conn
        .prepare_cached(
            "SELECT exec_id, workflow_name FROM harvest_executions \
             WHERE exec_id IN (SELECT value FROM json_each(?1))",
        )?
        .query_map(params![list], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter()
        .map(|(exec, name)| {
            exec.parse::<ExecutionId>()
                .map(|exec| (exec.as_uuid(), name))
                .map_err(|_| SqliteError::corrupt("exec_id"))
        })
        .collect()
}

/// Whether the run `exec` has a dead letter.
///
/// # Errors
///
/// Returns a persistence error.
pub fn run_has_one(conn: &Connection, exec: ExecutionId) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS (SELECT 1 FROM harvest_dead_letters WHERE exec_id = ?1)")?
        .query_row(params![exec.to_string()], |row| row.get(0))?)
}

/// The columns of a run that a redrive reads.
pub struct RedriveRun {
    /// The state of the run.
    pub state: String,
    /// The stored input of the run.
    pub input: Value,
    /// The execution timeout in milliseconds, if any.
    pub execution_timeout_ms: Option<i64>,
    /// The SLA budget in milliseconds, if any.
    pub sla_ms: Option<i64>,
    /// When the run closed, in epoch microseconds.
    pub closed_at: Option<i64>,
}

/// The redrive columns of the run `exec`, if it is stored.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt stored input.
pub fn redrive_run(conn: &Connection, exec: ExecutionId) -> SqliteResult<Option<RedriveRun>> {
    let row = conn
        .prepare_cached(
            "SELECT state, harvest_decode_column(input_json), execution_timeout_ms, sla_ms, \
                    closed_at \
             FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(params![exec.to_string()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
            ))
        })
        .optional()?;
    row.map(|(state, input, execution_timeout_ms, sla_ms, closed_at)| {
        Ok(RedriveRun {
            state,
            input: serde_json::from_str(&input).map_err(|_| SqliteError::corrupt("input_json"))?,
            execution_timeout_ms,
            sla_ms,
            closed_at,
        })
    })
    .transpose()
}

/// The new windows of a reopened run, in epoch milliseconds.
pub struct ReopenWindows {
    /// The earliest drive of the run. `None` keeps the stored value.
    pub earliest_drive: Option<i64>,
    /// The new execution deadline. `None` = no deadline.
    pub deadline: Option<i64>,
    /// The new SLA deadline. `None` = no SLA.
    pub sla_deadline: Option<i64>,
}

/// Move the `FAILED` run `exec` back to `RUNNING`, as the Postgres
/// reactivation does. Returns `false` when the run is not `FAILED`.
///
/// The failure, the close time and the pause record go. The deadlines start
/// again from `windows`, and the SLA breach flag clears.
///
/// # Errors
///
/// Returns a persistence error.
pub fn reopen_failed(
    conn: &Connection,
    exec: ExecutionId,
    windows: &ReopenWindows,
) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_executions SET state = 'RUNNING', error = NULL, \
               output_json = NULL, closed_at = NULL, paused_at = NULL, pause_reason = NULL, \
               pause_actor = NULL, start_at = COALESCE(?2, start_at), deadline_at = ?3, \
               sla_deadline_at = ?4, sla_breached = 0, sla_breached_at = NULL \
             WHERE exec_id = ?1 AND state = 'FAILED'",
        )?
        .execute(params![
            exec.to_string(),
            windows.earliest_drive,
            windows.deadline,
            windows.sla_deadline,
        ])?
        > 0)
}
