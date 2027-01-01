//! The stored rows of the batch operations.
//!
//! A batch filter names a set of runs by state, by workflow type and by
//! search attributes. Postgres matches each search attribute predicate with
//! the `jsonb` containment operator `@>`. `SQLite` has no such operator, so
//! [`json_contains`] gives the same answer in Rust. The state and type
//! filters stay in SQL.
//!
//! A batch job is a row of `harvest_batch_jobs`. The times of the row hold
//! epoch microseconds.
//!
//! A run that a batch start creates records `batch` as its start source.

use autumn_harvest::ExecutionId;
use autumn_harvest::batch::{BatchJobView, BatchTargetError};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde_json::{Number, Value};

use crate::error::{SqliteError, SqliteResult};

/// One run that a batch filter matches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    /// The run.
    pub exec: ExecutionId,
    /// Its workflow type.
    pub workflow_name: String,
    /// Its stored state.
    pub state: String,
}

/// The state part of a batch filter.
#[derive(Debug, Clone, Copy)]
pub enum States<'a> {
    /// The run state is one of these.
    Only(&'a [String]),
    /// The run state is none of these.
    Except(&'a [&'a str]),
}

/// The runs that a batch filter matches, in `exec_id` order.
///
/// The read stops after `limit` matches, when `limit` is set. A run with no
/// search attributes matches no search attribute predicate, as a NULL
/// column does on Postgres.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for an
/// unreadable row.
pub fn targets(
    conn: &Connection,
    states: States<'_>,
    workflow_name: Option<&str>,
    search_attrs: &[Value],
    limit: Option<usize>,
) -> SqliteResult<Vec<Target>> {
    let (only, except) = match states {
        States::Only(states) => (Some(serde_json::to_string(states)?), None),
        States::Except(states) => (None, Some(serde_json::to_string(states)?)),
    };
    let mut stmt = conn.prepare_cached(
        "SELECT exec_id, workflow_name, state, search_attrs FROM harvest_executions \
         WHERE (?1 IS NULL OR state IN (SELECT value FROM json_each(?1))) \
           AND (?2 IS NULL OR state NOT IN (SELECT value FROM json_each(?2))) \
           AND (?3 IS NULL OR workflow_name = ?3) \
         ORDER BY exec_id",
    )?;
    let mut rows = stmt.query(params![only, except, workflow_name])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        if limit.is_some_and(|limit| out.len() >= limit) {
            break;
        }
        let attrs: Option<String> = row.get(3)?;
        if !search_attrs.is_empty() {
            let Some(attrs) = attrs else { continue };
            let attrs: Value =
                serde_json::from_str(&attrs).map_err(|_| SqliteError::corrupt("search_attrs"))?;
            if !search_attrs
                .iter()
                .all(|predicate| json_contains(&attrs, predicate))
            {
                continue;
            }
        }
        let exec: String = row.get(0)?;
        out.push(Target {
            exec: exec.parse().map_err(|_| SqliteError::corrupt("exec_id"))?,
            workflow_name: row.get(1)?,
            state: row.get(2)?,
        });
    }
    Ok(out)
}

/// The columns that [`JobRow::read`] reads, in its order.
const JOB_COLUMNS: &str = "id, action, filter_json, signal_name, signal_payload_json, status, \
     total, completed, failed, errors_json, processed_ids_json, created_at, started_at, \
     completed_at, created_by";

/// One row of `harvest_batch_jobs`.
#[derive(Debug, Clone)]
pub struct JobRow {
    /// The job id, as UUID text.
    pub id: String,
    /// `Cancel`, `Terminate` or `Signal`.
    pub action: String,
    /// The stored filter.
    pub filter_json: String,
    /// The signal of a `Signal` job.
    pub signal_name: Option<String>,
    /// The signal payload of a `Signal` job, in its stored column form.
    pub signal_payload_json: Option<String>,
    /// `Pending`, `Running`, `Completed` or `Failed`.
    pub status: String,
    /// The targets at the first claim.
    pub total: i64,
    /// The targets that the job dispatched with success.
    pub completed: i64,
    /// The targets that failed.
    pub failed: i64,
    /// The failures, as a JSON array.
    pub errors_json: String,
    /// The dispatched runs, as a JSON array of id text.
    pub processed_ids_json: String,
    /// The submission time.
    pub created_at: i64,
    /// The first claim.
    pub started_at: Option<i64>,
    /// The end of the job.
    pub completed_at: Option<i64>,
    /// Who submitted the job.
    pub created_by: Option<String>,
}

impl JobRow {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            action: row.get(1)?,
            filter_json: row.get(2)?,
            signal_name: row.get(3)?,
            signal_payload_json: row.get(4)?,
            status: row.get(5)?,
            total: row.get(6)?,
            completed: row.get(7)?,
            failed: row.get(8)?,
            errors_json: row.get(9)?,
            processed_ids_json: row.get(10)?,
            created_at: row.get(11)?,
            started_at: row.get(12)?,
            completed_at: row.get(13)?,
            created_by: row.get(14)?,
        })
    }

    /// The row as the Postgres management view.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`] for an unreadable filter or time.
    pub fn view(self) -> SqliteResult<BatchJobView> {
        let time = |micros: i64| {
            jiff::Timestamp::from_microsecond(micros)
                .map_err(|_| SqliteError::corrupt("batch job time"))
        };
        Ok(BatchJobView {
            id: self.id,
            action: self.action,
            filter: serde_json::from_str(&self.filter_json)
                .map_err(|_| SqliteError::corrupt("filter_json"))?,
            signal_name: self.signal_name,
            status: self.status,
            total: self.total,
            completed: self.completed,
            failed: self.failed,
            started_at: self.started_at.map(time).transpose()?,
            completed_at: self.completed_at.map(time).transpose()?,
            errors: serde_json::from_str(&self.errors_json).unwrap_or_default(),
            created_at: time(self.created_at)?,
            created_by: self.created_by,
        })
    }
}

/// A job row to insert.
#[derive(Debug)]
pub struct NewJob<'a> {
    /// The job id, as UUID text.
    pub id: &'a str,
    /// The wire name of the action.
    pub action: &'a str,
    /// The filter as JSON.
    pub filter_json: &'a str,
    /// The signal of a `Signal` job.
    pub signal_name: Option<&'a str>,
    /// The signal payload as JSON.
    pub signal_payload_json: Option<&'a str>,
    /// The retry token of the caller.
    pub idempotency_key: Option<&'a str>,
    /// Who submitted the job.
    pub created_by: Option<&'a str>,
    /// The slots that have not taken the job, as a JSON array. Only the
    /// control file of a slot fleet sets it.
    pub awaiting_shards: Option<&'a str>,
    /// The submission time.
    pub now: i64,
}

/// Insert a `Pending` job. The signal payload takes the column form, as on
/// Postgres.
///
/// # Errors
///
/// Returns a persistence error.
pub fn insert_job(conn: &Connection, job: &NewJob<'_>) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO harvest_batch_jobs (id, action, filter_json, signal_name, \
           signal_payload_json, status, idempotency_key, created_by, created_at, updated_at, \
           awaiting_shards) \
         VALUES (?1, ?2, ?3, ?4, harvest_encode_column(?5), 'Pending', ?6, ?7, ?8, ?8, ?9)",
    )?
    .execute(params![
        job.id,
        job.action,
        job.filter_json,
        job.signal_name,
        job.signal_payload_json,
        job.idempotency_key,
        job.created_by,
        job.now,
        job.awaiting_shards
    ])?;
    Ok(())
}

/// The slots that have not taken the job `id`. An unknown job and a job
/// that waits for no slot give an empty list.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for an
/// unreadable list.
pub fn awaiting_shards(conn: &Connection, id: &str) -> SqliteResult<Vec<i32>> {
    let stored: Option<Option<String>> = conn
        .prepare_cached("SELECT awaiting_shards FROM harvest_batch_jobs WHERE id = ?1")?
        .query_row(params![id], |r| r.get(0))
        .optional()?;
    parse_awaiting(stored.flatten().as_deref())
}

/// Each job that waits for a slot, with the slots that it waits for.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for an
/// unreadable list.
pub fn jobs_awaiting_shards(conn: &Connection) -> SqliteResult<Vec<(String, Vec<i32>)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, awaiting_shards FROM harvest_batch_jobs WHERE awaiting_shards IS NOT NULL",
    )?;
    let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
    let mut jobs = Vec::new();
    for row in rows {
        let (id, stored) = row?;
        let shards = parse_awaiting(Some(&stored))?;
        if !shards.is_empty() {
            jobs.push((id, shards));
        }
    }
    Ok(jobs)
}

/// Remove `taken` from the slots that the job `id` waits for. The column
/// goes back to `NULL` when no slot is left. An unknown job changes
/// nothing.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for an
/// unreadable list.
pub fn take_awaiting_shards(conn: &Connection, id: &str, taken: &[i32]) -> SqliteResult<()> {
    let mut left = awaiting_shards(conn, id)?;
    let before = left.len();
    left.retain(|shard| !taken.contains(shard));
    if left.len() == before {
        return Ok(());
    }
    let stored = if left.is_empty() {
        None
    } else {
        Some(serde_json::to_string(&left)?)
    };
    conn.prepare_cached("UPDATE harvest_batch_jobs SET awaiting_shards = ?2 WHERE id = ?1")?
        .execute(params![id, stored])?;
    Ok(())
}

/// The stored list of awaited slots. `None` is an empty list.
fn parse_awaiting(stored: Option<&str>) -> SqliteResult<Vec<i32>> {
    stored.map_or_else(
        || Ok(Vec::new()),
        |text| serde_json::from_str(text).map_err(|_| SqliteError::corrupt("awaiting_shards")),
    )
}

/// The id of the job that holds `idempotency_key`, if any.
///
/// # Errors
///
/// Returns a persistence error.
pub fn job_by_key(conn: &Connection, idempotency_key: &str) -> SqliteResult<Option<String>> {
    Ok(conn
        .prepare_cached("SELECT id FROM harvest_batch_jobs WHERE idempotency_key = ?1")?
        .query_row(params![idempotency_key], |r| r.get(0))
        .optional()?)
}

/// The job `id`, if any.
///
/// # Errors
///
/// Returns a persistence error.
pub fn job(conn: &Connection, id: &str) -> SqliteResult<Option<JobRow>> {
    Ok(conn
        .prepare_cached(&format!(
            "SELECT {JOB_COLUMNS} FROM harvest_batch_jobs WHERE id = ?1"
        ))?
        .query_row(params![id], JobRow::read)
        .optional()?)
}

/// The jobs with `status` and `action`, newest first, at most `limit`.
/// A `None` filter matches each job.
///
/// # Errors
///
/// Returns a persistence error.
pub fn list_jobs(
    conn: &Connection,
    status: Option<&str>,
    action: Option<&str>,
    limit: i64,
) -> SqliteResult<Vec<JobRow>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {JOB_COLUMNS} FROM harvest_batch_jobs \
         WHERE (?1 IS NULL OR status = ?1) AND (?2 IS NULL OR action = ?2) \
         ORDER BY created_at DESC, rowid DESC LIMIT ?3"
    ))?;
    let rows = stmt.query_map(params![status, action, limit], JobRow::read)?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The `Pending` and `Running` jobs, oldest first.
///
/// # Errors
///
/// Returns a persistence error.
pub fn open_jobs(conn: &Connection) -> SqliteResult<Vec<JobRow>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {JOB_COLUMNS} FROM harvest_batch_jobs \
         WHERE status IN ('Pending', 'Running') ORDER BY created_at, rowid"
    ))?;
    let rows = stmt.query_map([], JobRow::read)?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// Claim the job `id`. A `Pending` job becomes `Running` and keeps `total`.
/// A `Running` job keeps its total.
///
/// # Errors
///
/// Returns a persistence error.
pub fn claim(conn: &Connection, id: &str, total: i64, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_batch_jobs SET status = 'Running', \
           total = CASE WHEN status = 'Pending' THEN ?2 ELSE total END, \
           started_at = COALESCE(started_at, ?3), updated_at = ?3 \
         WHERE id = ?1 AND status IN ('Pending', 'Running')",
    )?
    .execute(params![id, total, now])?;
    Ok(())
}

/// The progress of one chunk of a job.
#[derive(Debug, Default)]
pub struct Progress {
    /// The runs that the chunk dispatched with success.
    pub completed: i64,
    /// The runs that failed.
    pub failed: i64,
    /// The failures.
    pub errors: Vec<BatchTargetError>,
    /// Each run of the chunk, as id text.
    pub dispatched: Vec<String>,
}

/// Add `progress` to the job `job`: the counters, the errors and the
/// dispatched ids. One statement writes all of them.
///
/// # Errors
///
/// Returns a persistence error.
pub fn record_progress(
    conn: &Connection,
    job: &JobRow,
    progress: &Progress,
    now: i64,
) -> SqliteResult<()> {
    let mut errors: Vec<BatchTargetError> =
        serde_json::from_str(&job.errors_json).unwrap_or_default();
    errors.extend(progress.errors.iter().cloned());
    let mut ids: Vec<String> = serde_json::from_str(&job.processed_ids_json).unwrap_or_default();
    ids.extend(progress.dispatched.iter().cloned());
    conn.prepare_cached(
        "UPDATE harvest_batch_jobs SET completed = completed + ?2, failed = failed + ?3, \
           errors_json = ?4, processed_ids_json = ?5, updated_at = ?6 WHERE id = ?1",
    )?
    .execute(params![
        job.id,
        progress.completed,
        progress.failed,
        serde_json::to_string(&errors)?,
        serde_json::to_string(&ids)?,
        now
    ])?;
    Ok(())
}

/// End the job `id` `Completed`.
///
/// # Errors
///
/// Returns a persistence error.
pub fn mark_completed(conn: &Connection, id: &str, now: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_batch_jobs SET status = 'Completed', completed_at = ?2, \
           updated_at = ?2 WHERE id = ?1",
    )?
    .execute(params![id, now])?;
    Ok(())
}

/// End the job `id` `Failed` with one error that names `reason`, as on
/// Postgres.
///
/// # Errors
///
/// Returns a persistence error.
pub fn mark_failed(conn: &Connection, id: &str, reason: &str, now: i64) -> SqliteResult<()> {
    let errors = serde_json::to_string(&[BatchTargetError {
        execution_id: String::new(),
        reason: reason.to_string(),
    }])?;
    conn.prepare_cached(
        "UPDATE harvest_batch_jobs SET status = 'Failed', completed_at = ?2, \
           updated_at = ?2, errors_json = ?3 WHERE id = ?1",
    )?
    .execute(params![id, now, errors])?;
    Ok(())
}

/// Whether `doc` contains `pattern`, as the Postgres `jsonb` operator `@>`
/// decides it.
///
/// - An object contains an object when each key of the pattern is present
///   and its value contains the pattern value.
/// - An array contains an array when each pattern element is contained by
///   some element of the array.
/// - A top-level array contains a primitive that it holds as an element.
/// - Two primitives contain each other when they are equal. Numbers compare
///   by value, so `1` and `1.0` are equal.
#[must_use]
pub fn json_contains(doc: &Value, pattern: &Value) -> bool {
    match (doc, pattern) {
        (Value::Array(items), pattern) if !pattern.is_array() && !pattern.is_object() => {
            items.iter().any(|item| primitive_eq(item, pattern))
        }
        _ => contains(doc, pattern),
    }
}

/// The containment rule below the top level.
fn contains(doc: &Value, pattern: &Value) -> bool {
    match (doc, pattern) {
        (Value::Object(doc), Value::Object(pattern)) => pattern
            .iter()
            .all(|(key, value)| doc.get(key).is_some_and(|held| contains(held, value))),
        (Value::Array(doc), Value::Array(pattern)) => pattern
            .iter()
            .all(|wanted| doc.iter().any(|held| contains(held, wanted))),
        (Value::Object(_) | Value::Array(_), _) | (_, Value::Object(_) | Value::Array(_)) => false,
        (doc, pattern) => primitive_eq(doc, pattern),
    }
}

/// Equality of two JSON primitives, with numbers compared by value.
fn primitive_eq(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(left), Value::Number(right)) => number_eq(left, right),
        _ => left == right,
    }
}

/// Exact equality of two JSON numbers, as the Postgres `numeric` compare.
///
/// Two integers compare as integers, so two values past 2^53 stay
/// distinct. A float equals an integer only when it holds that exact
/// value. Two floats compare as floats.
fn number_eq(left: &Number, right: &Number) -> bool {
    match (exact_int(left), exact_int(right)) {
        (Some(left), Some(right)) => left == right,
        (Some(int), None) => right.as_f64().is_some_and(|float| float_is(float, int)),
        (None, Some(int)) => left.as_f64().is_some_and(|float| float_is(float, int)),
        (None, None) => left.as_f64() == right.as_f64(),
    }
}

/// The value of an integer number. A float gives `None`.
fn exact_int(number: &Number) -> Option<i128> {
    number
        .as_i64()
        .map(i128::from)
        .or_else(|| number.as_u64().map(i128::from))
}

/// Whether `float` holds exactly the value `int`.
///
/// The compare is exact on purpose. A finite float with no fraction and a
/// magnitude below 2^127 converts to `i128` with no loss.
#[allow(clippy::float_cmp, clippy::cast_possible_truncation)]
fn float_is(float: f64, int: i128) -> bool {
    float.is_finite()
        && float.fract() == 0.0
        && float.abs() < 2f64.powi(127)
        && float as i128 == int
}

#[cfg(test)]
mod tests {
    use super::json_contains;
    use serde_json::json;

    #[test]
    fn an_object_contains_a_subset_of_its_keys() {
        let doc = json!({ "tenant": "acme", "tier": 1, "tags": ["a", "b"] });
        assert!(json_contains(&doc, &json!({ "tenant": "acme" })));
        assert!(json_contains(&doc, &json!({ "tier": 1.0 })));
        assert!(json_contains(&doc, &json!({ "tags": ["b"] })));
        assert!(json_contains(&doc, &json!({})));
        assert!(!json_contains(&doc, &json!({ "tenant": "other" })));
        assert!(!json_contains(&doc, &json!({ "absent": null })));
        assert!(!json_contains(&doc, &json!({ "tags": "a" })));
    }

    #[test]
    fn nested_values_follow_the_postgres_rules() {
        let doc = json!({ "a": { "b": [1, { "c": 2 }] } });
        assert!(json_contains(&doc, &json!({ "a": { "b": [{ "c": 2 }] } })));
        assert!(!json_contains(&doc, &json!({ "a": { "b": [3] } })));
        assert!(!json_contains(&doc, &json!("a")));
    }

    #[test]
    fn a_top_level_array_contains_a_primitive_element() {
        assert!(json_contains(&json!(["foo", "bar"]), &json!("foo")));
        assert!(!json_contains(&json!([["foo"]]), &json!("foo")));
        assert!(json_contains(&json!(1), &json!(1.0)));
        assert!(!json_contains(&json!(1), &json!("1")));
    }

    #[test]
    fn large_integers_compare_exactly() {
        let big = 9_007_199_254_740_993_i64;
        assert!(!json_contains(
            &json!({ "id": big }),
            &json!({ "id": big - 1 })
        ));
        assert!(json_contains(&json!({ "id": big }), &json!({ "id": big })));
        assert!(!json_contains(&json!(u64::MAX), &json!(u64::MAX - 1)));
        assert!(!json_contains(&json!(-1), &json!(u64::MAX)));
        // A float equals an integer only when it holds that exact value.
        assert!(!json_contains(&json!(big), &json!(9_007_199_254_740_992.0)));
        assert!(json_contains(
            &json!(big - 1),
            &json!(9_007_199_254_740_992.0)
        ));
        assert!(!json_contains(&json!(2), &json!(2.5)));
        assert!(json_contains(&json!(0.5), &json!(0.5)));
    }
}
