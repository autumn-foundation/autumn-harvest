//! The summary tier of retention, as on Postgres.
//!
//! A purge with a summary policy demotes each removed run into a row of
//! `harvest_execution_summaries`. The demote runs in the transaction of the
//! delete, so a run never goes without its summary. A summary GC removes the
//! rows past the summary age. `GET /workflows/summaries` lists the rows.
//!
//! The row copies the run row. On this backend the run row holds plain
//! values, so a captured result is plain too. The Postgres row holds the
//! encoded column of its run.

use std::collections::BTreeMap;
use std::time::Duration;

use autumn_harvest::retention::{SummaryPolicy, SummaryQuery, cap_error_text, cap_result_payload};
use jiff::Timestamp;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, Row, TransactionBehavior, params};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::visibility::{MAX_FILTER_TERMS, Param, bind, search_attr_term};

/// The rows that one GC transaction removes by default. The fire GC of the
/// summary tier takes the same bound. A caller can pass another size, as
/// the Postgres `RetentionConfig::batch_size` does.
pub const GC_BATCH: i64 = 256;

/// One row of `harvest_execution_summaries`: a run that a purge removed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SummaryRow {
    /// The id of the removed run.
    pub exec_id: String,
    /// The workflow type.
    pub workflow_name: String,
    /// The business workflow id.
    pub workflow_id: String,
    /// The terminal state.
    pub state: String,
    /// The start time of the run.
    pub started_at: Timestamp,
    /// The close time of the run.
    pub completed_at: Timestamp,
    /// The run time in milliseconds.
    pub duration_ms: Option<i64>,
    /// The search attributes of the run.
    pub search_attrs: Option<Value>,
    /// The captured result, or a typed marker.
    pub result: Option<Value>,
    /// The captured error text.
    pub error: Option<String>,
    /// The parent run of a child.
    pub parent_exec_id: Option<String>,
    /// The time of the purge that wrote the row.
    pub summarized_at: Timestamp,
}

/// The run rows of a batch, for the demote. `?1` is a JSON array of ids.
///
/// A row written before the start time existed has no `started_at`. Its
/// close time stands in, so the duration is zero.
const RUN_ROWS: &str = "\
    SELECT exec_id, workflow_name, workflow_id, state, \
           COALESCE(started_at, closed_at), closed_at, search_attrs, output_json, error, \
           parent_exec_id \
      FROM harvest_executions \
     WHERE exec_id IN (SELECT value FROM json_each(?1))";

/// One summary row. A repeat of the same run changes nothing, as the
/// Postgres `ON CONFLICT DO NOTHING` does.
const INSERT_SUMMARY: &str = "\
    INSERT OR IGNORE INTO harvest_execution_summaries \
        (exec_id, workflow_name, workflow_id, state, started_at, completed_at, duration_ms, \
         search_attrs, result, error, parent_exec_id, summarized_at) \
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)";

/// The child links of each summarized run of a batch. `?1` is a JSON array
/// of run ids, and `?2` and `?3` are the child start event types.
///
/// The history names each started child. The purge removes the history, so
/// the summary keeps the ids. The erasure takes only the children in
/// another file. A repeat writes no second row.
const INSERT_CHILD_LINKS: &str = "\
    INSERT OR IGNORE INTO harvest_summary_child_links (parent_exec_id, child_exec_id) \
    SELECT e.exec_id, json_extract(e.event_json, '$.data.child_id') \
      FROM harvest_events e \
     WHERE e.exec_id IN (SELECT value FROM json_each(?1)) \
       AND json_extract(e.event_json, '$.type') IN (?2, ?3) \
       AND json_extract(e.event_json, '$.data.child_id') IS NOT NULL \
       AND EXISTS (SELECT 1 FROM harvest_execution_summaries s WHERE s.exec_id = e.exec_id)";

/// Demote each run of `ids` into a summary row under `policy`. Returns the
/// rows written.
///
/// `ids` is a JSON array of run ids. The caller deletes the runs in the same
/// transaction, after this call. The payload is captured only when the
/// policy asks for it, and each captured value obeys the byte cap of the
/// policy. Each summary keeps the children that the history of its run
/// started, as the Postgres purge does.
pub fn demote(
    tx: &Connection,
    ids: &str,
    policy: &SummaryPolicy,
    now_micros: i64,
) -> SqliteResult<u64> {
    let mut runs = tx.prepare_cached(RUN_ROWS)?;
    let mut insert = tx.prepare_cached(INSERT_SUMMARY)?;
    let mut rows = runs.query([ids])?;
    let mut written = 0;
    while let Some(row) = rows.next()? {
        let started: i64 = row.get(4)?;
        let completed: i64 = row.get(5)?;
        // A close before the start comes from clock skew. The duration is
        // never negative.
        let duration_ms = (completed.saturating_sub(started) / 1000).max(0);
        let error: Option<String> = row.get(8)?;
        let (result, error) = if policy.capture_payload() {
            let output = json_text(row.get_ref(7)?);
            let result = cap_result_payload(output, policy.max_payload_bytes())
                .map(|value| value.to_string());
            (
                result,
                cap_error_text(error.as_deref(), policy.max_payload_bytes()),
            )
        } else {
            (None, None)
        };
        written += insert.execute(params![
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            started,
            completed,
            duration_ms,
            row.get::<_, Option<String>>(6)?,
            result,
            error,
            row.get::<_, Option<String>>(9)?,
            now_micros,
        ])?;
    }
    let [started, detached] = autumn_harvest::erase::CHILD_START_EVENT_TYPES;
    tx.prepare_cached(INSERT_CHILD_LINKS)?
        .execute(params![ids, started, detached])?;
    Ok(written as u64)
}

/// The JSON value of a text cell. A cell that is not JSON text reads as no
/// value, so a damaged cell is never captured.
fn json_text(cell: ValueRef<'_>) -> Option<Value> {
    match cell {
        ValueRef::Text(text) => serde_json::from_slice(text).ok(),
        _ => None,
    }
}

/// The names of the summaries that a GC would remove.
const EXPIRED_NAMES: &str = "\
    SELECT workflow_name, count(*) FROM harvest_execution_summaries \
     WHERE completed_at < ?1 GROUP BY workflow_name";

/// One batch of the summary GC, oldest first.
const DELETE_EXPIRED: &str = "\
    DELETE FROM harvest_execution_summaries \
     WHERE exec_id IN (SELECT exec_id FROM harvest_execution_summaries \
                        WHERE completed_at < ?1 \
                        ORDER BY completed_at, exec_id LIMIT ?2) \
    RETURNING workflow_name";

/// The summary horizon: `age` before `now_micros`, in epoch microseconds.
///
/// `None` for an age past the range of a timestamp. Then the GC removes
/// nothing, as on Postgres, because a zero cutoff would remove every row.
pub fn cutoff(now_micros: i64, age: Duration) -> Option<i64> {
    i64::try_from(age.as_micros())
        .ok()
        .and_then(|window| now_micros.checked_sub(window))
}

/// Remove the summaries that completed more than `age` before `now_micros`,
/// as the Postgres `purge_expired_summaries` does. Returns the rows by
/// workflow type.
///
/// The age counts from the close of the run, not from the demote. Each
/// batch is one short transaction. A dry run counts the rows and removes
/// none. An age past the range of a timestamp removes nothing, as on
/// Postgres, because a zero cutoff would remove every row.
pub fn purge_expired(
    conn: &mut Connection,
    now_micros: i64,
    age: Duration,
    dry_run: bool,
    batch: i64,
) -> SqliteResult<BTreeMap<String, u64>> {
    let batch = batch.max(1);
    let mut counts = BTreeMap::new();
    let Some(cutoff) = cutoff(now_micros, age) else {
        return Ok(counts);
    };
    if dry_run {
        let mut names = conn.prepare_cached(EXPIRED_NAMES)?;
        let rows = names.query_map([cutoff], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;
        for row in rows {
            let (name, count) = row?;
            counts.insert(name, count.unsigned_abs());
        }
        return Ok(counts);
    }
    loop {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let names: Vec<String> = tx
            .prepare_cached(DELETE_EXPIRED)?
            .query_map(params![cutoff, batch], |row| row.get(0))?
            .collect::<Result<_, _>>()?;
        tx.commit()?;
        let removed = names.len();
        for name in names {
            *counts.entry(name).or_default() += 1;
        }
        if i64::try_from(removed).unwrap_or(i64::MAX) < batch {
            return Ok(counts);
        }
    }
}

/// The columns of a listed summary, in [`summary_row`] order.
const LIST_COLUMNS: &str = "exec_id, workflow_name, workflow_id, state, started_at, \
    completed_at, duration_ms, search_attrs, result, error, parent_exec_id, summarized_at";

/// See [`SqliteReader::list_summaries`](crate::SqliteReader::list_summaries).
///
/// The order is `(completed_at, exec_id)`, newest first unless `query`
/// asks for the ascending order. The keyset cursor compares the same pair.
/// The text form of a run id sorts as its bytes do, so the tie-break order
/// is the Postgres one.
pub fn list(conn: &Connection, query: &SummaryQuery, limit: u32) -> SqliteResult<Vec<SummaryRow>> {
    // A reader can open a file that no runtime of this version opened yet.
    // That file has no summary table, so it has no summary.
    let present = conn
        .prepare_cached(
            "SELECT 1 FROM sqlite_master \
             WHERE type = 'table' AND name = 'harvest_execution_summaries'",
        )?
        .exists([])?;
    if !present {
        return Ok(Vec::new());
    }
    if query.states.len() > MAX_FILTER_TERMS || query.search_attrs.len() > MAX_FILTER_TERMS {
        return Err(SqliteError::InvalidFilter(format!(
            "a filter holds at most {MAX_FILTER_TERMS} states and \
             {MAX_FILTER_TERMS} search attributes"
        )));
    }
    let mut params: Vec<Param> = Vec::new();
    let mut terms: Vec<String> = Vec::new();
    if let Some((at, id)) = &query.cursor {
        let at = bind(&mut params, Param::Integer(at.as_microsecond()));
        let id = bind(&mut params, Param::Text(id.to_string()));
        let op = if query.ascending { ">" } else { "<" };
        terms.push(format!("(completed_at, exec_id) {op} ({at}, {id})"));
    }
    if !query.states.is_empty() {
        let states = bind(
            &mut params,
            Param::Text(serde_json::to_string(&query.states)?),
        );
        terms.push(format!("state IN (SELECT value FROM json_each({states}))"));
    }
    if let Some(name) = &query.workflow_name {
        let p = bind(&mut params, Param::Text(name.clone()));
        terms.push(format!("workflow_name = {p}"));
    }
    if let Some(id) = &query.workflow_id {
        let p = bind(&mut params, Param::Text(id.clone()));
        terms.push(format!("workflow_id = {p}"));
    }
    if let Some(after) = query.completed_after {
        let p = bind(&mut params, Param::Integer(after.as_microsecond()));
        terms.push(format!("completed_at >= {p}"));
    }
    if let Some(before) = query.completed_before {
        let p = bind(&mut params, Param::Integer(before.as_microsecond()));
        terms.push(format!("completed_at <= {p}"));
    }
    for attrs in &query.search_attrs {
        // Each pair of the object must match, as JSONB containment of a
        // flat object does.
        let Value::Object(pairs) = attrs else {
            return Err(SqliteError::InvalidSearchAttribute(
                "a summary filter is a JSON object".to_owned(),
            ));
        };
        for (key, value) in pairs {
            terms.push(search_attr_term(&mut params, "search_attrs", key, value)?);
        }
    }
    let filter = if terms.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", terms.join(" AND "))
    };
    let order = if query.ascending { "ASC" } else { "DESC" };
    let limit = bind(&mut params, Param::Integer(i64::from(limit)));
    let sql = format!(
        "SELECT {LIST_COLUMNS} FROM harvest_execution_summaries {filter} \
         ORDER BY completed_at {order}, exec_id {order} LIMIT {limit}"
    );
    let mut statement = conn.prepare_cached(&sql)?;
    let rows = statement.query_and_then(rusqlite::params_from_iter(params.iter()), summary_row)?;
    rows.collect()
}

/// Read one listed row, in [`LIST_COLUMNS`] order.
fn summary_row(row: &Row<'_>) -> SqliteResult<SummaryRow> {
    let at = |index: usize| -> SqliteResult<Timestamp> {
        let micros: i64 = row.get(index)?;
        Timestamp::from_microsecond(micros).map_err(|error| {
            SqliteError::Corrupt(format!("summary time {micros} is out of range: {error}"))
        })
    };
    Ok(SummaryRow {
        exec_id: row.get(0)?,
        workflow_name: row.get(1)?,
        workflow_id: row.get(2)?,
        state: row.get(3)?,
        started_at: at(4)?,
        completed_at: at(5)?,
        duration_ms: row.get(6)?,
        search_attrs: json_text(row.get_ref(7)?),
        result: json_text(row.get_ref(8)?),
        error: row.get(9)?,
        parent_exec_id: row.get(10)?,
        summarized_at: at(11)?,
    })
}
