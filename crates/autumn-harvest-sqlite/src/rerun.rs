//! The stored rows of an operator rerun.
//!
//! [`SqliteRuntime::rerun`](crate::SqliteRuntime::rerun) reads these rows in
//! one transaction of the single writer. The new run is a fresh start, so no
//! statement here writes a row.

use autumn_harvest::ExecutionId;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Map, Value};

use crate::error::{SqliteError, SqliteResult};

/// The columns of a rerun source that the gates and the clone read.
#[derive(Debug)]
pub struct RerunSource {
    /// The stored state, such as `COMPLETED`.
    pub state: String,
    /// The workflow type.
    pub workflow_name: String,
    /// The business workflow id.
    pub workflow_id: String,
    /// The stored input.
    pub input: Value,
    /// The start memo, if any.
    pub memo: Option<Value>,
    /// The search attributes. A value that is not an object reads as none.
    pub search_attrs: Option<Map<String, Value>>,
    /// The schedule that started the source, if any.
    pub schedule_name: Option<String>,
    /// The schedule slot in epoch microseconds, if any.
    pub scheduled_for: Option<i64>,
    /// The per-run completion-callback targets as stored JSON text. A
    /// rerun checks them again, then copies them.
    pub completion_callbacks: Option<String>,
    /// The ambient context headers. A rerun copies them.
    pub context_headers: Option<std::collections::HashMap<String, String>>,
}

/// The [`RerunSource`] of `exec`, or `None` for an unknown id.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for an
/// unreadable input, memo or header cell. A rerun then fails loudly, as on
/// Postgres, and never drops the headers.
pub fn source_row(conn: &Connection, exec: ExecutionId) -> SqliteResult<Option<RerunSource>> {
    let row = conn
        .prepare_cached(
            "SELECT state, workflow_name, workflow_id, harvest_decode_column(input_json), \
               harvest_decode_column(memo), search_attrs, schedule_name, scheduled_for, \
               completion_callbacks, harvest_decode_column(context_headers) \
             FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(params![exec.to_string()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, Option<i64>>(7)?,
                r.get::<_, Option<String>>(8)?,
                r.get::<_, Option<String>>(9)?,
            ))
        })
        .optional()?;
    let Some((
        state,
        workflow_name,
        workflow_id,
        input,
        memo,
        attrs,
        schedule_name,
        slot,
        callbacks,
        headers,
    )) = row
    else {
        return Ok(None);
    };
    let memo = memo
        .map(|memo| serde_json::from_str(&memo).map_err(|_| SqliteError::corrupt("memo")))
        .transpose()?;
    let search_attrs = attrs
        .and_then(|attrs| serde_json::from_str::<Value>(&attrs).ok())
        .and_then(|attrs| match attrs {
            Value::Object(map) => Some(map),
            _ => None,
        });
    Ok(Some(RerunSource {
        state,
        workflow_name,
        workflow_id,
        input: serde_json::from_str(&input).map_err(|_| SqliteError::corrupt("input_json"))?,
        memo,
        search_attrs,
        schedule_name,
        scheduled_for: slot,
        completion_callbacks: callbacks,
        context_headers: crate::store::parse_context_headers(headers.as_deref())?,
    }))
}

/// Whether a run names `exec` as the failed run that it retries.
///
/// # Errors
///
/// Returns a persistence error.
pub fn has_retry_successor(conn: &Connection, exec: ExecutionId) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM harvest_executions WHERE retry_of_exec_id = ?1)",
        )?
        .query_row(params![exec.to_string()], |r| r.get(0))?)
}
