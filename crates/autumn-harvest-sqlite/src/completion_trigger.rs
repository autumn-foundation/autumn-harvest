//! The completion triggers of this file and their fires rows.
//!
//! A trigger starts a run of its target type when a run of its source type
//! ends in one of its states. This module only stores, reads and records.
//! The fire plan of each trigger is `autumn_harvest::completion_trigger`,
//! so both backends decide a trigger the same way. The runtime runs the
//! plan in the terminal transaction of the source.
//!
//! The JSON columns keep the Postgres JSON. The `_us` columns hold epoch
//! microseconds. A static row comes from code. [`sync_static`] replaces the
//! static rows at each open, as the Postgres runner does at boot.

use autumn_harvest::completion_trigger::{CompletionTrigger, CompletionTriggerView};
use autumn_harvest::types::ExecutionId;
use rusqlite::{Connection, OptionalExtension as _, Row, params};
use serde_json::Value;
use uuid::Uuid;

use crate::error::{SqliteError, SqliteResult};

/// The fires row of one `(source run, trigger)` pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerFire {
    /// `None` for a fire. Another value names a resolved skip.
    pub outcome: Option<String>,
    /// The shard of the target at fire time.
    pub target_shard: Option<i32>,
    /// The target type at fire time.
    pub target_workflow_name: Option<String>,
    /// The time of the fire in epoch microseconds.
    pub fired_at_us: i64,
}

/// The columns of a trigger row, in the order of [`read_view`].
const VIEW_COLUMNS: &str = "id, source_workflow_name, terminal_states, target_workflow_name, \
     input_mapping, queue_name, is_static, created_at_us, updated_at_us, condition \
     FROM harvest_completion_triggers";

/// Read one trigger row.
fn read_view(row: &Row<'_>) -> rusqlite::Result<(String, CompletionTriggerView)> {
    let id: String = row.get(0)?;
    let json = |index: usize| -> rusqlite::Result<Value> {
        let text: String = row.get(index)?;
        Ok(serde_json::from_str(&text).unwrap_or(Value::Null))
    };
    let condition: Option<String> = row.get(9)?;
    let view = CompletionTriggerView {
        id: Uuid::nil(),
        source_workflow_name: row.get(1)?,
        terminal_states: json(2)?,
        target_workflow_name: row.get(3)?,
        input_mapping: json(4)?,
        queue_name: row.get(5)?,
        is_static: row.get::<_, i64>(6)? == 1,
        created_at: micros(row.get(7)?),
        updated_at: micros(row.get(8)?),
        // A stored guard that is not JSON reads as an invalid guard. The
        // fire plan then fails closed, as on Postgres.
        condition: condition.map(|text| serde_json::from_str(&text).unwrap_or(Value::String(text))),
    };
    Ok((id, view))
}

fn micros(us: i64) -> jiff::Timestamp {
    jiff::Timestamp::from_microsecond(us).unwrap_or(jiff::Timestamp::UNIX_EPOCH)
}

/// Collect the rows of a trigger query, with their ids parsed.
fn collect(
    rows: impl Iterator<Item = rusqlite::Result<(String, CompletionTriggerView)>>,
) -> SqliteResult<Vec<CompletionTriggerView>> {
    rows.map(|row| {
        let (id, mut view) = row?;
        view.id = id.parse().map_err(|_| SqliteError::corrupt("trigger id"))?;
        Ok(view)
    })
    .collect()
}

/// The triggers of this file, the oldest first.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for a stored
/// id that is not a UUID.
pub fn list(conn: &Connection) -> SqliteResult<Vec<CompletionTriggerView>> {
    let mut stmt =
        conn.prepare_cached(&format!("SELECT {VIEW_COLUMNS} ORDER BY created_at_us, id"))?;
    collect(stmt.query_map([], read_view)?)
}

/// The triggers whose source type is `source_workflow_name`.
///
/// # Errors
///
/// As [`list`].
pub fn load_by_source(
    conn: &Connection,
    source_workflow_name: &str,
) -> SqliteResult<Vec<CompletionTriggerView>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {VIEW_COLUMNS} WHERE source_workflow_name = ?1 ORDER BY created_at_us, id"
    ))?;
    collect(stmt.query_map([source_workflow_name], read_view)?)
}

/// The stored JSON columns of `trigger`.
fn columns(trigger: &CompletionTrigger) -> SqliteResult<(String, String, Option<String>)> {
    Ok((
        serde_json::to_string(&trigger.terminal_states)?,
        serde_json::to_string(&trigger.input_mapping)?,
        trigger
            .condition
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?,
    ))
}

/// Insert or update `trigger` at `now_us`.
///
/// A new row is static only when `is_static` is true. An update keeps the
/// creation time. It sets the static flag only when `is_static` is true, so
/// a route update of a code trigger keeps it static, as on Postgres.
fn write(
    conn: &Connection,
    trigger: &CompletionTrigger,
    is_static: bool,
    now_us: i64,
) -> SqliteResult<()> {
    let (states, mapping, condition) = columns(trigger)?;
    conn.prepare_cached(
        "INSERT INTO harvest_completion_triggers (id, source_workflow_name, terminal_states, \
           target_workflow_name, input_mapping, queue_name, is_static, created_at_us, \
           updated_at_us, condition) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8, ?9) \
         ON CONFLICT (id) DO UPDATE SET source_workflow_name = excluded.source_workflow_name, \
           terminal_states = excluded.terminal_states, \
           target_workflow_name = excluded.target_workflow_name, \
           input_mapping = excluded.input_mapping, queue_name = excluded.queue_name, \
           is_static = MAX(is_static, excluded.is_static), \
           updated_at_us = excluded.updated_at_us, condition = excluded.condition",
    )?
    .execute(params![
        trigger.id.to_string(),
        trigger.source_workflow_name,
        states,
        trigger.target_workflow_name,
        mapping,
        trigger.queue_name,
        i64::from(is_static),
        now_us,
        condition,
    ])?;
    Ok(())
}

/// Insert or update `trigger` at `now_us`. A new row is not static. An
/// update keeps the static flag of the row.
///
/// # Errors
///
/// Returns a persistence error.
pub fn upsert(conn: &Connection, trigger: &CompletionTrigger, now_us: i64) -> SqliteResult<()> {
    write(conn, trigger, false, now_us)
}

/// Make `triggers` the static rows of this file, in one transaction.
///
/// It deletes each static row that `triggers` no longer holds. It then
/// writes each trigger as a static row. A row that a route stored stays.
/// A failure rolls the whole sync back, as on Postgres.
///
/// # Errors
///
/// Returns a persistence error.
pub fn sync_static(
    conn: &mut Connection,
    triggers: &[CompletionTrigger],
    now_us: i64,
) -> SqliteResult<()> {
    let tx = conn.transaction()?;
    let keep: Vec<String> = triggers.iter().map(|t| t.id.to_string()).collect();
    let keep = serde_json::to_string(&keep)?;
    tx.prepare_cached(
        "DELETE FROM harvest_completion_triggers WHERE is_static = 1 \
           AND id NOT IN (SELECT value FROM json_each(?1))",
    )?
    .execute([keep])?;
    for trigger in triggers {
        write(&tx, trigger, true, now_us)?;
    }
    tx.commit()?;
    Ok(())
}

/// Insert the fires row of the pair `(source, trigger)` at `now_us`.
///
/// `outcome` is `None` for a fire. `target` holds the target shard and
/// type, or `None` for a skip that picks no target. Returns `false` when
/// the pair already has a row, so the caller counts a dedupe.
///
/// # Errors
///
/// Returns a persistence error.
pub fn insert_fire(
    conn: &Connection,
    source: ExecutionId,
    trigger: Uuid,
    outcome: Option<&str>,
    target: Option<(i32, &str)>,
    now_us: i64,
) -> SqliteResult<bool> {
    let inserted = conn
        .prepare_cached(
            "INSERT OR IGNORE INTO harvest_completion_trigger_fires (source_exec_id, \
               trigger_id, fired_at_us, outcome, target_shard, target_workflow_name) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )?
        .execute(params![
            source.to_string(),
            trigger.to_string(),
            now_us,
            outcome,
            target.map(|(shard, _)| shard),
            target.map(|(_, name)| name),
        ])?;
    Ok(inserted > 0)
}

/// Set the outcome of the fires row of the pair `(source, trigger)`.
///
/// # Errors
///
/// Returns a persistence error.
pub fn set_fire_outcome(
    conn: &Connection,
    source: ExecutionId,
    trigger: Uuid,
    outcome: &str,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_completion_trigger_fires SET outcome = ?3 \
         WHERE source_exec_id = ?1 AND trigger_id = ?2",
    )?
    .execute(params![source.to_string(), trigger.to_string(), outcome])?;
    Ok(())
}

/// The fires row of the pair `(source, trigger)`, if the pair resolved.
///
/// # Errors
///
/// Returns a persistence error.
pub fn load_fire(
    conn: &Connection,
    source: ExecutionId,
    trigger: Uuid,
) -> SqliteResult<Option<TriggerFire>> {
    Ok(conn
        .prepare_cached(
            "SELECT outcome, target_shard, target_workflow_name, fired_at_us \
             FROM harvest_completion_trigger_fires \
             WHERE source_exec_id = ?1 AND trigger_id = ?2",
        )?
        .query_row(params![source.to_string(), trigger.to_string()], |row| {
            Ok(TriggerFire {
                outcome: row.get(0)?,
                target_shard: row.get(1)?,
                target_workflow_name: row.get(2)?,
                fired_at_us: row.get(3)?,
            })
        })
        .optional()?)
}

/// The facts of a closed run that its triggers read.
#[derive(Debug, Clone)]
pub(crate) struct SourceRun {
    /// The workflow type.
    pub(crate) workflow_name: String,
    /// The business workflow id.
    pub(crate) workflow_id: String,
    /// The row state.
    pub(crate) state: String,
    /// The error or the cancel reason, if any.
    pub(crate) error: Option<String>,
    /// The output as stored. Only an event is encoded, so it is plaintext.
    pub(crate) output: Option<Value>,
    /// The verified tenant. A target run takes it.
    pub(crate) tenant: Option<String>,
    /// How the run started. A fork reads its effects mode from history.
    pub(crate) start_source: Option<String>,
}

/// The [`SourceRun`] of `exec`, or `None` for an unknown run.
///
/// # Errors
///
/// Returns a persistence error, or a JSON error for a stored output that
/// is not JSON.
pub(crate) fn load_source(conn: &Connection, exec: ExecutionId) -> SqliteResult<Option<SourceRun>> {
    let row = conn
        .prepare_cached(
            "SELECT workflow_name, workflow_id, state, error, output_json, tenant, start_source \
             FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row([exec.to_string()], |row| {
            Ok((
                SourceRun {
                    workflow_name: row.get(0)?,
                    workflow_id: row.get(1)?,
                    state: row.get(2)?,
                    error: row.get(3)?,
                    output: None,
                    tenant: row.get(5)?,
                    start_source: row.get(6)?,
                },
                row.get::<_, Option<String>>(4)?,
            ))
        })
        .optional()?;
    let Some((mut run, output)) = row else {
        return Ok(None);
    };
    run.output = output.map(|text| serde_json::from_str(&text)).transpose()?;
    Ok(Some(run))
}
