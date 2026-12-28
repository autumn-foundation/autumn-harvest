//! The completion triggers of this file and their fires rows.
//!
//! A trigger starts a run of its target type when a run of its source type
//! ends in one of its states. This module only stores, reads, records and
//! deletes expired fires.
//! The fire plan of each trigger is `autumn_harvest::completion_trigger`,
//! so both backends decide a trigger the same way. The runtime runs the
//! plan in the terminal transaction of the source.
//!
//! The JSON columns keep the Postgres JSON. The `_us` columns hold epoch
//! microseconds. A static row comes from code. [`sync_static`] replaces the
//! static rows at each open, as the Postgres runner does at boot.

use autumn_harvest::completion_trigger::{CompletionTrigger, CompletionTriggerView};
use autumn_harvest::types::ExecutionId;
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, OptionalExtension as _, Row, TransactionBehavior, params};
use serde_json::Value;
use uuid::Uuid;

use crate::error::{SqliteError, SqliteResult};
use crate::remote_decision::FrozenRun;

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

/// The trigger `id`, if this file holds it.
///
/// # Errors
///
/// As [`list`].
pub fn load(conn: &Connection, id: Uuid) -> SqliteResult<Option<CompletionTriggerView>> {
    let mut stmt = conn.prepare_cached(&format!("SELECT {VIEW_COLUMNS} WHERE id = ?1"))?;
    let rows = collect(stmt.query_map([id.to_string()], read_view)?)?;
    Ok(rows.into_iter().next())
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
/// creation time. It sets the static flag only when `is_static` is true.
/// [`upsert`] never reaches a static row, because it refuses its id first.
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

/// Insert or update `trigger` for a route at `now_us`, and return the
/// stored row.
///
/// A new row is not static. An update replaces each column but the
/// creation time, as on Postgres. A static row belongs to the builder, and
/// the next sync overwrites or deletes a route change. So the write refuses
/// its id and changes nothing. One transaction holds the check, the write
/// and the read.
///
/// # Errors
///
/// Returns [`SqliteError::StaticCompletionTrigger`] for the id of a static
/// row, or a persistence error.
pub fn upsert(
    conn: &mut Connection,
    trigger: &CompletionTrigger,
    now_us: i64,
) -> SqliteResult<CompletionTriggerView> {
    replace(conn, trigger, now_us).map(|(stored, _)| stored)
}

/// As [`upsert`], and also return the row that the write replaced.
///
/// A fan-out over many files keeps the replaced row of each file. A later
/// file that fails then gets each earlier file back with [`restore`], as
/// the Postgres route restores each shard.
///
/// # Errors
///
/// As [`upsert`].
pub fn replace(
    conn: &mut Connection,
    trigger: &CompletionTrigger,
    now_us: i64,
) -> SqliteResult<(CompletionTriggerView, Option<CompletionTriggerView>)> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let prior = load(&tx, trigger.id)?;
    if prior.as_ref().is_some_and(|row| row.is_static) {
        return Err(SqliteError::StaticCompletionTrigger(trigger.id));
    }
    write(&tx, trigger, false, now_us)?;
    let stored = load(&tx, trigger.id)?.ok_or_else(|| SqliteError::corrupt("trigger row"))?;
    tx.commit()?;
    Ok((stored, prior))
}

/// The write of a whole stored row. Each column comes from the row, the
/// times and the static flag included.
const PUT_ROW: &str = "INSERT INTO harvest_completion_triggers (id, source_workflow_name, \
       terminal_states, target_workflow_name, input_mapping, queue_name, is_static, \
       created_at_us, updated_at_us, condition) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10) \
     ON CONFLICT (id) DO UPDATE SET source_workflow_name = excluded.source_workflow_name, \
       terminal_states = excluded.terminal_states, \
       target_workflow_name = excluded.target_workflow_name, \
       input_mapping = excluded.input_mapping, queue_name = excluded.queue_name, \
       is_static = excluded.is_static, created_at_us = excluded.created_at_us, \
       updated_at_us = excluded.updated_at_us, condition = excluded.condition";

/// As [`PUT_ROW`], but an update reaches only a route row that is older
/// than the new row. A static row and a newer row stay.
const PUT_NEWER_ROW: &str = "INSERT INTO harvest_completion_triggers (id, source_workflow_name, \
       terminal_states, target_workflow_name, input_mapping, queue_name, is_static, \
       created_at_us, updated_at_us, condition) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10) \
     ON CONFLICT (id) DO UPDATE SET source_workflow_name = excluded.source_workflow_name, \
       terminal_states = excluded.terminal_states, \
       target_workflow_name = excluded.target_workflow_name, \
       input_mapping = excluded.input_mapping, queue_name = excluded.queue_name, \
       is_static = excluded.is_static, created_at_us = excluded.created_at_us, \
       updated_at_us = excluded.updated_at_us, condition = excluded.condition \
     WHERE harvest_completion_triggers.is_static = 0 \
       AND harvest_completion_triggers.updated_at_us < excluded.updated_at_us";

/// Write the stored row `view` with the statement `sql`, either
/// [`PUT_ROW`] or [`PUT_NEWER_ROW`]. Returns whether a row changed.
fn put_row(conn: &Connection, sql: &str, view: &CompletionTriggerView) -> SqliteResult<bool> {
    let condition = view
        .condition
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let changed = conn.prepare_cached(sql)?.execute(params![
        view.id.to_string(),
        view.source_workflow_name,
        serde_json::to_string(&view.terminal_states)?,
        view.target_workflow_name,
        serde_json::to_string(&view.input_mapping)?,
        view.queue_name,
        i64::from(view.is_static),
        view.created_at.as_microsecond(),
        view.updated_at.as_microsecond(),
        condition,
    ])?;
    Ok(changed > 0)
}

/// Put back the trigger `id` as `prior` held it, after a fan-out that
/// failed on a later file. `None` deletes the route row that the fan-out
/// added. A static row stays.
///
/// # Errors
///
/// Returns a persistence error.
pub fn restore(
    conn: &Connection,
    id: Uuid,
    prior: Option<&CompletionTriggerView>,
) -> SqliteResult<()> {
    if let Some(row) = prior {
        return put_row(conn, PUT_ROW, row).map(drop);
    }
    conn.prepare_cached("DELETE FROM harvest_completion_triggers WHERE id = ?1 AND is_static = 0")?
        .execute([id.to_string()])?;
    Ok(())
}

/// Copy the route triggers `rows` of another file into this file, in one
/// transaction, and return how many rows changed.
///
/// A slot file or a tenant file calls it at its open with the rows of the
/// control file. So a file that a create did not reach still holds each
/// route trigger, as each Postgres shard holds it. A row that this file
/// lacks is added. A route row with an older `updated_at_us` takes the
/// newer row. A static row and a newer row stay. A static row of `rows` is
/// skipped, because each open syncs the static rows from code.
///
/// # Errors
///
/// Returns a persistence error. The seed then changed nothing.
pub fn seed(conn: &mut Connection, rows: &[CompletionTriggerView]) -> SqliteResult<usize> {
    let tx = conn.transaction()?;
    let mut changed = 0;
    for row in rows.iter().filter(|row| !row.is_static) {
        changed += usize::from(put_row(&tx, PUT_NEWER_ROW, row)?);
    }
    tx.commit()?;
    Ok(changed)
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

/// Delete the fires row of the pair `(source, trigger)`. The pair is then
/// unresolved again, as a fire plan that skips leaves it.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn delete_fire(
    conn: &Connection,
    source: ExecutionId,
    trigger: Uuid,
) -> SqliteResult<()> {
    conn.prepare_cached(DELETE_FIRE)?
        .execute(params![source.to_string(), trigger.to_string()])?;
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

/// One batch of the fire GC: the expired fires after the keyset cursor
/// `(?2, ?3, ?4)`, oldest first.
///
/// The keep rules are the Postgres ones. A fire with an outbox row stays,
/// because the relay has not delivered it. A fire whose source run has a
/// row stays, because it stops a second fire of that run.
///
/// The cursor moves past each kept fire of an older batch. The index seeks
/// on `fired_at_us` only, so a batch reads again the kept fires that share
/// the last `fired_at_us` of the batch before.
/// The query names the age index, so the planner never sorts the table.
const EXPIRED_FIRES: &str = "\
    SELECT f.fired_at_us, f.source_exec_id, f.trigger_id \
      FROM harvest_completion_trigger_fires f \
    INDEXED BY idx_harvest_completion_trigger_fires_fired_at \
     WHERE f.fired_at_us < ?1 \
       AND (f.fired_at_us, f.source_exec_id, f.trigger_id) > (?2, ?3, ?4) \
       AND NOT EXISTS ( \
           SELECT 1 FROM harvest_completion_trigger_outbox o \
            WHERE o.source_exec_id = f.source_exec_id AND o.trigger_id = f.trigger_id) \
       AND NOT EXISTS ( \
           SELECT 1 FROM harvest_executions e WHERE e.exec_id = f.source_exec_id) \
     ORDER BY f.fired_at_us, f.source_exec_id, f.trigger_id \
     LIMIT ?5";

/// Delete one fire row by its key.
const DELETE_FIRE: &str = "\
    DELETE FROM harvest_completion_trigger_fires WHERE source_exec_id = ?1 AND trigger_id = ?2";

/// Delete each fire row older than `cutoff_us` that no rule keeps, as the
/// Postgres `purge_expired_trigger_fires` does. Returns the rows deleted.
///
/// The summary GC calls it with the cutoff of the summary age. `backup
/// verify` proves a fire by the summary of its target, so a fire expires
/// with that summary. The keep rules are on [`EXPIRED_FIRES`].
///
/// Each batch of at most `batch` rows is one short write transaction. A
/// `batch` under one counts as one. The read and the delete of a batch are
/// in one transaction, so no fire gains an outbox row between them.
///
/// # Errors
///
/// Returns a persistence error.
pub fn purge_expired_fires(conn: &mut Connection, cutoff_us: i64, batch: i64) -> SqliteResult<u64> {
    let batch = batch.max(1);
    let mut cursor = (
        i64::MIN,
        SqlValue::Text(String::new()),
        SqlValue::Text(String::new()),
    );
    let mut total = 0;
    loop {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let rows: Vec<(i64, SqlValue, SqlValue)> = tx
            .prepare_cached(EXPIRED_FIRES)?
            .query_map(
                params![cutoff_us, cursor.0, cursor.1, cursor.2, batch],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?
            .collect::<Result<_, _>>()?;
        let mut delete = tx.prepare_cached(DELETE_FIRE)?;
        for (_, source, trigger) in &rows {
            total += delete.execute(params![source, trigger])? as u64;
        }
        drop(delete);
        tx.commit()?;
        // A short or empty batch ends the GC, as on Postgres.
        if i64::try_from(rows.len()).unwrap_or(i64::MAX) < batch {
            return Ok(total);
        }
        if let Some(last) = rows.into_iter().last() {
            cursor = last;
        }
    }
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
    /// The per-run completion-callback targets as stored JSON text.
    pub(crate) completion_callbacks: Option<String>,
    /// The close time in epoch microseconds. `None` while the run is open.
    pub(crate) closed_at_us: Option<i64>,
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
            "SELECT workflow_name, workflow_id, state, error, harvest_decode_column(output_json), \
             tenant, start_source, completion_callbacks, closed_at \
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
                    completion_callbacks: row.get(7)?,
                    closed_at_us: row.get(8)?,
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

/// One target start that waits in the outbox, as on Postgres.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OutboxRow {
    /// The row id.
    pub(crate) id: String,
    /// The source run of the fire.
    pub(crate) source_exec_id: ExecutionId,
    /// The trigger of the fire.
    pub(crate) trigger_id: Uuid,
    /// The target type.
    pub(crate) target_workflow_name: String,
    /// The workflow id of the target run.
    pub(crate) target_workflow_id: String,
    /// The column form of the target input.
    pub(crate) target_input: Value,
    /// The input cap of the fire. Zero means no cap.
    pub(crate) max_workflow_input_bytes: u64,
    /// The tenant of the source run. The target run gets it.
    pub(crate) tenant: Option<String>,
    /// The queue of the trigger. `None` makes the relay resolve the queue
    /// of the target, as the Postgres relay does.
    pub(crate) queue_name: Option<String>,
    /// The target type that a remote verdict froze. `None` makes the relay
    /// read the registry of this process.
    pub(crate) frozen: Option<FrozenRun>,
    /// Whether the start waits until this process registers the target
    /// type. The fire had no frozen type and no registration of the type.
    pub(crate) awaits_type: bool,
    /// When the fire wrote the row, in epoch microseconds.
    pub(crate) created_at_us: i64,
}

/// The values of a new outbox row.
pub(crate) struct NewOutboxRow<'a> {
    /// The source run of the fire.
    pub(crate) source: ExecutionId,
    /// The trigger of the fire.
    pub(crate) trigger: Uuid,
    /// The shard of the target.
    pub(crate) target_shard: i32,
    /// The target type.
    pub(crate) target_workflow_name: &'a str,
    /// The workflow id of the target run.
    pub(crate) target_workflow_id: &'a str,
    /// The column form of the target input.
    pub(crate) target_input: &'a Value,
    /// The concurrency key of the target input, if its type has one.
    pub(crate) concurrency_key: Option<&'a str>,
    /// The concurrency limit of the target type, if it has one.
    pub(crate) concurrency_limit: Option<u32>,
    /// The JSON of the start priority.
    pub(crate) priority: &'a str,
    /// The input cap of the fire.
    pub(crate) max_workflow_input_bytes: u64,
    /// The tenant of the source run.
    pub(crate) tenant: Option<&'a str>,
    /// The queue of the trigger, if it names one.
    pub(crate) queue_name: Option<&'a str>,
    /// The target type that a remote verdict froze, if any.
    pub(crate) frozen: Option<&'a FrozenRun>,
    /// Whether the start waits until the relay registers the target type.
    pub(crate) awaits_type: bool,
}

/// Write one outbox row. The row is due at once.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn insert_outbox(
    conn: &Connection,
    row: &NewOutboxRow<'_>,
    now_us: i64,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "INSERT INTO harvest_completion_trigger_outbox (id, source_exec_id, trigger_id, \
           target_shard, target_workflow_name, target_workflow_id, target_input, queue_name, \
           concurrency_key, concurrency_limit, priority, max_workflow_input_bytes, \
           created_at_us, tenant, frozen_target_json, awaits_type) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?14, ?8, ?9, ?10, ?11, ?12, ?13, ?15, ?16)",
    )?
    .execute(params![
        Uuid::new_v4().to_string(),
        row.source.to_string(),
        row.trigger.to_string(),
        row.target_shard,
        row.target_workflow_name,
        row.target_workflow_id,
        serde_json::to_string(row.target_input)?,
        row.concurrency_key,
        row.concurrency_limit,
        row.priority,
        i64::try_from(row.max_workflow_input_bytes).unwrap_or(i64::MAX),
        now_us,
        row.tenant,
        row.queue_name,
        row.frozen.map(serde_json::to_string).transpose()?,
        row.awaits_type,
    ])?;
    Ok(())
}

/// The columns of an outbox row, in the order of [`RawOutbox::read`].
const OUTBOX_COLUMNS: &str = "id, source_exec_id, trigger_id, target_workflow_name, \
     target_workflow_id, target_input, max_workflow_input_bytes, tenant, queue_name, \
     frozen_target_json, awaits_type, created_at_us FROM harvest_completion_trigger_outbox";

/// The text columns of one outbox row, before the parse.
struct RawOutbox {
    id: String,
    source_exec_id: String,
    trigger_id: String,
    target_workflow_name: String,
    target_workflow_id: String,
    target_input: String,
    max_workflow_input_bytes: i64,
    tenant: Option<String>,
    queue_name: Option<String>,
    frozen_target: Option<String>,
    awaits_type: bool,
    created_at_us: i64,
}

impl RawOutbox {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            source_exec_id: row.get(1)?,
            trigger_id: row.get(2)?,
            target_workflow_name: row.get(3)?,
            target_workflow_id: row.get(4)?,
            target_input: row.get(5)?,
            max_workflow_input_bytes: row.get(6)?,
            tenant: row.get(7)?,
            queue_name: row.get(8)?,
            frozen_target: row.get(9)?,
            awaits_type: row.get(10)?,
            created_at_us: row.get(11)?,
        })
    }

    fn parse(self) -> SqliteResult<OutboxRow> {
        Ok(OutboxRow {
            id: self.id,
            source_exec_id: self
                .source_exec_id
                .parse()
                .map_err(|_| SqliteError::corrupt("outbox source_exec_id"))?,
            trigger_id: Uuid::parse_str(&self.trigger_id)
                .map_err(|_| SqliteError::corrupt("outbox trigger_id"))?,
            target_workflow_name: self.target_workflow_name,
            target_workflow_id: self.target_workflow_id,
            target_input: serde_json::from_str(&self.target_input)?,
            max_workflow_input_bytes: u64::try_from(self.max_workflow_input_bytes).unwrap_or(0),
            tenant: self.tenant,
            queue_name: self.queue_name,
            frozen: self
                .frozen_target
                .map(|text| serde_json::from_str(&text))
                .transpose()
                .map_err(|_| SqliteError::corrupt("outbox frozen_target_json"))?,
            awaits_type: self.awaits_type,
            created_at_us: self.created_at_us,
        })
    }
}

/// Run `sql` with `args` and parse each outbox row that it reads.
fn query_outbox(
    conn: &Connection,
    sql: &str,
    args: impl rusqlite::Params,
) -> SqliteResult<Vec<OutboxRow>> {
    let raw: Vec<RawOutbox> = conn
        .prepare_cached(sql)?
        .query_map(args, RawOutbox::read)?
        .collect::<Result<_, _>>()?;
    raw.into_iter().map(RawOutbox::parse).collect()
}

/// The outbox rows of one relay pass, as the Postgres relay claims them.
///
/// The pass reads three tiers, so neither backlog starves the other:
///
/// 1. The oldest rows that no relay tried, up to `batch - reserved`.
/// 2. The rows whose backoff ended at or before `now_ms`, the earliest
///    first, up to the rest of the batch.
/// 3. More untried rows, up to the retry slots that tier 2 left.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for a damaged
/// row.
pub(crate) fn due_outbox(
    conn: &Connection,
    now_ms: i64,
    batch: usize,
    reserved: usize,
) -> SqliteResult<Vec<OutboxRow>> {
    let limit = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
    let mut rows = query_outbox(
        conn,
        &format!(
            "SELECT {OUTBOX_COLUMNS} WHERE next_attempt_at IS NULL \
             ORDER BY created_at_us, rowid LIMIT ?1"
        ),
        [limit(batch.saturating_sub(reserved))],
    )?;
    let fresh = rows.len();
    let retry_limit = batch.saturating_sub(fresh);
    let retries = query_outbox(
        conn,
        &format!(
            "SELECT {OUTBOX_COLUMNS} WHERE next_attempt_at <= ?1 \
             ORDER BY next_attempt_at, created_at_us, rowid LIMIT ?2"
        ),
        params![now_ms, limit(retry_limit)],
    )?;
    let unused = retry_limit.saturating_sub(retries.len());
    rows.extend(retries);
    if unused > 0 {
        rows.extend(query_outbox(
            conn,
            &format!(
                "SELECT {OUTBOX_COLUMNS} WHERE next_attempt_at IS NULL \
                 ORDER BY created_at_us, rowid LIMIT ?1 OFFSET ?2"
            ),
            [limit(unused), limit(fresh)],
        )?);
    }
    Ok(rows)
}

/// Delete the outbox row `id`. Returns `false` when no row was deleted.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn delete_outbox(conn: &Connection, id: &str) -> SqliteResult<bool> {
    let deleted = conn
        .prepare_cached("DELETE FROM harvest_completion_trigger_outbox WHERE id = ?1")?
        .execute([id])?;
    Ok(deleted > 0)
}

/// Move the next attempt of the outbox row `id` to `at_ms`.
///
/// # Errors
///
/// Returns a persistence error.
pub(crate) fn stamp_outbox_backoff(conn: &Connection, id: &str, at_ms: i64) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_completion_trigger_outbox SET next_attempt_at = ?2 WHERE id = ?1",
    )?
    .execute(params![id, at_ms])?;
    Ok(())
}

/// The table of route triggers on the shared control database.
///
/// Each host keeps its own control file. A create writes its row here
/// too, and each host copies the new rows into its control file. A row
/// holds the JSON of a [`CompletionTriggerView`]. `seq` grows at each
/// write, so a host reads only the rows after its last read.
pub const FLEET_TRIGGERS_DDL: &str =
    "CREATE TABLE IF NOT EXISTS harvest_fleet_completion_triggers (
    id   TEXT PRIMARY KEY NOT NULL,
    view TEXT NOT NULL,
    seq  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS harvest_fleet_completion_triggers_seq
    ON harvest_fleet_completion_triggers (seq);";

/// Open the shared control database at `path` for the fleet triggers.
fn open_fleet_triggers(path: &std::path::Path) -> SqliteResult<Connection> {
    let conn = Connection::open(path)?;
    // A write waits for the other writers of the shared database.
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.execute_batch(FLEET_TRIGGERS_DDL)?;
    Ok(conn)
}

/// Store `view` in the fleet trigger table of the shared control database
/// at `path`, with the next `seq`.
///
/// # Errors
///
/// [`SqliteError`] when the database does not open or the write fails.
pub fn put_fleet_trigger(path: &std::path::Path, view: &CompletionTriggerView) -> SqliteResult<()> {
    let json = serde_json::to_string(view)?;
    let mut conn = open_fleet_triggers(path)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute(
        "INSERT INTO harvest_fleet_completion_triggers (id, view, seq) \
         VALUES (?1, ?2, (SELECT COALESCE(MAX(seq), 0) + 1 FROM harvest_fleet_completion_triggers)) \
         ON CONFLICT (id) DO UPDATE SET view = excluded.view, seq = excluded.seq",
        params![view.id.to_string(), json],
    )?;
    tx.commit()?;
    Ok(())
}

/// Read the fleet triggers after `seq` from the shared control database at
/// `path`. Returns the rows and the highest `seq` that the read saw.
///
/// # Errors
///
/// [`SqliteError`] when the database does not open, the read fails or a
/// row does not decode.
pub fn fleet_triggers_since(
    path: &std::path::Path,
    seq: i64,
) -> SqliteResult<(Vec<CompletionTriggerView>, i64)> {
    let conn = open_fleet_triggers(path)?;
    let mut statement = conn.prepare(
        "SELECT view, seq FROM harvest_fleet_completion_triggers WHERE seq > ?1 ORDER BY seq",
    )?;
    let rows = statement
        .query_map([seq], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut last = seq;
    let mut views = Vec::with_capacity(rows.len());
    for (json, row_seq) in rows {
        views.push(serde_json::from_str(&json)?);
        last = last.max(row_seq);
    }
    Ok((views, last))
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    use autumn_harvest::completion_trigger::CompletionTrigger;

    use super::{
        DELETE_FIRE, EXPIRED_FIRES, fleet_triggers_since, list, load, purge_expired_fires,
        put_fleet_trigger, replace, restore, seed, sync_static, upsert,
    };
    use crate::schema;

    fn open() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        schema::migrate(&conn).unwrap();
        conn
    }

    fn plan(conn: &Connection, sql: &str) -> String {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(3))
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>();
        rows.join("\n")
    }

    fn fires(conn: &Connection) -> i64 {
        conn.query_row(
            "SELECT count(*) FROM harvest_completion_trigger_fires",
            [],
            |row| row.get(0),
        )
        .unwrap()
    }

    // Each batch reads the age index and probes one key of each keep rule.
    // A scan of a table would make a large GC quadratic.
    #[test]
    fn the_fire_gc_uses_an_index_for_every_table() {
        let conn = open();
        let read = plan(
            &conn,
            &EXPIRED_FIRES
                .replace("?1", "0")
                .replace("?2", "0")
                .replace("?3", "''")
                .replace("?4", "''")
                .replace("?5", "256"),
        );
        assert!(
            read.contains("idx_harvest_completion_trigger_fires_fired_at"),
            "{read}"
        );
        assert!(
            read.contains("idx_harvest_completion_trigger_outbox_source_trigger"),
            "{read}"
        );
        for table in ["harvest_completion_trigger_outbox", "harvest_executions"] {
            assert!(!read.contains(&format!("SCAN {table}")), "{table}: {read}");
        }
        assert!(!read.contains("SCAN o"), "{read}");
        assert!(!read.contains("SCAN e"), "{read}");
        let delete = plan(&conn, &DELETE_FIRE.replace("?1", "''").replace("?2", "''"));
        assert!(!delete.contains("SCAN"), "{delete}");
    }

    // A batch bound under the row count still deletes each expired fire.
    // Five rows end on a short batch, four rows on an empty batch, as in the
    // Postgres test. A zero bound counts as one.
    #[test]
    fn the_fire_gc_drains_several_batches() {
        for (rows, batch) in [(5_u64, 2_i64), (4, 2), (3, 0)] {
            let mut conn = open();
            for n in 0..rows {
                conn.execute(
                    "INSERT INTO harvest_completion_trigger_fires \
                       (source_exec_id, trigger_id, fired_at_us) VALUES (?1, 't', 10)",
                    [format!("gone-{n}")],
                )
                .unwrap();
            }
            let deleted = purge_expired_fires(&mut conn, 11, batch).unwrap();
            assert_eq!(deleted, rows, "{rows} rows, batch {batch}");
            assert_eq!(fires(&conn), 0, "{rows} rows, batch {batch}");
        }
    }

    // A kept fire at the head of the age order does not stop the GC. The
    // cursor moves past it, so each later expired fire still goes.
    #[test]
    fn kept_fires_do_not_stall_the_gc() {
        let mut conn = open();
        for n in 0..4 {
            conn.execute(
                "INSERT INTO harvest_completion_trigger_outbox (id, source_exec_id, trigger_id, \
                   target_shard, target_workflow_name, target_workflow_id, target_input, \
                   priority, max_workflow_input_bytes, created_at_us) \
                 VALUES (?1, ?1, 't', 0, 'w', 'id', '{}', '\"Normal\"', 1024, 0)",
                [format!("kept-{n}")],
            )
            .unwrap();
        }
        for (source, at) in [
            ("kept-0", 1),
            ("kept-1", 1),
            ("kept-2", 2),
            ("kept-3", 2),
            ("gone-0", 3),
            ("gone-1", 4),
        ] {
            conn.execute(
                "INSERT INTO harvest_completion_trigger_fires \
                   (source_exec_id, trigger_id, fired_at_us) VALUES (?1, 't', ?2)",
                rusqlite::params![source, at],
            )
            .unwrap();
        }
        assert_eq!(purge_expired_fires(&mut conn, 100, 2).unwrap(), 2);
        assert_eq!(fires(&conn), 4, "each fire with an outbox row stays");
        assert_eq!(
            purge_expired_fires(&mut conn, 0, 2).unwrap(),
            0,
            "no fire is older"
        );
    }

    // A seed adds a missing route row and takes a newer one. It keeps a
    // newer row, a static row and the static rows of the source.
    #[test]
    fn a_seed_adds_and_updates_only_older_route_rows() {
        let mut source = open();
        let mut file = open();
        let added = CompletionTrigger::new("src", "copy");
        let newer = CompletionTrigger::new("src", "newer");
        let kept = CompletionTrigger::new("src", "kept");
        let fixed = CompletionTrigger::new("src", "fixed");
        sync_static(&mut source, std::slice::from_ref(&fixed), 5).unwrap();
        sync_static(&mut file, std::slice::from_ref(&fixed), 5).unwrap();
        for trigger in [&added, &newer, &kept] {
            upsert(&mut source, trigger, 20).unwrap();
        }
        let mut older_newer = newer.clone();
        older_newer.target_workflow_name = "stale".to_owned();
        upsert(&mut file, &older_newer, 10).unwrap();
        let mut newer_kept = kept.clone();
        newer_kept.target_workflow_name = "local".to_owned();
        upsert(&mut file, &newer_kept, 30).unwrap();
        let mut static_fixed = fixed.clone();
        static_fixed.target_workflow_name = "moved".to_owned();
        upsert(&mut source, &static_fixed, 40).unwrap_err();

        let rows = list(&source).unwrap();
        assert_eq!(seed(&mut file, &rows).unwrap(), 2);
        let target = |id| load(&file, id).unwrap().unwrap().target_workflow_name;
        assert_eq!(target(added.id), "copy");
        assert_eq!(target(newer.id), "newer");
        assert_eq!(target(kept.id), "local");
        assert_eq!(target(fixed.id), "fixed");
        assert_eq!(
            seed(&mut file, &rows).unwrap(),
            0,
            "a second seed changes nothing"
        );
    }

    // A restore puts back the replaced row, times included, and a restore
    // with no prior row deletes the route row. A static row stays.
    #[test]
    fn a_restore_puts_back_the_replaced_row() {
        let mut conn = open();
        let trigger = CompletionTrigger::new("src", "copy");
        upsert(&mut conn, &trigger, 10).unwrap();
        let mut changed = trigger.clone();
        changed.target_workflow_name = "other".to_owned();
        let (stored, prior) = replace(&mut conn, &changed, 20).unwrap();
        assert_eq!(stored.target_workflow_name, "other");
        let prior = prior.expect("the replaced row");
        restore(&conn, trigger.id, Some(&prior)).unwrap();
        assert_eq!(load(&conn, trigger.id).unwrap(), Some(prior));

        let fresh = CompletionTrigger::new("src", "fresh");
        let (_, none) = replace(&mut conn, &fresh, 30).unwrap();
        assert_eq!(none, None);
        restore(&conn, fresh.id, None).unwrap();
        assert_eq!(load(&conn, fresh.id).unwrap(), None);

        let fixed = CompletionTrigger::new("src", "fixed");
        sync_static(&mut conn, std::slice::from_ref(&fixed), 5).unwrap();
        restore(&conn, fixed.id, None).unwrap();
        assert!(
            load(&conn, fixed.id)
                .unwrap()
                .is_some_and(|row| row.is_static)
        );
    }

    // Each host reads only the rows after its last read. A new write of a
    // known id moves that id after the last read.
    #[test]
    fn the_fleet_triggers_list_each_write_after_a_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.db");
        let mut conn = open();
        let first = CompletionTrigger::new("src", "first");
        let second = CompletionTrigger::new("src", "second");
        let (first_view, _) = replace(&mut conn, &first, 10).unwrap();
        let (second_view, _) = replace(&mut conn, &second, 20).unwrap();

        assert_eq!(fleet_triggers_since(&path, 0).unwrap(), (Vec::new(), 0));
        put_fleet_trigger(&path, &first_view).unwrap();
        put_fleet_trigger(&path, &second_view).unwrap();
        let (rows, seq) = fleet_triggers_since(&path, 0).unwrap();
        assert_eq!(rows, vec![first_view, second_view]);
        assert_eq!(fleet_triggers_since(&path, seq).unwrap(), (Vec::new(), seq));

        let mut changed = first.clone();
        changed.target_workflow_name = "changed".to_owned();
        let (changed_view, _) = replace(&mut conn, &changed, 30).unwrap();
        put_fleet_trigger(&path, &changed_view).unwrap();
        let (rows, later) = fleet_triggers_since(&path, seq).unwrap();
        assert_eq!(rows, vec![changed_view]);
        assert!(later > seq);
    }
}
