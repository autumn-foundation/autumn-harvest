//! The stored side of payload-codec key rotation, as the Postgres
//! `codec_rotation.rs` does it.
//!
//! The sweep rewrites the `event_json` of a stored event in place. That is
//! the second sanctioned writer of the append-only guard, with the
//! `codec_rotation` sanction. Only the ciphertext inside the payload fields
//! changes. The event type, the `seq`, the order and the append time stay.
//! So each history decodes and replays as before.
//!
//! The rules follow the Postgres sweep:
//!
//! - A compare-and-swap writes each row. So the sweep loses to an erasure,
//!   and it never writes ciphertext over a tombstone.
//! - A durable cursor per shard holds the progress of one pass. A pass under
//!   another key is stale, and the next batch starts from the first row.
//! - A pass that reaches the end confirms its completion with a census. A
//!   completed pass checks the census again on a slow clock. So a row below
//!   the cursor is still found.
//! - The codec columns outside the event log have no durable cursor. Their
//!   pass runs when the event pass reaches its end.
//!
//! The census and the sweep read each envelope in Rust with
//! `codec_envelope_key_id`. So the two cannot disagree on what an envelope
//! is, and no SQL copy of the shape check can drift.
//!
//! The file is one shard, so the cursor row is shard `0`.

use std::collections::{BTreeMap, HashSet};

use autumn_harvest::append_only::EventRewrite;
use autumn_harvest::codec_rotation::{
    COMPLETED_CURSOR_REVALIDATION_SECS, CellShape, CodecRotationCursor, ShardRotationProgress,
    event_key_ids, has_non_active_key, reencrypt_event_payload_fields_under,
    reencrypt_shaped_cell_under, sweep_error_kind,
};
use autumn_harvest::payload_codec::{PayloadCodecs, codec_envelope_key_id};
use autumn_harvest::time::from_microsecond_clamped;
use jiff::{SignedDuration, Timestamp};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::codec::QUOTED_ENVELOPE_KEY;
use crate::error::SqliteResult;

/// The one shard of a file.
pub(crate) const SHARD: i32 = 0;

/// One codec column outside `harvest_events`.
pub(crate) struct CodecColumn {
    table: &'static str,
    column: &'static str,
    /// The SQL predicate of the rows that hold the column form. A row
    /// outside it keeps a plain value, which the sweep never reads.
    rows: &'static str,
    /// Where the envelopes sit inside the cell, as on Postgres.
    shape: CellShape,
}

/// A column whose cell holds one whole payload, with its envelope at the
/// cell root.
const fn cell(table: &'static str, column: &'static str) -> CodecColumn {
    CodecColumn {
        table,
        column,
        rows: "1",
        shape: CellShape::Cell,
    }
}

/// A column whose cell is an object with one payload under `key`.
const fn field(table: &'static str, column: &'static str, key: &'static str) -> CodecColumn {
    CodecColumn {
        table,
        column,
        rows: "1",
        shape: CellShape::Field(key),
    }
}

/// Each codec column of a file.
///
/// With column encoding on, the input, the output and the memo of a run and
/// each signal payload hold envelopes, as on Postgres. A summary copies the
/// stored output, so its result holds the same envelope. A workflow dead
/// letter copies the stored run input.
///
/// The entity state trigger copies the value field of a stored event, so
/// its snapshot holds the ciphertext of that event. A deferred completion
/// trigger start keeps the column form of its input, as on Postgres. Its
/// frozen target keeps the digest of the planned input in the same form.
///
/// A completion delivery keeps the column form of its envelope, as on
/// Postgres. Its `CALLBACK` dead letter keeps one envelope layer of that
/// envelope.
///
/// The spec of a child in another slot file holds its input, as the
/// Postgres `child_spec` cell does.
///
/// An activity task holds its input and its checkpoint in the column form,
/// as the Postgres task row does. A successful attempt holds its output in
/// that form, as the Postgres task row holds its result. A failed attempt
/// keeps its error text in clear, so only the rows with `ok = 1` count. An
/// external handoff holds the column form of its input.
///
/// The run headers, the buffered starts and their start options, a batch
/// signal payload and each schedule input hold envelopes, as the Postgres
/// columns do. A batch holds one envelope per element. Start options hold
/// one envelope under each payload key. A schedule row holds its input in
/// three cells. A slot handoff copies the override fields as stored.
pub(crate) const CODEC_COLUMNS: &[CodecColumn] = &[
    cell("harvest_executions", "input_json"),
    cell("harvest_executions", "output_json"),
    cell("harvest_executions", "memo"),
    cell("harvest_executions", "context_headers"),
    cell("harvest_signals", "payload_json"),
    cell("harvest_execution_summaries", "result"),
    cell("harvest_entity_state", "snapshot"),
    cell("harvest_completion_trigger_outbox", "target_input"),
    field(
        "harvest_completion_trigger_outbox",
        "frozen_target_json",
        "input_digest",
    ),
    cell("harvest_completion_deliveries", "payload"),
    cell("harvest_dead_letters", "input_json"),
    cell("harvest_tasks", "input_json"),
    cell("harvest_tasks", "heartbeat_details"),
    CodecColumn {
        table: "harvest_activity_attempts",
        column: "detail",
        rows: "ok = 1",
        shape: CellShape::Cell,
    },
    cell("harvest_external_tasks", "input_json"),
    cell("harvest_debounce", "last_input"),
    field("harvest_debounce", "start_options", "context_headers"),
    field("harvest_debounce", "start_options", "memo"),
    cell("harvest_start_throttle", "input"),
    field("harvest_start_throttle", "start_options", "context_headers"),
    field("harvest_start_throttle", "start_options", "memo"),
    CodecColumn {
        table: "harvest_event_batches",
        column: "buffered_payloads",
        rows: "1",
        shape: CellShape::Elements,
    },
    cell("harvest_cross_shard_children", "child_spec"),
    field("harvest_event_batches", "start_options", "context_headers"),
    field("harvest_event_batches", "start_options", "memo"),
    cell("harvest_batch_jobs", "signal_payload_json"),
    cell("harvest_schedules", "input_json"),
    field("harvest_schedules", "code_json", "input"),
    field("harvest_schedules", "effective_json", "input"),
    field("harvest_schedule_overrides", "fields_json", "input"),
    field("harvest_schedule_handoffs", "override_fields_json", "input"),
];

/// Where the column pass of one key stopped. The runtime keeps it in
/// memory, as the Postgres codecs keep theirs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ColumnCursor {
    /// The key that this cycle converts onto.
    pub active_key_id: String,
    /// The index of the column in [`CODEC_COLUMNS`].
    pub column: usize,
    /// The last `rowid` that this cycle examined in that column.
    pub after: Option<i64>,
    /// The cells that this cycle could not convert.
    pub unresolved: i64,
}

/// What one batch of the sweep did.
#[derive(Debug, Default)]
pub(crate) struct SweepBatch {
    /// The rows and cells that the batch rewrote.
    pub rewritten: usize,
    /// The runs whose events the batch rewrote.
    pub execs: HashSet<String>,
}

/// Whether the file has `table`. A reader can open a file that an older
/// runtime wrote, and a reader cannot create a table.
fn table_present(conn: &Connection, table: &str) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1")?
        .exists([table])?)
}

/// Add one count to `counts` under `key_id`.
fn count_key(counts: &mut BTreeMap<String, i64>, key_id: &str) {
    let count = counts.entry(key_id.to_owned()).or_default();
    *count = count.saturating_add(1);
}

/// The stored rows and cells of each codec key id, as the Postgres
/// `count_rows_by_key_id` counts them.
///
/// An event row counts once per distinct key id of its payload fields. A
/// codec-column cell counts once. A value with no ciphertext counts for
/// nothing: plaintext, an offload reference or an erasure tombstone.
///
/// The scan reads each row that holds the envelope key. It backs an admin
/// read and the completion check of a pass, never a drive.
pub(crate) fn count_rows_by_key_id(conn: &Connection) -> SqliteResult<BTreeMap<String, i64>> {
    let mut counts = BTreeMap::new();
    let mut stmt = conn
        .prepare_cached("SELECT event_json FROM harvest_events WHERE instr(event_json, ?1) > 0")?;
    let mut rows = stmt.query([QUOTED_ENVELOPE_KEY])?;
    while let Some(row) = rows.next()? {
        let event: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
        for key_id in event_key_ids(&event) {
            count_key(&mut counts, &key_id);
        }
    }
    for column in CODEC_COLUMNS {
        if !table_present(conn, column.table)? {
            continue;
        }
        let sql = format!(
            "SELECT {col} FROM {table} WHERE {rows} AND instr({col}, ?1) > 0",
            col = column.column,
            table = column.table,
            rows = column.rows,
        );
        let mut stmt = conn.prepare_cached(&sql)?;
        let mut cells = stmt.query([QUOTED_ENVELOPE_KEY])?;
        while let Some(cell) = cells.next()? {
            let value: Value = serde_json::from_str(&cell.get::<_, String>(0)?)?;
            // A row counts once per distinct key id, as on Postgres.
            let key_ids: std::collections::BTreeSet<&str> = column
                .shape
                .values(&value)
                .into_iter()
                .filter_map(codec_envelope_key_id)
                .collect();
            for key_id in key_ids {
                count_key(&mut counts, key_id);
            }
        }
    }
    Ok(counts)
}

/// The stored cursor of the shard, or `None` when the file has none.
fn load_cursor(conn: &Connection) -> SqliteResult<Option<CodecRotationCursor>> {
    conn.prepare_cached(
        "SELECT active_key_id, last_event_id, rows_reencrypted, unresolved_rows, \
                completed_at, updated_at, next_revalidation_at \
         FROM harvest_codec_rotation_cursor WHERE shard_id = ?1",
    )?
    .query_row([SHARD], |r| {
        Ok(CodecRotationCursor {
            active_key_id: r.get(0)?,
            last_event_id: r.get(1)?,
            rows_reencrypted: r.get(2)?,
            unresolved_rows: r.get(3)?,
            completed_at: r.get::<_, Option<i64>>(4)?.map(from_microsecond_clamped),
            updated_at: from_microsecond_clamped(r.get(5)?),
            next_revalidation_at: r.get::<_, Option<i64>>(6)?.map(from_microsecond_clamped),
        })
    })
    .optional()
    .map_err(Into::into)
}

/// The rotation progress of the file against `active_key_id`, as the
/// Postgres `load_shard_rotation_progress_against` reads it.
///
/// With no keyed codec, the answer is "nothing to rotate" with no scan. The
/// cursor is reported only when it belongs to `active_key_id`.
pub(crate) fn progress(
    conn: &Connection,
    codecs: &PayloadCodecs,
    active_key_id: &str,
) -> SqliteResult<ShardRotationProgress> {
    if !codecs.has_keyed_codecs() {
        return Ok(ShardRotationProgress {
            active_key_id: active_key_id.to_owned(),
            rows_by_key_id: BTreeMap::new(),
            cursor: None,
        });
    }
    let rows_by_key_id = count_rows_by_key_id(conn)?;
    let cursor = if table_present(conn, "harvest_codec_rotation_cursor")? {
        load_cursor(conn)?.filter(|cursor| cursor.active_key_id == active_key_id)
    } else {
        None
    };
    Ok(ShardRotationProgress {
        active_key_id: active_key_id.to_owned(),
        rows_by_key_id,
        cursor,
    })
}

/// `now` plus the revalidation interval, in epoch microseconds.
fn revalidation_deadline(now: Timestamp) -> i64 {
    // The interval is a whole number of seconds.
    #[allow(clippy::cast_possible_truncation)]
    let secs = COMPLETED_CURSOR_REVALIDATION_SECS as i64;
    now.saturating_add(SignedDuration::from_secs(secs))
        .unwrap_or(Timestamp::MAX)
        .as_microsecond()
}

/// Run one bounded batch of the sweep, as the Postgres
/// `sweep_codec_reencryption_once` does.
///
/// The caller checks the batch limit and the codecs first. `columns` is the
/// column cursor of the runtime. `now` is the clock of the runtime.
#[allow(clippy::too_many_lines)]
pub(crate) fn sweep_once(
    conn: &mut Connection,
    codecs: &PayloadCodecs,
    batch_limit: i64,
    columns: &mut ColumnCursor,
    now: Timestamp,
) -> SqliteResult<SweepBatch> {
    // Resolve the target key once for the whole batch, and pin it. So a
    // concurrent flip cannot straddle a row, and a retirement of the target
    // fails closed while the batch runs.
    let active_key_id = codecs.active_key_id();
    let _target_pin = codecs.pin_key_for_sweep(&active_key_id);
    let previous = load_cursor(conn)?;
    // A cursor of another key is stale. A rotation, a second rotation and a
    // rollback each rescan the file from its first row.
    let resumed = previous
        .as_ref()
        .filter(|cursor| cursor.active_key_id == active_key_id);
    let resume_from = resumed.map_or(0, |cursor| cursor.last_event_id);

    let rows: Vec<(i64, String, String)> = conn
        .prepare_cached(
            "SELECT rowid, exec_id, event_json FROM harvest_events \
             WHERE rowid > ?1 ORDER BY rowid LIMIT ?2",
        )?
        .query_map(params![resume_from, batch_limit], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })?
        .collect::<Result<_, _>>()?;
    let batch_len = rows.len();
    let reached_end = i64::try_from(batch_len).unwrap_or(i64::MAX) < batch_limit;
    let highest_id = rows.last().map_or(resume_from, |row| row.0);

    let mut batch = SweepBatch::default();
    let mut unresolved = 0i64;
    for (rowid, exec_id, text) in rows {
        // The text check skips the parse of a row with no envelope.
        if !text.contains(QUOTED_ENVELOPE_KEY) {
            continue;
        }
        let original: Value = serde_json::from_str(&text)?;
        if !has_non_active_key(&original, &active_key_id) {
            continue;
        }
        let mut candidate = original.clone();
        match reencrypt_event_payload_fields_under(codecs, &active_key_id, &mut candidate) {
            Ok(outcome) if outcome.changed() => {
                if compare_and_swap_event(conn, rowid, &text, &candidate.to_string())? {
                    batch.rewritten += 1;
                    batch.execs.insert(exec_id);
                } else {
                    // An erasure changed the row. The sweep loses, and the
                    // pass does not complete over a row it never converted.
                    unresolved += 1;
                    tracing::debug!(
                        event_row_id = rowid,
                        shard_id = SHARD,
                        "codec re-encryption skipped: the event row changed under the sweep"
                    );
                }
            }
            Ok(_) => {}
            Err(error) => {
                unresolved += 1;
                // The row id, the key ids and a fixed category. Never the
                // error text: a codec of the embedder writes it.
                tracing::warn!(
                    event_row_id = rowid,
                    shard_id = SHARD,
                    key_ids = ?event_key_ids(&original),
                    error_kind = sweep_error_kind(&error),
                    "codec re-encryption skipped: the event row could not be decoded"
                );
            }
        }
    }

    let carried = resumed.map_or((0, 0), |cursor| {
        (cursor.rows_reencrypted, cursor.unresolved_rows)
    });
    let events_unresolved_total = carried.1.saturating_add(unresolved);
    let mut unresolved_total = events_unresolved_total;
    let already_complete = resumed.is_some_and(|cursor| cursor.completed_at.is_some());
    let revalidate = if reached_end && unresolved_total == 0 && already_complete {
        claim_revalidation(conn, now)?
    } else {
        false
    };
    let columns_pending = if reached_end && !already_complete {
        let left = batch_limit.saturating_sub(i64::try_from(batch_len).unwrap_or(i64::MAX));
        let pass = sweep_columns(conn, codecs, &active_key_id, left, columns)?;
        batch.rewritten = batch.rewritten.saturating_add(pass.rewritten);
        unresolved_total = unresolved_total.saturating_add(pass.unresolved);
        pass.pending
    } else {
        false
    };
    let census_needed = reached_end
        && !columns_pending
        && unresolved_total == 0
        && (!already_complete || revalidate);
    let rows_reencrypted_total = carried
        .0
        .saturating_add(i64::try_from(batch.rewritten).unwrap_or(i64::MAX));
    let census_clean = census_needed
        && count_rows_by_key_id(conn)?
            .iter()
            .filter(|(key_id, _)| *key_id != &active_key_id)
            .all(|(_, count)| *count == 0);

    let (next_last_event_id, next_unresolved, next_completed_at) =
        if !reached_end || columns_pending {
            (highest_id, events_unresolved_total, None)
        } else if unresolved_total > 0 {
            (0, 0, None)
        } else if !census_needed {
            (
                highest_id,
                0,
                resumed.and_then(|cursor| cursor.completed_at),
            )
        } else if census_clean {
            (
                highest_id,
                0,
                resumed.and_then(|cursor| cursor.completed_at).or(Some(now)),
            )
        } else {
            (0, 0, None)
        };

    // A converged file whose tick fetched nothing writes no cursor.
    let cursor_unchanged = batch_len == 0
        && resumed.is_some_and(|cursor| {
            cursor.completed_at.is_some()
                && cursor.last_event_id == next_last_event_id
                && cursor.unresolved_rows == next_unresolved
                && cursor.rows_reencrypted == rows_reencrypted_total
        });
    if !cursor_unchanged {
        write_cursor(
            conn,
            &active_key_id,
            next_last_event_id,
            rows_reencrypted_total,
            next_unresolved,
            next_completed_at,
            now,
        )?;
    }
    Ok(batch)
}

/// What one column pass did. Counts only.
struct ColumnPass {
    rewritten: usize,
    unresolved: i64,
    pending: bool,
}

/// The result of one codec-column cell.
enum CellOutcome {
    Swapped,
    Resolved,
    Unresolved,
}

/// Re-encrypt the codec columns onto `active_key_id`, as the Postgres
/// `sweep_codec_columns` does.
///
/// Each call examines at most `batch_limit` cells that hold an envelope
/// under another key. It resumes where the last call stopped. A cycle
/// reports its failures once it passes the last column.
fn sweep_columns(
    conn: &Connection,
    codecs: &PayloadCodecs,
    active_key_id: &str,
    batch_limit: i64,
    stored: &mut ColumnCursor,
) -> SqliteResult<ColumnPass> {
    let mut cursor = if stored.active_key_id == active_key_id {
        stored.clone()
    } else {
        ColumnCursor {
            active_key_id: active_key_id.to_owned(),
            ..ColumnCursor::default()
        }
    };
    let budget = usize::try_from(batch_limit).unwrap_or(usize::MAX);
    let mut examined = 0usize;
    let mut rewritten = 0usize;
    'columns: while let Some(column) = CODEC_COLUMNS.get(cursor.column) {
        if !table_present(conn, column.table)? {
            cursor.column += 1;
            cursor.after = None;
            continue;
        }
        let sql = format!(
            "SELECT rowid, {col} FROM {table} \
             WHERE rowid > ?1 AND {rows} AND instr({col}, ?2) > 0 ORDER BY rowid LIMIT ?3",
            col = column.column,
            table = column.table,
            rows = column.rows,
        );
        loop {
            if examined >= budget {
                break 'columns;
            }
            let page: Vec<(i64, String)> = conn
                .prepare_cached(&sql)?
                .query_map(
                    params![
                        cursor.after.unwrap_or(i64::MIN),
                        QUOTED_ENVELOPE_KEY,
                        batch_limit
                    ],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?
                .collect::<Result<_, _>>()?;
            let page_len = page.len();
            for (rowid, text) in page {
                cursor.after = Some(rowid);
                let value: Value = serde_json::from_str(&text)?;
                if !cell_pending(column.shape, &value, active_key_id) {
                    continue;
                }
                examined += 1;
                match sweep_cell(conn, codecs, column, rowid, &text, &value, active_key_id)? {
                    CellOutcome::Swapped => rewritten += 1,
                    CellOutcome::Resolved => {}
                    CellOutcome::Unresolved => {
                        cursor.unresolved = cursor.unresolved.saturating_add(1);
                    }
                }
                if examined >= budget {
                    break 'columns;
                }
            }
            if i64::try_from(page_len).unwrap_or(i64::MAX) < batch_limit {
                break;
            }
        }
        // The column is drained. Move to the next one.
        cursor.column += 1;
        cursor.after = None;
    }
    let pass = if cursor.column >= CODEC_COLUMNS.len() {
        let unresolved = cursor.unresolved;
        *stored = ColumnCursor {
            active_key_id: active_key_id.to_owned(),
            ..ColumnCursor::default()
        };
        ColumnPass {
            rewritten,
            unresolved,
            pending: false,
        }
    } else {
        *stored = cursor;
        ColumnPass {
            rewritten,
            unresolved: 0,
            pending: true,
        }
    };
    Ok(pass)
}

/// Whether a cell of `shape` holds an envelope under a key other than
/// `active_key_id`.
fn cell_pending(shape: CellShape, value: &Value, active_key_id: &str) -> bool {
    shape
        .values(value)
        .into_iter()
        .any(|value| codec_envelope_key_id(value).is_some_and(|key_id| key_id != active_key_id))
}

/// Re-encrypt one codec-column cell and classify the result.
fn sweep_cell(
    conn: &Connection,
    codecs: &PayloadCodecs,
    column: &CodecColumn,
    rowid: i64,
    text: &str,
    value: &Value,
    active_key_id: &str,
) -> SqliteResult<CellOutcome> {
    Ok(
        match reencrypt_shaped_cell_under(codecs, active_key_id, column.shape, value) {
            Ok(Some(candidate)) => {
                let sql = format!(
                    "UPDATE {table} SET {col} = ?1 WHERE rowid = ?2 AND {col} = ?3 AND {rows}",
                    table = column.table,
                    col = column.column,
                    rows = column.rows,
                );
                let swapped = conn.prepare_cached(&sql)?.execute(params![
                    candidate.to_string(),
                    rowid,
                    text
                ])? > 0;
                if swapped {
                    CellOutcome::Swapped
                } else if column_cell_pending(conn, column, rowid, active_key_id)? {
                    CellOutcome::Unresolved
                } else {
                    // An erasure, a delete or another writer won the race.
                    CellOutcome::Resolved
                }
            }
            Ok(None) => CellOutcome::Resolved,
            Err(error) => {
                tracing::warn!(
                    table = column.table,
                    column = column.column,
                    row_id = rowid,
                    key_ids = ?column
                        .shape
                        .values(value)
                        .into_iter()
                        .filter_map(codec_envelope_key_id)
                        .collect::<Vec<_>>(),
                    shard_id = SHARD,
                    error_kind = sweep_error_kind(&error),
                    "codec re-encryption skipped: the column cell could not be decoded"
                );
                CellOutcome::Unresolved
            }
        },
    )
}

/// Whether the stored cell `rowid` of `column` still holds an envelope under
/// another key. A lost compare-and-swap asks this.
fn column_cell_pending(
    conn: &Connection,
    column: &CodecColumn,
    rowid: i64,
    active_key_id: &str,
) -> SqliteResult<bool> {
    let sql = format!(
        "SELECT {col} FROM {table} WHERE rowid = ?1 AND {rows}",
        col = column.column,
        table = column.table,
        rows = column.rows,
    );
    let text: Option<String> = conn
        .prepare_cached(&sql)?
        .query_row([rowid], |r| r.get(0))
        .optional()?;
    Ok(match text {
        Some(text) => cell_pending(column.shape, &serde_json::from_str(&text)?, active_key_id),
        None => false,
    })
}

/// Write `candidate` over the event row `rowid` only if it still holds
/// `original`. Returns whether the swap took effect.
///
/// This guard keeps the rotation from undoing an erasure. An erasure that
/// commits between the read of the sweep and this write changes the row.
/// The `WHERE` clause then matches nothing, and the sweep loses.
///
/// The swap runs in a savepoint under the `codec_rotation` sanction, so it
/// also works inside a transaction of the caller.
///
/// `#[doc(hidden)] pub` so a test can drive the race directly.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a write
/// fails.
#[doc(hidden)]
pub fn compare_and_swap_event(
    conn: &mut Connection,
    rowid: i64,
    original: &str,
    candidate: &str,
) -> SqliteResult<bool> {
    let tx = conn.savepoint()?;
    crate::append_only::sanction(&tx, EventRewrite::CodecRotation)?;
    let swapped = tx
        .prepare_cached(
            "UPDATE harvest_events SET event_json = ?1 WHERE rowid = ?2 AND event_json = ?3",
        )?
        .execute(params![candidate, rowid, original])?
        > 0;
    crate::append_only::revoke(&tx)?;
    tx.commit()?;
    Ok(swapped)
}

/// Claim the re-census of a completed pass, as the Postgres
/// `claim_completed_cursor_revalidation` does. Returns `true` when the
/// deadline was due.
///
/// One statement claims and rearms the deadline, on the clock of the
/// runtime. It also records the write in `updated_at`.
fn claim_revalidation(conn: &Connection, now: Timestamp) -> SqliteResult<bool> {
    let claimed = conn
        .prepare_cached(
            "UPDATE harvest_codec_rotation_cursor \
                SET next_revalidation_at = ?2, updated_at = ?3 \
              WHERE shard_id = ?1 \
                AND completed_at IS NOT NULL \
                AND (next_revalidation_at IS NULL OR next_revalidation_at <= ?3)",
        )?
        .execute(params![
            SHARD,
            revalidation_deadline(now),
            now.as_microsecond()
        ])?;
    Ok(claimed > 0)
}

/// Persist the absolute state of a pass, as the Postgres `write_cursor`
/// does. Returns whether the write applied.
///
/// The write is a compare-and-swap. For the same key, it applies only when
/// `rows_reencrypted` does not fall. `last_event_id` does not fall either,
/// except for the rewind to `0` of a pass that left rows behind. A write
/// under another key starts a fresh pass and always applies.
///
/// `next_revalidation_at` moves only when `completed_at` changes, or when
/// the key changes. An ordinary advancing write keeps the stored deadline.
///
/// `#[doc(hidden)] pub` so a test can drive the compare-and-swap directly.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
/// write fails.
#[doc(hidden)]
pub fn write_cursor(
    conn: &Connection,
    active_key_id: &str,
    last_event_id: i64,
    rows_reencrypted: i64,
    unresolved_rows: i64,
    completed_at: Option<Timestamp>,
    now: Timestamp,
) -> SqliteResult<bool> {
    let applied = conn
        .prepare_cached(
            "INSERT INTO harvest_codec_rotation_cursor \
                 (shard_id, active_key_id, last_event_id, rows_reencrypted, unresolved_rows, \
                  completed_at, updated_at, next_revalidation_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, CASE WHEN ?6 IS NOT NULL THEN ?8 ELSE NULL END) \
             ON CONFLICT (shard_id) DO UPDATE SET \
                 active_key_id = excluded.active_key_id, \
                 last_event_id = excluded.last_event_id, \
                 rows_reencrypted = excluded.rows_reencrypted, \
                 unresolved_rows = excluded.unresolved_rows, \
                 completed_at = excluded.completed_at, \
                 updated_at = ?7, \
                 next_revalidation_at = CASE \
                     WHEN excluded.completed_at IS NULL THEN NULL \
                     WHEN harvest_codec_rotation_cursor.completed_at IS NULL \
                       OR harvest_codec_rotation_cursor.active_key_id \
                          <> excluded.active_key_id \
                         THEN ?8 \
                     ELSE harvest_codec_rotation_cursor.next_revalidation_at \
                 END \
             WHERE harvest_codec_rotation_cursor.active_key_id <> excluded.active_key_id \
                OR ( \
                     (excluded.last_event_id = 0 \
                      OR harvest_codec_rotation_cursor.last_event_id <= excluded.last_event_id) \
                     AND harvest_codec_rotation_cursor.rows_reencrypted \
                         <= excluded.rows_reencrypted \
                   )",
        )?
        .execute(params![
            SHARD,
            active_key_id,
            last_event_id,
            rows_reencrypted,
            unresolved_rows,
            completed_at.map(Timestamp::as_microsecond),
            now.as_microsecond(),
            revalidation_deadline(now),
        ])?;
    if applied == 0 {
        tracing::debug!(
            shard_id = SHARD,
            "codec rotation cursor write dropped: a newer pass already advanced the cursor"
        );
    }
    Ok(applied > 0)
}
