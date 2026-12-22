//! The completion-callback delivery rows of this file.
//!
//! The terminal transaction of a run writes one row for each target whose
//! filter matches its state, as the Postgres terminal commit does. The
//! shared plan of `autumn_harvest::completion_callback` decides the rows,
//! so both backends send the same envelope to the same targets. This
//! module only stores the rows.
//!
//! The delivery pump claims, fails and dead-letters the rows here, as the
//! Postgres scanner does. The runtime module
//! `runtime::callback_delivery` drives it.
//!
//! The management routes list the rows of a run and redrive a `FAILED`
//! row here. A replay of a `CALLBACK` dead letter uses the same redrive.
//!
//! The JSON columns keep the Postgres JSON. `next_attempt_at` holds epoch
//! milliseconds, and the `_us` columns hold epoch microseconds.

use std::collections::HashMap;

use autumn_harvest::completion_callback::{
    CALLBACK_DEAD_LETTER_TASK_TYPE, DeliveryRedriveOutcome, DeliveryView, PlannedDelivery,
    callback_dead_letter, redrive_plan,
};
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::time::Timestamp;
use autumn_harvest::types::ExecutionId;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::Value;
use uuid::Uuid;

use crate::error::{SqliteError, SqliteResult};

/// The run facts that each delivery row of a run repeats.
pub struct DeliveryRun<'a> {
    /// The terminal run.
    pub exec: ExecutionId,
    /// The workflow type of the run.
    pub workflow_name: &'a str,
    /// The business workflow id of the run.
    pub workflow_id: &'a str,
}

/// Insert the planned delivery `delivery` of `run`, with its `payload` in
/// the column form. The first attempt is due at `now_ms`.
///
/// A row for the same `(exec_id, callback_index)` wins, as the Postgres
/// `ON CONFLICT DO NOTHING` does. So a second evaluation of one terminal
/// writes no second row.
///
/// # Errors
///
/// Returns a persistence error.
pub fn insert_delivery(
    conn: &Connection,
    run: &DeliveryRun<'_>,
    delivery: &PlannedDelivery,
    payload: &str,
    now_ms: i64,
) -> SqliteResult<()> {
    let created_us = now_ms.saturating_mul(1000);
    conn.prepare_cached(
        "INSERT INTO harvest_completion_deliveries \
         (id, exec_id, callback_index, workflow_name, workflow_id, target_url, \
          event_filter, terminal_state, payload, max_attempts, retry_policy, \
          next_attempt_at, created_at_us, updated_at_us) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?13) \
         ON CONFLICT (exec_id, callback_index) DO NOTHING",
    )?
    .execute(params![
        delivery.id.to_string(),
        run.exec.to_string(),
        delivery.callback_index,
        run.workflow_name,
        run.workflow_id,
        delivery.target_url,
        delivery.event_filter.to_string(),
        delivery.terminal_state,
        payload,
        delivery.max_attempts,
        delivery.retry_policy.to_string(),
        now_ms,
        created_us,
    ])?;
    Ok(())
}

/// How long a claimed row stays `INFLIGHT` before a claim takes it again,
/// in milliseconds. The Postgres lease is the same 30 s.
///
/// The lease covers a crash between the claim and the apply. The row is not
/// stuck, and no other claim takes it while the attempt runs.
pub const INFLIGHT_LEASE_MS: i64 = 30_000;

/// One claimed delivery row, with the attempt that the claim makes.
#[derive(Debug, Clone)]
pub struct ClaimedDelivery {
    /// The delivery id.
    pub id: Uuid,
    /// The run of the delivery.
    pub exec: ExecutionId,
    /// The URL of the target.
    pub target_url: String,
    /// The stored payload in the column form.
    pub payload: Value,
    /// The attempt that this claim makes, from 1.
    pub attempt: i32,
    /// The attempt cap, frozen at the terminal.
    pub max_attempts: i32,
    /// The retry policy as JSON, frozen at the terminal.
    pub retry_policy: Value,
}

/// The backoff of one row. It holds the id, the attempt of the claim and
/// the next due time in epoch milliseconds. Then come the last status and
/// the last error.
pub type BackoffRow = (Uuid, i32, i64, Option<u16>, Option<String>);

/// The claim of [`claim_due`]. One statement selects the due rows and moves
/// them to `INFLIGHT`, so no other claim takes the same row.
const CLAIM_DUE_SQL: &str = "\
UPDATE harvest_completion_deliveries
   SET state = 'INFLIGHT', attempt = attempt + 1, next_attempt_at = ?3, updated_at_us = ?4
 WHERE id IN (SELECT id FROM harvest_completion_deliveries
               WHERE state IN ('PENDING', 'INFLIGHT') AND next_attempt_at <= ?1
               ORDER BY next_attempt_at LIMIT ?2)
RETURNING id, exec_id, target_url, payload, attempt, max_attempts, retry_policy";

/// Claim at most `limit` rows that are due at `now_ms`, as the Postgres
/// `claim_due_deliveries` does.
///
/// A due row is `PENDING`, or `INFLIGHT` with a lease that ran out. The
/// claim adds one to the attempt of each row, and sets the end of its lease
/// as its next due time.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for a stored
/// value that does not parse.
pub fn claim_due(
    conn: &Connection,
    now_ms: i64,
    limit: usize,
) -> SqliteResult<Vec<ClaimedDelivery>> {
    let lease_until = now_ms.saturating_add(INFLIGHT_LEASE_MS);
    let mut stmt = conn.prepare_cached(CLAIM_DUE_SQL)?;
    let rows = stmt.query_map(
        params![
            now_ms,
            i64::try_from(limit).unwrap_or(i64::MAX),
            lease_until,
            now_ms.saturating_mul(1000)
        ],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i32>(4)?,
                row.get::<_, i32>(5)?,
                row.get::<_, String>(6)?,
            ))
        },
    )?;
    let mut claimed = Vec::new();
    for row in rows {
        let (id, exec, target_url, payload, attempt, max_attempts, retry_policy) = row?;
        claimed.push(ClaimedDelivery {
            id: parse_id(&id)?,
            exec: exec
                .parse()
                .map_err(|e| SqliteError::Corrupt(format!("delivery run id {exec:?}: {e}")))?,
            target_url,
            payload: parse_json(&payload)?,
            attempt,
            max_attempts,
            retry_policy: parse_json(&retry_policy)?,
        });
    }
    Ok(claimed)
}

/// The current payload of each row of `ids`, by id.
///
/// The claim reads the payloads again right before it hands the rows to
/// the sender, as the Postgres `reread_claimed_payloads` does. An erasure
/// can scrub a payload at any time, and a sent body cannot be recalled.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for a stored
/// value that does not parse.
pub fn reread_payloads(conn: &Connection, ids: &[Uuid]) -> SqliteResult<HashMap<Uuid, Value>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let ids_json = serde_json::to_string(&ids.iter().map(Uuid::to_string).collect::<Vec<_>>())?;
    let mut stmt = conn.prepare_cached(
        "SELECT id, payload FROM harvest_completion_deliveries \
         WHERE id IN (SELECT value FROM json_each(?1))",
    )?;
    let rows = stmt.query_map([ids_json], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut payloads = HashMap::new();
    for row in rows {
        let (id, payload) = row?;
        payloads.insert(parse_id(&id)?, parse_json(&payload)?);
    }
    Ok(payloads)
}

/// Write the `DELIVERED` rows and the backoffs of one pass, in one
/// transaction. `now_us` is the time of the apply, in epoch microseconds.
///
/// Each write matches the id and the attempt of its claim, as the Postgres
/// batch writes do. A later claim of a row whose lease ran out has a higher
/// attempt. The late write of the earlier claim then changes no row. It
/// can never move a `DELIVERED` or `FAILED` row back to `PENDING`.
///
/// Returns the count of rows that changed.
///
/// # Errors
///
/// Returns a persistence error. No row changes then.
pub fn apply_batch(
    conn: &Connection,
    delivered: &[(Uuid, i32, u16)],
    backoff: &[BackoffRow],
    now_us: i64,
) -> SqliteResult<usize> {
    if delivered.is_empty() && backoff.is_empty() {
        return Ok(0);
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let mut changed = 0;
    {
        let mut done = tx.prepare_cached(
            "UPDATE harvest_completion_deliveries \
             SET state = 'DELIVERED', last_status = ?3, last_error = NULL, \
                 delivered_at_us = ?4, updated_at_us = ?4 \
             WHERE id = ?1 AND attempt = ?2",
        )?;
        for (id, attempt, status) in delivered {
            changed += done.execute(params![id.to_string(), attempt, status, now_us])?;
        }
        let mut later = tx.prepare_cached(
            "UPDATE harvest_completion_deliveries \
             SET state = 'PENDING', next_attempt_at = ?3, last_status = ?4, \
                 last_error = ?5, updated_at_us = ?6 \
             WHERE id = ?1 AND attempt = ?2",
        )?;
        for (id, attempt, next_ms, status, error) in backoff {
            changed += later.execute(params![
                id.to_string(),
                attempt,
                next_ms,
                status,
                error,
                now_us
            ])?;
        }
    }
    tx.commit()?;
    Ok(changed)
}

/// Fail the delivery `row` and write its dead letter, in one transaction,
/// as the Postgres `apply_outcome` does for a dead letter.
///
/// The write matches the id and the attempt of the claim. Only a write that
/// changed the row adds the dead letter, so a superseded claim adds none.
/// The dead letter takes the payload that the row holds now, read in the
/// same writer turn. An erasure after the claim then stays in force: the
/// dead letter never brings an erased body back.
///
/// The dead letter keeps one envelope layer of `codecs`, as the Postgres
/// writer does. Returns `true` when the row changed.
///
/// # Errors
///
/// Returns a persistence error. Nothing changes then.
pub fn dead_letter(
    conn: &Connection,
    row: &ClaimedDelivery,
    last_status: Option<u16>,
    last_error: Option<&str>,
    now_us: i64,
    codecs: &PayloadCodecs,
) -> SqliteResult<bool> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let current: Option<String> = tx
        .prepare_cached("SELECT payload FROM harvest_completion_deliveries WHERE id = ?1")?
        .query_row([row.id.to_string()], |r| r.get(0))
        .optional()?;
    let payload = match current {
        Some(text) => parse_json(&text)?,
        None => row.payload.clone(),
    };
    let updated = tx
        .prepare_cached(
            "UPDATE harvest_completion_deliveries \
             SET state = 'FAILED', last_status = ?3, last_error = ?4, updated_at_us = ?5 \
             WHERE id = ?1 AND attempt = ?2",
        )?
        .execute(params![
            row.id.to_string(),
            row.attempt,
            last_status,
            last_error,
            now_us
        ])?;
    if updated > 0 {
        let entry = callback_dead_letter(
            row.id,
            row.exec.as_uuid(),
            row.attempt,
            last_status,
            &row.target_url,
            payload,
        );
        let input = one_layer(codecs, &entry.input)?;
        tx.prepare_cached(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
                input_json, error, attempts, failed_at, owner, severity, workflow_name, \
                quota_key) \
             VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6, ?7, ?8, ?9, NULL, NULL, \
                     (SELECT workflow_name FROM harvest_executions WHERE exec_id = ?5), \
                     (SELECT quota_key FROM harvest_executions WHERE exec_id = ?5))",
        )?
        .execute(params![
            Uuid::new_v4().to_string(),
            entry.original_task_id.to_string(),
            entry.queue_name,
            entry.task_type,
            row.exec.to_string(),
            input.to_string(),
            entry.error,
            entry.attempts,
            now_us,
        ])?;
    }
    tx.commit()?;
    Ok(updated > 0)
}

/// `input` with one envelope layer of `codecs`, as the Postgres dead-letter
/// writer stores it. A body that does not decode is already ciphertext, so
/// it stays as it is. A dead letter must not fail on a missing key.
fn one_layer(codecs: &PayloadCodecs, input: &Value) -> SqliteResult<Value> {
    codecs.decode_column(input).map_or_else(
        |_| Ok(input.clone()),
        |plain| {
            codecs
                .encode_column(&plain)
                .map_err(|e| crate::codec::user_error(e).into())
        },
    )
}

fn parse_id(text: &str) -> SqliteResult<Uuid> {
    text.parse()
        .map_err(|e| SqliteError::Corrupt(format!("delivery id {text:?}: {e}")))
}

fn parse_json(text: &str) -> SqliteResult<Value> {
    serde_json::from_str(text)
        .map_err(|e| SqliteError::Corrupt(format!("delivery JSON column: {e}")))
}

/// The earliest due time of an open delivery, in epoch milliseconds.
///
/// An open delivery is `PENDING`, or `INFLIGHT` until its lease ends. The
/// plugin wakes a closed tenant at this time, so a backoff never waits for
/// other work in the file.
///
/// # Errors
///
/// Returns a persistence error.
pub fn next_due_at(conn: &Connection) -> SqliteResult<Option<i64>> {
    Ok(conn
        .prepare_cached(
            "SELECT MIN(next_attempt_at) FROM harvest_completion_deliveries \
             WHERE state IN ('PENDING', 'INFLIGHT')",
        )?
        .query_row([], |row| row.get(0))?)
}

/// The columns of one listed delivery row, in the order of the list query.
type ListedRow = (
    String,
    i32,
    String,
    String,
    String,
    i32,
    i32,
    i64,
    Option<i32>,
    Option<String>,
    i64,
    Option<i64>,
);

/// The delivery rows of `exec`, in `callback_index` order, as the Postgres
/// `list_deliveries_for_execution` reads them.
///
/// The unique key on `(exec_id, callback_index)` serves the filter and the
/// order, so the read touches only the rows of the run.
///
/// # Errors
///
/// Returns a persistence error, or [`SqliteError::Corrupt`] for a stored
/// value that does not parse.
pub fn list_for_execution(conn: &Connection, exec: ExecutionId) -> SqliteResult<Vec<DeliveryView>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, callback_index, target_url, terminal_state, state, attempt, max_attempts, \
                next_attempt_at, last_status, last_error, created_at_us, delivered_at_us \
           FROM harvest_completion_deliveries WHERE exec_id = ?1 \
          ORDER BY callback_index",
    )?;
    let rows = stmt.query_map([exec.to_string()], |row| {
        Ok((
            row.get(0)?,
            row.get(1)?,
            row.get(2)?,
            row.get(3)?,
            row.get(4)?,
            row.get(5)?,
            row.get(6)?,
            row.get(7)?,
            row.get(8)?,
            row.get(9)?,
            row.get(10)?,
            row.get(11)?,
        ))
    })?;
    rows.map(|row| view(row?)).collect()
}

/// The neutral view of one listed row.
fn view(row: ListedRow) -> SqliteResult<DeliveryView> {
    let (
        id,
        callback_index,
        target_url,
        terminal_state,
        state,
        attempt,
        max_attempts,
        next_attempt_ms,
        last_status,
        last_error,
        created_us,
        delivered_us,
    ) = row;
    Ok(DeliveryView {
        id: parse_id(&id)?,
        callback_index,
        target_url,
        terminal_state,
        state,
        attempt,
        max_attempts,
        next_attempt_at: Timestamp::from_millisecond(next_attempt_ms)
            .map_err(|e| SqliteError::Corrupt(format!("delivery next_attempt_at: {e}")))?,
        last_status,
        last_error,
        created_at: from_micros(created_us)?,
        delivered_at: delivered_us.map(from_micros).transpose()?,
    })
}

fn from_micros(us: i64) -> SqliteResult<Timestamp> {
    Timestamp::from_microsecond(us)
        .map_err(|e| SqliteError::Corrupt(format!("delivery time {us}: {e}")))
}

/// Redrive the `FAILED` delivery `delivery_id` of `exec`, as the Postgres
/// `redrive_delivery_at` does. The next attempt is due at `next_attempt_ms`
/// epoch milliseconds, and `now_us` is the time of the write.
///
/// The shared [`redrive_plan`] decides the outcome. A row of another run
/// reads as an unknown row, so a caller never learns of a delivery outside
/// the run that it names. A redrive moves the row to `PENDING`, raises its
/// attempt cap and clears its last result. It keeps the attempt, because an
/// attempt number must never repeat. It deletes the `CALLBACK` dead letter
/// of the row too.
///
/// The caller holds the transaction, so the row and the dead letter change
/// together.
///
/// # Errors
///
/// Returns a persistence error.
pub fn redrive(
    conn: &Connection,
    exec: ExecutionId,
    delivery_id: Uuid,
    next_attempt_ms: i64,
    now_us: i64,
) -> SqliteResult<DeliveryRedriveOutcome> {
    let id = delivery_id.to_string();
    let run = exec.to_string();
    let current: Option<(String, i32)> = conn
        .prepare_cached(
            "SELECT state, max_attempts FROM harvest_completion_deliveries \
             WHERE id = ?1 AND exec_id = ?2",
        )?
        .query_row([&id, &run], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    let plan = redrive_plan(current);
    let Some(max_attempts) = plan.max_attempts else {
        return Ok(plan.outcome);
    };
    conn.prepare_cached(
        "UPDATE harvest_completion_deliveries \
         SET state = 'PENDING', max_attempts = ?3, next_attempt_at = ?4, last_status = NULL, \
             last_error = NULL, updated_at_us = ?5 \
         WHERE id = ?1 AND exec_id = ?2 AND state = 'FAILED'",
    )?
    .execute(params![id, run, max_attempts, next_attempt_ms, now_us])?;
    conn.prepare_cached(
        "DELETE FROM harvest_dead_letters WHERE original_task_id = ?1 AND task_type = ?2",
    )?
    .execute(params![id, CALLBACK_DEAD_LETTER_TASK_TYPE])?;
    Ok(DeliveryRedriveOutcome::Redriven)
}
