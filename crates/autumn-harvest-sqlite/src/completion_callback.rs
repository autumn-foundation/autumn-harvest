//! The completion-callback delivery rows of this file.
//!
//! The terminal transaction of a run writes one row for each target whose
//! filter matches its state, as the Postgres terminal commit does. The
//! shared plan of `autumn_harvest::completion_callback` decides the rows,
//! so both backends send the same envelope to the same targets. This
//! module only stores the rows.
//!
//! The JSON columns keep the Postgres JSON. `next_attempt_at` holds epoch
//! milliseconds, and the `_us` columns hold epoch microseconds.

use autumn_harvest::completion_callback::PlannedDelivery;
use autumn_harvest::types::ExecutionId;
use rusqlite::{Connection, params};

use crate::error::SqliteResult;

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
