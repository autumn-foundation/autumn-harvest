//! Detection of workflow SLA breaches.
//!
//! This is the `SQLite` twin of the Postgres scanner
//! `timeout::enforce_workflow_sla_breaches`. Each drive pass calls
//! [`enforce_breaches`] once.

use autumn_harvest::telemetry::MetricsRecorder;
use rusqlite::{Connection, params};

use crate::error::SqliteResult;

/// The condition of a run that can still breach.
///
/// The partial index [`SLA_INDEX`] holds the same terms, and the scan repeats
/// them, so `SQLite` can use the index. A run that closed on time is not in
/// it. So the index holds the open runs with an SLA and the late runs that
/// the next scan flags.
macro_rules! open_sla_terms {
    () => {
        "sla_breached = 0 AND sla_deadline_at IS NOT NULL \
         AND (closed_at IS NULL OR closed_at > sla_deadline_at * 1000)"
    };
}

/// The index of the runs that can still breach. The migration builds it
/// after it adds the SLA columns.
pub const SLA_INDEX: &str = concat!(
    "CREATE INDEX IF NOT EXISTS idx_harvest_executions_sla_deadline \
     ON harvest_executions (sla_deadline_at) WHERE ",
    open_sla_terms!(),
    ";"
);

/// The breach scan. `?1` is the time of the scan in epoch microseconds.
///
/// The deadline holds milliseconds and the close time microseconds. A run
/// breaches when its deadline is before its close, or before the scan for an
/// open run. `(t + 999) / 1000` rounds a time up to the millisecond, so a
/// close half a millisecond after the deadline is a breach, as on Postgres.
const SCAN_SQL: &str = concat!(
    "UPDATE harvest_executions SET sla_breached = 1, sla_breached_at = ?1 \
     WHERE ",
    open_sla_terms!(),
    " AND state <> 'PAUSED' \
     AND sla_deadline_at < (COALESCE(closed_at, ?1) + 999) / 1000 \
     RETURNING exec_id, workflow_name, queue_name"
);

/// Flag each run that passed its SLA deadline, and return the count.
///
/// The scan sets `sla_breached` and `sla_breached_at` on each unflagged run
/// whose `sla_deadline_at` passed. An open run compares the deadline with
/// `now_us`. A closed run compares it with its close time. So a run that
/// closed before its deadline never breaches. A run that passed it and then
/// closed before a scan still breaches after the fact. A paused run is
/// excluded, because a pause stops the SLA clock.
///
/// The scan records `harvest.workflow.sla_breached` once for each flagged
/// run. The `sla_breached = 0` guard and the one writer make it exactly once.
/// The metric names the queue of the run, as the Postgres scanner does.
///
/// The scan never ends, cancels or changes a run. It appends no event, so
/// `harvest_events` is untouched and replay does not change.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
/// write fails.
pub fn enforce_breaches(
    conn: &Connection,
    now_us: i64,
    metrics: &dyn MetricsRecorder,
) -> SqliteResult<usize> {
    let mut stmt = conn.prepare_cached(SCAN_SQL)?;
    let breached = stmt
        .query_map(params![now_us], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (exec_id, workflow_name, queue) in &breached {
        tracing::warn!(
            exec_id = %exec_id,
            workflow_name = %workflow_name,
            queue = %queue,
            "soft SLA deadline exceeded; the run continues to completion"
        );
        metrics.record_workflow_sla_breach(workflow_name, queue);
    }
    Ok(breached.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The scan finds its runs through the partial index, never by a scan
    /// of the run table.
    #[test]
    fn the_scan_reads_the_partial_index() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        crate::schema::migrate(&conn).unwrap();
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {SCAN_SQL}"))
            .unwrap()
            .query_map(params![0_i64], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|step| step.contains("USING INDEX idx_harvest_executions_sla_deadline")),
            "{plan:#?}"
        );
    }
}
