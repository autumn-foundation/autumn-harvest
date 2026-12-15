//! The next wake time of a Harvest file.
//!
//! A fleet host closes an idle tenant. A closed tenant runs no drive. The
//! host opens the tenant again at the time that [`next_wake_at`] returns.
//!
//! The value is the earliest time at which a drive has due work:
//!
//! - an unfired timer of a running run, an external task deadline included;
//! - the jittered slot of an unpaused schedule, while the scheduler is on.
//!   An auto-paused or exhausted schedule has no slot;
//! - the retry backoff or rate limit wait of a pending activity task of a
//!   running run;
//! - the start or close deadline of a parked activity task;
//! - the close deadline of an activity task that an operator hold covers;
//! - the deadline of a running run;
//! - the SLA deadline of a running run that has not breached. A run breaches
//!   strictly after its deadline, so it is due one millisecond later;
//! - the end of the pause ceiling of a paused run;
//! - the backoff of a running run (`start_at` and `local_retry_at`);
//! - the fire of a held debounce or batch start;
//! - the first token of a start throttle bucket with a held start, and the
//!   expiry of a held start;
//! - an open batch job. Each drive dispatches a chunk of it, so the job is
//!   due again at once. Its wake is its last write, and never before the
//!   bound of the read.
//!
//! A backoff gates a drive only until it ends. A drive does not clear it.
//! So a backoff that ended before the last drive started is no deadline.
//! One that ended later still is: no drive has started its run yet.

use rusqlite::{Connection, params};

use crate::error::SqliteResult;

/// The earliest due time of each source.
///
/// A throttle bucket is due when its balance reaches one token. The time to
/// that token is `(1 - tokens) / refill_rate` seconds, rounded up to the
/// millisecond. A held start that a quota put back waits until its
/// `deferred_at`, so a bucket is never due before its oldest row.
///
/// The rate is the rate in effect at `?4`, the time of the read. An operator
/// override changes the rate when it ends. So the end of an override on a
/// bucket with a held start is a deadline too.
///
/// `running` reads the running runs once, through the state index. The
/// index holds `cast(state as blob)`, so the filter uses the same form.
/// `CROSS JOIN` keeps the running runs as the outer loop. SQLite then reads
/// the timers and the tasks of each running run by key. A fired timer and a
/// finished task stay until retention, so a scan from that side grows with
/// history. The task index holds the state too, so the read takes only the
/// `PENDING` tasks of a run.
///
/// A parked task waits for a worker with other labels, not for a time. So
/// only its start or close deadline counts. A parked task with neither is
/// no deadline. `MIN` with a `NULL` argument is `NULL`, so each argument
/// falls back to the other one.
///
/// A held task waits for a resume, not for a time. Its start budget does not
/// apply while it is held. So only its close deadline counts, and a held
/// task with none is no deadline. Its due time is in the past, so a read
/// that counted it would wake a host again at once, with no work to do.
const NEXT_WAKE_AT_SQL: &str = concat!(
    "\
WITH running AS MATERIALIZED (
    SELECT exec_id, deadline_at, start_at, local_retry_at, sla_deadline_at, sla_breached
      FROM harvest_executions
     WHERE cast(state as blob) = cast('RUNNING' as blob)
)
SELECT MIN(at) FROM (
    SELECT t.fire_at AS at
      FROM running r CROSS JOIN harvest_timers t ON t.exec_id = r.exec_id
     WHERE t.fired = 0
    UNION ALL
    SELECT CASE WHEN ",
    crate::dispatch_pause::held_task_sql!("k"),
    " THEN k.schedule_to_close_at
                WHEN k.parked = 0 THEN k.run_at
                ELSE MIN(COALESCE(k.schedule_to_start_at, k.schedule_to_close_at),
                         COALESCE(k.schedule_to_close_at, k.schedule_to_start_at)) END
      FROM running r CROSS JOIN harvest_tasks k ON k.exec_id = r.exec_id
     WHERE k.state = 'PENDING'
    UNION ALL
    SELECT deadline_at FROM running
    UNION ALL
    SELECT MIN(sla_deadline_at, 9223372036854775806) + 1 FROM running WHERE sla_breached = 0
    UNION ALL
    SELECT start_at FROM running WHERE start_at > ?1
    UNION ALL
    SELECT local_retry_at FROM running WHERE local_retry_at > ?1
    UNION ALL
    SELECT (paused_at + 999) / 1000 + ?5 FROM harvest_executions
     WHERE cast(state as blob) = cast('PAUSED' as blob) AND ?5 IS NOT NULL
    UNION ALL
    SELECT COALESCE(due_at, next_run_at) FROM harvest_schedules
     WHERE ?2 AND paused = 0 AND auto_paused_at IS NULL AND exhausted_at IS NULL
    UNION ALL
    SELECT effective_fire_at FROM harvest_debounce
    UNION ALL
    SELECT fire_at FROM harvest_event_batches
    UNION ALL
    SELECT expires_at FROM harvest_start_throttle WHERE expires_at IS NOT NULL
    UNION ALL
    SELECT MAX(MIN(s.deferred_at), b.last_refilled_at + (
               SELECT CAST(w AS INTEGER) + (w > CAST(w AS INTEGER))
                 FROM (SELECT MAX(0.0, (1.0 - b.tokens) * 1000.0 / (
                           CASE WHEN b.override_expires_at > ?4
                                THEN COALESCE(b.override_refill_rate, b.refill_rate)
                                ELSE b.refill_rate END)) AS w)))
      FROM harvest_start_throttle s
      JOIN harvest_start_throttle_buckets b ON b.bucket_key = s.bucket_key
     GROUP BY s.bucket_key
    UNION ALL
    SELECT b.override_expires_at FROM harvest_start_throttle_buckets b
     WHERE b.override_expires_at > ?4
       AND EXISTS (SELECT 1 FROM harvest_start_throttle s WHERE s.bucket_key = b.bucket_key)
    UNION ALL
    SELECT MAX(MAX(updated_at) / 1000, ?3 + 1) FROM harvest_batch_jobs
     WHERE status IN ('Pending', 'Running')
) WHERE at > ?3"
);

/// The inputs of one [`next_wake_after`] read.
#[derive(Debug, Clone, Copy)]
pub struct Wake {
    /// The start of the last drive, in epoch milliseconds. That drive
    /// started each run whose backoff ended before it. So a backoff counts
    /// only after `consumed`.
    pub consumed: i64,
    /// `false` while the scheduler is off. A slot then fires nothing, so it
    /// is no deadline.
    pub schedules: bool,
    /// Only a deadline after this time counts. Pass `i64::MIN` for every
    /// deadline.
    pub after: i64,
    /// The time of the read. It picks the throttle rates in effect.
    pub now: i64,
    /// The pause ceiling in milliseconds. A paused run resumes at
    /// `paused_at` plus the ceiling. `None` means that no pause ends.
    pub pause_ceiling_ms: Option<i64>,
}

/// The earliest time, in epoch milliseconds, at which a drive has due work
/// after `wake.after`. `None` when no source has such a deadline.
///
/// The pause ceiling ends in whole milliseconds, rounded up from the stored
/// microseconds. So the wake is never early.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the read
/// fails.
pub fn next_wake_after(conn: &Connection, wake: &Wake) -> SqliteResult<Option<i64>> {
    let mut stmt = conn.prepare_cached(NEXT_WAKE_AT_SQL)?;
    Ok(stmt.query_row(
        params![
            wake.consumed,
            wake.schedules,
            wake.after,
            wake.now,
            wake.pause_ceiling_ms
        ],
        |row| row.get(0),
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The read finds the running runs through the state index. It reads
    /// timers and tasks by run key, never by a scan of either table.
    #[test]
    fn the_read_finds_timers_and_tasks_by_run() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {NEXT_WAKE_AT_SQL}"))
            .unwrap()
            .query_map(params![0_i64, true, 0_i64, 0_i64, 60_000_i64], |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            plan.iter().any(|step| step
                .starts_with("SEARCH harvest_executions USING INDEX idx_harvest_executions_state")),
            "{plan:#?}"
        );
        assert!(
            !plan.iter().any(|step| step == "SCAN harvest_executions"),
            "{plan:#?}"
        );
        // `t` is the timer alias and `k` the task alias. The task index also
        // holds the state, so the read skips each finished task of a run.
        for (alias, key) in [("t", "(exec_id=?)"), ("k", "(exec_id=? AND state=?)")] {
            assert!(
                plan.iter().any(
                    |step| step.starts_with(&format!("SEARCH {alias} ")) && step.ends_with(key)
                ),
                "{alias}: {plan:#?}"
            );
            assert!(
                !plan.iter().any(|step| step == &format!("SCAN {alias}")),
                "{alias}: {plan:#?}"
            );
        }
    }
}
