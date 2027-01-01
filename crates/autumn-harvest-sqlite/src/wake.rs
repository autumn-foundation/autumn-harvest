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
//! - the start or close deadline of an unstarted remote task of the task
//!   market, and the close deadline of a started one. The market expiry
//!   runs at the next drive;
//! - the deadline and the chain deadline of a running run;
//! - the SLA deadline of a running run that has not breached. A run breaches
//!   strictly after its deadline, so it is due one millisecond later;
//! - the end of the pause ceiling of a paused run;
//! - the backoff of a running run (`start_at` and `local_retry_at`);
//! - the fire of a held debounce or batch start;
//! - the first token of a start throttle bucket with a held start, and the
//!   expiry of a held start;
//! - an open batch job. Each drive dispatches a chunk of it, so the job is
//!   due again at once. Its wake is its last write, and never before the
//!   bound of the read;
//! - a deferred completion trigger start. An untried row is due at its
//!   write, and a refused row at the end of its backoff. Neither is due
//!   before the bound of the read, because the relay of a drive moves the
//!   backoff of each row that it refuses;
//! - the recheck of a cost hold, while its signal is high and a task of a
//!   held type is ready. The runtime adds it with [`has_ready_task_of`],
//!   because the hold lives in memory.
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
/// A ready task of a type that a cost hold holds now waits for the signal
/// to fall. `?6` names those types. Only its deadlines count here, as for a
/// parked task. The runtime adds the recheck of the hold.
///
/// A drive of a run in its `local_retry_at` backoff runs no cycle. So a
/// timer or a task of that run is due no earlier than the end of the
/// backoff, as `gate`. A replay-divergence block and a quota refusal wait
/// there too. Without the gate, a past timer of a blocked run would wake the
/// host again at once, with no work to do. `MAX` with a `NULL` argument is
/// `NULL`, so a task with no deadline stays no deadline.
///
/// A remote task is `RUNNING` with a `remote_at` mark. It waits in the task
/// market, where no inline claim reads its deadlines. The market expiry of
/// a drive times it out, as the Postgres timeout scanner does. A task that
/// its file did not admit can still time out at its start deadline. A
/// claim can hold it past that deadline, and then only its close deadline
/// counts. So a start deadline counts only while it is after the bound of
/// the read. An admitted task started, so only its close deadline counts. A paused run
/// times out no remote task, and the `running` read holds no paused run.
///
/// A held task waits for a resume, not for a time. Its start budget does not
/// apply while it is held. So only its close deadline counts, and a held
/// task with none is no deadline. Its due time is in the past, so a read
/// that counted it would wake a host again at once, with no work to do.
///
/// A run on a held queue runs no cycle, so its timers and its backoffs are
/// no deadline either. Its activity tasks still count, because a drive of
/// the held run runs each task of a queue with no hold. Its run deadline,
/// its chain deadline and its SLA deadline still count, because a drive
/// enforces each of them in the hold.
const NEXT_WAKE_AT_SQL: &str = concat!(
    "\
WITH running AS MATERIALIZED (
    SELECT exec_id, deadline_at, chain_deadline_at, start_at, local_retry_at, sla_deadline_at,
           sla_breached, COALESCE(local_retry_at, 0) AS gate, ",
    crate::dispatch_pause::held_run_sql!("harvest_executions"),
    " AS held
      FROM harvest_executions
     WHERE cast(state as blob) = cast('RUNNING' as blob)
)
SELECT MIN(at) FROM (
    SELECT MAX(t.fire_at, r.gate) AS at
      FROM running r CROSS JOIN harvest_timers t ON t.exec_id = r.exec_id
     WHERE t.fired = 0 AND r.held = 0
    UNION ALL
    SELECT MAX(r.gate, CASE WHEN ",
    crate::dispatch_pause::held_task_sql!("k"),
    " THEN k.schedule_to_close_at
                WHEN k.parked = 0
                 AND NOT (k.run_at <= ?4 AND k.name IN (SELECT value FROM json_each(?6)))
                THEN k.run_at
                ELSE MIN(COALESCE(k.schedule_to_start_at, k.schedule_to_close_at),
                         COALESCE(k.schedule_to_close_at, k.schedule_to_start_at)) END)
      FROM running r CROSS JOIN harvest_tasks k ON k.exec_id = r.exec_id
     WHERE k.state = 'PENDING'
    UNION ALL
    SELECT CASE WHEN k.remote_started_at IS NULL AND k.schedule_to_start_at > ?3
                THEN MIN(k.schedule_to_start_at,
                         COALESCE(k.schedule_to_close_at, k.schedule_to_start_at))
                ELSE k.schedule_to_close_at END
      FROM running r CROSS JOIN harvest_tasks k ON k.exec_id = r.exec_id
     WHERE k.state = 'RUNNING' AND k.remote_at IS NOT NULL
    UNION ALL
    SELECT deadline_at FROM running
    UNION ALL
    SELECT chain_deadline_at FROM running
    UNION ALL
    SELECT MIN(sla_deadline_at, 9223372036854775806) + 1 FROM running WHERE sla_breached = 0
    UNION ALL
    SELECT start_at FROM running WHERE start_at > ?1 AND held = 0
    UNION ALL
    SELECT local_retry_at FROM running WHERE local_retry_at > ?1 AND held = 0
    UNION ALL
    SELECT (paused_at + 999) / 1000 + ?5 FROM harvest_executions
     WHERE cast(state as blob) = cast('PAUSED' as blob) AND ?5 IS NOT NULL
    UNION ALL
    SELECT COALESCE(due_at, next_run_at) FROM harvest_schedules
     WHERE ?2 AND paused = 0 AND auto_paused_at IS NULL AND exhausted_at IS NULL
       AND NOT (?7 AND substr(workflow_name, 1, length(?8)) = ?8)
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
    UNION ALL
    SELECT MAX(MIN(created_at_us) / 1000, ?3 + 1) FROM harvest_completion_trigger_outbox
     WHERE next_attempt_at IS NULL
    UNION ALL
    SELECT MAX(MIN(next_attempt_at), ?3 + 1) FROM harvest_completion_trigger_outbox
     WHERE next_attempt_at IS NOT NULL
) WHERE at > ?3"
);

/// The inputs of one [`next_wake_after`] read.
#[derive(Debug, Clone, Copy)]
pub struct Wake<'a> {
    /// The start of the last drive, in epoch milliseconds. That drive
    /// started each run whose backoff ended before it. So a backoff counts
    /// only after `consumed`.
    pub consumed: i64,
    /// `false` while the scheduler is off. A slot then fires nothing, so it
    /// is no deadline.
    pub schedules: bool,
    /// `true` leaves the canary probe schedules out. A probe is then no
    /// deadline, so it never opens a closed tenant.
    pub skip_canary: bool,
    /// Only a deadline after this time counts. Pass `i64::MIN` for every
    /// deadline.
    pub after: i64,
    /// The time of the read. It picks the throttle rates in effect.
    pub now: i64,
    /// The pause ceiling in milliseconds. A paused run resumes at
    /// `paused_at` plus the ceiling. `None` means that no pause ends.
    pub pause_ceiling_ms: Option<i64>,
    /// The activity types that a cost hold holds now. Empty when no hold
    /// is set, or when its signal is low.
    pub cost_held: &'a [String],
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
pub fn next_wake_after(conn: &Connection, wake: &Wake<'_>) -> SqliteResult<Option<i64>> {
    let mut stmt = conn.prepare_cached(NEXT_WAKE_AT_SQL)?;
    Ok(stmt.query_row(
        params![
            wake.consumed,
            wake.schedules,
            wake.after,
            wake.now,
            wake.pause_ceiling_ms,
            names_json(wake.cost_held),
            wake.skip_canary,
            autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX
        ],
        |row| row.get(0),
    )?)
}

/// `names` as a JSON array, for `json_each`.
fn names_json(names: &[String]) -> String {
    serde_json::to_string(names).unwrap_or_else(|_| "[]".to_owned())
}

/// Whether a running run has a ready task of one of `names` at `now`.
///
/// A ready task is `PENDING`, due, not parked and not held by an operator.
/// A hold on the queue of its run does not hold it, because a drive of the
/// held run runs it.
/// A cost hold skips such a task, so the host must come back for it. A task
/// that is due later has its own wake in [`next_wake_after`].
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the read
/// fails.
pub fn has_ready_task_of(conn: &Connection, names: &[String], now: i64) -> SqliteResult<bool> {
    if names.is_empty() {
        return Ok(false);
    }
    let mut stmt = conn.prepare_cached(HAS_READY_TASK_OF_SQL)?;
    Ok(stmt.query_row(params![names_json(names), now], |row| row.get(0))?)
}

/// The read of [`has_ready_task_of`]. It reads the running runs through the
/// state index, then their `PENDING` tasks by key, as the wake read does.
const HAS_READY_TASK_OF_SQL: &str = concat!(
    "\
SELECT EXISTS (
    SELECT 1
      FROM harvest_executions r CROSS JOIN harvest_tasks k ON k.exec_id = r.exec_id
     WHERE cast(r.state as blob) = cast('RUNNING' as blob)
       AND k.state = 'PENDING' AND k.parked = 0 AND k.run_at <= ?2
       AND k.name IN (SELECT value FROM json_each(?1))
       AND NOT ",
    crate::dispatch_pause::held_task_sql!("k"),
    ")"
);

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
            .query_map(
                params![0_i64, true, 0_i64, 0_i64, 60_000_i64, "[]", false, "p"],
                |row| row.get::<_, String>(3),
            )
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

    /// The held task read finds the running runs through the state index,
    /// then their `PENDING` tasks by key.
    #[test]
    fn the_held_task_read_finds_tasks_by_run() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(crate::schema::SCHEMA).unwrap();
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {HAS_READY_TASK_OF_SQL}"))
            .unwrap()
            .query_map(params![r#"["a"]"#, 0_i64], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|step| step.starts_with("SEARCH r USING INDEX idx_harvest_executions_state")),
            "{plan:#?}"
        );
        assert!(
            plan.iter()
                .any(|step| step.starts_with("SEARCH k ")
                    && step.ends_with("(exec_id=? AND state=?)")),
            "{plan:#?}"
        );
    }
}
