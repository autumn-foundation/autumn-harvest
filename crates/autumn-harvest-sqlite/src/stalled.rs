//! The stalled-run read of `GET /workflows?no_progress_minutes=N`.
//!
//! A run is a candidate when it is open and no event of it is recorded at
//! or after the bound. The read then takes the pending work of each
//! candidate. The shared [`StallFacts`] rule names the reason, and leaves
//! out a run that sleeps on a future timer unless the caller asks for it.

use autumn_harvest::stall_diagnosis::{StallFacts, StallReason};
use autumn_harvest::time::from_microsecond_clamped;
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension};

use crate::error::SqliteResult;
use crate::visibility::{ExecutionFilter, ExecutionSummary, MAX_LIST_LIMIT};

/// The states that a stalled read takes when the filter names none.
const DEFAULT_STATES: [&str; 2] = ["RUNNING", "SUSPENDED"];

/// The states that a stalled read can return. A paused run makes no
/// progress by design, so only a filter that names `PAUSED` returns it.
const OPEN_STATES: [&str; 3] = ["RUNNING", "SUSPENDED", "PAUSED"];

/// The question of one stalled read.
#[derive(Debug, Clone)]
pub struct StalledQuery {
    /// The other filters of the list. Its cursor and its page size are
    /// ignored: the read returns every match.
    pub filter: ExecutionFilter,
    /// A run with an event recorded at or after this time made progress.
    pub since: Timestamp,
    /// The time against which a timer is due.
    pub now: Timestamp,
    /// Also return a run whose only pending work is a future timer.
    pub include_sleeping: bool,
}

/// One run that made no progress.
#[derive(Debug, Clone)]
pub struct StalledRun {
    /// The run, as the list returns it.
    pub summary: ExecutionSummary,
    /// The time of the newest event of the run, if one has a time.
    pub last_event_at: Option<Timestamp>,
    /// Why the run waits.
    pub reason: StallReason,
}

/// Each run that `query` matches, newest first.
///
/// # Errors
///
/// Returns the errors of the list read, and [`SqliteError::Sqlite`] if a
/// fact read fails.
///
/// [`SqliteError::Sqlite`]: crate::SqliteError::Sqlite
pub fn stalled(conn: &Connection, query: &StalledQuery) -> SqliteResult<Vec<StalledRun>> {
    let states: Vec<String> = if query.filter.states.is_empty() {
        DEFAULT_STATES.map(str::to_owned).to_vec()
    } else {
        query
            .filter
            .states
            .iter()
            .filter(|state| OPEN_STATES.contains(&state.as_str()))
            .cloned()
            .collect()
    };
    if states.is_empty() {
        return Ok(Vec::new());
    }
    let mut filter = ExecutionFilter {
        states,
        no_progress_since: Some(query.since),
        before: None,
        limit: Some(MAX_LIST_LIMIT),
        ..query.filter.clone()
    };
    let now_ms = query.now.as_millisecond();
    let mut runs = Vec::new();
    loop {
        let page = crate::visibility::list(conn, &filter)?;
        for summary in page.executions {
            let Some(exec_id) = summary.exec_id.value() else {
                continue;
            };
            let (last_event_at, facts) = stall_facts(conn, exec_id, now_ms)?;
            if !query.include_sleeping && facts.sleeps() {
                continue;
            }
            runs.push(StalledRun {
                summary,
                last_event_at,
                reason: facts.reason(),
            });
        }
        match page.next {
            Some(next) => filter.before = Some(next),
            None => return Ok(runs),
        }
    }
}

/// The newest event time and the pending work of the run `exec_id`.
///
/// A task row, a first drive that has not run and a retry backoff are each
/// pending work of the run. Postgres keeps each of them as a task row. A
/// handoff deadline is a timer row here, but the body armed no such timer.
fn stall_facts(
    conn: &Connection,
    exec_id: &str,
    now_ms: i64,
) -> SqliteResult<(Option<Timestamp>, StallFacts)> {
    let row = conn
        .prepare_cached(
            "SELECT \
               (SELECT MAX(recorded_at) FROM harvest_events WHERE exec_id = ?1), \
               EXISTS (SELECT 1 FROM harvest_tasks \
                       WHERE exec_id = ?1 AND state IN ('PENDING', 'RUNNING')) \
                 OR start_pending <> 0 OR local_retry_at IS NOT NULL, \
               EXISTS (SELECT 1 FROM harvest_executions AS child \
                       WHERE child.parent_exec_id = ?1 AND child.state NOT IN \
                         ('COMPLETED', 'FAILED', 'CANCELLED', 'TIMED_OUT', \
                          'CONTINUED_AS_NEW', 'TERMINATED')), \
               EXISTS (SELECT 1 FROM harvest_signals WHERE exec_id = ?1 AND delivered = 0), \
               EXISTS (SELECT 1 FROM harvest_timers \
                       WHERE exec_id = ?1 AND fired = 0 AND fire_at > ?2 \
                         AND timer_id NOT GLOB '__external_deadline:*'), \
               EXISTS (SELECT 1 FROM harvest_timers \
                       WHERE exec_id = ?1 AND fired = 0 AND fire_at <= ?2 \
                         AND timer_id NOT GLOB '__external_deadline:*') \
             FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row(rusqlite::params![exec_id, now_ms], |row| {
            Ok((
                row.get::<_, Option<i64>>(0)?,
                StallFacts {
                    pending_task: row.get(1)?,
                    open_child: row.get(2)?,
                    buffered_signal: row.get(3)?,
                    future_timer: row.get(4)?,
                    overdue_timer: row.get(5)?,
                },
            ))
        })
        .optional()?;
    Ok(
        row.map_or((None, StallFacts::default()), |(newest, facts)| {
            (newest.map(from_microsecond_clamped), facts)
        }),
    )
}
