//! The history size read of `GET /workflows?history_bloat_min_events=N`.
//!
//! A run is a candidate when its state is not terminal and it has at least
//! `N` events. The read counts the events of each candidate, and returns
//! the largest histories first, as the Postgres list does.

use rusqlite::Connection;

use crate::error::SqliteResult;
use crate::visibility::{ExecutionFilter, ExecutionSummary, MAX_LIST_LIMIT};

/// The question of one history size read.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BloatQuery {
    /// The other filters of the list. Its page size is the number of rows
    /// to return. Its cursor and its order are ignored.
    pub filter: ExecutionFilter,
    /// The fewest events that a returned run has. The filter can name a
    /// larger bound in `min_history_events`, and then the larger bound
    /// applies.
    pub min_events: u64,
}

/// One live run and the number of its events.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BloatRun {
    /// The run, as the list returns it.
    pub summary: ExecutionSummary,
    /// The number of events that the run has now.
    pub history_event_count: i64,
}

/// The live runs that `query` matches, the largest history first.
///
/// Runs with the same count come in the order of their execution ids. The
/// read keeps at most the page size of the filter.
///
/// # Errors
///
/// Returns the errors of the list read, and [`SqliteError::Sqlite`] if a
/// count fails.
///
/// [`SqliteError::Sqlite`]: crate::SqliteError::Sqlite
pub fn history_bloat(conn: &Connection, query: &BloatQuery) -> SqliteResult<Vec<BloatRun>> {
    let keep = query
        .filter
        .limit
        .unwrap_or(crate::visibility::DEFAULT_LIST_LIMIT)
        .clamp(1, MAX_LIST_LIMIT);
    let keep = usize::try_from(keep).unwrap_or(usize::MAX);
    // The stricter of the two bounds applies, as on Postgres.
    let min_events = query
        .filter
        .min_history_events
        .map_or(query.min_events, |other| other.max(query.min_events));
    let mut filter = ExecutionFilter {
        min_history_events: Some(min_events),
        live_only: true,
        before: None,
        order: crate::visibility::ListOrder::NewestFirst,
        limit: Some(MAX_LIST_LIMIT),
        ..query.filter.clone()
    };
    let mut runs: Vec<BloatRun> = Vec::new();
    loop {
        let page = crate::visibility::list(conn, &filter)?;
        for summary in page.executions {
            let Some(exec_id) = summary.exec_id.value() else {
                continue;
            };
            let history_event_count = event_count(conn, exec_id)?;
            runs.push(BloatRun {
                summary,
                history_event_count,
            });
        }
        // Keep the page size of the best rows, so the memory stays bounded.
        sort_bloat_runs(&mut runs);
        runs.truncate(keep);
        match page.next {
            Some(cursor) => filter.before = Some(cursor),
            None => return Ok(runs),
        }
    }
}

/// Sort `runs` the largest history first, then by the execution id, as the
/// Postgres read and its shard merge sort them.
pub fn sort_bloat_runs(runs: &mut [BloatRun]) {
    runs.sort_by(|a, b| {
        b.history_event_count
            .cmp(&a.history_event_count)
            .then_with(|| a.summary.exec_id.value().cmp(&b.summary.exec_id.value()))
    });
}

/// The number of events of `exec_id`. The primary key of `harvest_events`
/// answers it.
fn event_count(conn: &Connection, exec_id: &str) -> SqliteResult<i64> {
    let mut statement =
        conn.prepare_cached("SELECT COUNT(*) FROM harvest_events WHERE exec_id = ?1")?;
    Ok(statement.query_row([exec_id], |row| row.get(0))?)
}
