//! The run history of a schedule, as the Postgres run history route reads it.
//!
//! Each run that a schedule starts records its origin and its slot. The
//! list orders by the slot, else by the start, newest first. The same key
//! drives the keyset cursor, as on Postgres.

use autumn_harvest::ExecutionId;
use jiff::Timestamp;
use rusqlite::{Connection, params};

use crate::error::{SqliteError, SqliteResult};

/// One run of a schedule, in the shape of the Postgres `ScheduleRunRow`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct ScheduleRun {
    /// The run.
    pub execution_id: ExecutionId,
    /// The slot that the run fired for. A manual trigger has none.
    pub nominal_fire_time: Option<Timestamp>,
    /// When the run started.
    pub started_at: Timestamp,
    /// When the run closed, or `None` while it is open.
    pub completed_at: Option<Timestamp>,
    /// The state of the run.
    pub state: String,
    /// `scheduled`, `backfill` or `manual_trigger`. A run from before the
    /// origin column has none.
    pub origin: Option<String>,
    /// The stored error of the run, if any.
    pub error: Option<String>,
}

impl ScheduleRun {
    /// The sort key: the slot, else the start, as on Postgres.
    #[must_use]
    pub fn sort_key(&self) -> Timestamp {
        self.nominal_fire_time.unwrap_or(self.started_at)
    }
}

/// The filters and the keyset cursor of a run list, as on Postgres.
///
/// It is `non_exhaustive`: build it with [`ScheduleRunFilter::new`] and the
/// setters.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct ScheduleRunFilter {
    /// Keep these states. Empty keeps every state.
    pub states: Vec<String>,
    /// Keep these origins. Empty keeps every origin.
    pub origins: Vec<String>,
    /// Keep the runs that started at or after this time.
    pub since: Option<Timestamp>,
    /// Keep the runs that started before this time.
    pub until: Option<Timestamp>,
    /// Keep the runs strictly before this sort key and run id.
    pub cursor: Option<(Timestamp, ExecutionId)>,
    /// The page size. The list returns one more row, so a caller sees a
    /// next page.
    pub limit: i64,
}

impl ScheduleRunFilter {
    /// A filter that keeps every run, with a page of `limit` rows.
    #[must_use]
    pub fn new(limit: i64) -> Self {
        Self {
            limit,
            ..Self::default()
        }
    }

    /// Keep the runs in one of `states`.
    #[must_use]
    pub fn states<S: Into<String>>(mut self, states: impl IntoIterator<Item = S>) -> Self {
        self.states = states.into_iter().map(Into::into).collect();
        self
    }

    /// Keep the runs of one of `origins`.
    #[must_use]
    pub fn origins<S: Into<String>>(mut self, origins: impl IntoIterator<Item = S>) -> Self {
        self.origins = origins.into_iter().map(Into::into).collect();
        self
    }

    /// Keep the runs that started at or after `since`.
    #[must_use]
    pub const fn since(mut self, since: Timestamp) -> Self {
        self.since = Some(since);
        self
    }

    /// Keep the runs that started before `until`.
    #[must_use]
    pub const fn until(mut self, until: Timestamp) -> Self {
        self.until = Some(until);
        self
    }

    /// Keep the runs strictly before the sort key `key` and the run `id`.
    #[must_use]
    pub const fn cursor(mut self, key: Timestamp, id: ExecutionId) -> Self {
        self.cursor = Some((key, id));
        self
    }
}

/// The count of the scheduled runs in one state.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct ScheduleRunCount {
    /// The state.
    pub state: String,
    /// The scheduled runs in that state.
    pub count: i64,
}

impl ScheduleRunCount {
    /// The count `count` of the state `state`.
    #[must_use]
    pub fn new(state: impl Into<String>, count: i64) -> Self {
        Self {
            state: state.into(),
            count,
        }
    }
}

/// A JSON array of `values`, for an `IN (SELECT value FROM json_each(?))`.
fn json_list(values: &[String]) -> SqliteResult<String> {
    Ok(serde_json::to_string(values)?)
}

fn micros(at: Option<Timestamp>) -> Option<i64> {
    at.map(Timestamp::as_microsecond)
}

/// The runs of the schedule `schedule`, newest slot first.
///
/// A run with no start time predates the start column and has no place in
/// the order, so the list skips it. Every schedule run has one.
///
/// # Errors
///
/// Returns [`SqliteError::Corrupt`] for a damaged row, or
/// [`SqliteError::Sqlite`] if the read fails.
pub fn list(
    conn: &Connection,
    schedule: &str,
    filter: &ScheduleRunFilter,
) -> SqliteResult<Vec<ScheduleRun>> {
    let (cursor_key, cursor_id) = filter.cursor.map_or((None, None), |(key, id)| {
        (Some(key.as_microsecond()), Some(id.to_string()))
    });
    let mut stmt = conn.prepare_cached(
        "SELECT exec_id, scheduled_for, started_at, closed_at, state, schedule_origin, error \
           FROM harvest_executions \
          WHERE schedule_name = ?1 AND started_at IS NOT NULL \
            AND (json_array_length(?2) = 0 OR state IN (SELECT value FROM json_each(?2))) \
            AND (json_array_length(?3) = 0 \
                 OR schedule_origin IN (SELECT value FROM json_each(?3))) \
            AND (?4 IS NULL OR started_at >= ?4) \
            AND (?5 IS NULL OR started_at < ?5) \
            AND (?6 IS NULL \
                 OR COALESCE(scheduled_for, started_at) < ?6 \
                 OR (COALESCE(scheduled_for, started_at) = ?6 AND exec_id < ?7)) \
          ORDER BY COALESCE(scheduled_for, started_at) DESC, exec_id DESC \
          LIMIT ?8",
    )?;
    let rows = stmt.query_map(
        params![
            schedule,
            json_list(&filter.states)?,
            json_list(&filter.origins)?,
            micros(filter.since),
            micros(filter.until),
            cursor_key,
            cursor_id,
            filter.limit.max(0).saturating_add(1),
        ],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, Option<i64>>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
            ))
        },
    )?;
    let time = autumn_harvest::time::from_microsecond_clamped;
    let mut out = Vec::new();
    for row in rows {
        let (exec, slot, started, closed, state, origin, error) = row?;
        out.push(ScheduleRun {
            execution_id: exec
                .parse()
                .map_err(|_| SqliteError::corrupt("harvest_executions.exec_id"))?,
            nominal_fire_time: slot.map(time),
            started_at: time(started),
            completed_at: closed.map(time),
            state,
            origin,
            error,
        });
    }
    Ok(out)
}

/// The scheduled runs of `schedule` by state, in state order.
///
/// It counts the `scheduled` origin only, as on Postgres. A backfill or a
/// manual trigger then never moves the cadence counts.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if the read fails.
pub fn summary(
    conn: &Connection,
    schedule: &str,
    since: Option<Timestamp>,
    until: Option<Timestamp>,
) -> SqliteResult<Vec<ScheduleRunCount>> {
    let mut stmt = conn.prepare_cached(
        "SELECT state, COUNT(*) FROM harvest_executions \
          WHERE schedule_name = ?1 AND schedule_origin = 'scheduled' \
            AND (?2 IS NULL OR started_at >= ?2) \
            AND (?3 IS NULL OR started_at < ?3) \
          GROUP BY state ORDER BY state",
    )?;
    let rows = stmt.query_map(params![schedule, micros(since), micros(until)], |row| {
        Ok(ScheduleRunCount {
            state: row.get(0)?,
            count: row.get(1)?,
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}
