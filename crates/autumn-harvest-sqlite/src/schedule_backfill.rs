//! The backfill of a schedule, as the Postgres backfill route runs it.
//!
//! The caller plans the slots. The runtime starts each slot that has no run
//! yet, through the run limit, the run budget and the start throttle, in the
//! Postgres order. Each backfill adds one row to the backfill log, which the
//! schedule routes read as `last_backfill`.

use std::collections::BTreeMap;

use jiff::Timestamp;
use rusqlite::{Connection, params};

use crate::error::{SqliteError, SqliteResult};

/// The origin of a run that a backfill starts, as on Postgres.
pub const ORIGIN_BACKFILL: &str = "backfill";

/// One backfill of a schedule.
///
/// It is `non_exhaustive`: build it with [`BackfillRequest::new`] and the
/// setters.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BackfillRequest {
    /// The start of the window, as the caller asked for it.
    pub from: Timestamp,
    /// The end of the window, as the caller asked for it.
    pub to: Timestamp,
    /// The planned slots, oldest first. Each pair holds the slot that names
    /// the run, then its fire time after the calendar.
    pub slots: Vec<(Timestamp, Timestamp)>,
    /// `true` projects the counts and starts nothing.
    pub dry_run: bool,
    /// The actor that the log row names.
    pub actor: String,
    /// The source that the log row names.
    pub source: String,
}

impl BackfillRequest {
    /// A backfill of `slots` in the window from `from` to `to`.
    #[must_use]
    pub const fn new(from: Timestamp, to: Timestamp, slots: Vec<(Timestamp, Timestamp)>) -> Self {
        Self {
            from,
            to,
            slots,
            dry_run: false,
            actor: String::new(),
            source: String::new(),
        }
    }

    /// Project the counts and start nothing.
    #[must_use]
    pub const fn dry_run(mut self, dry_run: bool) -> Self {
        self.dry_run = dry_run;
        self
    }

    /// Name the actor and the source in the log row.
    #[must_use]
    pub fn by(mut self, actor: impl Into<String>, source: impl Into<String>) -> Self {
        self.actor = actor.into();
        self.source = source.into();
        self
    }
}

/// What one backfill did, in the counts of the Postgres response.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct BackfillReport {
    /// `dry_run`, `complete` or `partial`.
    pub status: String,
    /// The planned slots.
    pub total: usize,
    /// The slots that got a run or a held start.
    pub dispatched: usize,
    /// The slots that the gates skipped.
    pub skipped: usize,
    /// The slots whose start failed.
    pub failed: usize,
    /// The skipped slots by reason, with the Postgres reason keys.
    pub skipped_reasons: BTreeMap<String, usize>,
    /// The reason of each failed slot.
    pub failures: Vec<String>,
}

impl BackfillReport {
    /// Count one skipped slot under `reason`.
    pub(crate) fn skip(&mut self, reason: &str) {
        self.skipped += 1;
        *self.skipped_reasons.entry(reason.to_owned()).or_insert(0) += 1;
    }

    /// Count one failed slot.
    pub(crate) fn fail(&mut self, reason: String) {
        self.failed += 1;
        self.failures.push(reason);
    }
}

/// One row of the backfill log, in the shape of the Postgres
/// `BackfillLogRow`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct BackfillLog {
    /// The row id.
    pub id: uuid::Uuid,
    /// The schedule.
    pub schedule_name: String,
    /// The actor of the backfill.
    pub actor: String,
    /// The source of the backfill.
    pub source: String,
    /// The start of the window.
    pub from: Timestamp,
    /// The end of the window.
    pub to: Timestamp,
    /// `true` for a dry run.
    pub dry_run: bool,
    /// The planned slots.
    pub total: i64,
    /// The dispatched slots.
    pub dispatched: i64,
    /// The skipped slots.
    pub skipped: i64,
    /// The failed slots.
    pub failed: i64,
    /// `dry_run`, `complete` or `partial`.
    pub status: String,
    /// The error summary of a partial backfill.
    pub error_summary: Option<String>,
    /// When the backfill started.
    pub started_at: Timestamp,
    /// When the backfill ended.
    pub completed_at: Option<Timestamp>,
}

fn at(micros: i64) -> SqliteResult<Timestamp> {
    Timestamp::from_microsecond(micros).map_err(|_| SqliteError::corrupt("harvest_backfill_log"))
}

fn count(value: usize) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// The runs of the slot run `workflow_id` of `workflow_name`, in any state.
///
/// A sealed run counts, so a backfill never starts a slot twice.
pub fn slot_runs(conn: &Connection, workflow_name: &str, workflow_id: &str) -> SqliteResult<i64> {
    Ok(conn
        .prepare_cached(
            "SELECT COUNT(*) FROM harvest_executions \
              WHERE workflow_name = ?1 AND workflow_id = ?2",
        )?
        .query_row(params![workflow_name, workflow_id], |row| row.get(0))?)
}

/// Count one run that a backfill started against the budget of
/// `workflow_name`. The run that reaches `max_runs` ends the schedule.
///
/// The next slot stays, as on Postgres. The tick owns it.
pub fn count_run(
    conn: &Connection,
    workflow_name: &str,
    max_runs: Option<u32>,
    now: i64,
) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_schedules SET runs_started = runs_started + 1 WHERE workflow_name = ?1",
    )?
    .execute(params![workflow_name])?;
    conn.prepare_cached(
        "UPDATE harvest_schedules SET exhausted_at = ?2, exhausted_reason = 'max_runs_exhausted' \
          WHERE workflow_name = ?1 AND exhausted_at IS NULL \
            AND ?3 IS NOT NULL AND ?3 > 0 AND runs_started >= ?3",
    )?
    .execute(params![workflow_name, now, max_runs])?;
    Ok(())
}

/// Add the log row of one backfill of `workflow_name`.
pub fn record(
    conn: &Connection,
    workflow_name: &str,
    request: &BackfillRequest,
    report: &BackfillReport,
    started_at: Timestamp,
    completed_at: Timestamp,
) -> SqliteResult<()> {
    let error_summary = (report.status == "partial").then_some("one or more shard failures");
    conn.prepare_cached(
        "INSERT INTO harvest_backfill_log \
           (id, schedule_name, actor, source, from_ts, to_ts, dry_run, total, dispatched, \
            skipped, failed, status, error_summary, started_at, completed_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
    )?
    .execute(params![
        uuid::Uuid::new_v4().to_string(),
        workflow_name,
        request.actor,
        request.source,
        request.from.as_microsecond(),
        request.to.as_microsecond(),
        request.dry_run,
        count(report.total),
        count(report.dispatched),
        count(report.skipped),
        count(report.failed),
        report.status,
        error_summary,
        started_at.as_microsecond(),
        completed_at.as_microsecond(),
    ])?;
    Ok(())
}

/// The newest log row of each schedule, by schedule name.
pub fn last_backfills(conn: &Connection) -> SqliteResult<Vec<BackfillLog>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, schedule_name, actor, source, from_ts, to_ts, dry_run, total, dispatched, \
           skipped, failed, status, error_summary, started_at, completed_at \
         FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY schedule_name \
                 ORDER BY started_at DESC, rowid DESC) AS n \
               FROM harvest_backfill_log) \
         WHERE n = 1 ORDER BY schedule_name",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            (
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, i64>(5)?,
                row.get::<_, bool>(6)?,
            ),
            (
                row.get::<_, i64>(7)?,
                row.get::<_, i64>(8)?,
                row.get::<_, i64>(9)?,
                row.get::<_, i64>(10)?,
                row.get::<_, String>(11)?,
                row.get::<_, Option<String>>(12)?,
                row.get::<_, i64>(13)?,
                row.get::<_, Option<i64>>(14)?,
            ),
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (
            (id, schedule_name, actor, source, from, to, dry_run),
            (total, dispatched, skipped, failed, status, error_summary, started, completed),
        ) = row?;
        out.push(BackfillLog {
            id: id
                .parse()
                .map_err(|_| SqliteError::corrupt("harvest_backfill_log"))?,
            schedule_name,
            actor,
            source,
            from: at(from)?,
            to: at(to)?,
            dry_run,
            total,
            dispatched,
            skipped,
            failed,
            status,
            error_summary,
            started_at: at(started)?,
            completed_at: completed.map(at).transpose()?,
        });
    }
    Ok(out)
}
