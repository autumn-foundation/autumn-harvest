//! Named calendars: sets of excluded dates for calendar-aware schedules.
//!
//! The rows mirror the Postgres `harvest_calendars` and
//! `harvest_calendar_exclusions` tables. Each function mirrors the Postgres
//! function of the same name in `autumn_harvest::calendar`. The schema
//! seeds the three built-in calendars.
//!
//! A schedule names its calendar by name. A delete keeps that name on each
//! schedule. An unknown calendar excludes nothing, so the tick fires as
//! Postgres does after its `ON DELETE SET NULL`.

use jiff::Timestamp;
use jiff::civil::Date;
use rusqlite::{Connection, OptionalExtension, params};

use crate::error::{SqliteError, SqliteResult};

/// One named calendar, as the Postgres `GET /calendars` lists it.
///
/// It is `non_exhaustive`, so a later field is not a breaking change.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct CalendarRow {
    /// The unique name that a schedule names.
    pub name: String,
    /// The text that an operator gave it, if any.
    pub description: Option<String>,
    /// `true` for a seeded calendar. A built-in calendar cannot be deleted.
    pub built_in: bool,
    /// When the calendar was created.
    pub created_at: Timestamp,
    /// When the calendar was last changed.
    pub updated_at: Timestamp,
}

/// One calendar and its excluded dates, as the Postgres
/// `GET /calendars/{name}` returns it.
///
/// It is `non_exhaustive`, so a later field is not a breaking change.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct CalendarDetail {
    /// The calendar.
    pub calendar: CalendarRow,
    /// Its excluded dates, oldest first.
    pub exclusion_dates: Vec<Date>,
}

const COLUMNS: &str = "name, description, built_in, created_at, updated_at";

fn row_of(row: &rusqlite::Row<'_>) -> rusqlite::Result<CalendarRow> {
    Ok(CalendarRow {
        name: row.get(0)?,
        description: row.get(1)?,
        built_in: row.get(2)?,
        created_at: autumn_harvest::time::from_millisecond_clamped(row.get(3)?),
        updated_at: autumn_harvest::time::from_millisecond_clamped(row.get(4)?),
    })
}

/// Every calendar, by name.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if the query fails.
pub fn list_calendars(conn: &Connection) -> SqliteResult<Vec<CalendarRow>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM harvest_calendars ORDER BY name"
    ))?;
    let rows = stmt.query_map([], row_of)?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The calendar `name`, if it exists.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`] if the query fails.
pub fn get_calendar(conn: &Connection, name: &str) -> SqliteResult<Option<CalendarRow>> {
    Ok(conn
        .prepare_cached(&format!(
            "SELECT {COLUMNS} FROM harvest_calendars WHERE name = ?1"
        ))?
        .query_row([name], row_of)
        .optional()?)
}

/// The excluded dates of the calendar `name`, oldest first. An unknown
/// calendar has none.
///
/// # Errors
///
/// Returns [`SqliteError::Corrupt`] for a stored date that does not parse,
/// and [`SqliteError::Sqlite`] if the query fails.
pub fn load_exclusions_for_calendar(conn: &Connection, name: &str) -> SqliteResult<Vec<Date>> {
    let mut stmt = conn.prepare_cached(
        "SELECT excluded_date FROM harvest_calendar_exclusions WHERE calendar_name = ?1 \
         ORDER BY excluded_date",
    )?;
    let mut excluded = Vec::new();
    for date in stmt.query_map([name], |row| row.get::<_, String>(0))? {
        excluded.push(
            date?
                .parse::<Date>()
                .map_err(|_| SqliteError::corrupt("harvest_calendar_exclusions.excluded_date"))?,
        );
    }
    Ok(excluded)
}

/// The calendar `name` and its excluded dates, if it exists.
///
/// # Errors
///
/// Returns [`SqliteError::Corrupt`] for a stored date that does not parse,
/// and [`SqliteError::Sqlite`] if a query fails.
pub fn calendar_detail(conn: &Connection, name: &str) -> SqliteResult<Option<CalendarDetail>> {
    let Some(calendar) = get_calendar(conn, name)? else {
        return Ok(None);
    };
    let exclusion_dates = load_exclusions_for_calendar(conn, name)?;
    Ok(Some(CalendarDetail {
        calendar,
        exclusion_dates,
    }))
}

/// Create the custom calendar `name` at `now`.
///
/// # Errors
///
/// Returns [`SqliteError::CalendarExists`] when a calendar has the name,
/// and [`SqliteError::Sqlite`] if the write fails.
pub fn create_calendar(
    conn: &Connection,
    name: &str,
    description: Option<&str>,
    now: i64,
) -> SqliteResult<CalendarRow> {
    let added = conn
        .prepare_cached(
            "INSERT OR IGNORE INTO harvest_calendars \
               (name, description, built_in, created_at, updated_at) \
             VALUES (?1, ?2, 0, ?3, ?3)",
        )?
        .execute(params![name, description, now])?;
    if added == 0 {
        return Err(SqliteError::CalendarExists(name.to_string()));
    }
    get_calendar(conn, name)?.ok_or_else(|| SqliteError::CalendarNotFound(name.to_string()))
}

/// Replace the excluded dates of the calendar `name` with `dates`, in one
/// transaction. An operator can extend a built-in calendar this way.
///
/// # Errors
///
/// Returns [`SqliteError::CalendarNotFound`] when no calendar has the name,
/// and [`SqliteError::Sqlite`] if a write fails. Nothing is written then.
pub fn replace_calendar_exclusions(
    conn: &Connection,
    name: &str,
    dates: &[Date],
) -> SqliteResult<()> {
    let tx = conn.unchecked_transaction()?;
    if get_calendar(&tx, name)?.is_none() {
        return Err(SqliteError::CalendarNotFound(name.to_string()));
    }
    tx.prepare_cached("DELETE FROM harvest_calendar_exclusions WHERE calendar_name = ?1")?
        .execute([name])?;
    let mut insert = tx.prepare_cached(
        "INSERT OR IGNORE INTO harvest_calendar_exclusions (calendar_name, excluded_date) \
         VALUES (?1, ?2)",
    )?;
    for date in dates {
        insert.execute(params![name, date.to_string()])?;
    }
    drop(insert);
    tx.commit()?;
    Ok(())
}

/// Delete the custom calendar `name` and its dates.
///
/// The connection has no foreign keys, so this deletes the dates itself, as
/// the Postgres cascade does.
///
/// # Errors
///
/// Returns [`SqliteError::CalendarNotFound`] when no calendar has the name,
/// [`SqliteError::BuiltInCalendar`] for a built-in calendar, and
/// [`SqliteError::Sqlite`] if a write fails.
pub fn delete_calendar(conn: &Connection, name: &str) -> SqliteResult<()> {
    let tx = conn.unchecked_transaction()?;
    let Some(calendar) = get_calendar(&tx, name)? else {
        return Err(SqliteError::CalendarNotFound(name.to_string()));
    };
    if calendar.built_in {
        return Err(SqliteError::BuiltInCalendar(name.to_string()));
    }
    tx.prepare_cached("DELETE FROM harvest_calendar_exclusions WHERE calendar_name = ?1")?
        .execute([name])?;
    tx.prepare_cached("DELETE FROM harvest_calendars WHERE name = ?1")?
        .execute([name])?;
    tx.commit()?;
    Ok(())
}
