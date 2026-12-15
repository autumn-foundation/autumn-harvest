//! Calendar management.

use jiff::civil::Date;

use crate::calendar::{self, CalendarDetail, CalendarRow};
use crate::error::SqliteResult;

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Every named calendar, by name, as the Postgres `GET /calendars`
    /// lists them. The three built-in calendars are seeded.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if the
    /// query fails.
    pub fn list_calendars(&self) -> SqliteResult<Vec<CalendarRow>> {
        calendar::list_calendars(&self.conn)
    }

    /// The calendar `name` and its excluded dates, if it exists.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Corrupt`](crate::SqliteError::Corrupt) for a
    /// stored date that does not parse, and
    /// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if a query fails.
    pub fn calendar(&self, name: &str) -> SqliteResult<Option<CalendarDetail>> {
        calendar::calendar_detail(&self.conn, name)
    }

    /// Create the custom calendar `name`, with no excluded dates.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::CalendarExists`](crate::SqliteError::CalendarExists)
    /// when a calendar has the name, as the Postgres unique name does.
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if the
    /// write fails.
    pub fn create_calendar(
        &mut self,
        name: &str,
        description: Option<&str>,
    ) -> SqliteResult<CalendarRow> {
        let now = (self.now_fn)().as_millisecond();
        calendar::create_calendar(&self.conn, name, description, now)
    }

    /// Replace the excluded dates of the calendar `name` with `dates`. The
    /// next tick reads the new set. A built-in calendar takes new dates too.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::CalendarNotFound`](crate::SqliteError::CalendarNotFound)
    /// when no calendar has the name, and
    /// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if a write fails.
    pub fn replace_calendar_exclusions(&mut self, name: &str, dates: &[Date]) -> SqliteResult<()> {
        calendar::replace_calendar_exclusions(&self.conn, name, dates)
    }

    /// Delete the custom calendar `name` and its dates.
    ///
    /// A schedule that names it keeps the name. An unknown calendar excludes
    /// nothing, so that schedule fires on each slot, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::CalendarNotFound`](crate::SqliteError::CalendarNotFound)
    /// when no calendar has the name,
    /// [`SqliteError::BuiltInCalendar`](crate::SqliteError::BuiltInCalendar)
    /// for a built-in calendar, and
    /// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if a write fails.
    pub fn delete_calendar(&mut self, name: &str) -> SqliteResult<()> {
        calendar::delete_calendar(&self.conn, name)
    }
}
