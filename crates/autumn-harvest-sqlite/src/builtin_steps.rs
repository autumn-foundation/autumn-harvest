//! A SQLite file for the built-in SQL step (issue #3246).
//!
//! # Contract
//!
//! - Each step opens the file once, on a blocking thread, and closes it at
//!   the end.
//! - `query` mode opens the file read-only, and it refuses a statement that
//!   SQLite does not mark read-only. It returns at most `max_rows` rows.
//! - `execute` mode runs in one `BEGIN IMMEDIATE` transaction. A busy file
//!   before the statement is retryable. A failed commit is permanent: the
//!   write can have landed.
//! - A JSON number binds as an integer or a real, and a boolean binds as `0`
//!   or `1`. A string binds as text. An object or an array binds as JSON
//!   text. Null binds as `NULL`.
//! - A blob reads as `\x` and lower-case hex, as Postgres writes `bytea`. A
//!   real that is not finite reads as `null`.

use std::fmt::Write as _;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use autumn_harvest::builtin_steps::sql::SqlFuture;
use autumn_harvest::builtin_steps::{SqlMode, SqlOutput, SqlRequest, SqlTarget, StepFailure};
use rusqlite::types::{Value as SqlValue, ValueRef};
use rusqlite::{Connection, OpenFlags, ffi};
use serde_json::{Map, Number, Value};

/// A SQLite file for the SQL step.
#[derive(Debug, Clone)]
pub struct SqliteTarget {
    path: PathBuf,
    writes: bool,
    timeout: Duration,
    busy: Duration,
}

impl SqliteTarget {
    /// A read-only target with a 30 second statement timeout and a 5 second
    /// busy timeout.
    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            writes: false,
            timeout: Duration::from_secs(30),
            busy: Duration::from_secs(5),
        }
    }

    /// Let `execute` mode run here.
    #[must_use]
    pub const fn allow_writes(mut self) -> Self {
        self.writes = true;
        self
    }

    /// Set the statement timeout.
    #[must_use]
    pub const fn statement_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Set how long a step waits for a lock on the file.
    #[must_use]
    pub const fn busy_timeout(mut self, busy: Duration) -> Self {
        self.busy = busy;
        self
    }
}

impl SqlTarget for SqliteTarget {
    fn allows_writes(&self) -> bool {
        self.writes
    }

    fn run<'a>(&'a self, request: &'a SqlRequest) -> SqlFuture<'a> {
        let target = self.clone();
        let request = request.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || target.run_blocking(&request))
                .await
                .map_err(|e| StepFailure::retryable("SqlFailed", format!("the step thread: {e}")))?
        })
    }
}

impl SqliteTarget {
    fn run_blocking(&self, request: &SqlRequest) -> Result<SqlOutput, StepFailure> {
        let flags = match request.mode {
            SqlMode::Query => OpenFlags::SQLITE_OPEN_READ_ONLY,
            SqlMode::Execute => OpenFlags::SQLITE_OPEN_READ_WRITE,
        } | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_URI;
        // A missing file is a configuration error. The step never creates it.
        let mut conn = Connection::open_with_flags(&self.path, flags)
            .map_err(|e| StepFailure::permanent("SqlConnectFailed", e.to_string()))?;
        conn.busy_timeout(self.busy)
            .map_err(|e| StepFailure::permanent("SqlConnectFailed", e.to_string()))?;
        let deadline =
            Instant::now() + autumn_harvest::builtin_steps::bounded(self.timeout, request.budget);
        conn.progress_handler(1_000, Some(move || Instant::now() >= deadline))
            .map_err(|e| StepFailure::permanent("SqlConnectFailed", e.to_string()))?;
        let params: Vec<SqlValue> = request.params.iter().map(bind).collect();
        match request.mode {
            SqlMode::Query => query(&conn, request, &params),
            SqlMode::Execute => execute(&conn, request, &params),
        }
    }
}

fn query(
    conn: &Connection,
    request: &SqlRequest,
    params: &[SqlValue],
) -> Result<SqlOutput, StepFailure> {
    let mut stmt = conn.prepare(&request.statement).map_err(|e| failure(&e))?;
    if !stmt.readonly() {
        return Err(StepFailure::permanent(
            "SqlReadOnly",
            "query mode runs only a read-only statement",
        ));
    }
    let names: Vec<String> = stmt.column_names().map(str::to_owned).collect();
    let mut rows = stmt
        .query(rusqlite::params_from_iter(params))
        .map_err(|e| failure(&e))?;
    let mut out = Vec::new();
    let mut truncated = false;
    while let Some(row) = rows.next().map_err(|e| failure(&e))? {
        if out.len() == request.max_rows {
            truncated = true;
            break;
        }
        let mut object = Map::new();
        for (i, name) in names.iter().enumerate() {
            let value = row.get_ref(i).map_err(|e| failure(&e))?;
            object.insert(name.clone(), read(value));
        }
        out.push(Value::Object(object));
    }
    Ok(SqlOutput::Rows {
        rows: out,
        truncated,
    })
}

fn execute(
    conn: &Connection,
    request: &SqlRequest,
    params: &[SqlValue],
) -> Result<SqlOutput, StepFailure> {
    // The lock comes before the statement. A busy file here wrote nothing.
    conn.execute_batch("BEGIN IMMEDIATE")
        .map_err(|e| StepFailure::retryable("SqlBusy", e.to_string()))?;
    let changed = conn
        .execute(&request.statement, rusqlite::params_from_iter(params))
        .map_err(|e| failure(&e));
    let rows_affected = match changed {
        Ok(n) => n,
        Err(e) => {
            // Ignore a rollback error: closing the connection rolls back too.
            let _ = conn.execute_batch("ROLLBACK");
            return Err(e);
        }
    };
    conn.execute_batch("COMMIT")
        .map_err(|e| StepFailure::permanent("SqlOutcomeUnknown", e.to_string()))?;
    Ok(SqlOutput::Affected {
        rows_affected: u64::try_from(rows_affected).unwrap_or(u64::MAX),
    })
}

/// The SQLite value that a JSON parameter binds as.
fn bind(value: &Value) -> SqlValue {
    match value {
        Value::Null => SqlValue::Null,
        Value::Bool(b) => SqlValue::Integer(i64::from(*b)),
        Value::Number(n) => n.as_i64().map_or_else(
            || n.as_f64().map_or(SqlValue::Null, SqlValue::Real),
            SqlValue::Integer,
        ),
        Value::String(s) => SqlValue::Text(s.clone()),
        other => SqlValue::Text(other.to_string()),
    }
}

/// The JSON value of one column.
fn read(value: ValueRef<'_>) -> Value {
    match value {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::from(i),
        ValueRef::Real(r) => Number::from_f64(r).map_or(Value::Null, Value::Number),
        ValueRef::Text(t) => Value::String(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(b) => {
            let mut text = String::with_capacity(2 + b.len() * 2);
            text.push_str("\\x");
            for byte in b {
                // Writing to a `String` never fails.
                let _ = write!(text, "{byte:02x}");
            }
            Value::String(text)
        }
    }
}

/// The step failure of a statement error.
///
/// SQLite runs the statement in this process, so a statement error rolls
/// back. A busy or locked file can retry. An interrupt is the timeout. In
/// `execute` mode the transaction holds the write lock, so a busy error
/// comes before any write.
fn failure(error: &rusqlite::Error) -> StepFailure {
    let code = match error {
        rusqlite::Error::SqliteFailure(e, _) => Some(e.code),
        _ => None,
    };
    let message = error.to_string();
    match code {
        Some(ffi::ErrorCode::DatabaseBusy | ffi::ErrorCode::DatabaseLocked) => {
            StepFailure::retryable("SqlBusy", message)
        }
        Some(ffi::ErrorCode::OperationInterrupted) => StepFailure::permanent("SqlTimeout", message),
        Some(ffi::ErrorCode::ReadOnly) => StepFailure::permanent("SqlReadOnly", message),
        _ => StepFailure::permanent("SqlRefused", message),
    }
}
