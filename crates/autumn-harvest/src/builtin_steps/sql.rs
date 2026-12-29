//! The built-in SQL step: one statement on a database that the worker names.
//!
//! # Contract
//!
//! - The input names a database of the worker's [`BuiltinSteps`]. An unknown
//!   name is a permanent failure.
//! - `query` mode (the default) runs read-only. The target refuses a
//!   statement that writes. It returns at most `max_rows` rows as JSON
//!   objects, and `truncated` tells when more rows were there.
//! - `execute` mode runs only on a target that allows writes. It returns
//!   `rows_affected`.
//! - A failure in `execute` mode after the statement went out is permanent.
//!   The write can have happened, so a second attempt can write twice.
//! - The step ends before the attempt deadline, less
//!   [`DEADLINE_RESERVE`](super::DEADLINE_RESERVE). So the step, not a worker
//!   timeout, decides whether a slow write can retry.
//! - Parameters are JSON values. A string, a number and a boolean bind as
//!   their text. An object or an array binds as JSON text. Null binds as
//!   SQL `NULL`. Cast in the statement where a type matters: `$1::int`.

use std::future::Future;
use std::pin::Pin;

use serde::Deserialize;
use serde_json::{Value, json};

use super::{BuiltinSteps, SQL_ACTIVITY, StepFailure};
use crate::context::ActivityContext;
use crate::info::ActivityInfo;

/// The default and the largest row count of a query.
pub const DEFAULT_MAX_ROWS: usize = 1_000;
/// The largest `max_rows` that a step can ask for.
pub const MAX_ROWS_LIMIT: usize = 10_000;
/// The largest statement, in bytes.
pub const MAX_STATEMENT_BYTES: usize = 64 * 1024;
/// The largest parameter count.
pub const MAX_PARAMS: usize = 256;

/// What a SQL step does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SqlMode {
    /// Read rows. The target runs the statement read-only.
    #[default]
    Query,
    /// Change rows. Only a target that allows writes runs it.
    Execute,
}

/// One checked SQL step input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlRequest {
    /// The database name.
    pub database: String,
    /// The statement, without a trailing `;`.
    pub statement: String,
    /// The parameters, in order.
    pub params: Vec<Value>,
    /// The mode.
    pub mode: SqlMode,
    /// The most rows to return in `query` mode.
    pub max_rows: usize,
    /// The time that the step can use. A target ends the statement before
    /// it. `None` means no attempt deadline.
    pub budget: Option<std::time::Duration>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRequest {
    database: String,
    statement: String,
    #[serde(default)]
    params: Vec<Value>,
    #[serde(default)]
    mode: SqlMode,
    #[serde(default)]
    max_rows: Option<usize>,
}

impl SqlRequest {
    /// Read and check a step input.
    ///
    /// # Errors
    ///
    /// A permanent `InvalidSqlStep` failure when the input does not parse or
    /// breaks a limit.
    pub fn parse(input: Value) -> Result<Self, StepFailure> {
        let raw: RawRequest = serde_json::from_value(input)
            .map_err(|e| invalid(format!("the input does not parse: {e}")))?;
        let statement = raw.statement.trim().trim_end_matches(';').trim_end();
        if statement.is_empty() {
            return Err(invalid("the statement is empty"));
        }
        if statement.len() > MAX_STATEMENT_BYTES {
            return Err(invalid(format!(
                "the statement is longer than {MAX_STATEMENT_BYTES} bytes"
            )));
        }
        if raw.params.len() > MAX_PARAMS {
            return Err(invalid(format!("more than {MAX_PARAMS} parameters")));
        }
        let max_rows = raw.max_rows.unwrap_or(DEFAULT_MAX_ROWS);
        if max_rows == 0 || max_rows > MAX_ROWS_LIMIT {
            return Err(invalid(format!(
                "max_rows must be from 1 to {MAX_ROWS_LIMIT}"
            )));
        }
        Ok(Self {
            database: raw.database,
            statement: statement.to_owned(),
            params: raw.params,
            mode: raw.mode,
            max_rows,
            budget: None,
        })
    }

    /// The parameters as text, or `None` for SQL `NULL`.
    #[must_use]
    pub fn text_params(&self) -> Vec<Option<String>> {
        self.params.iter().map(param_text).collect()
    }
}

/// The text that a JSON parameter binds as, or `None` for `NULL`.
#[must_use]
pub fn param_text(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

fn invalid(message: impl Into<String>) -> StepFailure {
    StepFailure::permanent("InvalidSqlStep", message)
}

/// The result of a SQL step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqlOutput {
    /// The rows of a query, at most `max_rows`.
    Rows {
        /// Each row as a JSON object.
        rows: Vec<Value>,
        /// Whether the statement had more rows than `max_rows`.
        truncated: bool,
    },
    /// The row count of a write.
    Affected {
        /// The rows that the statement changed.
        rows_affected: u64,
    },
}

impl SqlOutput {
    /// The step output.
    #[must_use]
    pub fn into_value(self) -> Value {
        match self {
            Self::Rows { rows, truncated } => json!({
                "row_count": rows.len(),
                "truncated": truncated,
                "rows": rows,
            }),
            Self::Affected { rows_affected } => json!({ "rows_affected": rows_affected }),
        }
    }
}

/// The future that a [`SqlTarget`] returns.
pub type SqlFuture<'a> = Pin<Box<dyn Future<Output = Result<SqlOutput, StepFailure>> + Send + 'a>>;

/// A database that the SQL step can reach.
///
/// [`PostgresTarget`] reaches Postgres. `autumn-harvest-sqlite` has a target
/// for a SQLite file.
pub trait SqlTarget: Send + Sync + 'static {
    /// Whether `execute` mode can run here.
    fn allows_writes(&self) -> bool;

    /// Run one checked request.
    ///
    /// A target runs `query` mode read-only, and it returns at most
    /// `max_rows` rows. The step checks the mode against
    /// [`allows_writes`](Self::allows_writes) before this call.
    fn run<'a>(&'a self, request: &'a SqlRequest) -> SqlFuture<'a>;
}

/// The [`ActivityInfo`] of [`SQL_ACTIVITY`].
#[must_use]
pub fn activity_info() -> ActivityInfo {
    super::step_info(SQL_ACTIVITY, handle)
}

fn handle(
    ctx: &ActivityContext,
    input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        let steps = super::steps(ctx).map_err(StepFailure::into_payload)?;
        let budget = super::step_budget(ctx.time_remaining()).map_err(StepFailure::into_payload)?;
        run_within(steps, input, budget)
            .await
            .map_err(StepFailure::into_payload)
    })
}

/// Run one SQL step input against `steps`.
///
/// # Errors
///
/// The [`StepFailure`] of the check or of the target.
pub async fn run(steps: &BuiltinSteps, input: Value) -> Result<Value, StepFailure> {
    run_within(steps, input, None).await
}

/// Run one SQL step input against `steps` within `budget`.
///
/// The target ends the statement before the budget runs out. A step that
/// runs past it anyway fails here: permanent in `execute` mode, because the
/// write can have landed, and retryable in `query` mode.
///
/// # Errors
///
/// The [`StepFailure`] of the check, of the target or of the budget.
pub async fn run_within(
    steps: &BuiltinSteps,
    input: Value,
    budget: Option<std::time::Duration>,
) -> Result<Value, StepFailure> {
    let mut request = SqlRequest::parse(input)?;
    request.budget = budget;
    let target = steps.sql_target(&request.database).ok_or_else(|| {
        StepFailure::permanent(
            "UnknownDatabase",
            format!("this worker has no database `{}`", request.database),
        )
    })?;
    if request.mode == SqlMode::Execute && !target.allows_writes() {
        return Err(StepFailure::permanent(
            "WritesNotAllowed",
            format!("the database `{}` does not allow writes", request.database),
        ));
    }
    let Some(budget) = budget else {
        return target.run(&request).await.map(SqlOutput::into_value);
    };
    match tokio::time::timeout(budget, target.run(&request)).await {
        Ok(result) => result.map(SqlOutput::into_value),
        Err(_) => Err(match request.mode {
            SqlMode::Query => {
                StepFailure::retryable("SqlTimeout", "the step ran out of attempt time")
            }
            SqlMode::Execute => StepFailure::permanent(
                "SqlOutcomeUnknown",
                "the step ran out of attempt time; the write can have landed",
            ),
        }),
    }
}

#[cfg(feature = "db")]
pub use postgres::PostgresTarget;

#[cfg(feature = "db")]
mod postgres {
    use std::time::Duration;

    use tokio::sync::Semaphore;
    use tokio_postgres::types::{ToSql, Type};

    use super::{SqlFuture, SqlMode, SqlOutput, SqlRequest, SqlTarget, StepFailure};

    /// A Postgres database for the SQL step.
    ///
    /// Each step opens one connection with [`crate::pg_tls::open`] and runs
    /// in one transaction. `query` mode uses `BEGIN READ ONLY`, so Postgres
    /// refuses a write. Each transaction sets `statement_timeout`.
    pub struct PostgresTarget {
        dsn: String,
        writes: bool,
        timeout: Duration,
        permits: Semaphore,
    }

    impl PostgresTarget {
        /// A read-only target with a 30 second statement timeout and at most
        /// 4 connections at a time.
        #[must_use]
        pub fn new(dsn: impl Into<String>) -> Self {
            Self {
                dsn: dsn.into(),
                writes: false,
                timeout: Duration::from_secs(30),
                permits: Semaphore::new(4),
            }
        }

        /// Let `execute` mode run here.
        #[must_use]
        pub const fn allow_writes(mut self) -> Self {
            self.writes = true;
            self
        }

        /// Set the statement timeout. It is at least one millisecond.
        #[must_use]
        pub fn statement_timeout(mut self, timeout: Duration) -> Self {
            self.timeout = timeout.max(Duration::from_millis(1));
            self
        }

        /// Set the most connections at a time. It is at least one.
        #[must_use]
        pub fn max_connections(mut self, connections: usize) -> Self {
            self.permits = Semaphore::new(connections.max(1));
            self
        }

        async fn run_request(&self, request: &SqlRequest) -> Result<SqlOutput, StepFailure> {
            let _permit =
                self.permits.acquire().await.map_err(|_| {
                    StepFailure::retryable("SqlConnectFailed", "the target is closed")
                })?;
            // A connect failure sends no statement, so it can retry.
            let (client, connection) = crate::pg_tls::open(&self.dsn).await.map_err(|e| {
                StepFailure::retryable("SqlConnectFailed", format!("no connection: {e}"))
            })?;
            // The guard stops the driver on every exit, also when a timeout
            // or a cancel drops this future before it ends.
            let _driver = AbortOnDrop(tokio::spawn(connection));
            self.in_transaction(&client, request).await
        }

        async fn in_transaction(
            &self,
            client: &tokio_postgres::Client,
            request: &SqlRequest,
        ) -> Result<SqlOutput, StepFailure> {
            let begin = match request.mode {
                SqlMode::Query => "BEGIN READ ONLY",
                SqlMode::Execute => "BEGIN",
            };
            let millis = super::super::bounded(self.timeout, request.budget)
                .as_millis()
                .max(1);
            client
                .batch_execute(&format!("{begin}; SET LOCAL statement_timeout = {millis}"))
                .await
                .map_err(|e| StepFailure::retryable("SqlConnectFailed", e.to_string()))?;
            let texts = request.text_params();
            let params: Vec<(&(dyn ToSql + Sync), Type)> = texts
                .iter()
                .map(|t| (t as &(dyn ToSql + Sync), Type::TEXT))
                .collect();
            let output = match request.mode {
                SqlMode::Query => {
                    // The CTE turns each row into JSON text, so each column
                    // type reads the same way. The newline ends a trailing
                    // line comment in the statement.
                    let sql = format!(
                        "WITH harvest_step AS ({}\n) SELECT row_to_json(harvest_step)::text \
                         FROM harvest_step LIMIT {}",
                        request.statement,
                        request.max_rows + 1
                    );
                    let rows = client
                        .query_typed(&sql, &params)
                        .await
                        .map_err(|e| failure(&e, request.mode))?;
                    let truncated = rows.len() > request.max_rows;
                    let rows = rows
                        .iter()
                        .take(request.max_rows)
                        .map(|row| {
                            let text: String =
                                row.try_get(0).map_err(|e| failure(&e, request.mode))?;
                            serde_json::from_str(&text).map_err(|e| {
                                StepFailure::permanent("SqlResultInvalid", e.to_string())
                            })
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    SqlOutput::Rows { rows, truncated }
                }
                SqlMode::Execute => {
                    let rows_affected = client
                        .execute_typed(&request.statement, &params)
                        .await
                        .map_err(|e| failure(&e, request.mode))?;
                    SqlOutput::Affected { rows_affected }
                }
            };
            client
                .batch_execute("COMMIT")
                .await
                .map_err(|e| match request.mode {
                    SqlMode::Query => StepFailure::retryable("SqlFailed", e.to_string()),
                    // The commit can have landed before the error.
                    SqlMode::Execute => StepFailure::permanent("SqlOutcomeUnknown", e.to_string()),
                })?;
            Ok(output)
        }
    }

    /// Aborts a spawned task when dropped. A dropped `JoinHandle` only
    /// detaches its task, so a connection driver would stay alive.
    struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

    impl<T> Drop for AbortOnDrop<T> {
        fn drop(&mut self) {
            self.0.abort();
        }
    }

    impl SqlTarget for PostgresTarget {
        fn allows_writes(&self) -> bool {
            self.writes
        }

        fn run<'a>(&'a self, request: &'a SqlRequest) -> SqlFuture<'a> {
            Box::pin(self.run_request(request))
        }
    }

    impl std::fmt::Debug for PostgresTarget {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            // The DSN can hold a password.
            f.debug_struct("PostgresTarget")
                .field("writes", &self.writes)
                .field("timeout", &self.timeout)
                .finish_non_exhaustive()
        }
    }

    /// The step failure of a statement error.
    ///
    /// A server error means that Postgres refused the statement and rolled
    /// it back. A serialization failure or a deadlock can retry. A lost
    /// connection in `execute` mode is permanent: the write can have
    /// happened.
    fn failure(error: &tokio_postgres::Error, mode: SqlMode) -> StepFailure {
        let Some(db) = error.as_db_error() else {
            return match mode {
                SqlMode::Query => StepFailure::retryable("SqlFailed", error.to_string()),
                SqlMode::Execute => StepFailure::permanent("SqlOutcomeUnknown", error.to_string()),
            };
        };
        let code = db.code().code();
        let message = format!("{} (SQLSTATE {code})", db.message());
        match code {
            "40001" | "40P01" | "57P01" | "57P02" | "57P03" => {
                StepFailure::retryable("SqlFailed", message)
            }
            "57014" => StepFailure::permanent("SqlTimeout", message),
            "25006" => StepFailure::permanent("SqlReadOnly", message),
            _ => StepFailure::permanent("SqlRefused", message),
        }
    }
}
