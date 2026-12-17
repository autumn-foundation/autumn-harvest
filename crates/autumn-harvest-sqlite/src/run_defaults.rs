//! The run-default overrides that an operator stored.
//!
//! The control file holds `harvest_run_default_overrides`, as the default
//! shard does on Postgres. A row overrides the code defaults of one workflow
//! type. A `NULL` column inherits the code value. The table refuses each
//! value that the engine cannot read, with the Postgres bounds.
//!
//! The rules of a change are in `autumn_harvest::run_default_rules`, so both
//! backends refuse the same change and store the same row. This module only
//! reads and writes. Each function takes a [`Connection`]. So a route runs a
//! change and its audit row in one
//! [`SqliteAuthStore::write_tx`](crate::SqliteAuthStore::write_tx).
//!
//! [`refresh_if_stale`] reloads a [`RunDefaultsCache`] when it is older than
//! [`RUN_DEFAULTS_TTL`]. Each start of a runtime applies the snapshot of its
//! cache, as the Postgres registry does.

use autumn_harvest::error::HarvestError;
use autumn_harvest::run_default_rules::{
    RunDefaultChange, RunDefaultColumns, RunDefaultRow, check_patch, plan_change,
};
use autumn_harvest::run_defaults::{
    RUN_DEFAULTS_TTL, Recompute, RunDefaultOverride, RunDefaultsCache,
};
use jiff::Timestamp;
use rusqlite::{
    Connection, OptionalExtension as _, Row, Transaction, TransactionBehavior, named_params,
};

use crate::error::{SqliteError, SqliteResult};

/// One row as the table stores it.
struct StoredRow {
    workflow_name: String,
    columns: RunDefaultColumns,
    reason: Option<String>,
    updated_by: String,
    created_at_us: i64,
    updated_at_us: i64,
}

impl StoredRow {
    /// The columns that [`Self::read`] reads, in order.
    const SELECT: &str = "SELECT workflow_name, sla_secs, execution_timeout_secs, \
         chain_execution_timeout_secs, concurrency_limit, quota_max_active_executions, \
         quota_max_history_bytes, quota_max_dead_letters, retry_max_attempts, \
         retry_initial_interval_ms, retry_max_interval_ms, reason, updated_by, \
         created_at_us, updated_at_us FROM harvest_run_default_overrides";

    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            workflow_name: row.get(0)?,
            columns: RunDefaultColumns {
                sla_secs: row.get(1)?,
                execution_timeout_secs: row.get(2)?,
                chain_execution_timeout_secs: row.get(3)?,
                concurrency_limit: row.get(4)?,
                quota_max_active_executions: row.get(5)?,
                quota_max_history_bytes: row.get(6)?,
                quota_max_dead_letters: row.get(7)?,
                retry_max_attempts: row.get(8)?,
                retry_initial_interval_ms: row.get(9)?,
                retry_max_interval_ms: row.get(10)?,
            },
            reason: row.get(11)?,
            updated_by: row.get(12)?,
            created_at_us: row.get(13)?,
            updated_at_us: row.get(14)?,
        })
    }

    /// Decode the row with the shared rules.
    fn decode(self) -> SqliteResult<RunDefaultOverride> {
        let time = |column: &str, micros: i64| {
            Timestamp::from_microsecond(micros).map_err(|error| {
                SqliteError::Corrupt(format!(
                    "run-default override for '{}' holds an unreadable {column}: {error}",
                    self.workflow_name
                ))
            })
        };
        let created_at = time("created_at_us", self.created_at_us)?;
        let updated_at = time("updated_at_us", self.updated_at_us)?;
        RunDefaultRow {
            workflow_name: self.workflow_name,
            columns: self.columns,
            reason: self.reason,
            updated_by: self.updated_by,
            created_at,
            updated_at,
        }
        .decode()
        .map_err(|error| SqliteError::Corrupt(rule_text(error)))
    }
}

/// The text of a rule error, as Postgres words it.
fn rule_text(error: HarvestError) -> String {
    match error {
        HarvestError::Config(text) => text,
        other => other.to_string(),
    }
}

/// Load every stored override.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when the read fails, for example on a file with
/// no table. [`SqliteError::Corrupt`] for a row that does not decode.
pub fn load_rows(conn: &Connection) -> SqliteResult<Vec<RunDefaultOverride>> {
    let rows = conn
        .prepare_cached(&format!("{} ORDER BY workflow_name", StoredRow::SELECT))?
        .query_map([], StoredRow::read)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter().map(StoredRow::decode).collect()
}

/// Load the override of one type, if any.
///
/// # Errors
///
/// As [`load_rows`].
pub fn get_row(conn: &Connection, workflow_name: &str) -> SqliteResult<Option<RunDefaultOverride>> {
    conn.prepare_cached(&format!("{} WHERE workflow_name = ?1", StoredRow::SELECT))?
        .query_row([workflow_name], StoredRow::read)
        .optional()?
        .map(StoredRow::decode)
        .transpose()
}

/// Apply one change to the override of its type.
///
/// A merge that sets no field deletes the row. Returns the stored override
/// after the change. The rules refuse a change before any read, as on
/// Postgres.
///
/// Inside a write transaction, such as
/// [`SqliteAuthStore::write_tx`](crate::SqliteAuthStore::write_tx), the
/// change joins it. The caller then adds its audit row to the same turn.
/// With no open transaction, the write opens a `BEGIN IMMEDIATE` turn of its
/// own. Either turn holds the write lock of the file from its start. So two
/// changes of one type never merge over the same read, as the type lock does
/// on Postgres.
///
/// # Errors
///
/// - [`SqliteError::InvalidRunDefault`] for a zero or out-of-range value,
///   with the Postgres text.
/// - [`SqliteError::Corrupt`] for a stored row that does not decode.
/// - [`SqliteError::Sqlite`] when a read or write fails.
pub fn write(
    conn: &Connection,
    change: &RunDefaultChange<'_>,
) -> SqliteResult<Option<RunDefaultOverride>> {
    check_patch(&change.patch).map_err(|e| SqliteError::InvalidRunDefault(rule_text(e)))?;
    if !conn.is_autocommit() {
        return write_in(conn, change);
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let stored = write_in(&tx, change)?;
    tx.commit()?;
    Ok(stored)
}

/// The body of [`write`], inside its write transaction.
fn write_in(
    conn: &Connection,
    change: &RunDefaultChange<'_>,
) -> SqliteResult<Option<RunDefaultOverride>> {
    let stored = get_row(conn, change.workflow_name)?.map(|value| value.fields);
    let planned =
        plan_change(stored, change).map_err(|e| SqliteError::InvalidRunDefault(rule_text(e)))?;
    let Some(fields) = planned else {
        conn.prepare_cached("DELETE FROM harvest_run_default_overrides WHERE workflow_name = ?1")?
            .execute([change.workflow_name])?;
        return Ok(None);
    };
    let columns = RunDefaultColumns::encode(fields);
    conn.prepare_cached(
        "INSERT INTO harvest_run_default_overrides (workflow_name, sla_secs, \
         execution_timeout_secs, chain_execution_timeout_secs, concurrency_limit, \
         quota_max_active_executions, quota_max_history_bytes, quota_max_dead_letters, \
         retry_max_attempts, retry_initial_interval_ms, retry_max_interval_ms, reason, \
         updated_by, created_at_us, updated_at_us) \
         VALUES (:workflow_name, :sla_secs, :execution_timeout_secs, \
         :chain_execution_timeout_secs, :concurrency_limit, :quota_max_active_executions, \
         :quota_max_history_bytes, :quota_max_dead_letters, :retry_max_attempts, \
         :retry_initial_interval_ms, :retry_max_interval_ms, :reason, :updated_by, :now, :now) \
         ON CONFLICT (workflow_name) DO UPDATE SET \
         sla_secs = excluded.sla_secs, \
         execution_timeout_secs = excluded.execution_timeout_secs, \
         chain_execution_timeout_secs = excluded.chain_execution_timeout_secs, \
         concurrency_limit = excluded.concurrency_limit, \
         quota_max_active_executions = excluded.quota_max_active_executions, \
         quota_max_history_bytes = excluded.quota_max_history_bytes, \
         quota_max_dead_letters = excluded.quota_max_dead_letters, \
         retry_max_attempts = excluded.retry_max_attempts, \
         retry_initial_interval_ms = excluded.retry_initial_interval_ms, \
         retry_max_interval_ms = excluded.retry_max_interval_ms, \
         reason = excluded.reason, updated_by = excluded.updated_by, \
         updated_at_us = excluded.updated_at_us",
    )?
    .execute(named_params! {
        ":workflow_name": change.workflow_name,
        ":sla_secs": columns.sla_secs,
        ":execution_timeout_secs": columns.execution_timeout_secs,
        ":chain_execution_timeout_secs": columns.chain_execution_timeout_secs,
        ":concurrency_limit": columns.concurrency_limit,
        ":quota_max_active_executions": columns.quota_max_active_executions,
        ":quota_max_history_bytes": columns.quota_max_history_bytes,
        ":quota_max_dead_letters": columns.quota_max_dead_letters,
        ":retry_max_attempts": columns.retry_max_attempts,
        ":retry_initial_interval_ms": columns.retry_initial_interval_ms,
        ":retry_max_interval_ms": columns.retry_max_interval_ms,
        ":reason": change.reason,
        ":updated_by": change.actor,
        ":now": Timestamp::now().as_microsecond(),
    })?;
    get_row(conn, change.workflow_name)
}

/// Reload the workflow overrides of `cache` from `conn`.
///
/// The load takes a ticket first. A write-through after that ticket is
/// newer than the load, so the cache keeps it, as the Postgres refresh does.
/// A failed load keeps the last snapshot. The activity overrides stay as
/// they are.
///
/// # Errors
///
/// As [`load_rows`].
pub fn refresh(cache: &RunDefaultsCache, conn: &Connection) -> SqliteResult<()> {
    let ticket = cache.load_ticket();
    let overrides = load_rows(conn)?;
    cache.replace_loaded(ticket, overrides);
    Ok(())
}

/// Reload the workflow overrides of `cache` from `conn` when they are older
/// than [`RUN_DEFAULTS_TTL`], or never loaded.
///
/// Returns whether it sent a query. A fresh snapshot sends none, as on
/// Postgres.
///
/// # Errors
///
/// As [`load_rows`].
pub fn refresh_if_stale(cache: &RunDefaultsCache, conn: &Connection) -> SqliteResult<bool> {
    if !cache.is_stale(RUN_DEFAULTS_TTL) {
        return Ok(false);
    }
    refresh(cache, conn)?;
    Ok(true)
}

/// Move the SLA of the in-flight runs of one type to `sla`.
///
/// # Errors
///
/// [`SqliteError::Unsupported`] until the recompute is built.
pub fn recompute_in_flight_sla(
    _conn: &Connection,
    _store: Option<&Connection>,
    _workflow_name: &str,
    _code_sla: Option<std::time::Duration>,
    _sla: Option<std::time::Duration>,
) -> SqliteResult<Recompute> {
    Err(SqliteError::Unsupported(
        "the in-flight SLA recompute".to_owned(),
    ))
}
