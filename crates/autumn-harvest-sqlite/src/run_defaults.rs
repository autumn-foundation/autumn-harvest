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
//! The control file also holds `harvest_activity_default_overrides`. A row
//! overrides the code defaults of one activity. The rules of a change are in
//! `autumn_harvest::activity_defaults`, as Postgres uses them.
//!
//! [`refresh_if_stale`] reloads a [`RunDefaultsCache`] when it is older than
//! [`RUN_DEFAULTS_TTL`]. It loads both tables. Each start of a runtime applies
//! the snapshot of its cache, as the Postgres registry does. Each schedule of
//! an activity applies the activity map.
//!
//! [`recompute_in_flight_sla`] moves the SLA of the in-flight runs of a type
//! on one file, as its Postgres twin does on one shard.

use autumn_harvest::activity_defaults::{
    self as activity_rules, ActivityDefaultChange, ActivityDefaultColumns, ActivityDefaultOverride,
    ActivityDefaultRow,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::run_default_rules::{
    RunDefaultChange, RunDefaultColumns, RunDefaultRow, check_patch, plan_change,
};
use std::time::Duration;

use autumn_harvest::concurrency::ConcurrencyPolicy;
use autumn_harvest::run_defaults::{
    CapRaise, RECOMPUTE_BATCH, RUN_DEFAULTS_TTL, Recompute, RunDefaultOverride, RunDefaultsCache,
    raised_concurrency_limit, recompute_sla,
};
use jiff::Timestamp;
use rusqlite::{
    Connection, OptionalExtension as _, Row, Transaction, TransactionBehavior, named_params,
};

use crate::error::{SqliteError, SqliteResult};

/// The DDL of the override tables. A fleet with many hosts adds them to its
/// control database, so every host reads one set of overrides.
pub use crate::schema::RUN_DEFAULT_OVERRIDES_DDL as OVERRIDES_DDL;

/// Open the override store of a fleet at `path`, its control database, and
/// add the override tables to it.
///
/// With ownership on, each host keeps its own control file. The control
/// database is the one file that every host shares. So the overrides live
/// there, as they live on the one default shard of Postgres. Then a change
/// on one host reaches each start and each recompute on every host.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when the database does not open or the tables
/// cannot be added.
pub fn open_fleet_store(path: &std::path::Path) -> SqliteResult<Connection> {
    let conn = Connection::open(path)?;
    // A write waits for the other writers of the shared database.
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.execute_batch(OVERRIDES_DDL)?;
    Ok(conn)
}

/// Run `write` in one write turn of the fleet store at `path`, then run
/// `then` before the commit.
///
/// A route writes its audit row in `then`, in the control file. The write
/// turn of the store stays open until it returns. So an error of `then`
/// rolls the change back, as one turn of one file does. Returns `Ok(Err)`
/// with the error of `then`.
///
/// # Errors
///
/// [`SqliteError`] when the store does not open, `write` fails or the
/// commit fails.
pub fn write_in_fleet_store<T, E>(
    path: &std::path::Path,
    write: impl FnOnce(&Connection) -> SqliteResult<T>,
    then: impl FnOnce() -> Result<(), E>,
) -> SqliteResult<Result<T, E>> {
    let conn = open_fleet_store(path)?;
    let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
    let written = write(&tx)?;
    if let Err(error) = then() {
        tx.rollback()?;
        return Ok(Err(error));
    }
    tx.commit()?;
    Ok(Ok(written))
}

/// Copy the overrides of the control file at `control` into the fleet store
/// `store`, once for each kind of override.
///
/// A deployment that turns ownership on keeps the overrides that its
/// control file stored. The first host that boots copies them, and records
/// the copy in `harvest_fleet_store_adoptions`. A later boot, of any host,
/// then copies nothing. So a clear of the last shared override stays
/// cleared after a restart. A store that already holds a row keeps its
/// rows. Returns the count of copied rows.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when the control file does not attach or a copy
/// fails.
pub fn adopt_into_fleet_store(
    store: &Connection,
    control: &std::path::Path,
) -> SqliteResult<usize> {
    if !control.exists() {
        return Ok(0);
    }
    let control = control.to_string_lossy().into_owned();
    store.execute("ATTACH DATABASE ?1 AS harvest_control_file", [&control])?;
    let copied = (|| -> SqliteResult<usize> {
        let tx = Transaction::new_unchecked(store, TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS main.harvest_fleet_store_adoptions (
                 table_name    TEXT PRIMARY KEY NOT NULL,
                 adopted_at_us INTEGER NOT NULL
             );",
        )?;
        let mut copied = 0;
        for table in [
            "harvest_run_default_overrides",
            "harvest_activity_default_overrides",
        ] {
            let adopted: i64 = tx.query_row(
                "SELECT COUNT(*) FROM main.harvest_fleet_store_adoptions WHERE table_name = ?1",
                [table],
                |row| row.get(0),
            )?;
            if adopted > 0 {
                continue;
            }
            tx.execute(
                "INSERT INTO main.harvest_fleet_store_adoptions (table_name, adopted_at_us) \
                 VALUES (?1, ?2)",
                rusqlite::params![table, Timestamp::now().as_microsecond()],
            )?;
            let source_has_table: i64 = tx.query_row(
                "SELECT COUNT(*) FROM harvest_control_file.sqlite_master \
                 WHERE type = 'table' AND name = ?1",
                [table],
                |row| row.get(0),
            )?;
            let held: i64 =
                tx.query_row(&format!("SELECT COUNT(*) FROM main.{table}"), [], |row| {
                    row.get(0)
                })?;
            if source_has_table == 0 || held > 0 {
                continue;
            }
            copied += tx.execute(
                &format!("INSERT INTO main.{table} SELECT * FROM harvest_control_file.{table}"),
                [],
            )?;
        }
        tx.commit()?;
        Ok(copied)
    })();
    let detached = store.execute("DETACH DATABASE harvest_control_file", []);
    let copied = copied?;
    detached?;
    Ok(copied)
}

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
    const WORKFLOW_QUERY: &str = "SELECT workflow_name, sla_secs, execution_timeout_secs, \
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
        .prepare_cached(&format!(
            "{} ORDER BY workflow_name",
            StoredRow::WORKFLOW_QUERY
        ))?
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
    conn.prepare_cached(&format!(
        "{} WHERE workflow_name = ?1",
        StoredRow::WORKFLOW_QUERY
    ))?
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

/// Reload the workflow and the activity overrides of `cache` from `conn`.
///
/// Each load takes a ticket first. A write-through after that ticket is
/// newer than the load, so the cache keeps it, as the Postgres refresh does.
/// Each failed load keeps its own map, so one bad table never blocks the
/// other.
///
/// # Errors
///
/// As [`load_rows`] and [`load_activity_rows`]. A failure of the workflow
/// load wins.
pub fn refresh(cache: &RunDefaultsCache, conn: &Connection) -> SqliteResult<()> {
    let ticket = cache.load_ticket();
    let activity_ticket = cache.activity_load_ticket();
    let workflows = load_rows(conn);
    let activities = load_activity_rows(conn);
    let workflows = workflows.map(|overrides| cache.replace_loaded(ticket, overrides));
    let activities =
        activities.map(|overrides| cache.replace_activities_loaded(activity_ticket, overrides));
    workflows.and(activities)
}

/// Reload the overrides of `cache` from `conn` when they are older
/// than [`RUN_DEFAULTS_TTL`], or never loaded.
///
/// Returns whether it sent a query. A fresh snapshot sends none, as on
/// Postgres.
///
/// # Errors
///
/// As [`refresh`].
pub fn refresh_if_stale(cache: &RunDefaultsCache, conn: &Connection) -> SqliteResult<bool> {
    if !cache.is_stale(RUN_DEFAULTS_TTL) {
        return Ok(false);
    }
    refresh(cache, conn)?;
    Ok(true)
}

/// The batch of [`recompute_batch`]. `:sla` is the new SLA in
/// milliseconds, or `NULL` to remove it.
///
/// The target of a run is `:sla`, clamped to the execution timeout of the
/// run, as at start. Only an open run that has not breached moves. The
/// `IS NOT` filter skips a run that already holds its target, so a loop of
/// batches ends. The run keeps its anchor: the new deadline is the old
/// deadline minus the old SLA, plus the target. A run with no SLA so far
/// anchors at its start. The hard `deadline_at` never changes. `SQLite`
/// reads the old row in each `SET` term, so both terms see the old SLA.
const RECOMPUTE_SQL: &str = "\
    UPDATE harvest_executions \
    SET sla_ms = CASE WHEN :sla IS NULL THEN NULL \
            ELSE MIN(:sla, COALESCE(execution_timeout_ms, :sla)) END, \
        sla_deadline_at = CASE WHEN :sla IS NULL THEN NULL \
            ELSE COALESCE(sla_deadline_at - sla_ms, started_at / 1000) \
                 + MIN(:sla, COALESCE(execution_timeout_ms, :sla)) END \
    WHERE exec_id IN ( \
        SELECT exec_id FROM harvest_executions \
        WHERE workflow_name = :workflow_name \
          AND state IN ('RUNNING', 'PAUSED') \
          AND sla_breached = 0 \
          AND sla_ms IS NOT (CASE WHEN :sla IS NULL THEN NULL \
              ELSE MIN(:sla, COALESCE(execution_timeout_ms, :sla)) END) \
        ORDER BY exec_id \
        LIMIT :batch)";

/// A duration in whole milliseconds, as the run columns store it.
fn millis(value: Duration) -> i64 {
    i64::try_from(value.as_millis()).unwrap_or(i64::MAX)
}

/// Move one batch of the in-flight runs of one type to `sla`.
///
/// The batch is one `BEGIN IMMEDIATE` turn on `conn`, or joins the open
/// transaction of `conn`. Inside it, the batch reads the stored override
/// from `store`, the control file. `None` means that `conn` is the control
/// file. When the shared rule
/// [`recompute_sla`](autumn_harvest::run_defaults::recompute_sla) no longer
/// gives `sla`, a newer change replaced it. The batch then moves nothing
/// and returns `None`. Otherwise it returns the count of runs that moved, at
/// most [`RECOMPUTE_BATCH`].
///
/// The write lock of the file holds from the start of the turn. So a newer
/// recompute of the same file runs after this batch. Or it sees the newer
/// change and stops, as the type lock does on a Postgres shard.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a read or the update fails, and
/// [`SqliteError::Corrupt`] for a stored override that does not decode.
pub fn recompute_batch(
    conn: &Connection,
    store: Option<&Connection>,
    workflow_name: &str,
    code_sla: Option<Duration>,
    sla: Option<Duration>,
) -> SqliteResult<Option<u64>> {
    if !conn.is_autocommit() {
        return recompute_batch_in(conn, store, workflow_name, code_sla, sla);
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let moved = recompute_batch_in(&tx, store, workflow_name, code_sla, sla)?;
    tx.commit()?;
    Ok(moved)
}

/// The body of [`recompute_batch`], inside its write transaction.
fn recompute_batch_in(
    conn: &Connection,
    store: Option<&Connection>,
    workflow_name: &str,
    code_sla: Option<Duration>,
    sla: Option<Duration>,
) -> SqliteResult<Option<u64>> {
    let stored = get_row(store.unwrap_or(conn), workflow_name)?;
    if recompute_sla(stored.as_ref(), code_sla) != sla {
        return Ok(None);
    }
    let moved = conn.prepare_cached(RECOMPUTE_SQL)?.execute(named_params! {
        ":sla": sla.map(millis),
        ":workflow_name": workflow_name,
        ":batch": RECOMPUTE_BATCH,
    })?;
    Ok(Some(u64::try_from(moved).unwrap_or(u64::MAX)))
}

/// Move the SLA of the in-flight runs of one type to `sla`, in batches.
///
/// Each batch is one [`recompute_batch`]. The loop ends at a short batch,
/// or when a newer change replaced `sla`. Call it on the control file and
/// on each tenant file, as Postgres calls its twin on every shard.
///
/// # Errors
///
/// As [`recompute_batch`].
pub fn recompute_in_flight_sla(
    conn: &Connection,
    store: Option<&Connection>,
    workflow_name: &str,
    code_sla: Option<Duration>,
    sla: Option<Duration>,
) -> SqliteResult<Recompute> {
    let mut moved = 0_u64;
    loop {
        let Some(batch) = recompute_batch(conn, store, workflow_name, code_sla, sla)? else {
            return Ok(Recompute {
                moved,
                superseded: true,
            });
        };
        moved += batch;
        if i64::try_from(batch).unwrap_or(i64::MAX) < RECOMPUTE_BATCH {
            return Ok(Recompute {
                moved,
                superseded: false,
            });
        }
    }
}

/// The batch of [`raise_batch`]. `:limit` is the new concurrency limit.
///
/// The gate of a workflow task reads the limit that each run stores, as a
/// Postgres claim reads the cap of its task row. So the batch lifts each
/// open run of the type with a key whose stored limit is below `:limit`. A
/// run with a higher limit keeps it, so a raise never lowers a limit. The
/// `<` filter skips a run that holds `:limit` already, so a loop of
/// batches ends. A run with no stored limit reads the registry, so the
/// filter skips it too.
const RAISE_SQL: &str = "\
    UPDATE harvest_executions SET concurrency_limit = :limit \
    WHERE exec_id IN ( \
        SELECT exec_id FROM harvest_executions \
        WHERE workflow_name = :workflow_name \
          AND state IN ('RUNNING', 'PAUSED') \
          AND concurrency_key IS NOT NULL \
          AND concurrency_limit < :limit \
        ORDER BY exec_id \
        LIMIT :batch)";

/// Raise the stored concurrency limit of one batch of the open runs of one
/// type to `limit`.
///
/// The batch is one `BEGIN IMMEDIATE` turn on `conn`, or joins the open
/// transaction of `conn`. Inside it, the batch reads the stored override
/// from `store`, the control file. `None` means that `conn` is the control
/// file. When the shared rule [`raised_concurrency_limit`] with `code` no
/// longer gives `limit`, a newer change replaced it. The batch then raises
/// nothing and returns `None`. Otherwise it returns the count of raised
/// runs, at most [`RECOMPUTE_BATCH`].
///
/// The write lock of the file holds from the start of the turn, as for
/// [`recompute_batch`].
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a read or the update fails, and
/// [`SqliteError::Corrupt`] for a stored override that does not decode.
pub fn raise_batch(
    conn: &Connection,
    store: Option<&Connection>,
    workflow_name: &str,
    code: ConcurrencyPolicy,
    limit: u32,
) -> SqliteResult<Option<u64>> {
    if !conn.is_autocommit() {
        return raise_batch_in(conn, store, workflow_name, code, limit);
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let raised = raise_batch_in(&tx, store, workflow_name, code, limit)?;
    tx.commit()?;
    Ok(raised)
}

/// The body of [`raise_batch`], inside its write transaction.
fn raise_batch_in(
    conn: &Connection,
    store: Option<&Connection>,
    workflow_name: &str,
    code: ConcurrencyPolicy,
    limit: u32,
) -> SqliteResult<Option<u64>> {
    let stored = get_row(store.unwrap_or(conn), workflow_name)?;
    if raised_concurrency_limit(stored.as_ref(), code) != limit {
        return Ok(None);
    }
    let raised = conn.prepare_cached(RAISE_SQL)?.execute(named_params! {
        ":limit": limit,
        ":workflow_name": workflow_name,
        ":batch": RECOMPUTE_BATCH,
    })?;
    Ok(Some(u64::try_from(raised).unwrap_or(u64::MAX)))
}

/// Raise the stored concurrency limit of the open runs of one type to
/// `limit`, in batches. Its Postgres twin raises the live task rows of one
/// shard in the same way.
///
/// A change that can raise the effective limit calls it: a higher override
/// and a clear of a lower one. A lower limit raises nothing, so it applies
/// to the next start only. Each batch is one [`raise_batch`]. The loop ends
/// at a short batch, or when a newer change replaced `limit`. Call it on the
/// control file and on each tenant file.
///
/// # Errors
///
/// As [`raise_batch`].
pub fn raise_live_concurrency_limits(
    conn: &Connection,
    store: Option<&Connection>,
    workflow_name: &str,
    code: ConcurrencyPolicy,
    limit: u32,
) -> SqliteResult<CapRaise> {
    let mut raised = 0_u64;
    loop {
        let Some(batch) = raise_batch(conn, store, workflow_name, code, limit)? else {
            return Ok(CapRaise {
                raised,
                superseded: true,
            });
        };
        raised += batch;
        if i64::try_from(batch).unwrap_or(i64::MAX) < RECOMPUTE_BATCH {
            return Ok(CapRaise {
                raised,
                superseded: false,
            });
        }
    }
}

/// One activity row as the table stores it.
struct StoredActivityRow {
    activity_name: String,
    columns: ActivityDefaultColumns,
    reason: Option<String>,
    updated_by: String,
    created_at_us: i64,
    updated_at_us: i64,
}

impl StoredActivityRow {
    /// The columns that [`Self::read`] reads, in order.
    const ACTIVITY_QUERY: &str = "SELECT activity_name, retry_max_attempts, \
         retry_initial_interval_ms, retry_max_interval_ms, start_to_close_ms, \
         heartbeat_timeout_ms, schedule_to_start_ms, schedule_to_close_ms, max_concurrent, \
         reason, updated_by, created_at_us, updated_at_us \
         FROM harvest_activity_default_overrides";

    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            activity_name: row.get(0)?,
            columns: ActivityDefaultColumns {
                retry_max_attempts: row.get(1)?,
                retry_initial_interval_ms: row.get(2)?,
                retry_max_interval_ms: row.get(3)?,
                start_to_close_ms: row.get(4)?,
                heartbeat_timeout_ms: row.get(5)?,
                schedule_to_start_ms: row.get(6)?,
                schedule_to_close_ms: row.get(7)?,
                max_concurrent: row.get(8)?,
            },
            reason: row.get(9)?,
            updated_by: row.get(10)?,
            created_at_us: row.get(11)?,
            updated_at_us: row.get(12)?,
        })
    }

    /// Decode the row with the shared rules.
    fn decode(self) -> SqliteResult<ActivityDefaultOverride> {
        let time = |column: &str, micros: i64| {
            Timestamp::from_microsecond(micros).map_err(|error| {
                SqliteError::Corrupt(format!(
                    "activity default override for '{}' holds an unreadable {column}: {error}",
                    self.activity_name
                ))
            })
        };
        let created_at = time("created_at_us", self.created_at_us)?;
        let updated_at = time("updated_at_us", self.updated_at_us)?;
        ActivityDefaultRow {
            activity_name: self.activity_name,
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

/// Load every stored activity override.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when the read fails, for example on a file with
/// no table. [`SqliteError::Corrupt`] for a row that does not decode.
pub fn load_activity_rows(conn: &Connection) -> SqliteResult<Vec<ActivityDefaultOverride>> {
    let rows = conn
        .prepare_cached(&format!(
            "{} ORDER BY activity_name",
            StoredActivityRow::ACTIVITY_QUERY
        ))?
        .query_map([], StoredActivityRow::read)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter().map(StoredActivityRow::decode).collect()
}

/// Load the override of one activity, if any.
///
/// # Errors
///
/// As [`load_activity_rows`].
pub fn get_activity_row(
    conn: &Connection,
    activity_name: &str,
) -> SqliteResult<Option<ActivityDefaultOverride>> {
    conn.prepare_cached(&format!(
        "{} WHERE activity_name = ?1",
        StoredActivityRow::ACTIVITY_QUERY
    ))?
    .query_row([activity_name], StoredActivityRow::read)
    .optional()?
    .map(StoredActivityRow::decode)
    .transpose()
}

/// Apply one change to the override of its activity.
///
/// A merge that sets no field deletes the row. Returns the stored override
/// after the change. The rules refuse a change before any read, as on
/// Postgres.
///
/// The write joins an open write transaction, or opens a `BEGIN IMMEDIATE`
/// turn of its own, as [`write`] does. Either turn holds the write lock of
/// the file from its start. So two changes of one activity never merge over
/// the same read, as the activity lock does on Postgres.
///
/// # Errors
///
/// - [`SqliteError::InvalidActivityDefault`] for a value that no schedule
///   can use, with the Postgres text.
/// - [`SqliteError::Corrupt`] for a stored row that does not decode.
/// - [`SqliteError::Sqlite`] when a read or write fails.
pub fn write_activity(
    conn: &Connection,
    change: &ActivityDefaultChange<'_>,
) -> SqliteResult<Option<ActivityDefaultOverride>> {
    activity_rules::check_patch(&change.patch)
        .map_err(|e| SqliteError::InvalidActivityDefault(rule_text(e)))?;
    if !conn.is_autocommit() {
        return write_activity_in(conn, change);
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let stored = write_activity_in(&tx, change)?;
    tx.commit()?;
    Ok(stored)
}

/// The body of [`write_activity`], inside its write transaction.
fn write_activity_in(
    conn: &Connection,
    change: &ActivityDefaultChange<'_>,
) -> SqliteResult<Option<ActivityDefaultOverride>> {
    let stored = get_activity_row(conn, change.activity_name)?.map(|value| value.fields);
    let planned = activity_rules::plan_change(stored, change)
        .map_err(|e| SqliteError::InvalidActivityDefault(rule_text(e)))?;
    let Some(fields) = planned else {
        conn.prepare_cached(
            "DELETE FROM harvest_activity_default_overrides WHERE activity_name = ?1",
        )?
        .execute([change.activity_name])?;
        return Ok(None);
    };
    let columns = ActivityDefaultColumns::encode(fields);
    conn.prepare_cached(
        "INSERT INTO harvest_activity_default_overrides (activity_name, retry_max_attempts, \
         retry_initial_interval_ms, retry_max_interval_ms, start_to_close_ms, \
         heartbeat_timeout_ms, schedule_to_start_ms, schedule_to_close_ms, max_concurrent, \
         reason, updated_by, created_at_us, updated_at_us) \
         VALUES (:activity_name, :retry_max_attempts, :retry_initial_interval_ms, \
         :retry_max_interval_ms, :start_to_close_ms, :heartbeat_timeout_ms, \
         :schedule_to_start_ms, :schedule_to_close_ms, :max_concurrent, :reason, \
         :updated_by, :now, :now) \
         ON CONFLICT (activity_name) DO UPDATE SET \
         retry_max_attempts = excluded.retry_max_attempts, \
         retry_initial_interval_ms = excluded.retry_initial_interval_ms, \
         retry_max_interval_ms = excluded.retry_max_interval_ms, \
         start_to_close_ms = excluded.start_to_close_ms, \
         heartbeat_timeout_ms = excluded.heartbeat_timeout_ms, \
         schedule_to_start_ms = excluded.schedule_to_start_ms, \
         schedule_to_close_ms = excluded.schedule_to_close_ms, \
         max_concurrent = excluded.max_concurrent, \
         reason = excluded.reason, updated_by = excluded.updated_by, \
         updated_at_us = excluded.updated_at_us",
    )?
    .execute(named_params! {
        ":activity_name": change.activity_name,
        ":retry_max_attempts": columns.retry_max_attempts,
        ":retry_initial_interval_ms": columns.retry_initial_interval_ms,
        ":retry_max_interval_ms": columns.retry_max_interval_ms,
        ":start_to_close_ms": columns.start_to_close_ms,
        ":heartbeat_timeout_ms": columns.heartbeat_timeout_ms,
        ":schedule_to_start_ms": columns.schedule_to_start_ms,
        ":schedule_to_close_ms": columns.schedule_to_close_ms,
        ":max_concurrent": columns.max_concurrent,
        ":reason": change.reason,
        ":updated_by": change.actor,
        ":now": Timestamp::now().as_microsecond(),
    })?;
    get_activity_row(conn, change.activity_name)
}

/// The update of one batch of [`cap_rewrite_batch`]. `:cap` is the new cap.
///
/// A row with no key takes no cap at claim, so the filter skips it. A row
/// that holds `:cap` already is not counted, so a loop of batches ends. The
/// rows of a DAG node `<activity>@<id>` take the cap too (issue #3235).
///
/// The partial index `idx_harvest_tasks_live_queue` holds only the live
/// rows. The task table keeps its finished rows until retention. So the
/// select names that index, and it never reads a finished row. The batch
/// takes no row lock, so it needs no order.
const CAP_REWRITE_SQL: &str = "\
    UPDATE harvest_tasks SET concurrency_cap = :cap \
    WHERE task_id IN ( \
        SELECT task_id FROM harvest_tasks INDEXED BY idx_harvest_tasks_live_queue \
        WHERE state IN ('PENDING', 'RUNNING') \
          AND (name = :activity_name \
               OR substr(name, 1, length(:activity_name) + 1) = :activity_name || '@') \
          AND concurrency_key IS NOT NULL \
          AND concurrency_cap IS NOT :cap \
        LIMIT :batch)";

/// Set the cap of one batch of the live task rows of one activity to `cap`.
///
/// The batch is one `BEGIN IMMEDIATE` turn on `conn`, or joins the open
/// transaction of `conn`. Inside it, the batch reads the stored override
/// from `store`, the control file. `None` means that `conn` is the control
/// file. When the shared rule [`live_cap`](activity_rules::live_cap) with
/// `code_cap` no longer gives `cap`, a newer change replaced it. The batch
/// then changes nothing and returns `None`. Otherwise it returns the count
/// of rows that changed, at most
/// [`CAP_REWRITE_BATCH`](activity_rules::CAP_REWRITE_BATCH).
///
/// The turn holds the write lock of `conn` from its start, so no claim or
/// retry runs between the check and the update. On a tenant file, a change
/// that commits on the control file after the read does not stop the batch.
/// The pass of that change then waits for the write lock of the tenant
/// file, so it runs after this batch and its cap wins.
///
/// # Errors
///
/// [`SqliteError::Sqlite`] when a read or the update fails, and
/// [`SqliteError::Corrupt`] for a stored override that does not decode.
pub fn cap_rewrite_batch(
    conn: &Connection,
    store: Option<&Connection>,
    activity_name: &str,
    code_cap: u32,
    cap: u32,
) -> SqliteResult<Option<u64>> {
    if !conn.is_autocommit() {
        return cap_rewrite_batch_in(conn, store, activity_name, code_cap, cap);
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let rewritten = cap_rewrite_batch_in(&tx, store, activity_name, code_cap, cap)?;
    tx.commit()?;
    Ok(rewritten)
}

/// The body of [`cap_rewrite_batch`], inside its write transaction.
fn cap_rewrite_batch_in(
    conn: &Connection,
    store: Option<&Connection>,
    activity_name: &str,
    code_cap: u32,
    cap: u32,
) -> SqliteResult<Option<u64>> {
    let stored = get_activity_row(store.unwrap_or(conn), activity_name)?;
    if activity_rules::live_cap(stored.as_ref(), code_cap) != cap {
        return Ok(None);
    }
    let rewritten = conn
        .prepare_cached(CAP_REWRITE_SQL)?
        .execute(named_params! {
            ":cap": cap,
            ":activity_name": activity_name,
            ":batch": activity_rules::CAP_REWRITE_BATCH,
        })?;
    Ok(Some(u64::try_from(rewritten).unwrap_or(u64::MAX)))
}

/// Set the stored cap of the live task rows of one activity to `cap`, in
/// batches, as its Postgres twin does on one shard.
///
/// The claim compares the running count of a key to the cap that each row
/// stores. So the pass sets the cap of each `PENDING` and `RUNNING` row of
/// the activity. A pending task then waits under `cap`. A retry sets its row
/// back to `PENDING` with its stored cap, so the pass covers a running row
/// too. A running task keeps its state and its attempt.
///
/// Each batch is one [`cap_rewrite_batch`]. The loop ends at a short batch,
/// or when a newer change replaced `cap`. One writer holds each row of the
/// file during a batch, so no row is ever skipped: `unresolved` is always
/// 0. Call it on the control file and on each tenant file.
///
/// # Errors
///
/// As [`cap_rewrite_batch`].
pub fn set_live_activity_caps(
    conn: &Connection,
    store: Option<&Connection>,
    activity_name: &str,
    code_cap: u32,
    cap: u32,
) -> SqliteResult<activity_rules::CapRewrite> {
    let mut rewritten = 0_u64;
    loop {
        let Some(batch) = cap_rewrite_batch(conn, store, activity_name, code_cap, cap)? else {
            return Ok(activity_rules::CapRewrite {
                rewritten,
                unresolved: 0,
                superseded: true,
            });
        };
        rewritten += batch;
        if i64::try_from(batch).unwrap_or(i64::MAX) < activity_rules::CAP_REWRITE_BATCH {
            return Ok(activity_rules::CapRewrite {
                rewritten,
                unresolved: 0,
                superseded: false,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{adopt_into_fleet_store, open_fleet_store};

    fn overrides(conn: &rusqlite::Connection) -> i64 {
        conn.query_row(
            "SELECT COUNT(*) FROM harvest_run_default_overrides",
            [],
            |row| row.get(0),
        )
        .unwrap()
    }

    // The first boot copies the overrides of the control file. A clear of
    // the last shared override then stays cleared at each later boot.
    #[test]
    fn the_fleet_store_adopts_the_control_file_overrides_once() {
        let dir = tempfile::tempdir().unwrap();
        let control = dir.path().join("control.harvest.db");
        let file = open_fleet_store(&control).unwrap();
        file.execute(
            "INSERT INTO harvest_run_default_overrides \
             (workflow_name, sla_secs, updated_by, created_at_us, updated_at_us) \
             VALUES ('flow', 60, 'op', 1, 1)",
            [],
        )
        .unwrap();
        drop(file);
        let store = open_fleet_store(&dir.path().join("control.db")).unwrap();

        assert_eq!(adopt_into_fleet_store(&store, &control).unwrap(), 1);
        assert_eq!(overrides(&store), 1);
        store
            .execute("DELETE FROM harvest_run_default_overrides", [])
            .unwrap();
        assert_eq!(adopt_into_fleet_store(&store, &control).unwrap(), 0);
        assert_eq!(overrides(&store), 0, "the clear stays after a restart");
    }
}
