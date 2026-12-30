//! The store of stored DAG definitions on `SQLite` (issue #3202).
//!
//! The tables, the rules and the kernel are those of
//! `autumn_harvest::stored_dag::store` on Postgres. Each DAG name has
//! immutable versions, keyed by content hash, and one active pointer that
//! moves by compare-and-swap. Each move adds one row to the activation log.
//!
//! A run never reads the store. Its start input carries the document. So
//! start a run with [`StoredDagRow::start_input`] and
//! [`SqliteRuntime::start_workflow`](crate::SqliteRuntime::start_workflow).
//!
//! [`SqliteDagStore::open`] keeps its own connection. It can share the file
//! of a [`SqliteRuntime`](crate::SqliteRuntime). WAL mode lets the two
//! connections work side by side. [`SqliteDagStore::with_connector`] opens
//! a new connection for each call.

use std::path::Path;
use std::sync::{Mutex, PoisonError};

use autumn_harvest::stored_dag::CheckedDag;
use autumn_harvest::stored_dag::store::{
    ActivateDecision, ActivateOutcome, ActivationRow, Expected, PublishOutcome, StoredDagRow,
    decide_activate,
};
use jiff::Timestamp;
use rusqlite::config::DbConfig;
use rusqlite::{Connection, OptionalExtension as _, Row, TransactionBehavior, params};

use crate::error::{SqliteError, SqliteResult};
use crate::overlay_log::SqliteConnector;

/// The tables and the guards, applied on each open.
///
/// - The `UPDATE` triggers refuse each change of a version row and of a log
///   row.
/// - The `INSERT` trigger refuses `INSERT OR REPLACE` over a stored
///   version.
/// - The foreign keys keep the pointer and each log row on a stored
///   version.
const SCHEMA: &str = r"
CREATE TABLE IF NOT EXISTS harvest_dag_definitions (
    name            TEXT    NOT NULL CHECK (name <> ''),
    hash            TEXT    NOT NULL CHECK (length(hash) = 64 AND hash NOT GLOB '*[^0-9a-f]*'),
    schema_version  INTEGER NOT NULL CHECK (schema_version >= 1),
    document        TEXT    NOT NULL,
    published_by    TEXT    NOT NULL CHECK (published_by <> ''),
    published_at_ms INTEGER NOT NULL,
    PRIMARY KEY (name, hash)
);
CREATE TABLE IF NOT EXISTS harvest_dag_definition_heads (
    name          TEXT    PRIMARY KEY,
    active_hash   TEXT    NOT NULL,
    epoch         INTEGER NOT NULL CHECK (epoch >= 1),
    updated_at_ms INTEGER NOT NULL,
    FOREIGN KEY (name, active_hash) REFERENCES harvest_dag_definitions (name, hash)
);
CREATE TABLE IF NOT EXISTS harvest_dag_definition_activations (
    seq             INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT    NOT NULL,
    from_hash       TEXT,
    to_hash         TEXT    NOT NULL,
    actor           TEXT    NOT NULL CHECK (actor <> ''),
    activated_at_ms INTEGER NOT NULL,
    FOREIGN KEY (name, to_hash) REFERENCES harvest_dag_definitions (name, hash)
);
CREATE INDEX IF NOT EXISTS harvest_dag_definition_activations_name_idx
    ON harvest_dag_definition_activations (name, seq);
CREATE TRIGGER IF NOT EXISTS harvest_dag_definitions_immutable_upd
    BEFORE UPDATE ON harvest_dag_definitions
BEGIN
    SELECT RAISE(ABORT, 'harvest_dag_definitions is append-only (issue #3202)');
END;
CREATE TRIGGER IF NOT EXISTS harvest_dag_definitions_immutable_ins
    BEFORE INSERT ON harvest_dag_definitions
    WHEN EXISTS (SELECT 1 FROM harvest_dag_definitions
                 WHERE name = NEW.name AND hash = NEW.hash)
BEGIN
    SELECT RAISE(ABORT, 'harvest_dag_definitions is append-only (issue #3202)');
END;
CREATE TRIGGER IF NOT EXISTS harvest_dag_definition_activations_immutable_upd
    BEFORE UPDATE ON harvest_dag_definition_activations
BEGIN
    SELECT RAISE(ABORT, 'harvest_dag_definition_activations is append-only (issue #3202)');
END;
";

/// The columns of one version row.
const ROW_COLUMNS: &str =
    "d.name, d.hash, d.schema_version, d.document, d.published_by, d.published_at_ms";

/// The store of stored DAG definitions in one `SQLite` file.
pub struct SqliteDagStore {
    source: Mutex<Source>,
}

/// Where a call of the store gets its connection.
enum Source {
    /// One connection for the life of the store.
    Held(Connection),
    /// A new connection for each call.
    Factory(SqliteConnector),
}

impl std::fmt::Debug for SqliteDagStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteDagStore").finish_non_exhaustive()
    }
}

impl SqliteDagStore {
    /// Open the store in the database at `path`, and create its tables.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the file cannot be opened or the
    /// schema cannot be applied.
    pub fn open(path: impl AsRef<Path>) -> SqliteResult<Self> {
        Self::prepare(Connection::open(path)?)
    }

    /// Open a store in a new, private in-memory database.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the schema cannot be applied.
    pub fn open_in_memory() -> SqliteResult<Self> {
        Self::prepare(Connection::open_in_memory()?)
    }

    /// Open a store that gets a new connection from `connect` for each call.
    ///
    /// The store sets `foreign_keys = ON` on each connection, and no other
    /// pragma. It turns off the checkpoint at the close of each connection.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if `connect` fails or the schema
    /// cannot be applied.
    pub fn with_connector(connect: SqliteConnector) -> SqliteResult<Self> {
        let mut conn = connect_once(&connect)?;
        apply_schema(&mut conn)?;
        drop(conn);
        Ok(Self {
            source: Mutex::new(Source::Factory(connect)),
        })
    }

    fn prepare(mut conn: Connection) -> SqliteResult<Self> {
        conn.execute_batch("PRAGMA busy_timeout = 5000;")?;
        crate::wal_mode::enter(&conn)?;
        conn.execute_batch(
            "PRAGMA synchronous = FULL;\n\
             PRAGMA foreign_keys = ON;",
        )?;
        apply_schema(&mut conn)?;
        Ok(Self {
            source: Mutex::new(Source::Held(conn)),
        })
    }

    fn with_conn<T>(&self, f: impl FnOnce(&mut Connection) -> SqliteResult<T>) -> SqliteResult<T> {
        let mut source = self.source.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *source {
            Source::Held(conn) => f(conn),
            Source::Factory(connect) => {
                let mut conn = connect_once(connect)?;
                let out = f(&mut conn);
                drop(conn);
                out
            }
        }
    }

    /// Store a checked version. Returns [`PublishOutcome::AlreadyStored`]
    /// when the name already has this hash.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] when the statement fails.
    pub fn publish(
        &self,
        checked: &CheckedDag,
        published_by: &str,
    ) -> SqliteResult<PublishOutcome> {
        self.with_conn(|conn| {
            // A `SELECT … WHERE NOT EXISTS` inserts no row for a stored
            // version, so the insert guard does not fire. An `ON CONFLICT`
            // clause would not help: the guard runs before the conflict
            // check.
            let changed = conn.execute(
                "INSERT INTO harvest_dag_definitions
                     (name, hash, schema_version, document, published_by, published_at_ms)
                 SELECT ?1, ?2, ?3, ?4, ?5, ?6
                 WHERE NOT EXISTS (SELECT 1 FROM harvest_dag_definitions
                                   WHERE name = ?1 AND hash = ?2)",
                params![
                    checked.document().name,
                    checked.hash(),
                    checked.document().harvest_dag,
                    checked.canonical_json(),
                    published_by,
                    Timestamp::now().as_millisecond(),
                ],
            )?;
            Ok(if changed == 1 {
                PublishOutcome::Stored
            } else {
                PublishOutcome::AlreadyStored
            })
        })
    }

    /// Move the active pointer of `name` to `hash`, when `expected` holds.
    ///
    /// One `IMMEDIATE` transaction reads the pointer, lets
    /// [`decide_activate`] decide, sets the pointer and logs the move. So of
    /// two activations with the same expectation, only one moves the
    /// pointer.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] when a statement fails.
    pub fn activate(
        &self,
        name: &str,
        hash: &str,
        expected: Expected<'_>,
        actor: &str,
    ) -> SqliteResult<ActivateOutcome> {
        self.with_conn(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let (actual, epoch, known): (Option<String>, Option<i64>, bool) = tx.query_row(
                "SELECT h.active_hash, h.epoch,
                        EXISTS (SELECT 1 FROM harvest_dag_definitions d
                                WHERE d.name = ?1 AND d.hash = ?2)
                 FROM (SELECT 1) AS one
                 LEFT JOIN harvest_dag_definition_heads h ON h.name = ?1",
                params![name, hash],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            let outcome = match decide_activate(known, actual.as_deref(), expected, hash) {
                ActivateDecision::UnknownVersion => ActivateOutcome::UnknownVersion,
                ActivateDecision::Conflict => ActivateOutcome::Conflict { actual },
                ActivateDecision::Unchanged => ActivateOutcome::Unchanged,
                ActivateDecision::Activate => {
                    let epoch = epoch.unwrap_or(0).saturating_add(1);
                    let now = Timestamp::now().as_millisecond();
                    tx.execute(
                        "INSERT INTO harvest_dag_definition_heads
                             (name, active_hash, epoch, updated_at_ms)
                         VALUES (?1, ?2, ?3, ?4)
                         ON CONFLICT (name) DO UPDATE
                             SET active_hash = excluded.active_hash,
                                 epoch = excluded.epoch,
                                 updated_at_ms = excluded.updated_at_ms",
                        params![name, hash, epoch, now],
                    )?;
                    tx.execute(
                        "INSERT INTO harvest_dag_definition_activations
                             (name, from_hash, to_hash, actor, activated_at_ms)
                         VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![name, actual, hash, actor, now],
                    )?;
                    ActivateOutcome::Activated {
                        from: actual,
                        epoch: u64::try_from(epoch).unwrap_or(u64::MAX),
                    }
                }
            };
            tx.commit()?;
            Ok(outcome)
        })
    }

    /// The active version of `name`, if any.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] when the query fails.
    pub fn active(&self, name: &str) -> SqliteResult<Option<StoredDagRow>> {
        self.with_conn(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {ROW_COLUMNS}
                     FROM harvest_dag_definition_heads h
                     JOIN harvest_dag_definitions d ON d.name = h.name AND d.hash = h.active_hash
                     WHERE h.name = ?1"
                ),
                params![name],
                decode_row,
            )
            .optional()?
            .transpose()
        })
    }

    /// The active version of each name, ordered by name.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] when the query fails.
    pub fn active_all(&self) -> SqliteResult<Vec<StoredDagRow>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {ROW_COLUMNS}
                 FROM harvest_dag_definition_heads h
                 JOIN harvest_dag_definitions d ON d.name = h.name AND d.hash = h.active_hash
                 ORDER BY h.name"
            ))?;
            let rows = stmt.query_map([], decode_row)?;
            rows.map(|row| row?).collect()
        })
    }

    /// One stored version of `name`, active or not.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] when the query fails.
    pub fn get(&self, name: &str, hash: &str) -> SqliteResult<Option<StoredDagRow>> {
        self.with_conn(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {ROW_COLUMNS} FROM harvest_dag_definitions d
                     WHERE d.name = ?1 AND d.hash = ?2"
                ),
                params![name, hash],
                decode_row,
            )
            .optional()?
            .transpose()
        })
    }

    /// Every stored version of `name`, oldest first.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] when the query fails.
    pub fn list(&self, name: &str) -> SqliteResult<Vec<StoredDagRow>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {ROW_COLUMNS} FROM harvest_dag_definitions d
                 WHERE d.name = ?1
                 ORDER BY d.published_at_ms, d.hash"
            ))?;
            let rows = stmt.query_map(params![name], decode_row)?;
            rows.map(|row| row?).collect()
        })
    }

    /// The activation log of `name`, oldest first.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] when the query fails.
    pub fn activations(&self, name: &str) -> SqliteResult<Vec<ActivationRow>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT seq, name, from_hash, to_hash, actor, activated_at_ms
                 FROM harvest_dag_definition_activations
                 WHERE name = ?1
                 ORDER BY seq",
            )?;
            let rows = stmt.query_map(params![name], |row| {
                Ok(ActivationRow {
                    seq: u64::try_from(row.get::<_, i64>(0)?).unwrap_or_default(),
                    name: row.get(1)?,
                    from_hash: row.get(2)?,
                    to_hash: row.get(3)?,
                    actor: row.get(4)?,
                    activated_at: from_millis(row.get(5)?),
                })
            })?;
            Ok(rows.collect::<Result<Vec<_>, _>>()?)
        })
    }
}

/// Decode one version row. The outer error is a read error, and the inner
/// one a stored value out of range.
fn decode_row(row: &Row<'_>) -> rusqlite::Result<SqliteResult<StoredDagRow>> {
    let schema: i64 = row.get(2)?;
    let Ok(schema_version) = u32::try_from(schema) else {
        return Ok(Err(SqliteError::Corrupt(
            "harvest_dag_definitions.schema_version".to_string(),
        )));
    };
    Ok(Ok(StoredDagRow {
        name: row.get(0)?,
        hash: row.get(1)?,
        schema_version,
        document: row.get(3)?,
        published_by: row.get(4)?,
        published_at: from_millis(row.get(5)?),
    }))
}

fn connect_once(connect: &SqliteConnector) -> SqliteResult<Connection> {
    let conn = connect()?;
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    conn.execute_batch("PRAGMA foreign_keys = ON;")?;
    Ok(conn)
}

/// Apply [`SCHEMA`] in one `DEFERRED` transaction. A file that has the
/// schema needs no write, so the open takes no write lock.
fn apply_schema(conn: &mut Connection) -> SqliteResult<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
    tx.execute_batch(SCHEMA)?;
    tx.commit()?;
    Ok(())
}

fn from_millis(ms: i64) -> Timestamp {
    autumn_harvest::time::from_millisecond_clamped(ms)
}

/// The store as the source of runs by name.
///
/// Put `StoredDagSource::new(store)` in `set_shared_state`, and register
/// `stored_dag::resolve_activity_info()`. A schedule of
/// `harvest_stored_dag@<name>` then runs the active version of `<name>`.
///
/// The read is one short `SELECT` on the calling thread.
impl autumn_harvest::stored_dag::ActiveDagSource for SqliteDagStore {
    fn active<'a>(&'a self, name: &'a str) -> autumn_harvest::stored_dag::ActiveFuture<'a> {
        let row = Self::active(self, name).map_err(|e| e.to_string());
        Box::pin(std::future::ready(row))
    }
}

/// The version store of the stored DAG routes.
///
/// Each call runs its short statements on the calling thread, as
/// [`SqliteDagStore::active`] does.
impl autumn_harvest::stored_dag::DagVersionStore for SqliteDagStore {
    fn publish<'a>(
        &'a self,
        checked: &'a CheckedDag,
        published_by: &'a str,
    ) -> autumn_harvest::stored_dag::StoreFuture<'a, PublishOutcome> {
        let outcome = Self::publish(self, checked, published_by).map_err(|e| e.to_string());
        Box::pin(std::future::ready(outcome))
    }

    fn activate<'a>(
        &'a self,
        name: &'a str,
        hash: &'a str,
        expected: &'a autumn_harvest::stored_dag::ExpectedActive,
        actor: &'a str,
    ) -> autumn_harvest::stored_dag::StoreFuture<'a, ActivateOutcome> {
        let outcome = Self::activate(self, name, hash, expected.as_expected(), actor)
            .map_err(|e| e.to_string());
        Box::pin(std::future::ready(outcome))
    }

    fn active_all(&self) -> autumn_harvest::stored_dag::StoreFuture<'_, Vec<StoredDagRow>> {
        Box::pin(std::future::ready(
            Self::active_all(self).map_err(|e| e.to_string()),
        ))
    }

    fn get<'a>(
        &'a self,
        name: &'a str,
        hash: &'a str,
    ) -> autumn_harvest::stored_dag::StoreFuture<'a, Option<StoredDagRow>> {
        Box::pin(std::future::ready(
            Self::get(self, name, hash).map_err(|e| e.to_string()),
        ))
    }

    fn list<'a>(
        &'a self,
        name: &'a str,
    ) -> autumn_harvest::stored_dag::StoreFuture<'a, Vec<StoredDagRow>> {
        Box::pin(std::future::ready(
            Self::list(self, name).map_err(|e| e.to_string()),
        ))
    }

    fn activations<'a>(
        &'a self,
        name: &'a str,
    ) -> autumn_harvest::stored_dag::StoreFuture<'a, Vec<ActivationRow>> {
        Box::pin(std::future::ready(
            Self::activations(self, name).map_err(|e| e.to_string()),
        ))
    }
}

/// A shared [`SqliteDagStore`] whose calls run on the Tokio blocking pool.
///
/// A store call can wait for the busy timeout of the file and for the store
/// mutex. This adapter keeps that wait off the async executor. The stored
/// DAG routes and the resolve activity of the plugin use it. Each call must
/// run inside a Tokio runtime.
#[derive(Clone)]
pub struct BlockingDagStore(std::sync::Arc<SqliteDagStore>);

impl BlockingDagStore {
    /// Wrap a shared store.
    #[must_use]
    pub const fn new(store: std::sync::Arc<SqliteDagStore>) -> Self {
        Self(store)
    }

    /// The wrapped store.
    #[must_use]
    pub const fn store(&self) -> &std::sync::Arc<SqliteDagStore> {
        &self.0
    }

    /// Run `call` on the blocking pool with the store.
    fn run<'a, T: Send + 'static>(
        &self,
        call: impl FnOnce(&SqliteDagStore) -> SqliteResult<T> + Send + 'static,
    ) -> autumn_harvest::stored_dag::StoreFuture<'a, T> {
        let store = std::sync::Arc::clone(&self.0);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || call(&store).map_err(|e| e.to_string()))
                .await
                .map_err(|e| format!("the stored DAG store task failed: {e}"))?
        })
    }
}

impl std::fmt::Debug for BlockingDagStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockingDagStore").finish_non_exhaustive()
    }
}

impl autumn_harvest::stored_dag::ActiveDagSource for BlockingDagStore {
    fn active<'a>(&'a self, name: &'a str) -> autumn_harvest::stored_dag::ActiveFuture<'a> {
        let name = name.to_owned();
        self.run(move |store| store.active(&name))
    }
}

impl autumn_harvest::stored_dag::DagVersionStore for BlockingDagStore {
    fn publish<'a>(
        &'a self,
        checked: &'a CheckedDag,
        published_by: &'a str,
    ) -> autumn_harvest::stored_dag::StoreFuture<'a, PublishOutcome> {
        let (checked, by) = (checked.clone(), published_by.to_owned());
        self.run(move |store| store.publish(&checked, &by))
    }

    fn activate<'a>(
        &'a self,
        name: &'a str,
        hash: &'a str,
        expected: &'a autumn_harvest::stored_dag::ExpectedActive,
        actor: &'a str,
    ) -> autumn_harvest::stored_dag::StoreFuture<'a, ActivateOutcome> {
        let (name, hash, expected, actor) = (
            name.to_owned(),
            hash.to_owned(),
            expected.clone(),
            actor.to_owned(),
        );
        self.run(move |store| store.activate(&name, &hash, expected.as_expected(), &actor))
    }

    fn active_all(&self) -> autumn_harvest::stored_dag::StoreFuture<'_, Vec<StoredDagRow>> {
        self.run(SqliteDagStore::active_all)
    }

    fn get<'a>(
        &'a self,
        name: &'a str,
        hash: &'a str,
    ) -> autumn_harvest::stored_dag::StoreFuture<'a, Option<StoredDagRow>> {
        let (name, hash) = (name.to_owned(), hash.to_owned());
        self.run(move |store| store.get(&name, &hash))
    }

    fn list<'a>(
        &'a self,
        name: &'a str,
    ) -> autumn_harvest::stored_dag::StoreFuture<'a, Vec<StoredDagRow>> {
        let name = name.to_owned();
        self.run(move |store| store.list(&name))
    }

    fn activations<'a>(
        &'a self,
        name: &'a str,
    ) -> autumn_harvest::stored_dag::StoreFuture<'a, Vec<ActivationRow>> {
        let name = name.to_owned();
        self.run(move |store| store.activations(&name))
    }
}
