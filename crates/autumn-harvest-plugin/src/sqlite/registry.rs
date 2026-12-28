//! The worker registry on the control database.
//!
//! Each process of an app writes one row of `harvest_fleet_workers`. The
//! row has the columns of the Postgres `harvest_workers` table, so the
//! `/workers` routes answer with the Postgres types. Six columns are new:
//!
//! - `owner` names the slot owner of the host, or the host name.
//! - `pid` is the id of the process on its host.
//! - `beat` grows by one with each heartbeat.
//! - `driven_files` names each file that the process drives, the tenant
//!   files included. `shard_assignments` names no tenant file.
//! - `scheduler` is `1` when the process fires schedules. A process with
//!   `harvest.scheduler_enabled = false` writes `0`. An older build writes
//!   no value, so its row keeps the default `1` and reports as before.
//! - `handlers` names the activity and workflow types that the process
//!   registers, as JSON. The task market hands a process only a task of a
//!   type that it registers. So a read route asks it whether a live process
//!   can run a remote task. An older build writes no value, so its row
//!   counts for each type.
//! - `every_queue` is `1` when the process claims each queue of the files
//!   that it drives. A driver with no task market and no queue list does
//!   that. Its `queues` list names only the queues that the code knows, so
//!   the queue reads read this flag for each other queue.
//! - `task_stats` holds the cohort key of the process and a snapshot of its
//!   recent activity attempts, as JSON. The status summary compares each
//!   live process with the peers of its cohort. An older build writes no
//!   value, so its row has no statistics.
//!
//! A reader compares `beat` on its own monotonic clock. So a wall clock step
//! on the writer or the reader never makes a live worker stale. See
//! [`super::workers`].
//!
//! Times are epoch milliseconds. The JSON columns hold JSON text.

use diesel::sql_types::{BigInt, Integer, Nullable, Text};
use diesel_async::pooled_connection::deadpool::Pool;
use diesel_async::{RunQueryDsl as _, SimpleAsyncConnection as _};

use autumn_web::db::RuntimeConnection;

/// DDL of the registry table on the control database.
///
/// The table has 24 columns. It keeps the Diesel width rule, although no
/// `table!` reads it.
pub const SCHEMA_SQL: &str = "\
CREATE TABLE IF NOT EXISTS harvest_fleet_workers (
    worker_id               TEXT    PRIMARY KEY,
    started_at              BIGINT  NOT NULL,
    last_heartbeat_at       BIGINT  NOT NULL,
    queues                  TEXT    NOT NULL DEFAULT '[]',
    shard_assignments       TEXT    NOT NULL DEFAULT '[]',
    max_concurrency         INTEGER NOT NULL DEFAULT 0,
    in_flight_count         INTEGER NOT NULL DEFAULT 0,
    host                    TEXT    NOT NULL,
    version                 TEXT,
    status                  TEXT    NOT NULL DEFAULT 'Active'
                            CHECK (status IN ('Active', 'Draining', 'Stopped')),
    drain_deadline_at       BIGINT,
    build_id                TEXT    NOT NULL DEFAULT '',
    deployment_name         TEXT,
    labels                  TEXT    NOT NULL DEFAULT '{}',
    max_concurrent_sessions INTEGER NOT NULL DEFAULT 0,
    in_use_sessions         INTEGER NOT NULL DEFAULT 0,
    owner                   TEXT    NOT NULL,
    pid                     BIGINT  NOT NULL,
    beat                    BIGINT  NOT NULL DEFAULT 0,
    driven_files            TEXT    NOT NULL DEFAULT '[]',
    scheduler               INTEGER NOT NULL DEFAULT 1,
    handlers                TEXT,
    every_queue             INTEGER NOT NULL DEFAULT 0,
    task_stats              TEXT
);";

/// The columns that a later build added, with the DDL of each add. A
/// table of an older build lacks them.
const ADDED_COLUMNS: [(&str, &str); 2] = [
    (
        "every_queue",
        "ALTER TABLE harvest_fleet_workers ADD COLUMN every_queue INTEGER NOT NULL DEFAULT 0",
    ),
    (
        "task_stats",
        "ALTER TABLE harvest_fleet_workers ADD COLUMN task_stats TEXT",
    ),
];

/// Whether the registry table has the column `?`.
const HAS_COLUMN_SQL: &str = "SELECT COUNT(*) AS n \
     FROM pragma_table_info('harvest_fleet_workers') WHERE name = ?";

/// Whether the table has the `driven_files` column. A table from an older
/// build has none.
const HAS_DRIVEN_FILES_SQL: &str = "SELECT COUNT(*) AS n \
     FROM pragma_table_info('harvest_fleet_workers') WHERE name = 'driven_files'";

/// Add the `driven_files` column to a table from an older build.
const ADD_DRIVEN_FILES_SQL: &str = "ALTER TABLE harvest_fleet_workers \
     ADD COLUMN driven_files TEXT NOT NULL DEFAULT '[]'";

/// Whether the registry table has the `scheduler` column. A table of an
/// older build lacks it.
const HAS_SCHEDULER_SQL: &str = "SELECT COUNT(*) AS n \
     FROM pragma_table_info('harvest_fleet_workers') WHERE name = 'scheduler'";

/// Add the `scheduler` column to a table of an older build.
const ADD_SCHEDULER_SQL: &str =
    "ALTER TABLE harvest_fleet_workers ADD COLUMN scheduler INTEGER NOT NULL DEFAULT 1";

/// Whether the registry table has the `handlers` column. A table of an
/// older build lacks it.
const HAS_HANDLERS_SQL: &str = "SELECT COUNT(*) AS n \
     FROM pragma_table_info('harvest_fleet_workers') WHERE name = 'handlers'";

/// Add the `handlers` column to a table of an older build.
const ADD_HANDLERS_SQL: &str = "ALTER TABLE harvest_fleet_workers ADD COLUMN handlers TEXT";

/// Write the row of a process. A new row starts `Active`. A heartbeat of a
/// stored row keeps its status and its drain deadline.
const BEAT_SQL: &str = "INSERT INTO harvest_fleet_workers \
     (worker_id, started_at, last_heartbeat_at, queues, shard_assignments, max_concurrency, \
      in_flight_count, host, version, build_id, deployment_name, labels, \
      max_concurrent_sessions, in_use_sessions, owner, pid, beat, driven_files, scheduler, \
      handlers, every_queue, task_stats) \
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?) \
     ON CONFLICT (worker_id) DO UPDATE SET \
      last_heartbeat_at = excluded.last_heartbeat_at, \
      queues = excluded.queues, \
      shard_assignments = excluded.shard_assignments, \
      driven_files = excluded.driven_files, \
      max_concurrency = excluded.max_concurrency, \
      in_flight_count = excluded.in_flight_count, \
      labels = excluded.labels, \
      in_use_sessions = excluded.in_use_sessions, \
      scheduler = excluded.scheduler, \
      handlers = excluded.handlers, \
      every_queue = excluded.every_queue, \
      task_stats = excluded.task_stats, \
      beat = harvest_fleet_workers.beat + 1";

/// The columns that a route reads. `pid` is for an operator who reads the
/// table, so no route reads it. The shard health report reads `owner` and
/// `scheduler`. The queue and diagnose reads read `handlers`, and the queue
/// reads read `every_queue`. The status summary reads `task_stats`.
const COLUMNS: &str = "worker_id, started_at, last_heartbeat_at, queues, shard_assignments, \
     max_concurrency, in_flight_count, host, version, status, drain_deadline_at, build_id, \
     deployment_name, labels, max_concurrent_sessions, in_use_sessions, owner, beat, driven_files, \
     scheduler, handlers, every_queue, task_stats";

/// Mark a row `Draining` with a deadline. A `Stopped` row stays.
const DRAIN_SQL: &str = "UPDATE harvest_fleet_workers \
     SET status = 'Draining', drain_deadline_at = ? \
     WHERE worker_id = ? AND status <> 'Stopped'";

/// Change the deadline of a `Draining` row.
const DEADLINE_SQL: &str = "UPDATE harvest_fleet_workers SET drain_deadline_at = ? \
     WHERE worker_id = ? AND status = 'Draining'";

/// Mark a row `Stopped`. It drives no file and runs no task from now on.
const STOP_SQL: &str = "UPDATE harvest_fleet_workers \
     SET status = 'Stopped', shard_assignments = '[]', driven_files = '[]', \
      in_flight_count = 0, \
      last_heartbeat_at = ?, beat = beat + 1 \
     WHERE worker_id = ?";

/// One stored row.
#[derive(Debug, Clone, diesel::QueryableByName)]
pub struct Stored {
    #[diesel(sql_type = Text)]
    pub worker_id: String,
    #[diesel(sql_type = BigInt)]
    pub started_at: i64,
    #[diesel(sql_type = BigInt)]
    pub last_heartbeat_at: i64,
    #[diesel(sql_type = Text)]
    pub queues: String,
    #[diesel(sql_type = Text)]
    pub shard_assignments: String,
    #[diesel(sql_type = Integer)]
    pub max_concurrency: i32,
    #[diesel(sql_type = Integer)]
    pub in_flight_count: i32,
    #[diesel(sql_type = Text)]
    pub host: String,
    #[diesel(sql_type = Nullable<Text>)]
    pub version: Option<String>,
    #[diesel(sql_type = Text)]
    pub status: String,
    #[diesel(sql_type = Nullable<BigInt>)]
    pub drain_deadline_at: Option<i64>,
    #[diesel(sql_type = Text)]
    pub build_id: String,
    #[diesel(sql_type = Nullable<Text>)]
    pub deployment_name: Option<String>,
    #[diesel(sql_type = Text)]
    pub labels: String,
    #[diesel(sql_type = Integer)]
    pub max_concurrent_sessions: i32,
    #[diesel(sql_type = Integer)]
    pub in_use_sessions: i32,
    /// The slot owner of the host, or the host name.
    #[diesel(sql_type = Text)]
    pub owner: String,
    #[diesel(sql_type = BigInt)]
    pub beat: i64,
    /// The JSON list of the files that the process drives.
    #[diesel(sql_type = Text)]
    pub driven_files: String,
    /// `1` when the process fires schedules, `0` when it does not.
    #[diesel(sql_type = Integer)]
    pub scheduler: i32,
    /// The JSON of the handler types of the process. `None` from an older
    /// build.
    #[diesel(sql_type = Nullable<Text>)]
    pub handlers: Option<String>,
    /// `1` when the process claims each queue of the files that it drives.
    #[diesel(sql_type = Integer)]
    pub every_queue: i32,
    /// The JSON of the cohort and the task statistics of the process. `None`
    /// from an older build.
    #[diesel(sql_type = Nullable<Text>)]
    pub task_stats: Option<String>,
}

impl Stored {
    /// Whether the process of the row fires schedules.
    #[must_use]
    pub const fn fires_schedules(&self) -> bool {
        self.scheduler != 0
    }

    /// Whether the process of the row claims each queue of its files.
    #[must_use]
    pub const fn serves_every_queue(&self) -> bool {
        self.every_queue != 0
    }

    /// The published task statistics of the row. A row of an older build,
    /// or a value that does not parse, has none.
    #[must_use]
    pub fn published_stats(&self) -> Option<PublishedStats> {
        self.task_stats
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
    }
}

/// What the `task_stats` column of a row holds.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PublishedStats {
    /// The cohort key of the process. Only peers with the same key compare.
    pub cohort: String,
    /// The snapshot of the recent activity attempts of the process.
    pub stats: autumn_harvest::worker_outlier::WorkerTaskStats,
}

/// What one heartbeat writes.
#[derive(Debug, Clone)]
pub struct Beat {
    pub worker_id: String,
    pub started_at: i64,
    pub now: i64,
    pub queues: String,
    pub shard_assignments: String,
    pub max_concurrency: i32,
    pub in_flight_count: i32,
    pub host: String,
    pub version: Option<String>,
    pub build_id: String,
    pub deployment_name: Option<String>,
    pub labels: String,
    pub max_concurrent_sessions: i32,
    pub in_use_sessions: i32,
    pub owner: String,
    pub pid: i64,
    /// The JSON list of the files that the process drives.
    pub driven_files: String,
    /// Whether the process fires schedules.
    pub scheduler: bool,
    /// The JSON of the activity and workflow types of the process.
    pub handlers: Option<String>,
    /// Whether the process claims each queue of the files that it drives.
    pub every_queue: bool,
    /// The JSON of [`PublishedStats`]. `None` publishes no statistics.
    pub task_stats: Option<String>,
}

/// The registry table on one control database.
#[derive(Clone)]
pub struct WorkerRegistry {
    pool: Pool<RuntimeConnection>,
}

impl WorkerRegistry {
    /// The registry on `pool`. It creates the table.
    ///
    /// # Errors
    ///
    /// A message when the pool gives no connection or the DDL fails.
    pub async fn open(pool: Pool<RuntimeConnection>) -> Result<Self, String> {
        let mut conn = pool
            .get()
            .await
            .map_err(|error| format!("worker registry: no connection: {error}"))?;
        conn.batch_execute(SCHEMA_SQL)
            .await
            .map_err(|error| format!("worker registry: {error}"))?;
        if !has_driven_files(&mut conn).await? {
            add_missing_driven_files(&mut conn).await?;
        }
        if !has_scheduler_column(&mut conn).await? {
            add_missing_scheduler_column(&mut conn).await?;
        }
        if !has_handlers_column(&mut conn).await? {
            add_missing_handlers_column(&mut conn).await?;
        }
        for (column, ddl) in ADDED_COLUMNS {
            if !has_column(&mut conn, column).await? {
                add_missing_column(&mut conn, column, ddl).await?;
            }
        }
        drop(conn);
        Ok(Self { pool })
    }

    /// The pool of the control database. The task market shares it.
    pub(super) const fn pool(&self) -> &Pool<RuntimeConnection> {
        &self.pool
    }

    /// A connection of the pool.
    async fn conn(
        &self,
    ) -> Result<diesel_async::pooled_connection::deadpool::Object<RuntimeConnection>, String> {
        self.pool
            .get()
            .await
            .map_err(|error| format!("worker registry: no connection: {error}"))
    }

    /// Write one heartbeat, then read the row back. The caller reads the
    /// status and the drain deadline of an operator from it.
    ///
    /// # Errors
    ///
    /// A message when a statement fails.
    pub async fn beat(&self, beat: &Beat) -> Result<Option<Stored>, String> {
        let mut conn = self.conn().await?;
        diesel::sql_query(BEAT_SQL)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Text, _>(beat.worker_id.clone())
            .bind::<BigInt, _>(beat.started_at)
            .bind::<BigInt, _>(beat.now)
            .bind::<Text, _>(beat.queues.clone())
            .bind::<Text, _>(beat.shard_assignments.clone())
            .bind::<Integer, _>(beat.max_concurrency)
            .bind::<Integer, _>(beat.in_flight_count)
            .bind::<Text, _>(beat.host.clone())
            .bind::<Nullable<Text>, _>(beat.version.clone())
            .bind::<Text, _>(beat.build_id.clone())
            .bind::<Nullable<Text>, _>(beat.deployment_name.clone())
            .bind::<Text, _>(beat.labels.clone())
            .bind::<Integer, _>(beat.max_concurrent_sessions)
            .bind::<Integer, _>(beat.in_use_sessions)
            .bind::<Text, _>(beat.owner.clone())
            .bind::<BigInt, _>(beat.pid)
            .bind::<Text, _>(beat.driven_files.clone())
            .bind::<Integer, _>(i32::from(beat.scheduler))
            .bind::<Nullable<Text>, _>(beat.handlers.clone())
            .bind::<Integer, _>(i32::from(beat.every_queue))
            .bind::<Nullable<Text>, _>(beat.task_stats.clone())
            .execute(&mut conn)
            .await
            .map_err(|error| format!("worker heartbeat: {error}"))?;
        drop(conn);
        self.row(&beat.worker_id).await
    }

    /// Each row, by worker id.
    ///
    /// # Errors
    ///
    /// A message when the read fails.
    pub async fn rows(&self) -> Result<Vec<Stored>, String> {
        let mut conn = self.conn().await?;
        diesel::sql_query(format!(
            "SELECT {COLUMNS} FROM harvest_fleet_workers ORDER BY worker_id"
        ))
        .load::<Stored>(&mut conn)
        .await
        .map_err(|error| format!("worker registry read: {error}"))
    }

    /// The row of `worker_id`.
    ///
    /// # Errors
    ///
    /// A message when the read fails.
    pub async fn row(&self, worker_id: &str) -> Result<Option<Stored>, String> {
        let mut conn = self.conn().await?;
        let rows: Vec<Stored> = diesel::sql_query(format!(
            "SELECT {COLUMNS} FROM harvest_fleet_workers WHERE worker_id = ?"
        ))
        .into_boxed::<autumn_web::db::RuntimeBackend>()
        .bind::<Text, _>(worker_id.to_owned())
        .load(&mut conn)
        .await
        .map_err(|error| format!("worker registry read: {error}"))?;
        Ok(rows.into_iter().next())
    }

    /// Mark the row `Draining` with `deadline`. A `Stopped` row stays.
    /// Returns whether a row changed.
    ///
    /// # Errors
    ///
    /// A message when the write fails.
    pub async fn drain(&self, worker_id: &str, deadline: Option<i64>) -> Result<bool, String> {
        let mut conn = self.conn().await?;
        let changed = diesel::sql_query(DRAIN_SQL)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Nullable<BigInt>, _>(deadline)
            .bind::<Text, _>(worker_id.to_owned())
            .execute(&mut conn)
            .await
            .map_err(|error| format!("worker drain: {error}"))?;
        Ok(changed > 0)
    }

    /// Change the deadline of a `Draining` row.
    ///
    /// # Errors
    ///
    /// A message when the write fails.
    pub async fn set_deadline(&self, worker_id: &str, deadline: Option<i64>) -> Result<(), String> {
        let mut conn = self.conn().await?;
        diesel::sql_query(DEADLINE_SQL)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<Nullable<BigInt>, _>(deadline)
            .bind::<Text, _>(worker_id.to_owned())
            .execute(&mut conn)
            .await
            .map_err(|error| format!("worker drain deadline: {error}"))?;
        Ok(())
    }

    /// Mark the row `Stopped`, with no shard and no task.
    ///
    /// # Errors
    ///
    /// A message when the write fails.
    pub async fn stop(&self, worker_id: &str, now: i64) -> Result<(), String> {
        let mut conn = self.conn().await?;
        diesel::sql_query(STOP_SQL)
            .into_boxed::<autumn_web::db::RuntimeBackend>()
            .bind::<BigInt, _>(now)
            .bind::<Text, _>(worker_id.to_owned())
            .execute(&mut conn)
            .await
            .map_err(|error| format!("worker stop: {error}"))?;
        Ok(())
    }
}

/// Whether the registry table has the `driven_files` column.
async fn has_driven_files(conn: &mut RuntimeConnection) -> Result<bool, String> {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = BigInt)]
        n: i64,
    }
    let found: Vec<Count> = diesel::sql_query(HAS_DRIVEN_FILES_SQL)
        .load(conn)
        .await
        .map_err(|error| format!("worker registry: {error}"))?;
    Ok(found.first().is_some_and(|count| count.n > 0))
}

/// Add the `driven_files` column that a check found missing.
///
/// Each process of a fleet opens the shared control database. Another
/// process can add the column between the check and this add. So a failed
/// add is a success when the column is then in place. Without this, the
/// process that loses the race does not start.
async fn add_missing_driven_files(conn: &mut RuntimeConnection) -> Result<(), String> {
    let Err(error) = conn.batch_execute(ADD_DRIVEN_FILES_SQL).await else {
        return Ok(());
    };
    if has_driven_files(conn).await? {
        Ok(())
    } else {
        Err(format!("worker registry: {error}"))
    }
}

/// Whether the registry table has the `scheduler` column.
async fn has_scheduler_column(conn: &mut RuntimeConnection) -> Result<bool, String> {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = BigInt)]
        n: i64,
    }
    let found: Vec<Count> = diesel::sql_query(HAS_SCHEDULER_SQL)
        .load(conn)
        .await
        .map_err(|error| format!("worker registry: {error}"))?;
    Ok(found.first().is_some_and(|count| count.n > 0))
}

/// Add the `scheduler` column that a check found missing.
///
/// Each process of a fleet opens the shared control database. Another
/// process can add the column between the check and this add. So a failed
/// add is a success when the column is then in place. Without this, the
/// process that loses the race does not start.
async fn add_missing_scheduler_column(conn: &mut RuntimeConnection) -> Result<(), String> {
    let Err(error) = conn.batch_execute(ADD_SCHEDULER_SQL).await else {
        return Ok(());
    };
    if has_scheduler_column(conn).await? {
        Ok(())
    } else {
        Err(format!("worker registry: {error}"))
    }
}

/// Whether the registry table has the `handlers` column.
async fn has_handlers_column(conn: &mut RuntimeConnection) -> Result<bool, String> {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = BigInt)]
        n: i64,
    }
    let found: Vec<Count> = diesel::sql_query(HAS_HANDLERS_SQL)
        .load(conn)
        .await
        .map_err(|error| format!("worker registry: {error}"))?;
    Ok(found.first().is_some_and(|count| count.n > 0))
}

/// Add the `handlers` column that a check found missing. A failed add is a
/// success when another process added the column first.
async fn add_missing_handlers_column(conn: &mut RuntimeConnection) -> Result<(), String> {
    let Err(error) = conn.batch_execute(ADD_HANDLERS_SQL).await else {
        return Ok(());
    };
    if has_handlers_column(conn).await? {
        Ok(())
    } else {
        Err(format!("worker registry: {error}"))
    }
}

/// Whether the registry table has the column `column`.
async fn has_column(conn: &mut RuntimeConnection, column: &str) -> Result<bool, String> {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = BigInt)]
        n: i64,
    }
    let found: Vec<Count> = diesel::sql_query(HAS_COLUMN_SQL)
        .bind::<Text, _>(column)
        .load(conn)
        .await
        .map_err(|error| format!("worker registry: {error}"))?;
    Ok(found.first().is_some_and(|count| count.n > 0))
}

/// Add the column `column` with `ddl`, after a check found it missing. A
/// failed add is a success when another process added the column first.
async fn add_missing_column(
    conn: &mut RuntimeConnection,
    column: &str,
    ddl: &str,
) -> Result<(), String> {
    let Err(error) = conn.batch_execute(ddl).await else {
        return Ok(());
    };
    if has_column(conn, column).await? {
        Ok(())
    } else {
        Err(format!("worker registry: {error}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The registry table of a build before `driven_files`.
    const OLDER_SCHEMA_SQL: &str = "\
CREATE TABLE harvest_fleet_workers (
    worker_id               TEXT    PRIMARY KEY,
    started_at              BIGINT  NOT NULL,
    last_heartbeat_at       BIGINT  NOT NULL,
    queues                  TEXT    NOT NULL DEFAULT '[]',
    shard_assignments       TEXT    NOT NULL DEFAULT '[]',
    max_concurrency         INTEGER NOT NULL DEFAULT 0,
    in_flight_count         INTEGER NOT NULL DEFAULT 0,
    host                    TEXT    NOT NULL,
    version                 TEXT,
    status                  TEXT    NOT NULL DEFAULT 'Active'
                            CHECK (status IN ('Active', 'Draining', 'Stopped')),
    drain_deadline_at       BIGINT,
    build_id                TEXT    NOT NULL DEFAULT '',
    deployment_name         TEXT,
    labels                  TEXT    NOT NULL DEFAULT '{}',
    max_concurrent_sessions INTEGER NOT NULL DEFAULT 0,
    in_use_sessions         INTEGER NOT NULL DEFAULT 0,
    owner                   TEXT    NOT NULL,
    pid                     BIGINT  NOT NULL,
    beat                    BIGINT  NOT NULL DEFAULT 0
);
INSERT INTO harvest_fleet_workers
    (worker_id, started_at, last_heartbeat_at, host, owner, pid)
    VALUES ('older', 1, 1, 'h', 'h', 1);";

    fn control(dir: &std::path::Path) -> Pool<RuntimeConnection> {
        autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
            url: Some(format!("sqlite://{}", dir.join("control.db").display())),
            ..autumn_web::config::DatabaseConfig::default()
        })
        .expect("pool")
        .expect("a url gives a pool")
    }

    fn beat(worker_id: &str, driven_files: &str, scheduler: bool) -> Beat {
        Beat {
            worker_id: worker_id.to_owned(),
            started_at: 1,
            now: 2,
            queues: "[]".to_owned(),
            shard_assignments: "[]".to_owned(),
            max_concurrency: 1,
            in_flight_count: 0,
            host: "h".to_owned(),
            version: None,
            build_id: String::new(),
            deployment_name: None,
            labels: "{}".to_owned(),
            max_concurrent_sessions: 0,
            in_use_sessions: 0,
            owner: "h".to_owned(),
            pid: 1,
            driven_files: driven_files.to_owned(),
            scheduler,
            handlers: None,
            every_queue: false,
            task_stats: None,
        }
    }

    /// Each process of a fleet opens the shared control database. Two
    /// opens can both find the column missing, and then only one add
    /// succeeds. The open that loses the race must still start. A row of
    /// the older table reads as a row with no driven file.
    #[tokio::test]
    async fn a_column_add_after_a_stale_check_still_opens_the_registry() {
        let dir = tempfile::tempdir().unwrap();
        let pool = control(dir.path());
        let mut conn = pool.get().await.expect("a connection");
        conn.batch_execute(OLDER_SCHEMA_SQL)
            .await
            .expect("the older table");
        assert!(!has_driven_files(&mut conn).await.unwrap());
        add_missing_driven_files(&mut conn)
            .await
            .expect("the first add");
        // The second open checked before the first add, so it adds again.
        add_missing_driven_files(&mut conn)
            .await
            .expect("an add that finds the column in place succeeds");
        drop(conn);

        let registry = WorkerRegistry::open(pool).await.expect("the registry");
        let older = registry.row("older").await.unwrap().expect("the row");
        assert_eq!(older.driven_files, "[]");
        let files = r#"[{"file":"tenant:acme"}]"#;
        let stored = registry
            .beat(&beat("new", files, true))
            .await
            .unwrap()
            .expect("the row");
        assert_eq!(stored.driven_files, files);
        registry.stop("new", 3).await.unwrap();
        let stopped = registry.row("new").await.unwrap().expect("the row");
        assert_eq!(stopped.driven_files, "[]");
    }

    /// A process with the scheduler off writes `0`, so shard health counts
    /// it as no scheduler. The `scheduler` add has the same race as the
    /// `driven_files` add, and the open that loses it must still start. A
    /// row of the older build keeps the default, so it still reports a
    /// scheduler.
    #[tokio::test]
    async fn the_scheduler_column_add_tolerates_a_racing_open() {
        let dir = tempfile::tempdir().unwrap();
        let pool = control(dir.path());
        let mut conn = pool.get().await.expect("a connection");
        conn.batch_execute(OLDER_SCHEMA_SQL)
            .await
            .expect("the older table");
        assert!(!has_scheduler_column(&mut conn).await.unwrap());
        add_missing_scheduler_column(&mut conn)
            .await
            .expect("the first add");
        add_missing_scheduler_column(&mut conn)
            .await
            .expect("an add that finds the column in place succeeds");
        assert!(has_scheduler_column(&mut conn).await.unwrap());
        drop(conn);

        let registry = WorkerRegistry::open(pool).await.expect("the registry");
        let older = registry.row("older").await.unwrap().expect("the row");
        assert!(older.fires_schedules(), "an older row keeps the default");
        let off = registry
            .beat(&beat("off", "[]", false))
            .await
            .unwrap()
            .expect("the row");
        assert!(!off.fires_schedules());
        let on = registry
            .beat(&beat("off", "[]", true))
            .await
            .unwrap()
            .expect("the row");
        assert!(on.fires_schedules(), "a beat writes the switch each time");
    }

    /// A beat writes the handler types of the process. A row of an older
    /// build reads as a row with no handler set, and the add of the column
    /// tolerates a racing open.
    #[tokio::test]
    async fn the_handlers_column_add_tolerates_a_racing_open() {
        let dir = tempfile::tempdir().unwrap();
        let pool = control(dir.path());
        let mut conn = pool.get().await.expect("a connection");
        conn.batch_execute(OLDER_SCHEMA_SQL)
            .await
            .expect("the older table");
        assert!(!has_handlers_column(&mut conn).await.unwrap());
        add_missing_handlers_column(&mut conn)
            .await
            .expect("the first add");
        add_missing_handlers_column(&mut conn)
            .await
            .expect("an add that finds the column in place succeeds");
        drop(conn);

        let registry = WorkerRegistry::open(pool).await.expect("the registry");
        let older = registry.row("older").await.unwrap().expect("the row");
        assert_eq!(older.handlers, None);
        let handlers = r#"{"activities":["a"],"workflows":["w"]}"#;
        let stored = registry
            .beat(&Beat {
                handlers: Some(handlers.to_owned()),
                ..beat("new", "[]", true)
            })
            .await
            .unwrap()
            .expect("the row");
        assert_eq!(stored.handlers.as_deref(), Some(handlers));
    }

    /// A beat writes the queue rule and the task statistics of the process.
    /// A row of an older build serves only its listed queues and has no
    /// statistics. Each add of a later column tolerates a racing open.
    #[tokio::test]
    async fn the_later_columns_add_tolerates_a_racing_open() {
        let dir = tempfile::tempdir().unwrap();
        let pool = control(dir.path());
        let mut conn = pool.get().await.expect("a connection");
        conn.batch_execute(OLDER_SCHEMA_SQL)
            .await
            .expect("the older table");
        for (column, ddl) in ADDED_COLUMNS {
            assert!(!has_column(&mut conn, column).await.unwrap(), "{column}");
            add_missing_column(&mut conn, column, ddl)
                .await
                .expect("the first add");
            add_missing_column(&mut conn, column, ddl)
                .await
                .expect("an add that finds the column in place succeeds");
            assert!(has_column(&mut conn, column).await.unwrap(), "{column}");
        }
        drop(conn);

        let registry = WorkerRegistry::open(pool).await.expect("the registry");
        let older = registry.row("older").await.unwrap().expect("the row");
        assert!(!older.serves_every_queue());
        assert_eq!(older.published_stats(), None);
        let published = PublishedStats {
            cohort: "c".to_owned(),
            stats: autumn_harvest::worker_outlier::WorkerTaskStats {
                tasks: 4,
                failures: 1,
                p99_latency_ms: Some(30),
            },
        };
        let stored = registry
            .beat(&Beat {
                every_queue: true,
                task_stats: Some(serde_json::to_string(&published).unwrap()),
                ..beat("new", "[]", true)
            })
            .await
            .unwrap()
            .expect("the row");
        assert!(stored.serves_every_queue());
        assert_eq!(stored.published_stats(), Some(published));
        let narrowed = registry
            .beat(&beat("new", "[]", true))
            .await
            .unwrap()
            .expect("the row");
        assert!(!narrowed.serves_every_queue(), "each beat writes the rule");
        assert_eq!(narrowed.published_stats(), None);
    }
}
