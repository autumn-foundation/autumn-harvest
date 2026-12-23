//! The worker registry on the control database.
//!
//! Each process of an app writes one row of `harvest_fleet_workers`. The
//! row has the columns of the Postgres `harvest_workers` table, so the
//! `/workers` routes answer with the Postgres types. Three columns are new:
//!
//! - `owner` names the slot owner of the host, or the host name.
//! - `pid` is the id of the process on its host.
//! - `beat` grows by one with each heartbeat.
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
/// The table has 19 columns. It keeps the Diesel width rule, although no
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
    beat                    BIGINT  NOT NULL DEFAULT 0
);";

/// Write the row of a process. A new row starts `Active`. A heartbeat of a
/// stored row keeps its status and its drain deadline.
const BEAT_SQL: &str = "INSERT INTO harvest_fleet_workers \
     (worker_id, started_at, last_heartbeat_at, queues, shard_assignments, max_concurrency, \
      in_flight_count, host, version, build_id, deployment_name, labels, \
      max_concurrent_sessions, in_use_sessions, owner, pid, beat) \
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1) \
     ON CONFLICT (worker_id) DO UPDATE SET \
      last_heartbeat_at = excluded.last_heartbeat_at, \
      queues = excluded.queues, \
      shard_assignments = excluded.shard_assignments, \
      max_concurrency = excluded.max_concurrency, \
      in_flight_count = excluded.in_flight_count, \
      labels = excluded.labels, \
      in_use_sessions = excluded.in_use_sessions, \
      beat = harvest_fleet_workers.beat + 1";

/// The columns that a route reads. `pid` is for an operator who reads the
/// table, so no route reads it. The shard health report reads `owner`.
const COLUMNS: &str = "worker_id, started_at, last_heartbeat_at, queues, shard_assignments, \
     max_concurrency, in_flight_count, host, version, status, drain_deadline_at, build_id, \
     deployment_name, labels, max_concurrent_sessions, in_use_sessions, owner, beat";

/// Mark a row `Draining` with a deadline. A `Stopped` row stays.
const DRAIN_SQL: &str = "UPDATE harvest_fleet_workers \
     SET status = 'Draining', drain_deadline_at = ? \
     WHERE worker_id = ? AND status <> 'Stopped'";

/// Change the deadline of a `Draining` row.
const DEADLINE_SQL: &str = "UPDATE harvest_fleet_workers SET drain_deadline_at = ? \
     WHERE worker_id = ? AND status = 'Draining'";

/// Mark a row `Stopped`. It drives no file and runs no task from now on.
const STOP_SQL: &str = "UPDATE harvest_fleet_workers \
     SET status = 'Stopped', shard_assignments = '[]', in_flight_count = 0, \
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
        drop(conn);
        Ok(Self { pool })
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
