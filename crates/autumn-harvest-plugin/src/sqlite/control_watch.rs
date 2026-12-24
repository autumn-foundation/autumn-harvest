//! The watcher of the control database: the wake-up across processes.
//!
//! Postgres wakes a worker with `LISTEN` and `NOTIFY`. Each SQLite process
//! runs one watcher on its control database instead:
//!
//! ```text
//! a post or a DONE write of any process ──► COMMIT
//!   ──► PRAGMA data_version changes on every other connection
//! watcher thread, each 25 ms: PRAGMA data_version on its own connection
//!   changed ──► each ControlWake fires:
//!     the inbox drain, the relay, each waiting front
//! ```
//!
//! - `data_version` changes only when another connection commits a change.
//!   A post that rolls back changes nothing, so it sends no wake. A post
//!   wakes the watcher after its commit, as the Postgres sender does.
//! - The commits of this process change it too, because the watcher has a
//!   connection of its own.
//! - A wake carries no row. The woken code reads its rows again, so a
//!   merged or a lost wake costs latency only. The tick stays the floor.
//! - An in-memory control database has no other process. It gets no
//!   watcher, and its readers wake on their tick.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use autumn_web::db::RuntimeConnection;
use diesel::sql_types::{BigInt, Text};
use diesel::{Connection as _, SqliteConnection};
use diesel_async::pooled_connection::deadpool::Pool;
use tokio::sync::watch;

/// How often the watcher reads `PRAGMA data_version`.
pub const WATCH_POLL: Duration = Duration::from_millis(25);

/// The change counter of the database, for this connection.
const DATA_VERSION_SQL: &str = "PRAGMA data_version";

/// The file of the main database of a connection. It is empty for an
/// in-memory database.
const MAIN_FILE_SQL: &str = "SELECT file FROM pragma_database_list WHERE name = 'main'";

/// The watcher of one control database.
///
/// A thread reads `PRAGMA data_version` each [`WATCH_POLL`]. It stops when
/// the watcher drops.
#[derive(Debug)]
pub struct ControlWatch {
    changes: watch::Receiver<u64>,
    stop: Arc<AtomicBool>,
}

impl ControlWatch {
    /// Watch the control database at `path`, on a connection of its own.
    ///
    /// # Errors
    ///
    /// Returns a message when the connection or the thread cannot start.
    pub fn open(path: &Path) -> Result<Self, String> {
        let target = path
            .to_str()
            .ok_or_else(|| format!("the control database path {} is not UTF-8", path.display()))?;
        let mut conn = SqliteConnection::establish(target)
            .map_err(|error| format!("control watch: {error}"))?;
        let seen = data_version(&mut conn)?;
        let (sender, changes) = watch::channel(0);
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        std::thread::Builder::new()
            .name("harvest-control-watch".to_owned())
            .spawn(move || watch_loop(conn, seen, &sender, &flag))
            .map_err(|error| format!("control watch: {error}"))?;
        Ok(Self { changes, stop })
    }

    /// Watch the database of `pool`. `None` for an in-memory database.
    ///
    /// # Errors
    ///
    /// Returns a message when the read of the file or the watcher fails.
    pub(crate) async fn of_pool(pool: &Pool<RuntimeConnection>) -> Result<Option<Self>, String> {
        control_file(pool)
            .await?
            .map(|file| Self::open(&file))
            .transpose()
    }

    /// A wake that fires at each commit after this call.
    #[must_use]
    pub fn subscribe(&self) -> ControlWake {
        let mut changes = self.changes.clone();
        // A clone starts at the version that this receiver saw. Mark the
        // current value as seen, so an old change never fires.
        changes.borrow_and_update();
        ControlWake {
            changes: Some(changes),
        }
    }
}

impl Drop for ControlWatch {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// One subscriber of a [`ControlWatch`].
///
/// It sees each change after its subscription once, so a commit between
/// two waits is never lost. Changes that land before a wait merge into one.
#[derive(Debug, Clone)]
pub struct ControlWake {
    changes: Option<watch::Receiver<u64>>,
}

impl ControlWake {
    /// A wake that never fires: the caller then waits for its tick.
    pub(crate) const fn never() -> Self {
        Self { changes: None }
    }

    /// Wait for the next commit of another connection. With no watcher, or
    /// after the watcher stopped, the wait never ends.
    pub async fn changed(&mut self) {
        if !self.next().await {
            std::future::pending::<()>().await;
        }
    }

    /// Wait for the next commit of another connection. Returns `false` at
    /// once with no watcher, and when the watcher stops.
    pub(crate) async fn next(&mut self) -> bool {
        let Some(changes) = &mut self.changes else {
            return false;
        };
        if changes.changed().await.is_ok() {
            return true;
        }
        self.changes = None;
        false
    }
}

/// The file of the control database that `pool` opened, or `None` for an
/// in-memory database.
///
/// SQLite names the file after it decodes the URL of the pool. So each
/// spelling of one file gives one path: a percent escape, the `localhost`
/// authority, a query or a fragment. A caller that parses the URL again
/// can name another file.
///
/// # Errors
///
/// Returns a message when the pool gives no connection or the read fails.
pub async fn control_file(pool: &Pool<RuntimeConnection>) -> Result<Option<PathBuf>, String> {
    #[derive(diesel::QueryableByName)]
    struct Main {
        #[diesel(sql_type = Text)]
        file: String,
    }
    let mut conn = pool
        .get()
        .await
        .map_err(|error| format!("control database: no connection: {error}"))?;
    let rows: Vec<Main> =
        diesel_async::RunQueryDsl::load(diesel::sql_query(MAIN_FILE_SQL), &mut *conn)
            .await
            .map_err(|error| format!("control database: {error}"))?;
    drop(conn);
    Ok(rows
        .into_iter()
        .next()
        .filter(|main| !main.file.is_empty())
        .map(|main| PathBuf::from(main.file)))
}

/// The loop of the watcher thread. It reads the change counter each
/// [`WATCH_POLL`] and sends one change for each new value. A failed read
/// warns once and tries again at the next poll.
fn watch_loop(
    mut conn: SqliteConnection,
    mut seen: i64,
    sender: &watch::Sender<u64>,
    stop: &AtomicBool,
) {
    let mut failing = false;
    while !stop.load(Ordering::Relaxed) && !sender.is_closed() {
        std::thread::sleep(WATCH_POLL);
        match data_version(&mut conn) {
            Ok(version) => {
                failing = false;
                if version != seen {
                    seen = version;
                    sender.send_modify(|count| *count = count.wrapping_add(1));
                }
            }
            Err(error) => {
                if !failing {
                    tracing::warn!(%error, "the control watch cannot read the database");
                }
                failing = true;
            }
        }
    }
}

/// Read `PRAGMA data_version` on `conn`.
fn data_version(conn: &mut SqliteConnection) -> Result<i64, String> {
    #[derive(diesel::QueryableByName)]
    struct Version {
        #[diesel(sql_type = BigInt)]
        data_version: i64,
    }
    diesel::RunQueryDsl::get_result::<Version>(diesel::sql_query(DATA_VERSION_SQL), conn)
        .map(|row| row.data_version)
        .map_err(|error| format!("control watch: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A pool on the control database `url`.
    fn pool(url: &str) -> Pool<RuntimeConnection> {
        autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
            url: Some(url.to_owned()),
            ..autumn_web::config::DatabaseConfig::default()
        })
        .expect("a control pool")
        .expect("a url gives a pool")
    }

    /// The control file is the file that SQLite opens for the URL of the
    /// pool, in each spelling that the pool accepts. A percent escape, the
    /// `localhost` authority and a query name the same file.
    #[tokio::test]
    async fn the_control_file_is_the_file_of_the_pool_in_each_spelling() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("control.db");
        let shown = dir.path().display();
        for url in [
            format!("sqlite://{}", file.display()),
            format!("sqlite:{}", file.display()),
            format!("file:{}", file.display()),
            format!("file:{shown}/control%2Edb"),
            format!("file://localhost{shown}/control.db?mode=rwc"),
            format!("file://{shown}/control.db#part"),
        ] {
            let found = control_file(&pool(&url)).await.expect("a read");
            assert_eq!(found.as_deref(), Some(file.as_path()), "{url}");
        }
    }

    /// An in-memory control database has no file.
    #[tokio::test]
    async fn an_in_memory_control_database_has_no_control_file() {
        for url in ["sqlite::memory:", "file:gates?mode=memory&cache=shared"] {
            let found = control_file(&pool(url)).await.expect("a read");
            assert_eq!(found, None, "{url}");
        }
    }
}
