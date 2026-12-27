//! The single-writer lock (issue #1834).
//!
//! [`SqliteRuntime::open`](crate::SqliteRuntime::open) reclaims every `RUNNING`
//! task. Two writers on one file would therefore steal each other's work. This
//! module turns the documented one-writer rule into a checked one.
//!
//! The lock is an exclusive OS advisory lock (`flock` / `LockFileEx`) on a
//! sidecar file, `<database>.lock`. The design follows from three rules:
//!
//! - **The kernel releases the lock when its process exits.** A crash therefore
//!   never leaves a stale lock. A PID file would need a liveness check.
//! - **The lock is on a sidecar file, not on the database.** `SQLite` takes
//!   its own byte-range locks on the database file. On Windows a second lock
//!   there blocks `SQLite` I/O. A read-only inspector also keeps working,
//!   because it never touches the sidecar.
//! - **The sidecar path comes from the canonical database path.** A symlink or
//!   a relative path to the same file maps to the same lock. A hard link or a
//!   bind mount gives a second path, and so a second lock.
//!
//! The lock file stays on disk after the runtime drops. Deleting it while a
//! runtime runs lets a second process lock a new file, so do not delete it.
//!
//! A fleet host on a shared volume asks [`held_by_another_process`] before
//! it opens a file (issue #2948). The probe never waits. `flock` conflicts
//! inside one process too, so the module keeps the lock files of this
//! process in a map. The probe reads that map first, and a lock of this
//! process never counts as the lock of a sibling.
//!
//! On Unix the lock file takes the database file's read and write bits. `flock`
//! needs only an open file, so a user who can open the lock file can hold it.
//! Matching the database keeps that set to the users who can reach the data.
//!
//! An in-memory database has no file. Several URI forms still share one by
//! name, such as `cache=shared` or `vfs=memdb`. Its lock is therefore an owner
//! row inside the database itself. `SQLite` decides which connections reach
//! the same database, so no alias can split the lock. A private database starts
//! empty, so it never conflicts. The whole database dies with its process, so
//! a crash leaves no stale row.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};

/// How many times [`acquire`] tries the lock before it reports
/// [`SqliteError::DatabaseLocked`].
///
/// A dropped runtime can leave its lock held for a moment. A child process
/// that another thread forks holds a copy of the lock until it calls `exec`.
/// On Windows, the release after a process ends can also lag. A short retry
/// rides out those windows. A live holder still fails the open in about
/// 100 ms.
const LOCK_ATTEMPTS: u32 = 5;

/// The pause between two lock attempts.
const LOCK_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(25);

/// The table that holds the owner row of an in-memory database.
const MEMORY_LOCK_TABLE: &str = "harvest_memory_writer_lock";

/// The lock files that this process holds, by path, with a count.
///
/// A take and its entry change under one turn of this lock, and so does a
/// probe. So a probe never sees a lock of this process half taken. A count
/// covers a release that ends after the next take of the same file.
static HELD: LazyLock<Mutex<HashMap<PathBuf, usize>>> = LazyLock::new(Mutex::default);

fn held() -> MutexGuard<'static, HashMap<PathBuf, usize>> {
    HELD.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The counters of [`watch_lock_retries`], by lock path.
static RETRY_WATCHES: Mutex<Vec<(PathBuf, Arc<AtomicUsize>)>> = Mutex::new(Vec::new());

fn retry_watches() -> MutexGuard<'static, Vec<(PathBuf, Arc<AtomicUsize>)>> {
    RETRY_WATCHES.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A counter of the lock tries of this process that find the lock of the
/// database file at `path` held.
///
/// Each such try of an open either sleeps for the next try or fails the
/// open. A test reads the counter. So it proves that a read never waits in
/// the lock retry, on any machine load, with no clock. With no watch, a
/// held try only reads an empty list. The drop of the last clone of a
/// counter ends its watch at the next call.
///
/// # Errors
///
/// Returns [`SqliteError::Io`] when `path` does not exist.
#[doc(hidden)]
pub fn watch_lock_retries(path: &Path) -> SqliteResult<Arc<AtomicUsize>> {
    let lock = lock_path(&canonicalize(path)?);
    let counter = Arc::new(AtomicUsize::new(0));
    let mut watches = retry_watches();
    watches.retain(|(_, watched)| Arc::strong_count(watched) > 1);
    watches.push((lock, Arc::clone(&counter)));
    drop(watches);
    Ok(counter)
}

/// Count one held try of the lock file at `lock` on each of its watches.
fn count_retry(lock: &Path) {
    for (watched, counter) in retry_watches().iter() {
        if watched == lock {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// An OS lock on a sidecar file that this process holds. Its drop
/// releases the OS lock, then its entry in [`HELD`].
#[derive(Debug)]
pub struct HeldFile {
    file: Option<File>,
    path: PathBuf,
}

impl Drop for HeldFile {
    fn drop(&mut self) {
        // The OS lock goes first. A probe that runs in between sees the
        // entry, so it never names this process a sibling.
        drop(self.file.take());
        let mut held = held();
        if let Some(count) = held.get_mut(&self.path) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                held.remove(&self.path);
            }
        }
    }
}

/// An acquired single-writer lock.
#[derive(Debug)]
pub enum WriterLock {
    /// An OS lock on the sidecar file. Dropping the file releases it.
    // Held only for its drop, which releases the OS lock.
    #[allow(dead_code)]
    File(HeldFile),
    /// The owner row of an in-memory database, by its token.
    /// [`release`](Self::release) deletes it.
    Memory(String),
}

impl WriterLock {
    /// Release a lock that needs the connection. The runtime calls this when it
    /// drops. A file lock releases itself.
    pub fn release(&self, conn: &Connection) {
        if let Self::Memory(token) = self {
            let sql = format!("DELETE FROM {MEMORY_LOCK_TABLE} WHERE token = ?1");
            if let Err(err) = conn.execute(&sql, [token]) {
                tracing::warn!(error = %err, "could not release the in-memory writer lock");
            }
        }
    }
}

/// Take the single-writer lock for the database behind `conn`.
///
/// `requested` is the path the caller passed to `open`. It is the fallback when
/// `SQLite` reports no path, which happens for a non-UTF-8 path.
///
/// An in-memory or temporary database, which `SQLite` reports with an empty
/// path, takes the owner-row lock instead of a file lock.
///
/// # Errors
///
/// Returns [`SqliteError::DatabaseLocked`] when another runtime holds the lock.
/// Returns [`SqliteError::Io`] when the lock file cannot be opened or locked.
/// Returns [`SqliteError::Sqlite`] when the owner row cannot be written.
pub fn acquire(conn: &Connection, requested: &Path) -> SqliteResult<Option<WriterLock>> {
    let db_path = match conn.path() {
        Some("") => return acquire_memory(conn, requested),
        Some(reported) => Path::new(reported),
        None => requested,
    };
    lock_file(db_path).map(|file| Some(WriterLock::File(file)))
}

/// The single-writer lock of a database file, held without a runtime.
///
/// A fleet host holds it while it replaces a stale Harvest file. No runtime
/// can then open the file, in this process or another one. Drop it before
/// the runtime opens the file.
#[derive(Debug)]
pub struct FileWriterLock {
    _file: HeldFile,
}

impl FileWriterLock {
    /// Take the lock of the database file at `path`. The file must exist.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::DatabaseLocked`] when a runtime holds the lock.
    /// Returns [`SqliteError::Io`] when the file is missing, or when the lock
    /// file cannot be opened or locked.
    pub fn acquire(path: &Path) -> SqliteResult<Self> {
        lock_file(path).map(|file| Self { _file: file })
    }
}

/// Whether another process holds the single-writer lock of the database
/// file at `path`.
///
/// The probe never waits. A fleet host calls it before it opens a file, so
/// a request never waits for the lock retry of an open. A lock of this
/// process is no sibling, so the answer is then `false`. A missing database
/// or lock file has no holder. The probe creates no file.
///
/// The probe takes a free lock for a moment, then lets it go. A sibling
/// that tries the lock in that moment retries, as its open does after a
/// drop.
///
/// # Errors
///
/// Returns [`SqliteError::Io`] when the lock file cannot be opened or
/// probed.
pub fn held_by_another_process(path: &Path) -> SqliteResult<bool> {
    let canonical = match std::fs::canonicalize(path) {
        Ok(canonical) => canonical,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(source) => {
            return Err(SqliteError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    let lock = lock_path(&canonical);
    let file = match OpenOptions::new().read(true).open(&lock) {
        Ok(file) => file,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(source) => return Err(SqliteError::Io { path: lock, source }),
    };
    // The map lock stays held through the try. No thread of this process
    // takes the lock between the check and the try.
    let held = held();
    if held.contains_key(&lock) {
        return Ok(false);
    }
    let probed = match file.try_lock() {
        Ok(()) => Ok(false),
        Err(std::fs::TryLockError::WouldBlock) => Ok(true),
        Err(std::fs::TryLockError::Error(source)) => Err(SqliteError::Io { path: lock, source }),
    };
    // The drop of the file releases a lock that the try took.
    drop(file);
    drop(held);
    probed
}

/// Take the OS lock on `<canonical db_path>.lock`.
fn lock_file(db_path: &Path) -> SqliteResult<HeldFile> {
    let canonical = canonicalize(db_path)?;
    let path = lock_path(&canonical);
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        // The lock file takes the database's read and write bits. The umask
        // still applies.
        let mode =
            std::fs::metadata(&canonical).map_or(0o600, |meta| meta.permissions().mode() & 0o666);
        options.mode(mode);
    }
    let file = options.open(&path).map_err(|source| SqliteError::Io {
        path: path.clone(),
        source,
    })?;
    let mut attempt = 1;
    loop {
        match try_lock_held(&file, &path) {
            Ok(true) => {
                return Ok(HeldFile {
                    file: Some(file),
                    path,
                });
            }
            Ok(false) if attempt < LOCK_ATTEMPTS => {
                count_retry(&path);
                attempt += 1;
                std::thread::sleep(LOCK_RETRY_DELAY);
            }
            Ok(false) => {
                count_retry(&path);
                return Err(SqliteError::DatabaseLocked { path });
            }
            Err(source) => return Err(SqliteError::Io { path, source }),
        }
    }
}

/// One try of the lock of `file` at `path`. A taken lock enters [`HELD`]
/// under the same turn of the map lock.
fn try_lock_held(file: &File, path: &Path) -> std::io::Result<bool> {
    let mut held = held();
    let taken = match file.try_lock() {
        Ok(()) => true,
        Err(std::fs::TryLockError::WouldBlock) => false,
        Err(std::fs::TryLockError::Error(source)) => return Err(source),
    };
    if taken {
        *held.entry(path.to_path_buf()).or_default() += 1;
    }
    drop(held);
    Ok(taken)
}

/// Take the owner row of an in-memory database. A second runtime that reaches
/// the same database finds the row and fails.
fn acquire_memory(conn: &Connection, requested: &Path) -> SqliteResult<Option<WriterLock>> {
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {MEMORY_LOCK_TABLE} \
         (id INTEGER PRIMARY KEY CHECK (id = 1), token TEXT NOT NULL);"
    ))?;
    let token = uuid::Uuid::new_v4().to_string();
    let inserted = conn.execute(
        &format!("INSERT OR IGNORE INTO {MEMORY_LOCK_TABLE} (id, token) VALUES (1, ?1)"),
        [&token],
    )?;
    if inserted == 0 {
        return Err(SqliteError::DatabaseLocked {
            path: requested.to_path_buf(),
        });
    }
    Ok(Some(WriterLock::Memory(token)))
}

fn canonicalize(db_path: &Path) -> SqliteResult<PathBuf> {
    std::fs::canonicalize(db_path).map_err(|source| SqliteError::Io {
        path: db_path.to_path_buf(),
        source,
    })
}

/// The sidecar lock path for a canonical database path: `<path>.lock`.
fn lock_path(canonical: &Path) -> PathBuf {
    let mut name = canonical.as_os_str().to_os_string();
    name.push(".lock");
    PathBuf::from(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A held file lock refuses a runtime on the same file.
    #[test]
    fn a_held_file_lock_refuses_a_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("acme.harvest.db");
        drop(crate::SqliteRuntime::open(&path).unwrap());
        let held = FileWriterLock::acquire(&path).unwrap();
        let refused = crate::SqliteRuntime::open(&path).err();
        assert!(
            matches!(refused, Some(SqliteError::DatabaseLocked { .. })),
            "{refused:?}"
        );
        drop(held);
        drop(crate::SqliteRuntime::open(&path).unwrap());
    }

    /// A watch counts each held try of an open. A free lock counts none,
    /// and a watch of another file counts none.
    #[test]
    fn a_watch_counts_each_held_try_of_an_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("acme.harvest.db");
        let other = dir.path().join("other.harvest.db");
        drop(crate::SqliteRuntime::open(&path).unwrap());
        drop(crate::SqliteRuntime::open(&other).unwrap());
        let retries = watch_lock_retries(&path).unwrap();
        let elsewhere = watch_lock_retries(&other).unwrap();
        drop(crate::SqliteRuntime::open(&path).unwrap());
        assert_eq!(retries.load(Ordering::Relaxed), 0);
        let held = FileWriterLock::acquire(&path).unwrap();
        assert!(crate::SqliteRuntime::open(&path).is_err());
        drop(held);
        assert_eq!(
            retries.load(Ordering::Relaxed),
            usize::try_from(LOCK_ATTEMPTS).unwrap()
        );
        assert_eq!(elsewhere.load(Ordering::Relaxed), 0);
    }

    /// A running runtime refuses a file lock.
    #[test]
    fn a_runtime_refuses_a_file_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("acme.harvest.db");
        let runtime = crate::SqliteRuntime::open(&path).unwrap();
        assert!(matches!(
            FileWriterLock::acquire(&path),
            Err(SqliteError::DatabaseLocked { .. })
        ));
        drop(runtime);
    }
}
