//! The write fence of a Harvest file.
//!
//! A fleet host serves a Harvest file only while it owns the slot of the
//! file at the epoch that the file opened under. The fleet fences the open
//! and the replica. It does not fence each commit. This module closes that
//! gap with a `SQLite` commit hook.
//!
//! [`SqliteRuntime::open_fenced`](crate::SqliteRuntime::open_fenced) installs
//! the hook before the first write, so the schema step, the migration and
//! the open reclaim pass through it too. The hook asks the fence inside each
//! `COMMIT`. A closed fence turns the `COMMIT` into a `ROLLBACK`, so a
//! decision transaction leaves no partial effect. The runtime then answers
//! [`SqliteError::Fenced`].
//!
//! A refusal is final. The hook remembers it and refuses each later commit,
//! even when the fence opens again. So a fenced runtime never retries at a
//! stale epoch. Only a new open drives the file again.
//!
//! The hook runs inside the `SQLite` call of the commit. So
//! [`WriteFence::admits`] must read memory only. It must not block, and it
//! must not send SQL.

use std::sync::Arc;

use rusqlite::Connection;

use crate::commit_sync::Refusal;
use crate::error::{SqliteError, SqliteResult};

/// Decides whether a commit to a Harvest file may land now.
///
/// ```rust,ignore
/// struct Lease(std::sync::atomic::AtomicBool);
///
/// impl WriteFence for Lease {
///     fn admits(&self) -> bool {
///         self.0.load(std::sync::atomic::Ordering::Acquire)
///     }
/// }
///
/// let rt = SqliteRuntime::open_fenced(&path, Arc::new(Lease(true.into())))?;
/// ```
pub trait WriteFence: Send + Sync {
    /// Whether a commit may land now. It reads memory only.
    fn admits(&self) -> bool;

    /// The ownership epoch of this open, or `None` with no ownership.
    ///
    /// A fenced open records the epoch in the file. It refuses a file that
    /// records a newer epoch. See [`fleet_epoch`](crate::fleet_epoch).
    fn epoch(&self) -> Option<u64> {
        None
    }
}

/// The fence that a runtime holds after a fenced open.
#[derive(Clone)]
pub(crate) struct FenceState {
    /// Set by the hook at its first refusal. It never clears.
    refused: Arc<Refusal>,
    /// The epoch of the open.
    epoch: Option<u64>,
}

impl FenceState {
    /// Whether the hook has refused a commit.
    pub(crate) fn refused(&self) -> bool {
        self.refused.refuses()
    }

    /// What closes the connection to each later commit.
    pub(crate) fn refusal(&self) -> Arc<Refusal> {
        Arc::clone(&self.refused)
    }

    /// The epoch of the open, or `None` with no ownership.
    pub(crate) const fn epoch(&self) -> Option<u64> {
        self.epoch
    }
}

/// Install the commit hook of `fence` on `conn`.
///
/// Call it before the first write of the connection. The hook refuses a
/// commit while the fence is closed, and each commit after its first
/// refusal.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when
/// `SQLite` refuses the hook.
pub(crate) fn install(
    conn: &mut Connection,
    fence: Arc<dyn WriteFence>,
) -> SqliteResult<FenceState> {
    let refused = Arc::new(Refusal::default());
    let state = FenceState {
        refused: Arc::clone(&refused),
        epoch: fence.epoch(),
    };
    // `true` turns the `COMMIT` into a `ROLLBACK`.
    conn.commit_hook(Some(move || {
        if !refused.refuses() && fence.admits() {
            return false;
        }
        refused.close();
        true
    }))?;
    Ok(state)
}

/// Install a commit hook with no fence on `conn`, and return what it asks.
///
/// The hook refuses each commit after a failed sync. See
/// [`commit_sync`](crate::commit_sync).
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when
/// `SQLite` refuses the hook.
pub(crate) fn install_refusal(conn: &mut Connection) -> SqliteResult<Arc<Refusal>> {
    let refused = Arc::new(Refusal::default());
    let asked = Arc::clone(&refused);
    conn.commit_hook(Some(move || asked.refuses()))?;
    Ok(refused)
}

/// Whether `error` is a commit that the hook refused.
pub(crate) const fn is_refusal(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(failure, _)
            if failure.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_COMMITHOOK
    )
}

/// The error of a refused commit.
pub(crate) fn refused() -> SqliteError {
    SqliteError::Fenced {
        detail: "another host may own the slot of this file now, or a sync of the file failed; \
                 the commit rolled back"
            .to_owned(),
    }
}

/// The error of an open whose file records a newer epoch.
pub(crate) fn newer_epoch(stamped: u64, epoch: u64) -> SqliteError {
    SqliteError::Fenced {
        detail: format!(
            "the file records fleet epoch {stamped}, above the epoch {epoch} of this open; \
             a newer owner serves it"
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};

    /// How a source file fences the writer connections that it opens.
    enum Writer {
        /// It installs the commit hook of this module.
        Fenced,
        /// It opens no fleet shard file. The text gives the reason.
        Allowed(&'static str),
    }

    /// Each source file that opens a writer connection, and its fence.
    fn census() -> BTreeMap<&'static str, Writer> {
        BTreeMap::from([
            ("runtime/open.rs", Writer::Fenced),
            (
                "auth.rs",
                Writer::Allowed("the auth store opens the control Harvest file"),
            ),
            (
                "overlay_log.rs",
                Writer::Allowed("the overlay log opens a file of the app, never a shard file"),
            ),
            (
                "agent_policy_log.rs",
                Writer::Allowed("the refine policy log opens a file of the app"),
            ),
            (
                "agent_store.rs",
                Writer::Allowed("the agent stores open a file of the app"),
            ),
            (
                "stored_dag.rs",
                Writer::Allowed("the stored DAG store opens a file of the app"),
            ),
            (
                "swarm_board.rs",
                Writer::Allowed("the swarm board opens a file of the app"),
            ),
            (
                "completion_trigger.rs",
                Writer::Allowed(
                    "the fleet trigger table opens the control database, never a shard file",
                ),
            ),
            (
                "run_defaults.rs",
                Writer::Allowed(
                    "the fleet override store opens the control database, never a shard file",
                ),
            ),
            (
                "runtime/admission/fleet_gates.rs",
                Writer::Allowed(
                    "the fleet gate store opens the control database, never a shard file",
                ),
            ),
        ])
    }

    /// Each production `.rs` file under `dir`, recursively. A file whose
    /// name ends in `tests.rs` is a test module.
    fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("read the source directory") {
            let path = entry.expect("a directory entry").path();
            if path.is_dir() {
                sources(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "rs")
                && !path.to_string_lossy().ends_with("tests.rs")
            {
                out.push(path);
            }
        }
    }

    /// The text of a source file before its test module.
    fn production_text(path: &Path) -> String {
        let text = std::fs::read_to_string(path).expect("read a source file");
        text.split("#[cfg(test)]")
            .next()
            .unwrap_or_default()
            .to_owned()
    }

    /// Each production writer connection is in the census. A fenced entry
    /// installs the commit hook. A new writer that skips the fence fails
    /// here, until it installs the hook or states why it needs none.
    #[test]
    fn every_writer_connection_installs_the_fence() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        sources(&root, &mut files);
        let mut writers = Vec::new();
        for file in &files {
            let text = production_text(file);
            if text.contains("Connection::open(") || text.contains("Connection::open_in_memory(") {
                let relative = file.strip_prefix(&root).expect("under src");
                writers.push(relative.to_string_lossy().replace('\\', "/"));
            }
        }
        writers.sort();
        let census = census();
        let listed: Vec<String> = census.keys().map(|key| (*key).to_owned()).collect();
        assert_eq!(writers, listed, "the census lists each writer connection");
        for (file, writer) in &census {
            match writer {
                Writer::Fenced => assert!(
                    production_text(&root.join(file)).contains("crate::fence::install("),
                    "{file} must install the write fence"
                ),
                Writer::Allowed(reason) => assert!(!reason.is_empty(), "{file} states a reason"),
            }
        }
    }
}
