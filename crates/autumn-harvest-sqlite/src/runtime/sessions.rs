//! The worker identity and the session cap of a runtime.
//!
//! A session pins its member activities to one worker. On SQLite the worker
//! is the runtime that holds the writer lock. Each open draws a random worker
//! id, so a reopen breaks each open session of the earlier process. Set a
//! fixed id with [`SqliteRuntime::set_worker_id`] to keep sessions across a
//! restart of the same host.

use autumn_harvest::SessionId;

use super::SqliteRuntime;
use crate::error::SqliteResult;
use crate::session::{self, SessionRecord};

impl SqliteRuntime {
    /// The worker id that hosts the sessions of this runtime.
    #[must_use]
    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    /// Set the worker id that hosts the sessions of this runtime.
    ///
    /// The next claim of a task of a session with another host breaks that
    /// session. Use a stable id for a host that restarts and must keep its
    /// sessions.
    pub fn set_worker_id(&mut self, worker_id: impl Into<String>) {
        self.worker_id = worker_id.into();
    }

    /// Count each activity attempt whose body this runtime runs in
    /// `window`, as a Postgres worker counts each task that it runs.
    ///
    /// The worker registry publishes a snapshot of the window, and the
    /// status summary compares the peers of one cohort with it. An attempt
    /// that the driver records for a serving process counts on the serving
    /// process only. `None`, the default, counts nothing.
    pub fn set_task_outcomes(
        &mut self,
        window: Option<std::sync::Arc<autumn_harvest::worker_outlier::TaskOutcomeWindow>>,
    ) {
        self.task_outcomes = window;
    }

    /// The most sessions that this worker hosts at one time.
    #[must_use]
    pub const fn max_concurrent_sessions(&self) -> u32 {
        self.max_sessions
    }

    /// Set the most sessions that this worker hosts at one time.
    ///
    /// The default has no cap. `0` turns sessions off: each acquire waits
    /// until its acquisition timeout. A full cap defers an acquire until a
    /// session of this worker ends.
    pub const fn set_max_concurrent_sessions(&mut self, max: u32) {
        self.max_sessions = max;
    }

    /// Read the record of a session. `None` when no acquire granted it.
    ///
    /// # Errors
    ///
    /// Returns an error if the read fails or the row is corrupt.
    pub fn session(&self, id: SessionId) -> SqliteResult<Option<SessionRecord>> {
        session::read(&self.conn, id)
    }
}
