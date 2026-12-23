//! The served queues of a runtime and its remote tasks.
//!
//! See [`remote_task`](crate::remote_task) for the flow.

use crate::error::SqliteResult;
use crate::remote_task::{RemoteKey, RemoteResult, RemoteRunning, RemoteTask};

use super::SqliteRuntime;

// The red step stubs each call. The green step builds them.
#[allow(
    clippy::missing_const_for_fn,
    clippy::unused_async,
    clippy::needless_pass_by_value
)]
impl SqliteRuntime {
    /// Set the queues whose tasks this runtime claims inline.
    ///
    /// `None`, the default, serves each queue. A list keeps the inline claim
    /// to its queues and to the session tasks.
    pub fn set_served_queues(&mut self, queues: Option<Vec<String>>) {
        let _ = queues;
    }

    /// Mark up to `limit` ready tasks of the other queues as remote, and
    /// return them.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn publish_remote_tasks(&mut self, limit: usize) -> SqliteResult<Vec<RemoteTask>> {
        let _ = limit;
        Ok(Vec::new())
    }

    /// The remote tasks that are `RUNNING`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn remote_running_tasks(&self) -> SqliteResult<Vec<RemoteRunning>> {
        Ok(Vec::new())
    }

    /// Finalize the result of a remote attempt. Returns `false` when the
    /// claim of the result is no longer current.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub async fn apply_remote_result(&mut self, result: &RemoteResult) -> SqliteResult<bool> {
        let _ = result;
        tokio::task::yield_now().await;
        Ok(false)
    }

    /// Put the remote task of `key` back to `PENDING` with one more reclaim.
    /// Returns `false` when the claim is no longer current.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn return_remote_task(&mut self, key: &RemoteKey) -> SqliteResult<bool> {
        let _ = key;
        Ok(false)
    }

    /// Fail the remote task of `key` as a poison pill, with a dead letter.
    /// Returns `false` when the claim is no longer current.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn quarantine_remote_task(&mut self, key: &RemoteKey, error: &str) -> SqliteResult<bool> {
        let _ = (key, error);
        Ok(false)
    }
}
