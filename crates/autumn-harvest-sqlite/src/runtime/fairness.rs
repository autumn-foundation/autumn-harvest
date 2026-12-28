//! The fairness weight overrides of the operator. See
//! [`fairness`](crate::fairness) for the rules.

use autumn_harvest::queue_fairness::FairnessWeight;

use crate::error::SqliteResult;

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Set the weight of `fairness_key` in `queue_name`, as the Postgres
    /// `fairness_keys::set_fairness_weight` does. The call writes nothing
    /// to the history.
    ///
    /// # Errors
    ///
    /// - [`InvalidPause`](crate::SqliteError::InvalidPause) for a queue
    ///   name, a key or a weight that Postgres refuses.
    /// - [`FairnessCapReached`](crate::SqliteError::FairnessCapReached) for
    ///   a new key on a queue at the Postgres cap of overrides.
    /// - A persistence error if the write fails.
    pub fn set_fairness_weight(
        &mut self,
        queue_name: &str,
        fairness_key: &str,
        weight: f64,
        actor: &str,
    ) -> SqliteResult<FairnessWeight> {
        let now = (self.now_fn)();
        crate::fairness::set(&mut self.conn, queue_name, fairness_key, weight, actor, now)
    }

    /// Remove the override of `fairness_key` in `queue_name`, as the
    /// Postgres `fairness_keys::clear_fairness_weight` does. Returns `true`
    /// when an override went.
    ///
    /// # Errors
    ///
    /// - [`InvalidPause`](crate::SqliteError::InvalidPause) for a queue
    ///   name or a key that Postgres refuses.
    /// - A persistence error if the delete fails.
    pub fn clear_fairness_weight(
        &mut self,
        queue_name: &str,
        fairness_key: &str,
    ) -> SqliteResult<bool> {
        crate::fairness::clear(&self.conn, queue_name, fairness_key)
    }

    /// Set the priority of the task `task_id`, as the Postgres
    /// `PATCH /tasks/{id}` does. A `PENDING` or a `RUNNING` task changes. A
    /// running task keeps its claim, and its next attempt claims with the
    /// new value. A task that the market holds takes the new value at its
    /// next publish.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the write fails.
    pub fn set_task_priority(
        &mut self,
        task_id: &str,
        priority: autumn_harvest::types::Priority,
    ) -> SqliteResult<crate::fairness::TaskPriorityWrite> {
        crate::fairness::set_task_priority(&self.conn, task_id, priority)
    }
}
