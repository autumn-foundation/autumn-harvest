//! The concurrency slots of the workflow tasks of a file.
//!
//! A Postgres claim of a workflow task counts the claimed workflow tasks of
//! its concurrency key. It takes the task only while that count is under
//! the limit of its type. An inline drive of this backend runs one
//! workflow task at a time, so the limit holds. A remote decision runs on
//! another process, at the same time as other decisions and inline cycles.
//!
//! So the driver of the file gives each run with a published decision a
//! slot of its key. An admitted local activity keeps the slot, because the
//! next decision of the run runs its body. The slot goes when the verdict
//! settles with no admitted body, when the driver cuts the claim, and when
//! the run closes. A returned claim keeps the slot, because the same
//! decision goes back to the market. A run whose key is full publishes no
//! decision and runs no inline cycle. It tries again on the next pass.

use autumn_harvest::ExecutionId;
use rusqlite::params;

use crate::error::SqliteResult;

use super::SqliteRuntime;

/// The count of the open runs of `?2` that hold a slot of the concurrency
/// key of the run `?1`. `?2` is a JSON array of run ids. A run with no key
/// matches none.
const HELD_SLOTS_SQL: &str = "\
SELECT COUNT(*) FROM harvest_executions \
 WHERE exec_id IN (SELECT value FROM json_each(?2)) \
   AND state IN ('RUNNING', 'PAUSED') \
   AND concurrency_key = (SELECT concurrency_key FROM harvest_executions WHERE exec_id = ?1)";

impl SqliteRuntime {
    /// True when the concurrency key of `exec` has no free slot for a
    /// workflow task now.
    ///
    /// The other runs with a published decision or an admitted local
    /// activity hold the slots. Each type with the key counts, as a
    /// Postgres claim counts each workflow task with the key. The limit is
    /// the one of the type of `exec`, with its override. A run that holds a
    /// slot keeps it. A runtime with no held slot sends no query.
    ///
    /// A driver that does not register the type of `exec` knows no limit,
    /// so it applies none.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub(super) fn workflow_slot_taken(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
    ) -> SqliteResult<bool> {
        let Some(holders) = self.remote_decisions.slot_holders(exec) else {
            return Ok(false);
        };
        if holders.is_empty() {
            return Ok(false);
        }
        let Some(limit) = self
            .workflow_policies
            .get(workflow_name)
            .and_then(|policy| policy.admission().concurrency)
            .map(|policy| policy.limit)
        else {
            return Ok(false);
        };
        let holders = serde_json::to_string(&holders)?;
        let held: i64 = self
            .conn
            .prepare_cached(HELD_SLOTS_SQL)?
            .query_row(params![exec.to_string(), holders], |row| row.get(0))?;
        Ok(held >= i64::from(limit))
    }
}
