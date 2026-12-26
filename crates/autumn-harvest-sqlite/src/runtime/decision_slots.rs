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
//! the run closes. A run whose key is full publishes no decision and runs
//! no inline cycle. It tries again on the next pass.
//!
//! A Postgres task in `PENDING` holds no slot. So a published decision
//! gives back its slot once the market reports its row unclaimed. A
//! returned claim gives it back too. The claim of a keyed decision then
//! waits until the driver admits it. The driver admits a claim only while
//! the key has a free slot. At a full key, it drops the decision, and the
//! run publishes again on a later pass. So a decision that no decider can
//! claim blocks no other run of its key.
//!
//! A restarted driver knows no claim of its last open until the first
//! market sync adopts it. Until then each keyed run waits.
//!
//! A paused run holds its slot only while a decider holds its decision. A
//! paused Postgres run holds no claimed workflow task once its task in
//! flight completes. Each run stores the limit of its type with its key.
//! So a driver that does not register the type applies the limit too.

use autumn_harvest::ExecutionId;
use rusqlite::{OptionalExtension, params};

use crate::error::SqliteResult;

use super::SqliteRuntime;

/// The count of the runs that hold a slot of the concurrency key of the
/// run `?1`, and the limit of that key. `?2` is a JSON array of the runs
/// that hold a slot while open. `?3` is a JSON array of the runs that hold
/// one while `RUNNING`. `?4` is the limit of the registry of the driver.
/// The limit that the run stored applies without it. A run with no key
/// matches none.
const HELD_SLOTS_SQL: &str = "\
SELECT \
  (SELECT COUNT(*) FROM harvest_executions \
    WHERE ((exec_id IN (SELECT value FROM json_each(?2)) AND state IN ('RUNNING', 'PAUSED')) \
        OR (exec_id IN (SELECT value FROM json_each(?3)) AND state = 'RUNNING')) \
      AND concurrency_key = run.concurrency_key), \
  COALESCE(?4, run.concurrency_limit) \
FROM harvest_executions AS run WHERE run.exec_id = ?1";

/// The concurrency limit of the run `?1`. `?2` is the limit of the
/// registry of the driver. The limit that the run stored applies without
/// it. A run with no key reads no row.
const SLOT_LIMIT_SQL: &str = "\
SELECT COALESCE(?2, concurrency_limit) FROM harvest_executions \
WHERE exec_id = ?1 AND concurrency_key IS NOT NULL";

impl SqliteRuntime {
    /// True when the concurrency key of `exec` has no free slot for a
    /// workflow task now.
    ///
    /// The other runs with a published decision or an admitted local
    /// activity hold the slots, see [`slot_holders`]. Each type with the
    /// key counts, as a Postgres claim counts each workflow task with the
    /// key. The limit is the one of the type of `exec`, with its override.
    /// A run that holds a slot keeps it. A runtime with no held slot sends
    /// no query.
    ///
    /// A driver that does not register the type of `exec` reads the limit
    /// that the run stored with its key. A remote verdict froze that limit
    /// for a child of a type that only the decider registers.
    ///
    /// Before the first market sync of a restarted driver, each run with a
    /// key reads a full key, see
    /// [`expect_decision_adoption`](Self::expect_decision_adoption).
    ///
    /// [`slot_holders`]: super::remote_decisions::Decisions::slot_holders
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub(super) fn workflow_slot_taken(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
    ) -> SqliteResult<bool> {
        if self.remote_decisions.adopting {
            return Ok(self.slot_limit(exec, workflow_name)?.is_some());
        }
        let Some(holders) = self.remote_decisions.slot_holders(exec) else {
            return Ok(false);
        };
        if holders.is_empty() {
            return Ok(false);
        }
        let limit = self.registry_limit(workflow_name);
        let in_flight = serde_json::to_string(&holders.in_flight)?;
        let running = serde_json::to_string(&holders.running)?;
        let held = self
            .conn
            .prepare_cached(HELD_SLOTS_SQL)?
            .query_row(
                params![exec.to_string(), in_flight, running, limit],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?)),
            )
            .optional()?;
        Ok(matches!(held, Some((held, Some(limit))) if held >= limit))
    }

    /// The concurrency limit of `exec`, with its override. `None` when the
    /// run has no concurrency key.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub(super) fn slot_limit(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
    ) -> SqliteResult<Option<i64>> {
        let limit = self.registry_limit(workflow_name);
        let found = self
            .conn
            .prepare_cached(SLOT_LIMIT_SQL)?
            .query_row(params![exec.to_string(), limit], |row| {
                row.get::<_, Option<i64>>(0)
            })
            .optional()?;
        Ok(found.flatten())
    }

    /// The concurrency limit of `workflow_name` in the registry of the
    /// driver, with its override.
    fn registry_limit(&self, workflow_name: &str) -> Option<u32> {
        self.workflow_policies
            .get(workflow_name)
            .and_then(|policy| policy.admission().concurrency)
            .map(|policy| policy.limit)
    }
}
