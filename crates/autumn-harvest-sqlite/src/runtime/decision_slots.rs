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
//! market sync adopts it. Until then each keyed run waits. So does each
//! inline cycle of a run with an open local activity.
//!
//! An inline cycle runs an open local activity itself. So an admission
//! whose body an inline cycle resolved goes, and the run holds no slot in
//! its next wait.
//!
//! A paused run holds its slot only while a decider holds its decision. A
//! paused Postgres run holds no claimed workflow task once its task in
//! flight completes. A resumed run with an admitted local activity passes
//! the gate again before its body runs. A Postgres task of a resumed run
//! passes the key gate of its claim again too.
//!
//! A run on a held queue follows the same rules. Its held verdict holds no
//! slot. The hold takes the slot from its admitted local activity, so the
//! body passes the gate again after the resume.
//!
//! Each run stores the limit of its type with its key, as a Postgres task
//! row stores its cap at the start. That stored limit is the base limit of
//! the run. A registration of the driver never replaces it. A remote
//! verdict can freeze a limit that differs from the registry of the
//! driver, for example in a rolling deployment.
//!
//! The `PATCH` of an override raises the stored limit of each open run of
//! the type, see `run_defaults::raise_live_concurrency_limits`. The
//! Postgres raise pass lifts the stored cap of each live task row in the
//! same way. A clear raises it to the code limit. No raise lowers a stored
//! limit. The gate also reads a higher override of the driver at once.
//! So a run that starts before the raise reaches it takes the new limit
//! too. Only a run of an older file with no stored limit reads the limit
//! of the registry of the driver.

use autumn_harvest::ExecutionId;
use rusqlite::{OptionalExtension, params};

use crate::error::SqliteResult;

use super::SqliteRuntime;

/// The count of the runs that hold a slot of the concurrency key of the
/// run `?1`, and the limit of that key. `?2` is a JSON array of the runs
/// that hold a slot while open. `?3` is a JSON array of the runs that hold
/// one while `RUNNING` on a queue with no hold. A run with no key matches
/// none.
///
/// A queue hold holds the decision cycles of its runs. So a held verdict
/// and an admitted body of a held queue hold no slot. A held Postgres
/// workflow task stays `PENDING` and holds none either.
///
/// The limit is the stored limit of the run, raised to the override `?5`.
/// The multi-argument `MAX` of `SQLite` is `NULL` when an argument is
/// `NULL`. So a run with no stored limit reads the registry limit `?4`.
const HELD_SLOTS_SQL: &str = concat!(
    "\
SELECT \
  (SELECT COUNT(*) FROM harvest_executions \
    WHERE ((exec_id IN (SELECT value FROM json_each(?2)) AND state IN ('RUNNING', 'PAUSED')) \
        OR (exec_id IN (SELECT value FROM json_each(?3)) AND state = 'RUNNING' AND NOT ",
    crate::dispatch_pause::held_run_sql!("harvest_executions"),
    ")) \
      AND concurrency_key = run.concurrency_key), \
  COALESCE(MAX(run.concurrency_limit, COALESCE(?5, run.concurrency_limit)), ?4) \
FROM harvest_executions AS run WHERE run.exec_id = ?1"
);

/// The concurrency limit of the run `?1`, as [`HELD_SLOTS_SQL`] reads it.
/// `?2` is the registry limit and `?3` is the override. A run with no key
/// reads no row.
const SLOT_LIMIT_SQL: &str = "\
SELECT COALESCE(MAX(concurrency_limit, COALESCE(?3, concurrency_limit)), ?2) \
FROM harvest_executions \
WHERE exec_id = ?1 AND concurrency_key IS NOT NULL";

impl SqliteRuntime {
    /// True when the concurrency key of `exec` has no free slot for a
    /// workflow task now.
    ///
    /// The other runs with a published decision or an admitted local
    /// activity hold the slots, see [`slot_holders`]. Each type with the
    /// key counts, as a Postgres claim counts each workflow task with the
    /// key. The limit is the stored limit of `exec`, raised to an operator
    /// override, see the module docs. A run that holds a slot keeps it. A
    /// runtime with no held slot sends no query.
    ///
    /// A free slot goes back to the admitted local activity of `exec` that
    /// a pause took the slot from, but only while `exec` is `RUNNING`. Only
    /// that case reads the state of `exec`.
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
        &mut self,
        exec: ExecutionId,
        workflow_name: &str,
    ) -> SqliteResult<bool> {
        if self.remote_decisions.adopting {
            return Ok(self.slot_limit(exec, workflow_name)?.is_some());
        }
        let Some(holders) = self.remote_decisions.slot_holders(exec) else {
            return Ok(false);
        };
        let taken = !holders.is_empty() && self.held_slots_full(exec, workflow_name, &holders)?;
        // A paused run holds no slot. A claim of its decision during the
        // pause passes this gate, but its admitted body must not get the
        // slot back. Only a check of a `RUNNING` run gives it back.
        if !taken
            && self.remote_decisions.admission_lacks_slot(exec)
            && crate::store::execution_state(&self.conn, exec)? == "RUNNING"
        {
            self.remote_decisions.regain_admitted_slot(exec);
        }
        Ok(taken)
    }

    /// True when `holders` fill the concurrency key of `exec`.
    fn held_slots_full(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
        holders: &super::remote_decisions::SlotHolders,
    ) -> SqliteResult<bool> {
        let in_flight = serde_json::to_string(&holders.in_flight)?;
        let running = serde_json::to_string(&holders.running)?;
        let held = self
            .conn
            .prepare_cached(HELD_SLOTS_SQL)?
            .query_row(
                params![
                    exec.to_string(),
                    in_flight,
                    running,
                    self.registry_limit(workflow_name),
                    self.override_limit(workflow_name)
                ],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?)),
            )
            .optional()?;
        Ok(matches!(held, Some((held, Some(limit))) if held >= limit))
    }

    /// The concurrency limit of `exec`, as
    /// [`workflow_slot_taken`](Self::workflow_slot_taken) reads it. `None`
    /// when the run has no concurrency key.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub(super) fn slot_limit(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
    ) -> SqliteResult<Option<i64>> {
        let limits = (
            self.registry_limit(workflow_name),
            self.override_limit(workflow_name),
        );
        let found = self
            .conn
            .prepare_cached(SLOT_LIMIT_SQL)?
            .query_row(params![exec.to_string(), limits.0, limits.1], |row| {
                row.get::<_, Option<i64>>(0)
            })
            .optional()?;
        Ok(found.flatten())
    }

    /// The concurrency limit of `workflow_name` in the registry of the
    /// driver, with its override. Only a run with no stored limit reads it.
    fn registry_limit(&self, workflow_name: &str) -> Option<u32> {
        self.workflow_policies
            .get(workflow_name)
            .and_then(|policy| policy.admission().concurrency)
            .map(|policy| policy.limit)
    }

    /// The limit of the operator override of `workflow_name`, when it
    /// applies.
    ///
    /// The rule of `RunDefaultFields::apply_concurrency` holds. A
    /// latest-wins policy of the registry takes no override. Neither does
    /// a registered type with no concurrency policy. A type that the driver
    /// does not register takes the override, because its runs stored a
    /// limit of the decider.
    fn override_limit(&self, workflow_name: &str) -> Option<u32> {
        let limit = self
            .workflow_policies
            .run_defaults()
            .get(workflow_name)?
            .concurrency_limit?;
        self.workflow_policies
            .get(workflow_name)
            .map_or(Some(limit), |policy| {
                policy
                    .admission()
                    .concurrency
                    .filter(|policy| !policy.on_conflict.is_cancel_running())
                    .map(|_| limit)
            })
    }
}
