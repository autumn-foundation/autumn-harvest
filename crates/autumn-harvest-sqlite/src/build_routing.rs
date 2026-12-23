//! The build routing state of one Harvest file: policies, ramps and compat
//! pairs.
//!
//! The rules follow the Postgres `build_routing` module:
//!
//! - One row of `harvest_build_policies` holds the base build of one queue,
//!   and an optional ramp to a target build. A fresh start on the queue
//!   gets the build that [`BuildPolicy::resolve_assigned_build`] picks. The
//!   run stores it as `assigned_build_id`.
//! - A child, a successor, a retry and a reset keep the build of their
//!   source. A fork at event 0 and a rerun take the build of a fresh start.
//! - One row of `harvest_build_compat` says that a worker of `build_id` may
//!   run the runs of `compatible_with`.
//! - A worker runs a pinned run only when its build equals the pin, or when
//!   a compat pair names both. A worker with no build runs no pinned run.
//! - Each request id that a later write replaced or cleared is retired in
//!   `harvest_ramp_retired_ids`. A late keyed retry of that request is then
//!   refused, as on Postgres. This backend has no ramp guard, so a retired
//!   id is the only mark of an aborted generation.
//! - Each file keeps its own rows, as each Postgres shard does. The
//!   management API writes each file.
//!
//! No call writes to `harvest_events`.

use autumn_harvest::ExecutionId;
use autumn_harvest::build_routing::{
    BuildCompatEntry, BuildPolicy, BuildReachability, aborted_generation_error,
    no_base_policy_error, ramp_caller_target_id, ramp_generation_id, superseded_policy_error,
    validate_ramp_percent,
};
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use uuid::Uuid;

use crate::error::{SqliteError, SqliteResult};

/// The columns of one policy row, in [`policy_of`] order.
const POLICY_COLUMNS: &str = "id, queue_name, build_id, deployment_name, created_at, \
     updated_at, target_build_id, ramp_percent, ramp_id, ramp_caller_id";

/// The columns of one compat row, in [`compat_of`] order.
const COMPAT_COLUMNS: &str = "id, build_id, compatible_with, declared_at";

/// The SQL test that the worker build `?{worker}` may run a run pinned to
/// the build `{required}`. It is the Postgres claim rule.
macro_rules! eligible_build_sql {
    ($worker:literal, $required:literal) => {
        concat!(
            "(",
            $required,
            " IS NULL OR (",
            $worker,
            " <> '' AND (",
            $required,
            " = ",
            $worker,
            " OR EXISTS (SELECT 1 FROM harvest_build_compat bc WHERE bc.build_id = ",
            $worker,
            " AND bc.compatible_with = ",
            $required,
            "))))"
        )
    };
}
pub(crate) use eligible_build_sql;

/// A stored policy row and its two ramp ids.
struct PolicyRow {
    policy: BuildPolicy,
    /// The stored generation id of the ramp.
    ramp_id: Option<Uuid>,
    /// The request id that set the ramp.
    ramp_caller_id: Option<Uuid>,
}

impl PolicyRow {
    /// The two ids that a replace retires.
    const fn ids(&self) -> [Option<Uuid>; 2] {
        [self.ramp_id, self.ramp_caller_id]
    }
}

/// A uuid column.
fn uuid_of(text: &str, column: &'static str) -> SqliteResult<Uuid> {
    text.parse().map_err(|_| SqliteError::corrupt(column))
}

/// An epoch-microsecond column.
fn time_of(micros: i64, column: &'static str) -> SqliteResult<Timestamp> {
    Timestamp::from_microsecond(micros).map_err(|_| SqliteError::corrupt(column))
}

/// The raw columns of one policy row.
type RawPolicy = (
    String,
    String,
    String,
    Option<String>,
    i64,
    i64,
    Option<String>,
    Option<i32>,
    Option<String>,
    Option<String>,
);

fn raw_policy(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawPolicy> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
        row.get(9)?,
    ))
}

/// Parse one policy row.
fn policy_of(raw: RawPolicy) -> SqliteResult<PolicyRow> {
    let (
        id,
        queue_name,
        build_id,
        deployment_name,
        created,
        updated,
        target,
        percent,
        ramp,
        caller,
    ) = raw;
    Ok(PolicyRow {
        policy: BuildPolicy {
            id: uuid_of(&id, "harvest_build_policies.id")?,
            queue_name,
            build_id,
            deployment_name,
            created_at: time_of(created, "harvest_build_policies.created_at")?,
            updated_at: time_of(updated, "harvest_build_policies.updated_at")?,
            target_build_id: target,
            ramp_percent: percent,
        },
        ramp_id: ramp
            .map(|id| uuid_of(&id, "harvest_build_policies.ramp_id"))
            .transpose()?,
        ramp_caller_id: caller
            .map(|id| uuid_of(&id, "harvest_build_policies.ramp_caller_id"))
            .transpose()?,
    })
}

/// The stored row of `queue_name`.
fn policy_row(conn: &Connection, queue_name: &str) -> SqliteResult<Option<PolicyRow>> {
    let raw = conn
        .prepare_cached(&format!(
            "SELECT {POLICY_COLUMNS} FROM harvest_build_policies WHERE queue_name = ?1"
        ))?
        .query_row([queue_name], raw_policy)
        .optional()?;
    raw.map(policy_of).transpose()
}

/// The policy of `queue_name`, as the Postgres `get_build_policy` reads it.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt row.
pub fn get_policy(conn: &Connection, queue_name: &str) -> SqliteResult<Option<BuildPolicy>> {
    Ok(policy_row(conn, queue_name)?.map(|row| row.policy))
}

/// Each policy, by queue, as the Postgres `list_build_policies` reads them.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt row.
pub fn list_policies(conn: &Connection) -> SqliteResult<Vec<BuildPolicy>> {
    let mut statement = conn.prepare_cached(&format!(
        "SELECT {POLICY_COLUMNS} FROM harvest_build_policies ORDER BY queue_name"
    ))?;
    let rows = statement
        .query_map([], raw_policy)?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|raw| policy_of(raw).map(|row| row.policy))
        .collect()
}

/// The build that a fresh start of `exec` on `queue_name` gets. `None` when
/// the queue has no policy.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt row.
pub fn assigned_build(
    conn: &Connection,
    queue_name: &str,
    exec: ExecutionId,
) -> SqliteResult<Option<String>> {
    Ok(get_policy(conn, queue_name)?.map(|policy| policy.resolve_assigned_build(exec)))
}

/// Whether a worker of `worker_build` may run a run pinned to `required`,
/// under the compat pairs of this file.
///
/// # Errors
///
/// Returns a persistence error.
pub fn eligible(
    conn: &Connection,
    worker_build: &str,
    required: Option<&str>,
) -> SqliteResult<bool> {
    let Some(required) = required else {
        return Ok(true);
    };
    if worker_build.is_empty() {
        return Ok(false);
    }
    if worker_build == required {
        return Ok(true);
    }
    Ok(conn
        .prepare_cached(
            "SELECT 1 FROM harvest_build_compat WHERE build_id = ?1 AND compatible_with = ?2",
        )?
        .query_row(params![worker_build, required], |_| Ok(()))
        .optional()?
        .is_some())
}

/// Each worker build that may run a run pinned to `required`: the pin
/// itself and each build that a compat pair names for it.
///
/// # Errors
///
/// Returns a persistence error.
pub fn allowed_builds(conn: &Connection, required: &str) -> SqliteResult<Vec<String>> {
    let mut statement = conn.prepare_cached(
        "SELECT build_id FROM harvest_build_compat WHERE compatible_with = ?1 ORDER BY build_id",
    )?;
    let mut builds = vec![required.to_owned()];
    for build in statement.query_map([required], |row| row.get::<_, String>(0))? {
        builds.push(build?);
    }
    Ok(builds)
}

/// The worker builds that may run the run `exec`: see [`allowed_builds`].
/// `None` for a run that any build runs.
///
/// # Errors
///
/// Returns a persistence error.
pub fn allowed_builds_of_run(
    conn: &Connection,
    exec: ExecutionId,
) -> SqliteResult<Option<Vec<String>>> {
    let build: Option<String> = conn
        .prepare_cached("SELECT assigned_build_id FROM harvest_executions WHERE exec_id = ?1")?
        .query_row([exec.to_string()], |row| row.get(0))
        .optional()?
        .flatten();
    build.map(|build| allowed_builds(conn, &build)).transpose()
}

/// Whether a write retired the keyed ramp of `queue_name` to
/// `target_build_id` with the request id `ramp_id`. The Postgres check
/// before a keyed ramp fan-out reads the same ids. A queue with no policy
/// holds no ramp.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt row.
pub fn ramp_retired(
    conn: &Connection,
    queue_name: &str,
    target_build_id: &str,
    ramp_id: Uuid,
) -> SqliteResult<bool> {
    let Some(row) = policy_row(conn, queue_name)? else {
        return Ok(false);
    };
    let derived = ramp_generation_id(ramp_id, queue_name, &row.policy.build_id, target_build_id);
    let caller_target = ramp_caller_target_id(ramp_id, queue_name, target_build_id);
    retired(conn, queue_name, &[derived, ramp_id, caller_target])
}

/// Whether a write retired one of `ids` of `queue_name`.
fn retired(conn: &Connection, queue_name: &str, ids: &[Uuid]) -> SqliteResult<bool> {
    let mut statement = conn.prepare_cached(
        "SELECT 1 FROM harvest_ramp_retired_ids WHERE queue_name = ?1 AND ramp_id = ?2",
    )?;
    for id in ids {
        if statement
            .query_row(params![queue_name, id.to_string()], |_| Ok(()))
            .optional()?
            .is_some()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Retire each id of `old` that `new` does not keep, as the Postgres
/// `retire_replaced_ramp_id` does.
fn retire_replaced(
    conn: &Connection,
    queue_name: &str,
    old: [Option<Uuid>; 2],
    new: [Option<Uuid>; 2],
) -> SqliteResult<()> {
    let mut statement = conn.prepare_cached(
        "INSERT INTO harvest_ramp_retired_ids (ramp_id, queue_name) VALUES (?1, ?2) \
         ON CONFLICT (queue_name, ramp_id) DO NOTHING",
    )?;
    for (old, new) in old.into_iter().zip(new) {
        let Some(old) = old else {
            continue;
        };
        if new == Some(old) {
            continue;
        }
        statement.execute(params![old.to_string(), queue_name])?;
    }
    Ok(())
}

/// The ids of the stored ramp of `queue_name`.
fn current_ids(conn: &Connection, queue_name: &str) -> SqliteResult<[Option<Uuid>; 2]> {
    Ok(policy_row(conn, queue_name)?.map_or([None, None], |row| row.ids()))
}

/// A config refusal of the Postgres rules as a conflict.
fn conflict(error: &autumn_harvest::HarvestError) -> SqliteError {
    match error {
        autumn_harvest::HarvestError::Config(message) => {
            SqliteError::BuildRoutingConflict(message.clone())
        }
        other => SqliteError::BuildRoutingConflict(other.to_string()),
    }
}

/// Open the write transaction of one routing write.
fn begin(conn: &mut Connection) -> SqliteResult<Transaction<'_>> {
    Ok(conn.transaction_with_behavior(TransactionBehavior::Immediate)?)
}

/// Set the base build of `queue_name` with the request id `ramp_id`, as the
/// Postgres `set_build_policy_with_ramp_id` does.
///
/// A retained ramp gets the generation id of `ramp_id`, the new base and
/// its target. A row that already holds this write stays as it is. A later
/// write can retire a request. A late retry of it is a no-op when the row
/// holds its build and deployment, and a conflict otherwise.
///
/// # Errors
///
/// - [`SqliteError::BuildRoutingConflict`] for a superseded request.
/// - A persistence error if the write fails.
pub fn set_policy(
    conn: &mut Connection,
    queue_name: &str,
    build_id: &str,
    deployment_name: Option<&str>,
    ramp_id: Uuid,
    now: Timestamp,
) -> SqliteResult<BuildPolicy> {
    let tx = begin(conn)?;
    let stored = policy_row(&tx, queue_name)?;
    if retired(&tx, queue_name, &[ramp_id])? {
        return match stored {
            Some(row)
                if row.policy.build_id == build_id
                    && row.policy.deployment_name.as_deref() == deployment_name =>
            {
                Ok(row.policy)
            }
            _ => Err(conflict(&superseded_policy_error(queue_name))),
        };
    }
    let now = now.as_microsecond();
    let old = stored.as_ref().map_or([None, None], PolicyRow::ids);
    match &stored {
        None => {
            tx.prepare_cached(
                "INSERT INTO harvest_build_policies \
                 (id, queue_name, build_id, deployment_name, created_at, updated_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?5)",
            )?
            .execute(params![
                Uuid::new_v4().to_string(),
                queue_name,
                build_id,
                deployment_name,
                now
            ])?;
        }
        Some(row) => {
            let policy = &row.policy;
            // The generation id and the caller id of a retained ramp.
            let kept = policy.target_build_id.as_deref().map(|target| {
                [
                    ramp_generation_id(ramp_id, queue_name, build_id, target),
                    ramp_caller_target_id(ramp_id, queue_name, target),
                ]
            });
            let aborted = match &kept {
                Some(ids) => retired(&tx, queue_name, ids)?,
                None => false,
            };
            let changed = kept.is_none()
                || row.ramp_id != kept.map(|[derived, _]| derived)
                || policy.build_id != build_id
                || policy.deployment_name.as_deref() != deployment_name;
            if changed {
                let (target, percent, ids) = match kept {
                    Some([derived, _]) if !aborted => (
                        policy.target_build_id.clone(),
                        policy.ramp_percent,
                        [Some(derived), Some(ramp_id)],
                    ),
                    _ => (None, None, [None, None]),
                };
                tx.prepare_cached(
                    "UPDATE harvest_build_policies SET build_id = ?2, deployment_name = ?3, \
                     target_build_id = ?4, ramp_percent = ?5, ramp_id = ?6, \
                     ramp_caller_id = ?7, updated_at = ?8 WHERE queue_name = ?1",
                )?
                .execute(params![
                    queue_name,
                    build_id,
                    deployment_name,
                    target,
                    percent,
                    ids[0].map(|id| id.to_string()),
                    ids[1].map(|id| id.to_string()),
                    now
                ])?;
            }
        }
    }
    let new = current_ids(&tx, queue_name)?;
    retire_replaced(&tx, queue_name, old, new)?;
    let policy = policy_row(&tx, queue_name)?
        .ok_or_else(|| SqliteError::corrupt("harvest_build_policies"))?
        .policy;
    tx.commit()?;
    Ok(policy)
}

/// Set the ramp of `queue_name` to `percent` of new starts on
/// `target_build_id`, with the request id `ramp_id`, as the Postgres
/// `set_build_ramp_with_id` does.
///
/// # Errors
///
/// - [`SqliteError::InvalidPause`] for a percent outside `0..=100`.
/// - [`SqliteError::BuildRoutingConflict`] when the queue has no base
///   policy, or when a write retired this generation.
/// - A persistence error if the write fails.
pub fn set_ramp(
    conn: &mut Connection,
    queue_name: &str,
    target_build_id: &str,
    percent: i32,
    ramp_id: Uuid,
    now: Timestamp,
) -> SqliteResult<BuildPolicy> {
    validate_ramp_percent(percent).map_err(|error| SqliteError::InvalidPause(error.to_string()))?;
    let tx = begin(conn)?;
    let Some(row) = policy_row(&tx, queue_name)? else {
        return Err(conflict(&no_base_policy_error(queue_name)));
    };
    let derived = ramp_generation_id(ramp_id, queue_name, &row.policy.build_id, target_build_id);
    let caller_target = ramp_caller_target_id(ramp_id, queue_name, target_build_id);
    // As on Postgres, a retired generation is refused even when the row
    // holds it, and an unchanged row is a no-op.
    if retired(&tx, queue_name, &[derived, caller_target, ramp_id])? {
        return Err(conflict(&aborted_generation_error(
            queue_name,
            target_build_id,
        )));
    }
    let changed = row.ramp_id != Some(derived)
        || row.policy.target_build_id.as_deref() != Some(target_build_id)
        || row.policy.ramp_percent != Some(percent);
    if !changed {
        return Ok(row.policy);
    }
    tx.prepare_cached(
        "UPDATE harvest_build_policies SET target_build_id = ?2, ramp_percent = ?3, \
         ramp_id = ?4, ramp_caller_id = ?5, updated_at = ?6 WHERE queue_name = ?1",
    )?
    .execute(params![
        queue_name,
        target_build_id,
        percent,
        derived.to_string(),
        ramp_id.to_string(),
        now.as_microsecond()
    ])?;
    retire_replaced(&tx, queue_name, row.ids(), [Some(derived), Some(ramp_id)])?;
    let policy = policy_row(&tx, queue_name)?
        .ok_or_else(|| SqliteError::corrupt("harvest_build_policies"))?
        .policy;
    tx.commit()?;
    Ok(policy)
}

/// Clear the ramp of `queue_name`, as the Postgres `clear_build_ramp` does.
/// The base build stays. `None` when the queue has no policy.
///
/// # Errors
///
/// Returns a persistence error if the write fails.
pub fn clear_ramp(
    conn: &mut Connection,
    queue_name: &str,
    now: Timestamp,
) -> SqliteResult<Option<BuildPolicy>> {
    let tx = begin(conn)?;
    let Some(row) = policy_row(&tx, queue_name)? else {
        return Ok(None);
    };
    tx.prepare_cached(
        "UPDATE harvest_build_policies SET target_build_id = NULL, ramp_percent = NULL, \
         ramp_id = NULL, ramp_caller_id = NULL, updated_at = ?2 WHERE queue_name = ?1",
    )?
    .execute(params![queue_name, now.as_microsecond()])?;
    retire_replaced(&tx, queue_name, row.ids(), [None, None])?;
    let policy = policy_row(&tx, queue_name)?.map(|row| row.policy);
    tx.commit()?;
    Ok(policy)
}

/// One compat row.
fn compat_of(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, String, String, i64)> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
}

/// Parse one compat row.
fn into_compat(
    (id, build_id, compatible_with, declared_at): (String, String, String, i64),
) -> SqliteResult<BuildCompatEntry> {
    Ok(BuildCompatEntry {
        id: uuid_of(&id, "harvest_build_compat.id")?,
        build_id,
        compatible_with,
        declared_at: time_of(declared_at, "harvest_build_compat.declared_at")?,
    })
}

/// Declare that a worker of `build_id` may run the runs of
/// `compatible_with`, as the Postgres `declare_compat` does. A second
/// declaration keeps the first row.
///
/// # Errors
///
/// Returns a persistence error if the write fails.
pub fn declare_compat(
    conn: &Connection,
    build_id: &str,
    compatible_with: &str,
    now: Timestamp,
) -> SqliteResult<BuildCompatEntry> {
    let row = conn
        .prepare_cached(&format!(
            "INSERT INTO harvest_build_compat ({COMPAT_COLUMNS}) VALUES (?1, ?2, ?3, ?4) \
             ON CONFLICT (build_id, compatible_with) \
             DO UPDATE SET declared_at = harvest_build_compat.declared_at \
             RETURNING {COMPAT_COLUMNS}"
        ))?
        .query_row(
            params![
                Uuid::new_v4().to_string(),
                build_id,
                compatible_with,
                now.as_microsecond()
            ],
            compat_of,
        )?;
    into_compat(row)
}

/// Revoke a compat pair, as the Postgres `revoke_compat` does. Returns
/// `true` when a row went.
///
/// # Errors
///
/// Returns a persistence error if the delete fails.
pub fn revoke_compat(
    conn: &Connection,
    build_id: &str,
    compatible_with: &str,
) -> SqliteResult<bool> {
    let removed = conn
        .prepare_cached(
            "DELETE FROM harvest_build_compat WHERE build_id = ?1 AND compatible_with = ?2",
        )?
        .execute(params![build_id, compatible_with])?;
    Ok(removed > 0)
}

/// Each compat pair, by build and target, as the Postgres
/// `list_build_compat` reads them.
///
/// # Errors
///
/// Returns a persistence error, or a corrupt row.
pub fn list_compat(conn: &Connection) -> SqliteResult<Vec<BuildCompatEntry>> {
    let mut statement = conn.prepare_cached(&format!(
        "SELECT {COMPAT_COLUMNS} FROM harvest_build_compat ORDER BY build_id, compatible_with"
    ))?;
    let rows = statement
        .query_map([], compat_of)?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter().map(into_compat).collect()
}

/// The open runs and the pending tasks of each build of this file, as the
/// Postgres `all_build_reachability` counts them.
///
/// A task is pinned to the build of its run, so the task count reads the
/// build of the run. The worker counts are zero here. The worker registry
/// is not in this file, so the caller adds them.
///
/// The two reads run in one transaction, so they see one state of the
/// file.
///
/// # Errors
///
/// Returns a persistence error.
pub fn file_reachability(conn: &Connection) -> SqliteResult<Vec<BuildReachability>> {
    let tx = conn.unchecked_transaction()?;
    let mut counts: std::collections::BTreeMap<String, (i64, i64)> =
        std::collections::BTreeMap::new();
    {
        let mut open = tx.prepare_cached(
            "SELECT assigned_build_id, COUNT(*) FROM harvest_executions \
             WHERE assigned_build_id IS NOT NULL AND assigned_build_id <> '' \
             AND state NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'TERMINATED', 'TIMED_OUT', \
                               'CONTINUED_AS_NEW') \
             GROUP BY assigned_build_id",
        )?;
        for row in open.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get(1)?)))? {
            let (build, n) = row?;
            counts.entry(build).or_default().0 = n;
        }
        let mut pending = tx.prepare_cached(
            "SELECT e.assigned_build_id, COUNT(*) FROM harvest_tasks t \
             JOIN harvest_executions e ON e.exec_id = t.exec_id \
             WHERE t.state = 'PENDING' \
             AND e.assigned_build_id IS NOT NULL AND e.assigned_build_id <> '' \
             GROUP BY e.assigned_build_id",
        )?;
        for row in pending.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get(1)?)))? {
            let (build, n) = row?;
            counts.entry(build).or_default().1 = n;
        }
    }
    tx.commit()?;
    Ok(counts
        .into_iter()
        .map(|(build_id, (open, pending))| BuildReachability {
            build_id,
            open_executions: open,
            pending_tasks: pending,
            active_workers: 0,
            stale_workers: 0,
            safe_to_retire: open == 0 && pending == 0,
        })
        .collect())
}

impl crate::SqliteReader {
    /// Each build policy, by queue. A process that does not drive the file
    /// reads them here.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or a corrupt row.
    pub fn list_build_policies(&self) -> SqliteResult<Vec<BuildPolicy>> {
        list_policies(&self.conn)
    }

    /// Each compat pair. A process that does not drive the file reads them
    /// here.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or a corrupt row.
    pub fn list_build_compat(&self) -> SqliteResult<Vec<BuildCompatEntry>> {
        list_compat(&self.conn)
    }

    /// Whether a write retired a keyed ramp. See [`ramp_retired`].
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or a corrupt row.
    pub fn build_ramp_retired(
        &self,
        queue_name: &str,
        target_build_id: &str,
        ramp_id: Uuid,
    ) -> SqliteResult<bool> {
        ramp_retired(&self.conn, queue_name, target_build_id, ramp_id)
    }

    /// The open runs and the pending tasks of each build. See
    /// [`file_reachability`].
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn build_reachability(&self) -> SqliteResult<Vec<BuildReachability>> {
        file_reachability(&self.conn)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file() -> Connection {
        let conn = Connection::open_in_memory().expect("memory database");
        conn.execute_batch(crate::schema::SCHEMA).expect("schema");
        conn
    }

    fn at(secs: i64) -> Timestamp {
        Timestamp::from_second(secs).expect("time")
    }

    #[test]
    fn a_policy_sets_ramps_and_clears() {
        let mut conn = file();
        let policy = set_policy(&mut conn, "q", "v1", None, Uuid::new_v4(), at(10)).expect("set");
        assert_eq!(policy.build_id, "v1");
        assert_eq!(policy.created_at, at(10));
        let ramp = Uuid::new_v4();
        let ramped = set_ramp(&mut conn, "q", "v2", 30, ramp, at(20)).expect("ramp");
        assert_eq!(ramped.target_build_id.as_deref(), Some("v2"));
        assert_eq!(ramped.ramp_percent, Some(30));
        assert_eq!(ramped.updated_at, at(20));
        assert_eq!(ramped.created_at, at(10));
        let cleared = clear_ramp(&mut conn, "q", at(30))
            .expect("clear")
            .expect("a row");
        assert_eq!(cleared.target_build_id, None);
        assert_eq!(cleared.build_id, "v1");
        assert!(
            clear_ramp(&mut conn, "none", at(30))
                .expect("clear")
                .is_none()
        );
        // The cleared request cannot restore its ramp.
        let refused = set_ramp(&mut conn, "q", "v2", 30, ramp, at(40));
        assert!(
            matches!(refused, Err(SqliteError::BuildRoutingConflict(_))),
            "{refused:?}"
        );
        assert_eq!(list_policies(&conn).expect("list").len(), 1);
    }

    #[test]
    fn a_ramp_needs_a_base_and_a_valid_percent() {
        let mut conn = file();
        let refused = set_ramp(&mut conn, "q", "v2", 10, Uuid::new_v4(), at(1));
        assert!(
            matches!(&refused, Err(SqliteError::BuildRoutingConflict(message)) if message.contains("no base build policy")),
            "{refused:?}"
        );
        set_policy(&mut conn, "q", "v1", None, Uuid::new_v4(), at(1)).expect("set");
        let refused = set_ramp(&mut conn, "q", "v2", 101, Uuid::new_v4(), at(1));
        assert!(
            matches!(refused, Err(SqliteError::InvalidPause(_))),
            "{refused:?}"
        );
    }

    #[test]
    fn eligibility_follows_the_postgres_claim_rule() {
        let conn = file();
        assert!(eligible(&conn, "", None).expect("read"));
        assert!(!eligible(&conn, "", Some("v1")).expect("read"));
        assert!(eligible(&conn, "v1", Some("v1")).expect("read"));
        assert!(!eligible(&conn, "v2", Some("v1")).expect("read"));
        let entry = declare_compat(&conn, "v2", "v1", at(5)).expect("declare");
        let again = declare_compat(&conn, "v2", "v1", at(9)).expect("declare again");
        assert_eq!((again.id, again.declared_at), (entry.id, at(5)));
        assert!(eligible(&conn, "v2", Some("v1")).expect("read"));
        assert!(!eligible(&conn, "v1", Some("v2")).expect("read"));
        assert_eq!(
            allowed_builds(&conn, "v1").expect("read"),
            vec!["v1".to_owned(), "v2".to_owned()]
        );
        assert!(revoke_compat(&conn, "v2", "v1").expect("revoke"));
        assert!(!revoke_compat(&conn, "v2", "v1").expect("revoke again"));
        assert!(!eligible(&conn, "v2", Some("v1")).expect("read"));
        assert!(list_compat(&conn).expect("list").is_empty());
    }
}
