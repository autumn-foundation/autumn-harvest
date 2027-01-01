//! The fairness weight overrides of the operator.
//!
//! The rules follow the Postgres `fairness_keys` module:
//!
//! - One row holds the weight of one key of one queue. A key with no row
//!   has the default weight.
//! - A new key fails when its queue already holds
//!   [`MAX_FAIRNESS_OVERRIDES_PER_QUEUE`] rows. A change of a stored key
//!   always succeeds. The count and the insert run in one transaction. The
//!   file has one writer, so two inserts cannot pass the cap together.
//! - Each file keeps its own weights, as each Postgres shard does. The
//!   management API writes each file.
//!
//! Neither call writes to `harvest_events`.

use autumn_harvest::queue_fairness::{
    FairnessWeight, MAX_FAIRNESS_OVERRIDES_PER_QUEUE, cap_reached_message, validate_fairness_key,
    validate_fairness_weight,
};
use autumn_harvest::queue_pause::validate_queue_name;
use autumn_harvest::{HarvestError, HarvestResult};
use jiff::Timestamp;
use rusqlite::{Connection, OptionalExtension, params};

use crate::error::{SqliteError, SqliteResult};

/// The columns of one override, in [`weight_of`] order.
const COLUMNS: &str = "queue_name, fairness_key, weight, updated_by, updated_at";

/// The refusal of the Postgres validators, as [`SqliteError::InvalidPause`].
fn checked<T>(validated: HarvestResult<T>) -> SqliteResult<T> {
    validated.map_err(|error| match error {
        HarvestError::Config(message) => SqliteError::InvalidPause(message),
        other => SqliteError::InvalidPause(other.to_string()),
    })
}

/// The override of one row.
fn weight_of(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, String, f64, String, i64)> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
    ))
}

/// The stored row as the Postgres type.
fn into_weight(
    (queue_name, fairness_key, weight, updated_by, updated_at): (String, String, f64, String, i64),
) -> SqliteResult<FairnessWeight> {
    Ok(FairnessWeight {
        queue_name,
        fairness_key,
        weight,
        updated_by,
        updated_at: Timestamp::from_microsecond(updated_at)
            .map_err(|_| SqliteError::corrupt("updated_at"))?,
    })
}

/// Set the weight of `fairness_key` in `queue_name` at `now`, as the
/// Postgres `fairness_keys::set_fairness_weight` does.
///
/// # Errors
///
/// - [`SqliteError::InvalidPause`] for a queue name, a key or a weight
///   that Postgres refuses.
/// - [`SqliteError::FairnessCapReached`] for a new key on a queue at the
///   cap.
/// - A persistence error if the write fails.
pub fn set(
    conn: &mut Connection,
    queue_name: &str,
    fairness_key: &str,
    weight: f64,
    actor: &str,
    now: Timestamp,
) -> SqliteResult<FairnessWeight> {
    checked(validate_queue_name(queue_name))?;
    checked(validate_fairness_key(fairness_key))?;
    let weight = checked(validate_fairness_weight(weight))?;
    let tx = conn.transaction()?;
    let stored: bool = tx
        .query_row(
            "SELECT 1 FROM harvest_fairness_weights WHERE queue_name = ?1 AND fairness_key = ?2",
            params![queue_name, fairness_key],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if !stored {
        let count: i64 = tx.query_row(
            "SELECT count(*) FROM harvest_fairness_weights WHERE queue_name = ?1",
            [queue_name],
            |row| row.get(0),
        )?;
        if usize::try_from(count).unwrap_or(usize::MAX) >= MAX_FAIRNESS_OVERRIDES_PER_QUEUE {
            return Err(SqliteError::FairnessCapReached(cap_reached_message(
                queue_name,
            )));
        }
    }
    let row = tx.query_row(
        &format!(
            "INSERT INTO harvest_fairness_weights ({COLUMNS}) VALUES (?1, ?2, ?3, ?4, ?5) \
             ON CONFLICT (queue_name, fairness_key) DO UPDATE \
             SET weight = excluded.weight, updated_by = excluded.updated_by, \
                 updated_at = excluded.updated_at \
             RETURNING {COLUMNS}"
        ),
        params![
            queue_name,
            fairness_key,
            weight,
            actor,
            now.as_microsecond()
        ],
        weight_of,
    )?;
    tx.commit()?;
    into_weight(row)
}

/// Remove the override of `fairness_key` in `queue_name`, as the Postgres
/// `fairness_keys::clear_fairness_weight` does. Returns `true` when a row
/// went.
///
/// # Errors
///
/// - [`SqliteError::InvalidPause`] for a queue name or a key that Postgres
///   refuses.
/// - A persistence error if the delete fails.
pub fn clear(conn: &Connection, queue_name: &str, fairness_key: &str) -> SqliteResult<bool> {
    checked(validate_queue_name(queue_name))?;
    checked(validate_fairness_key(fairness_key))?;
    let removed = conn.execute(
        "DELETE FROM harvest_fairness_weights WHERE queue_name = ?1 AND fairness_key = ?2",
        params![queue_name, fairness_key],
    )?;
    Ok(removed > 0)
}

/// Each override of `queue_name`, by key, as the Postgres
/// `fairness_keys::list_fairness_weights` reads.
///
/// # Errors
///
/// Returns a persistence error if the read fails.
pub fn list(conn: &Connection, queue_name: &str) -> SqliteResult<Vec<FairnessWeight>> {
    let mut statement = conn.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM harvest_fairness_weights WHERE queue_name = ?1 \
         ORDER BY fairness_key"
    ))?;
    let rows = statement.query_map([queue_name], weight_of)?;
    rows.map(|row| into_weight(row?)).collect()
}

/// The claim order of a task in the task market. It holds the priority,
/// the fairness key and the weight of that key in the file of the task.
///
/// The market lives on the control database, and each Harvest file keeps
/// its own weights, as each Postgres shard does. So the file resolves the
/// weight at the publish, and the market row carries it. A fair claim
/// charges the key with this weight.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ClaimOrder {
    /// The priority, as `Priority::as_i32` gives it. A higher value claims
    /// first.
    pub priority: i32,
    /// The fairness key. `None` is the default key.
    pub fairness_key: Option<String>,
    /// The weight of the key in the queue, in the file of the task.
    pub weight: f64,
}

impl Default for ClaimOrder {
    fn default() -> Self {
        Self {
            priority: 0,
            fairness_key: None,
            weight: autumn_harvest::queue_fairness::DEFAULT_FAIRNESS_WEIGHT,
        }
    }
}

/// The fairness key that the run `exec_id` resolves: its own key, else a
/// valid quota key, as the Postgres start picks it. `None` for no key and
/// for an unknown run.
///
/// # Errors
///
/// Returns a persistence error if the read fails.
pub fn run_fairness_key(conn: &Connection, exec_id: &str) -> SqliteResult<Option<String>> {
    let row: Option<(Option<String>, Option<String>)> = conn
        .prepare_cached(
            "SELECT fairness_key, quota_key FROM harvest_executions WHERE exec_id = ?1",
        )?
        .query_row([exec_id], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    Ok(row.and_then(|(key, quota)| {
        autumn_harvest::queue_fairness::fairness_key_for(key.as_deref(), quota.as_deref())
    }))
}

/// The weight of `fairness_key` in `queue_name`: its override, else the
/// default weight.
///
/// # Errors
///
/// Returns a persistence error if the read fails.
pub fn weight_of_key(
    conn: &Connection,
    queue_name: &str,
    fairness_key: Option<&str>,
) -> SqliteResult<f64> {
    let key = fairness_key.unwrap_or(autumn_harvest::queue_fairness::DEFAULT_FAIRNESS_KEY);
    let weight: Option<f64> = conn
        .prepare_cached(
            "SELECT weight FROM harvest_fairness_weights WHERE queue_name = ?1 AND fairness_key = ?2",
        )?
        .query_row(params![queue_name, key], |row| row.get(0))
        .optional()?;
    Ok(weight.unwrap_or(autumn_harvest::queue_fairness::DEFAULT_FAIRNESS_WEIGHT))
}

/// The claim order of the task `task_id` of the run `exec_id` on
/// `queue_name`. A task row that is gone reads the priority of its run.
///
/// # Errors
///
/// Returns a persistence error if a read fails.
pub fn task_claim_order(
    conn: &Connection,
    exec_id: &str,
    task_id: &str,
    queue_name: &str,
) -> SqliteResult<ClaimOrder> {
    let priority: Option<i32> = conn
        .prepare_cached("SELECT priority FROM harvest_tasks WHERE task_id = ?1")?
        .query_row([task_id], |row| row.get(0))
        .optional()?;
    let priority = match priority {
        Some(priority) => priority,
        None => run_priority(conn, exec_id)?,
    };
    let fairness_key = run_fairness_key(conn, exec_id)?;
    let weight = weight_of_key(conn, queue_name, fairness_key.as_deref())?;
    Ok(ClaimOrder {
        priority,
        fairness_key,
        weight,
    })
}

/// The claim order of a decision of the run `exec_id` on `queue_name`. A
/// decision has no task row, so it reads the priority of the run, as a
/// Postgres workflow task holds the start priority.
///
/// # Errors
///
/// Returns a persistence error if a read fails.
pub fn run_claim_order(
    conn: &Connection,
    exec_id: &str,
    queue_name: &str,
) -> SqliteResult<ClaimOrder> {
    let priority = run_priority(conn, exec_id)?;
    let fairness_key = run_fairness_key(conn, exec_id)?;
    let weight = weight_of_key(conn, queue_name, fairness_key.as_deref())?;
    Ok(ClaimOrder {
        priority,
        fairness_key,
        weight,
    })
}

/// The stored priority of the run `exec_id`. `0` for an unknown run.
fn run_priority(conn: &Connection, exec_id: &str) -> SqliteResult<i32> {
    Ok(conn
        .prepare_cached("SELECT priority FROM harvest_executions WHERE exec_id = ?1")?
        .query_row([exec_id], |row| row.get(0))
        .optional()?
        .unwrap_or(0))
}

/// What a priority write did to one task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TaskPriorityWrite {
    /// The task waits or runs, and now has the new priority. A running
    /// task keeps its claim. Its next attempt claims with the new value.
    Updated,
    /// The task exists in a terminal state. Nothing changed.
    Terminal,
    /// No task has the id.
    Missing,
}

/// Set the priority of the task `task_id`, as the Postgres
/// `queue::update_task_priority` does. Only a `PENDING` or a `RUNNING` task
/// changes.
///
/// # Errors
///
/// Returns a persistence error if the write fails.
pub fn set_task_priority(
    conn: &Connection,
    task_id: &str,
    priority: autumn_harvest::types::Priority,
) -> SqliteResult<TaskPriorityWrite> {
    let changed = conn
        .prepare_cached(
            "UPDATE harvest_tasks SET priority = ?2 \
             WHERE task_id = ?1 AND state IN ('PENDING', 'RUNNING')",
        )?
        .execute(params![task_id, priority.as_i32()])?;
    if changed > 0 {
        return Ok(TaskPriorityWrite::Updated);
    }
    let exists = conn
        .prepare_cached("SELECT 1 FROM harvest_tasks WHERE task_id = ?1")?
        .query_row([task_id], |_| Ok(()))
        .optional()?
        .is_some();
    Ok(if exists {
        TaskPriorityWrite::Terminal
    } else {
        TaskPriorityWrite::Missing
    })
}

impl crate::SqliteReader {
    /// Each override of `queue_name`, by key, as the Postgres
    /// `fairness_keys::list_fairness_weights` reads. A process that does
    /// not drive the file reads them here.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the read fails.
    pub fn list_fairness_weights(&self, queue_name: &str) -> SqliteResult<Vec<FairnessWeight>> {
        list(&self.conn, queue_name)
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
    fn a_weight_sets_changes_lists_and_clears() {
        let mut conn = file();
        let row = set(&mut conn, "q", "tenant-a", 4.0, "ops", at(10)).expect("set");
        assert_eq!(row.weight, 4.0);
        assert_eq!(row.updated_by, "ops");
        assert_eq!(row.updated_at, at(10));
        let row = set(&mut conn, "q", "tenant-a", 2.5, "dev", at(20)).expect("change");
        assert_eq!((row.weight, row.updated_by.as_str()), (2.5, "dev"));
        set(&mut conn, "other", "tenant-b", 1.0, "ops", at(30)).expect("other queue");
        let listed = list(&conn, "q").expect("list");
        assert_eq!(listed, vec![row]);
        assert!(clear(&conn, "q", "tenant-a").expect("clear"));
        assert!(!clear(&conn, "q", "tenant-a").expect("clear again"));
        assert_eq!(list(&conn, "q").expect("list"), Vec::new());
    }

    #[test]
    fn a_bad_name_key_or_weight_is_refused() {
        let mut conn = file();
        for (queue, key, weight) in [
            (" q", "k", 1.0),
            ("q", " k", 1.0),
            ("q", "k", 0.0),
            ("q", "k", f64::NAN),
            ("q", "k", 5000.0),
        ] {
            let refused = set(&mut conn, queue, key, weight, "ops", at(1));
            assert!(
                matches!(refused, Err(SqliteError::InvalidPause(_))),
                "{queue:?} {key:?} {weight}: {refused:?}"
            );
        }
    }

    #[test]
    fn a_new_key_at_the_cap_is_refused_and_a_stored_key_still_changes() {
        let mut conn = file();
        let tx = conn.transaction().expect("tx");
        for n in 0..MAX_FAIRNESS_OVERRIDES_PER_QUEUE {
            tx.execute(
                "INSERT INTO harvest_fairness_weights VALUES ('q', ?1, 1.0, 'ops', 0)",
                [format!("k{n}")],
            )
            .expect("seed");
        }
        tx.commit().expect("commit");
        let refused = set(&mut conn, "q", "new", 2.0, "ops", at(1));
        assert!(
            matches!(&refused, Err(SqliteError::FairnessCapReached(message)) if message.contains("clear one first")),
            "{refused:?}"
        );
        set(&mut conn, "q", "k0", 2.0, "ops", at(1)).expect("a stored key changes");
        set(&mut conn, "other", "new", 2.0, "ops", at(1)).expect("another queue");
    }
}

/// The fair claim state of one key of one queue, as the driver stores it.
#[derive(Debug, Clone, PartialEq)]
pub struct FairState {
    /// The queue of the claims.
    pub queue_name: String,
    /// The fairness key. The default key is the empty string.
    pub fairness_key: String,
    /// The pass and the last start of the key.
    pub pass: autumn_harvest::queue_fairness::FairPass,
}

/// Delete the fair claim state of each queue with no `PENDING` task. This is
/// the idle rule of `queue_fairness::FairClock::reset_if_idle`: with no
/// backlog, no key is behind another.
///
/// # Errors
///
/// Returns a persistence error if the write fails.
pub fn reset_idle_fair_state(conn: &Connection) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "DELETE FROM harvest_fairness_state WHERE NOT EXISTS \
             (SELECT 1 FROM harvest_tasks t WHERE t.state = 'PENDING' \
              AND t.queue = harvest_fairness_state.queue_name)",
        )?
        .execute([])?)
}

/// Each stored fair claim state of the file.
///
/// # Errors
///
/// Returns a persistence error if the read fails.
pub fn fair_state_rows(conn: &Connection) -> SqliteResult<Vec<FairState>> {
    let mut stmt = conn.prepare_cached(
        "SELECT queue_name, fairness_key, pass, last_start FROM harvest_fairness_state",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(FairState {
            queue_name: row.get(0)?,
            fairness_key: row.get(1)?,
            pass: autumn_harvest::queue_fairness::FairPass {
                pass: row.get(2)?,
                last_start: row.get(3)?,
            },
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// The stored fair claim state of `fairness_key` in `queue_name`, if any.
///
/// # Errors
///
/// Returns a persistence error if the read fails.
pub fn fair_state_of(
    conn: &Connection,
    queue_name: &str,
    fairness_key: &str,
) -> SqliteResult<Option<autumn_harvest::queue_fairness::FairPass>> {
    Ok(conn
        .prepare_cached(
            "SELECT pass, last_start FROM harvest_fairness_state \
             WHERE queue_name = ?1 AND fairness_key = ?2",
        )?
        .query_row(params![queue_name, fairness_key], |row| {
            Ok(autumn_harvest::queue_fairness::FairPass {
                pass: row.get(0)?,
                last_start: row.get(1)?,
            })
        })
        .optional()?)
}

/// Charge one claim of the run `exec_id` on `queue_name` to the fairness key
/// of the run, at the weight of that key, as
/// `queue_fairness::FairClock::charge` does.
///
/// A key with no row starts at the clock `V` of its queue, the largest
/// `last_start`. A key with a row starts at `max(pass, V)`. The new `pass`
/// is the start plus `1 / weight`. The claim transaction calls it, so a
/// claim that rolls back charges nothing.
///
/// # Errors
///
/// Returns a persistence error if a read or the write fails.
pub fn charge_claim(
    conn: &Connection,
    exec_id: &str,
    queue_name: &str,
    now_us: i64,
) -> SqliteResult<()> {
    let key = run_fairness_key(conn, exec_id)?;
    charge_key(conn, queue_name, key.as_deref(), now_us)
}

/// Charge one claim on `queue_name` to `fairness_key`, at the weight of
/// that key. `None` is the default key. See [`charge_claim`].
///
/// A driver calls it for the decision of a run, which a Postgres worker
/// claims as a workflow task on the queue of the run.
///
/// # Errors
///
/// Returns a persistence error if a read or the write fails.
pub fn charge_key(
    conn: &Connection,
    queue_name: &str,
    fairness_key: Option<&str>,
    now_us: i64,
) -> SqliteResult<()> {
    let weight = weight_of_key(conn, queue_name, fairness_key)?;
    let key = fairness_key.unwrap_or(autumn_harvest::queue_fairness::DEFAULT_FAIRNESS_KEY);
    conn.prepare_cached(
        "INSERT INTO harvest_fairness_state \
         (queue_name, fairness_key, pass, last_start, updated_at) \
         SELECT ?1, ?2, c.v + 1.0 / ?3, c.v, ?4 \
         FROM (SELECT COALESCE(MAX(last_start), 0.0) AS v FROM harvest_fairness_state \
               WHERE queue_name = ?1) c WHERE 1 = 1 \
         ON CONFLICT (queue_name, fairness_key) DO UPDATE \
         SET last_start = max(harvest_fairness_state.pass, excluded.last_start), \
             pass = max(harvest_fairness_state.pass, excluded.last_start) + 1.0 / ?3, \
             updated_at = excluded.updated_at",
    )?
    .execute(params![queue_name, key, weight, now_us])?;
    Ok(())
}
