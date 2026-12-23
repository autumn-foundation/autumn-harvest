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
