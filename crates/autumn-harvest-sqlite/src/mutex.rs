//! The durable workflow mutex (issue #2029, the Postgres feature of issue
//! #691).
//!
//! A run that acquires a key joins the FIFO queue of that key. It gets the
//! lock when the key is free and it is first in the queue. The grant mints a
//! new `lock_seq`, the fencing token, and removes the run from the queue.
//!
//! The single writer makes each step atomic. Postgres needs an advisory lock
//! per key and a lease for that. This backend needs neither. A holder that
//! crashes resumes on reopen and still holds its lock. A run that ends
//! releases every lock it holds, through [`release_all`].
//!
//! No step wakes a waiter. The fleet poll drives every run, so a waiter
//! tries again on the next pass. Postgres wakes the next waiter on a release.
//! It appends no event either, so the two histories match. A parked remote
//! decision reads [`can_grant`] to see that its wait can end.

use autumn_harvest::ExecutionId;
use rusqlite::{Connection, OptionalExtension, params};

use crate::error::SqliteResult;

/// Queue `exec` for `key`, then grant the lock if it is free and `exec` is
/// first in the queue. Returns the new `lock_seq` on a grant.
///
/// A repeat call keeps the place of `exec` in the queue.
pub fn acquire(conn: &Connection, exec: ExecutionId, key: &str) -> SqliteResult<Option<i64>> {
    let exec = exec.to_string();
    conn.prepare_cached(
        "INSERT OR IGNORE INTO harvest_mutex_waiters (lock_key, waiter_exec_id) VALUES (?1, ?2)",
    )?
    .execute(params![key, exec])?;
    let taken: Option<i64> = conn
        .prepare_cached("SELECT 1 FROM harvest_mutex_locks WHERE lock_key = ?1")?
        .query_row(params![key], |row| row.get(0))
        .optional()?;
    if taken.is_some() {
        return Ok(None);
    }
    let head: Option<String> = conn
        .prepare_cached(
            "SELECT waiter_exec_id FROM harvest_mutex_waiters WHERE lock_key = ?1 \
             ORDER BY waiter_seq LIMIT 1",
        )?
        .query_row(params![key], |row| row.get(0))
        .optional()?;
    if head.as_deref() != Some(exec.as_str()) {
        return Ok(None);
    }
    let lock_seq: i64 = conn
        .prepare_cached(
            "INSERT INTO harvest_mutex_seq (id, last) VALUES (1, 1) \
         ON CONFLICT (id) DO UPDATE SET last = last + 1 RETURNING last",
        )?
        .query_row([], |row| row.get(0))?;
    conn.prepare_cached(
        "INSERT INTO harvest_mutex_locks (lock_key, holder_exec_id, lock_seq) VALUES (?1, ?2, ?3)",
    )?
    .execute(params![key, exec, lock_seq])?;
    conn.prepare_cached(
        "DELETE FROM harvest_mutex_waiters WHERE lock_key = ?1 AND waiter_exec_id = ?2",
    )?
    .execute(params![key, exec])?;
    Ok(Some(lock_seq))
}

/// Release the lock on `key` that `exec` holds under `lock_seq`. Returns
/// `true` if a lock was released.
///
/// The guard of a released grant pushes its release again on each replay.
/// The fence makes that repeat a no-op, also after a later grant of the key.
pub fn release(
    conn: &Connection,
    exec: ExecutionId,
    key: &str,
    lock_seq: i64,
) -> SqliteResult<bool> {
    let n = conn
        .prepare_cached(
            "DELETE FROM harvest_mutex_locks \
         WHERE lock_key = ?1 AND holder_exec_id = ?2 AND lock_seq = ?3",
        )?
        .execute(params![key, exec.to_string(), lock_seq])?;
    Ok(n > 0)
}

/// Remove `exec` from the queue of every key except `keep` (issue #2029).
///
/// A body that waits on a key re-emits its acquire on each replay. A batch
/// without that acquire means the body no longer waits, for example after
/// a timer won a select against the acquire. Its stale queue place would
/// otherwise block the key once it reaches the head.
pub fn drop_stale_waits(conn: &Connection, exec: ExecutionId, keep: &[&str]) -> SqliteResult<()> {
    let mut stmt = conn
        .prepare_cached("SELECT lock_key FROM harvest_mutex_waiters WHERE waiter_exec_id = ?1")?;
    let queued = stmt
        .query_map(params![exec.to_string()], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    for key in queued.iter().filter(|key| !keep.contains(&key.as_str())) {
        conn.prepare_cached(
            "DELETE FROM harvest_mutex_waiters WHERE lock_key = ?1 AND waiter_exec_id = ?2",
        )?
        .execute(params![key, exec.to_string()])?;
    }
    Ok(())
}

/// True when `exec` is in the queue of a key.
///
/// The drain fires no timer of such a run. See
/// [`drain_ready`](crate::worker::drain_ready).
pub fn is_waiting(conn: &Connection, exec: ExecutionId) -> SqliteResult<bool> {
    let waiting = conn
        .prepare_cached("SELECT 1 FROM harvest_mutex_waiters WHERE waiter_exec_id = ?1 LIMIT 1")?
        .query_row(params![exec.to_string()], |_| Ok(()))
        .optional()?;
    Ok(waiting.is_some())
}

/// True when `exec` waits for a free key and is first in its queue.
///
/// A release appends no event to the history of a waiter. So a parked
/// remote decision reads this to see that its next acquire gets a grant.
/// Only the first waiter of a key reads `true`, so the FIFO order holds.
pub fn can_grant(conn: &Connection, exec: ExecutionId) -> SqliteResult<bool> {
    let ready = conn
        .prepare_cached(
            "SELECT 1 FROM harvest_mutex_waiters AS w WHERE w.waiter_exec_id = ?1 \
             AND NOT EXISTS (SELECT 1 FROM harvest_mutex_locks AS l WHERE l.lock_key = w.lock_key) \
             AND NOT EXISTS (SELECT 1 FROM harvest_mutex_waiters AS h \
                 WHERE h.lock_key = w.lock_key AND h.waiter_seq < w.waiter_seq) \
             LIMIT 1",
        )?
        .query_row(params![exec.to_string()], |_| Ok(()))
        .optional()?;
    Ok(ready.is_some())
}

/// Release every lock that `exec` holds, and remove it from every queue.
///
/// Each terminal state setter in [`store`](crate::store) calls it in the
/// terminal transaction. A run that ends can then never block a key.
pub fn release_all(conn: &Connection, exec: ExecutionId) -> SqliteResult<()> {
    let exec = exec.to_string();
    conn.prepare_cached("DELETE FROM harvest_mutex_locks WHERE holder_exec_id = ?1")?
        .execute(params![exec])?;
    conn.prepare_cached("DELETE FROM harvest_mutex_waiters WHERE waiter_exec_id = ?1")?
        .execute(params![exec])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use autumn_harvest::ExecutionId;
    use rusqlite::Connection;

    use super::{acquire, can_grant, drop_stale_waits, release, release_all};
    use crate::schema;

    fn open() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        conn
    }

    #[test]
    fn a_free_key_is_granted_with_a_new_token_each_time() {
        let conn = open();
        let (a, b) = (ExecutionId::new(), ExecutionId::new());
        let first = acquire(&conn, a, "k").unwrap().unwrap();
        assert!(release(&conn, a, "k", first).unwrap());
        let second = acquire(&conn, b, "k").unwrap().unwrap();
        assert!(second > first, "a token is never reused");
    }

    #[test]
    fn waiters_are_granted_in_arrival_order() {
        let conn = open();
        let (h, a, b) = (ExecutionId::new(), ExecutionId::new(), ExecutionId::new());
        let seq = acquire(&conn, h, "k").unwrap().unwrap();
        assert_eq!(acquire(&conn, a, "k").unwrap(), None);
        assert_eq!(acquire(&conn, b, "k").unwrap(), None);
        release(&conn, h, "k", seq).unwrap();
        // `b` asks first after the release, but `a` is ahead in the queue.
        assert_eq!(acquire(&conn, b, "k").unwrap(), None);
        assert!(acquire(&conn, a, "k").unwrap().is_some());
    }

    // H3: a replayed release with an old token frees nothing.
    #[test]
    fn a_stale_release_is_a_no_op() {
        let conn = open();
        let a = ExecutionId::new();
        let old = acquire(&conn, a, "k").unwrap().unwrap();
        release(&conn, a, "k", old).unwrap();
        let new = acquire(&conn, a, "k").unwrap().unwrap();
        assert!(!release(&conn, a, "k", old).unwrap());
        assert!(release(&conn, a, "k", new).unwrap());
    }

    // A run that stops waiting gives up its queue place.
    #[test]
    fn a_stale_queue_place_is_dropped() {
        let conn = open();
        let (h, a, b) = (ExecutionId::new(), ExecutionId::new(), ExecutionId::new());
        let seq = acquire(&conn, h, "k").unwrap().unwrap();
        assert_eq!(acquire(&conn, a, "k").unwrap(), None);
        assert_eq!(acquire(&conn, b, "k").unwrap(), None);
        drop_stale_waits(&conn, a, &[]).unwrap();
        release(&conn, h, "k", seq).unwrap();
        assert!(
            acquire(&conn, b, "k").unwrap().is_some(),
            "a left the queue"
        );
        // A key in `keep` keeps its place.
        drop_stale_waits(&conn, b, &["k"]).unwrap();
    }

    // H4: a run that ends frees its locks and leaves every queue.
    #[test]
    fn release_all_frees_locks_and_queue_places() {
        let conn = open();
        let (a, b, c) = (ExecutionId::new(), ExecutionId::new(), ExecutionId::new());
        acquire(&conn, a, "k").unwrap().unwrap();
        assert_eq!(acquire(&conn, b, "k").unwrap(), None);
        assert_eq!(acquire(&conn, c, "k").unwrap(), None);
        release_all(&conn, b).unwrap();
        release_all(&conn, a).unwrap();
        assert!(acquire(&conn, c, "k").unwrap().is_some(), "c is now first");
    }

    // Only the first waiter of a free key can get the lock.
    #[test]
    fn only_the_first_waiter_of_a_free_key_can_get_it() {
        let conn = open();
        let (h, a, b) = (ExecutionId::new(), ExecutionId::new(), ExecutionId::new());
        let seq = acquire(&conn, h, "k").unwrap().unwrap();
        assert_eq!(acquire(&conn, a, "k").unwrap(), None);
        assert_eq!(acquire(&conn, b, "k").unwrap(), None);
        assert!(!can_grant(&conn, a).unwrap(), "the key is held");
        assert!(
            !can_grant(&conn, h).unwrap(),
            "the holder waits for nothing"
        );
        release(&conn, h, "k", seq).unwrap();
        assert!(can_grant(&conn, a).unwrap(), "a is first");
        assert!(!can_grant(&conn, b).unwrap(), "b is behind a");
        release_all(&conn, a).unwrap();
        assert!(can_grant(&conn, b).unwrap(), "b is first now");
    }
}
