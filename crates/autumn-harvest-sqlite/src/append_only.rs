//! The sanction of a rewrite, and a test seam, for the append-only guard on
//! `harvest_events` (issue #2031).
//!
//! The guard refuses each change of `event_json` that no sanctioned writer
//! makes. A writer calls [`sanction`] inside its transaction, writes, and
//! calls [`revoke`] before the commit. The sanction is a row of
//! `harvest_event_rewrite_sanction`. Another connection never sees an
//! uncommitted row, so the sanction reaches only the writer.
//!
//! The guard checks who rewrites `event_json`. It does not check what the
//! writer changes under `data`. Each writer's own tests prove its scope.

use autumn_harvest::append_only::EventRewrite;
use rusqlite::Connection;

use crate::error::SqliteResult;
use crate::schema;

/// Let the current transaction of `tx` rewrite `event_json` as `rewrite`.
///
/// Call it inside a transaction, and call [`revoke`] after the write. A
/// released savepoint keeps the row until the transaction ends.
pub(crate) fn sanction(tx: &Connection, rewrite: EventRewrite) -> SqliteResult<()> {
    tx.prepare_cached("INSERT INTO harvest_event_rewrite_sanction (rewrite) VALUES (?1)")?
        .execute([rewrite.as_str()])?;
    Ok(())
}

/// Clear the sanction that [`sanction`] set.
pub(crate) fn revoke(tx: &Connection) -> SqliteResult<()> {
    tx.prepare_cached("DELETE FROM harvest_event_rewrite_sanction")?
        .execute([])?;
    Ok(())
}

/// Delete a sanction row that a crash left in the file.
///
/// A committed row would open the guard for every later write. The read
/// comes first, so an open of a clean file starts no write.
pub(crate) fn clear_leaked(conn: &Connection) -> SqliteResult<()> {
    let leaked: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM harvest_event_rewrite_sanction)",
        [],
        |r| r.get(0),
    )?;
    if leaked {
        revoke(conn)?;
    }
    Ok(())
}

/// Run `f` in one transaction with the append-only guard off, then restore
/// the guard.
///
/// This is for a test fixture that must damage a stored event, as the
/// Postgres `append_only::with_guard_off` is. Production code must not call
/// it. The guard stops mistakes. It is not a security boundary.
///
/// The drop, the write and the restore share one transaction. So an error
/// in `f` rolls back all three, and the guard stays.
///
/// # Errors
///
/// Returns the error of `f`, or [`SqliteError::Sqlite`](crate::SqliteError::Sqlite)
/// if the transaction fails.
#[doc(hidden)]
pub fn with_guard_off<T>(
    conn: &mut Connection,
    f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
) -> SqliteResult<T> {
    let tx = conn.transaction()?;
    tx.execute_batch(schema::DROP_APPEND_ONLY_GUARD)?;
    let out = f(&tx)?;
    tx.execute_batch(schema::APPEND_ONLY_GUARD)?;
    tx.commit()?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The guard hard-codes these values. A rename in the core must change
    /// the guard too.
    #[test]
    fn the_guard_accepts_every_sanction_value() {
        for rewrite in [EventRewrite::Erase, EventRewrite::CodecRotation] {
            assert!(
                schema::APPEND_ONLY_GUARD.contains(&format!("'{}'", rewrite.as_str())),
                "the guard must accept {rewrite:?}"
            );
        }
    }
}
