//! The keyed-entity state projection of the `SQLite` backend (issue #2259).
//!
//! The Postgres engine keeps the newest state snapshot of each entity key in
//! `harvest_entity_state`. This module gives the `SQLite` backend the same
//! table, so the two backends stay at parity.
//!
//! The entity loop records each state change as a `SideEffectRecorded` event
//! of kind `EntityState`. The trigger `harvest_entity_state_projection_trg`
//! copies its value into `harvest_entity_state` in the transaction that inserts the event. So
//! the projection and the history commit together, on every insert path.
//!
//! Without it, a reader finds the state by a walk of the events of the run,
//! from the newest back to the newest snapshot. A long run has many events,
//! and an event can hold a whole model answer. That walk took 0.3 s to 1.5 s
//! for one littleguy agent. A read of the projection takes one row.
//!
//! A row of the same run moves forward by `seq`. A row of another run moves
//! when the new event has a larger `rowid`. One key has one writer at a
//! time, so the newest run of a key always has the larger `rowid`.
//!
//! Retention deletes the row with its run, as the Postgres foreign key does.
//! The table is not `harvest_events`, so it is not an append-only exception.
//!
//! A key whose newest snapshot predates the projection has no row until its
//! next snapshot, as on Postgres. A reader then reads the history.

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::error::SqliteResult;

/// The table, its index and its trigger.
///
/// [`SqliteRuntime::open`](crate::SqliteRuntime::open) installs it after the
/// schema. Each statement is idempotent, so an older file gains the
/// projection on its next open.
///
/// The `WHEN` clause skips every other event. Its first term reads only the
/// start of the text, where the serializer writes the type. So an event
/// whose type does not start with `S` needs no JSON parse. A text that starts
/// in another way, or with an escape, goes to the next terms. The `->` operator keeps the
/// value as JSON text, as the Postgres `jsonb` column keeps it. The `SELECT`
/// has a `WHERE` clause, so `SQLite` parses `ON CONFLICT` as the upsert.
const PROJECTION: &str = r#"
CREATE TABLE IF NOT EXISTS harvest_entity_state (
    workflow_name TEXT    NOT NULL,
    workflow_id   TEXT    NOT NULL,
    exec_id       TEXT    NOT NULL,
    seq           INTEGER NOT NULL,
    event_rowid   INTEGER NOT NULL,
    deleted       INTEGER NOT NULL DEFAULT 0,
    snapshot      TEXT    NOT NULL,
    updated_at    INTEGER NOT NULL,
    PRIMARY KEY (workflow_name, workflow_id)
);

CREATE INDEX IF NOT EXISTS idx_harvest_entity_state_exec
    ON harvest_entity_state (exec_id);

CREATE TRIGGER IF NOT EXISTS harvest_entity_state_projection_trg
    AFTER INSERT ON harvest_events
    WHEN NEW.event_json NOT GLOB '{"type":"[^S\]*'
     AND json_extract(NEW.event_json, '$.type') = 'SideEffectRecorded'
     AND json_extract(NEW.event_json, '$.data.kind') = 'EntityState'
BEGIN
    INSERT INTO harvest_entity_state
        (workflow_name, workflow_id, exec_id, seq, event_rowid, deleted,
         snapshot, updated_at)
    SELECT x.workflow_name, x.workflow_id, NEW.exec_id, NEW.seq, NEW.rowid,
           coalesce(json_extract(NEW.event_json, '$.data.name')
                    = 'harvest.entity.deleted', 0),
           coalesce(NEW.event_json -> '$.data.value', 'null'),
           CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER)
      FROM harvest_executions x
     WHERE x.exec_id = NEW.exec_id
    ON CONFLICT (workflow_name, workflow_id) DO UPDATE
       SET exec_id     = excluded.exec_id,
           seq         = excluded.seq,
           event_rowid = excluded.event_rowid,
           deleted     = excluded.deleted,
           snapshot    = excluded.snapshot,
           updated_at  = excluded.updated_at
     WHERE (exec_id = excluded.exec_id AND seq < excluded.seq)
        OR (exec_id <> excluded.exec_id AND event_rowid < excluded.event_rowid);
END;
"#;

/// Install the table, its index and its trigger. A trigger from before the
/// prefix test parses each event, so this function replaces it.
///
/// # Errors
///
/// Returns a persistence error if a statement fails.
pub fn install(conn: &Connection) -> SqliteResult<()> {
    crate::schema::create_or_replace(
        conn,
        &[("trigger", "harvest_entity_state_projection_trg")],
        "NOT GLOB",
        &[PROJECTION],
    )
}

/// The newest state snapshot of one entity key.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct EntityStateRow {
    /// The workflow name of the entity.
    pub workflow_name: String,
    /// The entity key.
    pub workflow_id: String,
    /// The run that recorded the snapshot.
    pub exec_id: String,
    /// The `seq` of the snapshot event in that run.
    pub seq: i64,
    /// Whether the snapshot is the delete of the entity.
    pub deleted: bool,
    /// The recorded value, as the event holds it. With a payload codec it
    /// is the encoded value.
    pub snapshot: Value,
    /// The state of the run that recorded it, such as `RUNNING`. A run that
    /// is not `RUNNING` can have a successor with no snapshot yet.
    pub run_state: String,
    /// When the trigger wrote the row, in epoch microseconds.
    pub updated_at: i64,
}

/// The projection row of the key `(workflow_name, workflow_id)`, or `None`
/// when the key has no snapshot since the projection exists.
pub fn read(
    conn: &Connection,
    workflow_name: &str,
    workflow_id: &str,
) -> SqliteResult<Option<EntityStateRow>> {
    let row = conn
        .prepare_cached(
            "SELECT s.workflow_name, s.workflow_id, s.exec_id, s.seq, s.deleted, \
                    s.snapshot, x.state, s.updated_at \
               FROM harvest_entity_state s \
               JOIN harvest_executions x ON x.exec_id = s.exec_id \
              WHERE s.workflow_name = ?1 AND s.workflow_id = ?2",
        )?
        .query_row(params![workflow_name, workflow_id], |row| {
            Ok((
                EntityStateRow {
                    workflow_name: row.get(0)?,
                    workflow_id: row.get(1)?,
                    exec_id: row.get(2)?,
                    seq: row.get(3)?,
                    deleted: row.get(4)?,
                    snapshot: Value::Null,
                    run_state: row.get(6)?,
                    updated_at: row.get(7)?,
                },
                row.get::<_, String>(5)?,
            ))
        })
        .optional()?;
    let Some((mut row, snapshot)) = row else {
        return Ok(None);
    };
    row.snapshot = serde_json::from_str(&snapshot)?;
    Ok(Some(row))
}

/// Whether the file has the projection table. A reader can open a file that
/// an older runtime wrote, and a reader cannot create the table.
pub fn exists(conn: &Connection) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'harvest_entity_state'",
        )?
        .exists([])?)
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    use crate::schema;

    /// The read seeks the key and the run. A scan would grow with the keys.
    #[test]
    fn the_read_seeks_by_key() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        schema::migrate(&conn).unwrap();
        super::install(&conn).unwrap();
        let mut stmt = conn
            .prepare(
                "EXPLAIN QUERY PLAN SELECT s.snapshot, x.state FROM harvest_entity_state s \
                 JOIN harvest_executions x ON x.exec_id = s.exec_id \
                 WHERE s.workflow_name = 'w' AND s.workflow_id = 'k'",
            )
            .unwrap();
        let plan: Vec<String> = stmt
            .query_map([], |row| row.get(3))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(
            plan.iter().all(|line| !line.starts_with("SCAN")),
            "{plan:?}"
        );
    }

    /// The prefix test is a shortcut for the text that the serializer writes.
    /// Each other spelling of a snapshot must project too. A file of an older
    /// build gets the new trigger on its next open.
    #[test]
    fn each_spelling_of_a_snapshot_projects() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        schema::migrate(&conn).unwrap();
        super::install(&conn).unwrap();
        conn.execute_batch(
            "DROP TRIGGER harvest_entity_state_projection_trg; \
             CREATE TRIGGER harvest_entity_state_projection_trg \
             AFTER INSERT ON harvest_events \
             BEGIN SELECT RAISE(ABORT, 'old rule'); END; \
             INSERT INTO harvest_executions \
                 (exec_id, workflow_name, workflow_id, input_json, state) \
             VALUES ('run', 'w', 'k', 'null', 'RUNNING');",
        )
        .unwrap();
        super::install(&conn).unwrap();
        let data = |n: usize| format!(r#"{{"kind":"EntityState","name":"s","value":{n}}}"#);
        let texts = [
            format!(r#"{{"type":"SideEffectRecorded","data":{}}}"#, data(0)),
            format!(r#"{{"data":{},"type":"SideEffectRecorded"}}"#, data(1)),
            format!(r#"{{ "type": "SideEffectRecorded", "data":{}}}"#, data(2)),
            format!(r#"{{"type":"\u0053ideEffectRecorded","data":{}}}"#, data(3)),
        ];
        for (seq, text) in texts.iter().enumerate() {
            conn.execute(
                "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
                 VALUES ('run', ?1, ?2, 0)",
                rusqlite::params![i64::try_from(seq).unwrap(), text],
            )
            .unwrap();
            let snapshot: String = conn
                .query_row("SELECT snapshot FROM harvest_entity_state", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(snapshot, seq.to_string(), "{text}");
        }
    }
}
