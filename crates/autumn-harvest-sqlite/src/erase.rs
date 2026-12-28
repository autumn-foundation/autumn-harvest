//! The stored side of a PII erasure: each read and each scrub of one run.
//!
//! The rules follow the Postgres `erase.rs`. Each function runs inside the
//! erase transaction of
//! [`SqliteRuntime::erase_workflow_payloads`](crate::SqliteRuntime::erase_workflow_payloads).
//! An event keeps its type, its `seq` and its append time. Only the payload
//! fields under `data` change, under the `erase` sanction of the guard.
//!
//! The reads of the trigger target cascade are here too. They read the
//! started fires and the tenant of a run, and the runs and the summaries of
//! a target key.

use autumn_harvest::append_only::EventRewrite;
use autumn_harvest::erase::{
    EraseFailure, EraseGate, KeyRun, StartedFire, StoredParent, erasure_tombstone,
    tombstone_payload_fields,
};
use autumn_harvest::time::from_microsecond_clamped;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::ExecutionId;
use crate::error::{SqliteError, SqliteResult};

/// The tombstone as stored JSON text.
fn tombstone_text() -> String {
    erasure_tombstone().to_string()
}

/// `true` when an erasure tombstoned the run row of `exec`.
///
/// An erasure writes the tombstone over the input of the run row, and no
/// other write does. A run with no row reads as `false`.
///
/// # Errors
///
/// Returns a persistence error if the read fails.
pub fn run_erased(conn: &Connection, exec: ExecutionId) -> SqliteResult<bool> {
    let input: Option<String> = conn
        .prepare_cached("SELECT input_json FROM harvest_executions WHERE exec_id = ?1")?
        .query_row([exec.to_string()], |row| row.get(0))
        .optional()?;
    Ok(input
        .and_then(|text| serde_json::from_str::<Value>(&text).ok())
        .is_some_and(|input| autumn_harvest::erase::execution_input_is_erased(&input)))
}

/// Read the state and the legal hold of `exec`. `None` for an unknown run.
///
/// The erase transaction holds the write lock, so no hold can land between
/// this read and the scrub.
pub fn gate_row(conn: &Connection, exec: ExecutionId) -> SqliteResult<Option<EraseGate>> {
    conn.prepare_cached(
        "SELECT state, legal_hold_set_at, legal_hold_until, legal_hold_reason \
         FROM harvest_executions WHERE exec_id = ?1",
    )?
    .query_row(params![exec.to_string()], |r| {
        Ok(EraseGate {
            state: r.get(0)?,
            legal_hold_set_at: r.get::<_, Option<i64>>(1)?.map(from_microsecond_clamped),
            legal_hold_until: r.get::<_, Option<i64>>(2)?.map(from_microsecond_clamped),
            legal_hold_reason: r.get(3)?,
        })
    })
    .optional()
    .map_err(Into::into)
}

/// The children of `exec`: the runs in start order, then the summaries in
/// start order, as the Postgres `collect_child_ids` reads both.
///
/// A terminal child can be purged before its parent. Only its summary then
/// names its parent, so the cascade of an erasure reads the summaries too.
pub fn child_ids(conn: &Connection, exec: ExecutionId) -> SqliteResult<Vec<ExecutionId>> {
    let mut stmt = conn.prepare_cached(
        "SELECT exec_id FROM harvest_executions WHERE parent_exec_id = ?1 \
         ORDER BY started_at, rowid",
    )?;
    let runs = stmt.query_map(params![exec.to_string()], |r| r.get::<_, String>(0))?;
    let mut ids: Vec<String> = runs.collect::<Result<_, _>>()?;
    let mut stmt = conn.prepare_cached(
        "SELECT exec_id FROM harvest_execution_summaries WHERE parent_exec_id = ?1 \
         ORDER BY started_at, exec_id",
    )?;
    let summaries = stmt.query_map(params![exec.to_string()], |r| r.get::<_, String>(0))?;
    for id in summaries {
        let id = id?;
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    ids.into_iter()
        .map(|id| id.parse().map_err(|_| SqliteError::corrupt("exec_id")))
        .collect()
}

/// The children that the history of `exec` names as started, in history
/// order.
///
/// The relay deletes its row of a child in another file when it delivers
/// the result. The history is append-only, so it still names that child.
/// The id is not a payload field, so an erased history keeps it. The read
/// takes the stored text, so no codec key is needed.
///
/// A purge removes the history. The summary of the run keeps each started
/// child as a link, so the links follow the history ids.
pub fn started_child_ids(conn: &Connection, exec: ExecutionId) -> SqliteResult<Vec<ExecutionId>> {
    let [started, detached] = autumn_harvest::erase::CHILD_START_EVENT_TYPES;
    let mut stmt = conn.prepare_cached(
        "SELECT json_extract(event_json, '$.data.child_id') FROM harvest_events \
         WHERE exec_id = ?1 AND json_extract(event_json, '$.type') IN (?2, ?3) ORDER BY seq",
    )?;
    let ids = stmt.query_map(params![exec.to_string(), started, detached], |r| {
        r.get::<_, Option<String>>(0)
    })?;
    let mut children = Vec::new();
    for id in ids {
        let id = id?.ok_or_else(|| SqliteError::corrupt("harvest_events.child_id"))?;
        children.push(
            id.parse()
                .map_err(|_| SqliteError::corrupt("harvest_events.child_id"))?,
        );
    }
    let mut stmt = conn.prepare_cached(
        "SELECT child_exec_id FROM harvest_summary_child_links WHERE parent_exec_id = ?1 \
         ORDER BY child_exec_id",
    )?;
    let links = stmt.query_map(params![exec.to_string()], |r| r.get::<_, String>(0))?;
    for id in links {
        let child: ExecutionId = id?
            .parse()
            .map_err(|_| SqliteError::corrupt("harvest_summary_child_links.child_exec_id"))?;
        if !children.contains(&child) {
            children.push(child);
        }
    }
    Ok(children)
}

/// `true` when the relay row of `child` still waits to create the child.
pub fn relay_pending_start(conn: &Connection, child: &str) -> SqliteResult<bool> {
    Ok(conn
        .prepare_cached("SELECT status FROM harvest_cross_shard_children WHERE child_exec_id = ?1")?
        .query_row(params![child], |r| r.get::<_, String>(0))
        .optional()?
        .is_some_and(|status| status == autumn_harvest::erase::RELAY_PENDING_START))
}

/// The parent that the run row or the summary of `exec` names, as the
/// Postgres `stored_parent_of` reads it.
pub fn stored_parent(conn: &Connection, exec: ExecutionId) -> SqliteResult<StoredParent> {
    let id = exec.to_string();
    let mut stored: Option<Option<String>> = conn
        .prepare_cached("SELECT parent_exec_id FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![id], |r| r.get(0))
        .optional()?;
    if stored.is_none() {
        stored = conn
            .prepare_cached(
                "SELECT parent_exec_id FROM harvest_execution_summaries WHERE exec_id = ?1",
            )?
            .query_row(params![id], |r| r.get(0))
            .optional()?;
    }
    let Some(parent) = stored else {
        return Ok(StoredParent::NoRow);
    };
    let parent = parent
        .map(|parent| {
            parent
                .parse()
                .map_err(|_| SqliteError::corrupt("parent_exec_id"))
        })
        .transpose()?;
    Ok(StoredParent::Row(parent))
}

/// Tombstone the relay copy of the spec of `child`, once the file of the
/// child answered. Returns `true` when the copy changed.
///
/// Only the row of `parent` changes. A copied history names the child of
/// another run, and the row of that run keeps its spec.
/// [`relay_spec_scrub`](autumn_harvest::erase::relay_spec_scrub) decides on
/// the status of the row, as on Postgres. The read takes the stored text,
/// so no codec key is needed. An encoded spec becomes the tombstone whole.
pub fn scrub_relay_spec(
    conn: &Connection,
    (parent, child): (ExecutionId, ExecutionId),
    erased: bool,
    gone: bool,
) -> SqliteResult<bool> {
    let id = child.to_string();
    let row: Option<(String, String)> = conn
        .prepare_cached(
            "SELECT status, child_spec FROM harvest_cross_shard_children \
             WHERE child_exec_id = ?1 AND parent_exec_id = ?2",
        )?
        .query_row(params![id, parent.to_string()], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    let Some((status, stored)) = row else {
        return Ok(false);
    };
    if !autumn_harvest::erase::relay_spec_scrub(erased, gone, &status) {
        return Ok(false);
    }
    let mut spec: Value = serde_json::from_str(&stored)?;
    autumn_harvest::erase::tombstone_child_spec(&mut spec);
    let scrubbed = spec.to_string();
    if scrubbed == stored {
        return Ok(false);
    }
    conn.prepare_cached(
        "UPDATE harvest_cross_shard_children SET child_spec = ?2 WHERE child_exec_id = ?1",
    )?
    .execute(params![id, scrubbed])?;
    Ok(true)
}

/// Tombstone the result and the search attributes of the summary of
/// `exec`, as the Postgres `erase_execution_summary` does. The error text
/// stays, as it does on the run row. Returns `false` when `exec` has no
/// summary.
pub fn scrub_summary(conn: &Connection, exec: ExecutionId) -> SqliteResult<bool> {
    let tombstone = tombstone_text();
    let updated = conn
        .prepare_cached(
            "UPDATE harvest_execution_summaries SET result = ?2, search_attrs = ?2 \
             WHERE exec_id = ?1",
        )?
        .execute(params![exec.to_string(), tombstone])?;
    Ok(updated > 0)
}

/// Tombstone each payload field of the stored events of `exec`. Returns
/// `(events_scrubbed, fields_tombstoned)`.
///
/// The read takes the stored text, not the decoded value. So a codec
/// envelope goes as a whole, and no key is needed.
pub fn scrub_events(conn: &Connection, exec: ExecutionId) -> SqliteResult<(usize, usize)> {
    let id = exec.to_string();
    let rows: Vec<(i64, String)> = conn
        .prepare_cached("SELECT seq, event_json FROM harvest_events WHERE exec_id = ?1")?
        .query_map(params![id], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut events_scrubbed = 0usize;
    let mut fields_tombstoned = 0usize;
    crate::append_only::sanction(conn, EventRewrite::Erase)?;
    for (seq, text) in rows {
        let mut event: Value = serde_json::from_str(&text)?;
        let count = tombstone_payload_fields(&mut event);
        if count > 0 {
            conn.prepare_cached(
                "UPDATE harvest_events SET event_json = ?3 WHERE exec_id = ?1 AND seq = ?2",
            )?
            .execute(params![id, seq, event.to_string()])?;
            events_scrubbed += 1;
            fields_tombstoned += count;
        }
    }
    crate::append_only::revoke(conn)?;
    Ok((events_scrubbed, fields_tombstoned))
}

/// Tombstone the payload columns of the run row of `exec`.
///
/// `input_json`, `output_json`, `memo` and `search_attrs` take the
/// tombstone, as the Postgres row scrub writes it. The scrub clears
/// `context_headers` to NULL, as on Postgres. A run with no headers reads
/// as an empty map, so a later read needs no tombstone check.
pub fn scrub_execution_row(conn: &Connection, exec: ExecutionId) -> SqliteResult<()> {
    conn.prepare_cached(
        "UPDATE harvest_executions SET input_json = ?2, output_json = ?2, memo = ?2, \
           search_attrs = ?2, context_headers = NULL \
         WHERE exec_id = ?1",
    )?
    .execute(params![exec.to_string(), tombstone_text()])?;
    Ok(())
}

/// Tombstone the payload of each signal of `exec`. Returns the row count.
pub fn scrub_signals(conn: &Connection, exec: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached("UPDATE harvest_signals SET payload_json = ?2 WHERE exec_id = ?1")?
        .execute(params![exec.to_string(), tombstone_text()])?)
}

/// Tombstone the activity payloads that this backend keeps outside the
/// events.
///
/// A task row keeps the input of its activity after the run ends. It also
/// keeps the last heartbeat checkpoint, because completion does not clear
/// it. A checkpoint is author data, so it takes the tombstone too. A task
/// that never sent a heartbeat keeps its `NULL`. An attempt row keeps the
/// output of a success. A failure keeps its error text, as Postgres keeps
/// operational error text.
///
/// Each filter skips a row that holds the tombstone already. So a second
/// erasure writes no row, as on Postgres.
pub fn scrub_activity_rows(conn: &Connection, exec: ExecutionId) -> SqliteResult<()> {
    let (id, tombstone) = (exec.to_string(), tombstone_text());
    conn.prepare_cached(
        "UPDATE harvest_tasks SET input_json = ?2, \
           heartbeat_details = CASE WHEN heartbeat_details IS NULL THEN NULL ELSE ?2 END \
         WHERE exec_id = ?1 \
           AND (input_json IS NOT ?2 \
                OR (heartbeat_details IS NOT NULL AND heartbeat_details IS NOT ?2))",
    )?
    .execute(params![id, tombstone])?;
    conn.prepare_cached(
        "UPDATE harvest_activity_attempts SET detail = ?2 \
         WHERE exec_id = ?1 AND ok = 1 AND detail IS NOT ?2",
    )?
    .execute(params![id, tombstone])?;
    Ok(())
}

/// Tombstone the input of each dead letter of `exec`. Returns the row count.
///
/// A history cap copies the input of the run into its dead letter, so the
/// row holds the same PII as the run row. A `CALLBACK` dead letter copies
/// the envelope of its delivery, and retention keeps it after the run. Each row counts, as the Postgres
/// scrub counts each dead letter of the run. The error text, the attempts
/// and the triage tags stay. A redrive refuses a run with an erased input,
/// so a scrubbed row never runs again.
pub fn scrub_dead_letters(conn: &Connection, exec: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached("UPDATE harvest_dead_letters SET input_json = ?2 WHERE exec_id = ?1")?
        .execute(params![exec.to_string(), tombstone_text()])?)
}

/// Tombstone the payload of each completion delivery of `exec`. Returns the
/// row count.
///
/// A delivery freezes the envelope of the run, with its result or its
/// error. Retention keeps a delivery that is not `DELIVERED`, so it can
/// outlive the run. Only the payload changes. The state, the attempt and
/// the due time stay, so a pending delivery posts the tombstone. Each row
/// counts, as the Postgres scrub counts each delivery of the run.
pub fn scrub_completion_deliveries(conn: &Connection, exec: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached("UPDATE harvest_completion_deliveries SET payload = ?2 WHERE exec_id = ?1")?
        .execute(params![exec.to_string(), tombstone_text()])?)
}

/// Delete the log lines of `exec`. Returns the row count.
pub fn delete_logs(conn: &Connection, exec: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached("DELETE FROM harvest_workflow_logs WHERE exec_id = ?1")?
        .execute(params![exec.to_string()])?)
}

/// Delete the cost ledger rows of `exec`. Returns the row count.
pub fn delete_ledger(conn: &Connection, exec: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached("DELETE FROM harvest_llm_ledger WHERE exec_id = ?1")?
        .execute(params![exec.to_string()])?)
}

/// Tombstone the entity state snapshot that `exec` wrote last. Returns the
/// row count. A row that holds the tombstone already does not count.
pub fn scrub_entity_state(conn: &Connection, exec: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_entity_state SET snapshot = ?2 \
             WHERE exec_id = ?1 AND snapshot IS NOT ?2",
        )?
        .execute(params![exec.to_string(), tombstone_text()])?)
}

/// Tombstone the input of each external activity handoff of `exec`. Returns
/// the row count. A row that holds the tombstone already does not count.
///
/// The handoff row copies the input of its awaiting event, and it keeps that
/// copy after a settle, a time-out and a cancel. The Postgres handoff row
/// holds no input, so the event scrub alone clears it there. The state, the
/// deadline and the update time stay, as Postgres leaves delivery scheduling
/// alone.
pub fn scrub_external_inputs(conn: &Connection, exec: ExecutionId) -> SqliteResult<usize> {
    Ok(conn
        .prepare_cached(
            "UPDATE harvest_external_tasks SET input_json = ?2 \
             WHERE exec_id = ?1 AND input_json IS NOT ?2",
        )?
        .execute(params![exec.to_string(), tombstone_text()])?)
}

/// Delete each waiting completion-trigger start of `exec` from the outbox.
/// Returns the number of rows deleted.
///
/// A full quota at the target keeps a start in the outbox. Its
/// `target_input` holds a copy of the source output, so an erasure must not
/// leave it. The erasure deletes the row and does not tombstone it. A
/// tombstone would start the target with the tombstone as its input, and
/// that input never met the target schema. Rerun, reset, fork and redrive
/// refuse an erased input for the same reason.
///
/// Every row of the source goes. The row does not record its input
/// mapping, so a static input cannot be told apart from a copy of the
/// output. So a static start that waits when its source is erased never
/// starts.
///
/// The fires row of each pair then records `source_erased`. A resolved
/// outcome keeps a re-evaluation from a second start. A fire that resolved
/// before keeps its outcome. The single writer keeps a relay pass out of the
/// erase transaction, so no pass relays a row that this deletes.
pub fn drop_trigger_starts(conn: &Connection, exec: ExecutionId) -> SqliteResult<usize> {
    let source = exec.to_string();
    conn.prepare_cached(
        "UPDATE harvest_completion_trigger_fires SET outcome = ?2 \
         WHERE source_exec_id = ?1 AND outcome IS NULL \
           AND trigger_id IN (SELECT trigger_id FROM harvest_completion_trigger_outbox \
                              WHERE source_exec_id = ?1)",
    )?
    .execute(params![
        source,
        autumn_harvest::completion_trigger::OUTCOME_SOURCE_ERASED
    ])?;
    Ok(conn
        .prepare_cached("DELETE FROM harvest_completion_trigger_outbox WHERE source_exec_id = ?1")?
        .execute(params![source])?)
}

/// The fires of `exec` that can have a started target, in fire order. A
/// fire that names no target type is a failure.
///
/// A fires row with no outcome started a target. The outcome
/// `source_erased` can hide one too, as on Postgres. Here one transaction
/// relays a row, so no relay leaves a stale row behind. The read still
/// takes both outcomes, and a key with no run erases nothing.
///
/// A row with no target type takes the type of the trigger row, as on
/// Postgres. The primary keys serve the read and the join.
pub fn started_trigger_fires(
    conn: &Connection,
    exec: ExecutionId,
) -> SqliteResult<Vec<Result<StartedFire, EraseFailure>>> {
    let rows: Vec<(String, Option<i32>, Option<String>)> = conn
        .prepare_cached(
            "SELECT f.trigger_id, f.target_shard, \
                    COALESCE(f.target_workflow_name, t.target_workflow_name) \
             FROM harvest_completion_trigger_fires f \
             LEFT JOIN harvest_completion_triggers t ON t.id = f.trigger_id \
             WHERE f.source_exec_id = ?1 AND (f.outcome IS NULL OR f.outcome = ?2) \
             ORDER BY f.fired_at_us, f.trigger_id",
        )?
        .query_map(
            params![
                exec.to_string(),
                autumn_harvest::completion_trigger::OUTCOME_SOURCE_ERASED
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?
        .collect::<Result<_, _>>()?;
    rows.into_iter()
        .map(|(trigger_id, target_shard, target_workflow_name)| {
            let trigger_id = trigger_id
                .parse()
                .map_err(|_| SqliteError::corrupt("trigger_id"))?;
            Ok(StartedFire::named(
                exec,
                trigger_id,
                target_shard,
                target_workflow_name,
            ))
        })
        .collect()
}

/// The tenant of the run `exec`. `None` for a run with no tenant, and for
/// an unknown run.
pub fn run_tenant(conn: &Connection, exec: ExecutionId) -> SqliteResult<Option<String>> {
    Ok(conn
        .prepare_cached("SELECT tenant FROM harvest_executions WHERE exec_id = ?1")?
        .query_row(params![exec.to_string()], |r| r.get::<_, Option<String>>(0))
        .optional()?
        .flatten())
}

/// One stored run of a target key: the id, the tenant, the start source
/// and the start source reference.
type KeyRunRow = (String, Option<String>, Option<String>, Option<String>);

/// Each run of the key `(name, workflow_id)`, in start order.
pub fn key_runs(conn: &Connection, name: &str, workflow_id: &str) -> SqliteResult<Vec<KeyRun>> {
    let rows: Vec<KeyRunRow> = conn
        .prepare_cached(
            "SELECT exec_id, tenant, start_source, start_source_ref FROM harvest_executions \
             WHERE workflow_name = ?1 AND workflow_id = ?2 ORDER BY started_at, rowid",
        )?
        .query_map(params![name, workflow_id], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })?
        .collect::<Result<_, _>>()?;
    rows.into_iter()
        .map(|(id, tenant, start_source, start_source_ref)| {
            Ok(KeyRun {
                execution_id: id.parse().map_err(|_| SqliteError::corrupt("exec_id"))?,
                tenant,
                start_source,
                start_source_ref,
            })
        })
        .collect()
}

/// The id of each summary of the key `(name, workflow_id)`, in start
/// order. A summary keeps no tenant.
pub fn key_summaries(
    conn: &Connection,
    name: &str,
    workflow_id: &str,
) -> SqliteResult<Vec<uuid::Uuid>> {
    let ids: Vec<String> = conn
        .prepare_cached(
            "SELECT exec_id FROM harvest_execution_summaries \
             WHERE workflow_name = ?1 AND workflow_id = ?2 ORDER BY started_at, exec_id",
        )?
        .query_map(params![name, workflow_id], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    ids.into_iter()
        .map(|id| id.parse().map_err(|_| SqliteError::corrupt("exec_id")))
        .collect()
}
