//! Phase 1: stage the copy.

use diesel::sql_types::{BigInt, Integer, Jsonb, Nullable, Text, Timestamptz, Uuid as SqlUuid};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff_diesel::ToDiesel;

use serde_json::Value;
use uuid::Uuid;

use crate::error::{HarvestError, HarvestResult, database_error};
use crate::types::{ExecutionId, ShardId};

use super::discard::{
    STAGED_SIGNALS_SQL, STAGED_TASK_SQL, STAGED_TIMERS_SQL, discard_staged_copy, existing_seal,
};
use super::observe::OptionalRow;
use super::record::set_phase;
use super::schema_parity::assert_schema_parity;
use crate::shard_rebalance::MigrationPhase;

// ── Phase 1: stage the copy ──────────────────────────────────────────────

#[derive(diesel::QueryableByName)]
struct JsonRow {
    #[diesel(sql_type = Jsonb)]
    payload: Value,
}

#[derive(diesel::QueryableByName)]
struct NullableJsonRow {
    #[diesel(sql_type = Nullable<Jsonb>)]
    payload: Option<Value>,
}

#[derive(diesel::QueryableByName)]
struct StaleTargetRow {
    #[diesel(sql_type = SqlUuid)]
    id: Uuid,
    #[diesel(sql_type = Text)]
    state: String,
}

#[derive(diesel::QueryableByName)]
pub(super) struct TextRow {
    #[diesel(sql_type = Nullable<Text>)]
    pub(super) value: Option<String>,
}

#[derive(diesel::QueryableByName)]
pub(super) struct StagedKeyRow {
    #[diesel(sql_type = Text)]
    pub(super) state: String,
}

pub(super) async fn read_json(
    conn: &mut AsyncPgConnection,
    sql: &str,
    exec_id: ExecutionId,
) -> HarvestResult<Value> {
    let row: JsonRow = diesel::sql_query(sql)
        .bind::<SqlUuid, _>(exec_id.as_uuid())
        .get_result(conn)
        .await
        .map_err(database_error)?;
    Ok(row.payload)
}

/// Rows in one page of [`read_stream_chunk_pages`].
const STREAM_CHUNK_COPY_PAGE: i64 = 1_000;

/// Read an execution's durable stream chunks above `after` (issue #1974)
/// as JSON pages.
///
/// A stream can hold 10,000 chunks of up to 7,000 bytes, about 70 MB.
/// Pages of 1,000 rows keep each query result and each insert small.
pub(super) async fn read_stream_chunk_pages(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    mut after: i64,
) -> HarvestResult<Vec<Value>> {
    let mut pages = Vec::new();
    loop {
        let row: JsonRow = diesel::sql_query(
            "SELECT COALESCE(jsonb_agg(to_jsonb(c) ORDER BY c.stream_offset), \
                 '[]'::jsonb) AS payload \
             FROM (SELECT * FROM harvest_stream_chunks \
                   WHERE workflow_exec_id = $1 AND stream_offset > $2 \
                   ORDER BY stream_offset LIMIT $3) c",
        )
        .bind::<SqlUuid, _>(exec_id.as_uuid())
        .bind::<BigInt, _>(after)
        .bind::<BigInt, _>(STREAM_CHUNK_COPY_PAGE)
        .get_result(conn)
        .await
        .map_err(database_error)?;
        let Some(rows) = row.payload.as_array() else {
            break;
        };
        let Some(last) = rows
            .last()
            .and_then(|r| r.get("stream_offset"))
            .and_then(Value::as_i64)
        else {
            break;
        };
        let full = i64::try_from(rows.len()).unwrap_or(i64::MAX) >= STREAM_CHUNK_COPY_PAGE;
        after = last;
        pages.push(row.payload);
        if !full {
            break;
        }
    }
    Ok(pages)
}

/// Insert stream chunk pages from [`read_stream_chunk_pages`].
///
/// Stream chunks take an explicit column list: `id` is a shard-local
/// `BIGSERIAL`. `stream_offset` carries the order. A chunk that the
/// target already holds is kept, so a re-run is safe.
pub(super) async fn insert_stream_chunk_pages(
    conn: &mut AsyncPgConnection,
    pages: &[Value],
) -> HarvestResult<()> {
    for page in pages {
        diesel::sql_query(
            "INSERT INTO harvest_stream_chunks \
                 (workflow_exec_id, stream_offset, chunk, created_at) \
             SELECT workflow_exec_id, stream_offset, chunk, created_at \
             FROM jsonb_to_recordset($1::jsonb) AS r( \
                 workflow_exec_id uuid, stream_offset bigint, chunk jsonb, \
                 created_at timestamptz) \
             ORDER BY stream_offset \
             ON CONFLICT (workflow_exec_id, stream_offset) DO NOTHING",
        )
        .bind::<Jsonb, _>(page)
        .execute(&mut *conn)
        .await
        .map_err(database_error)?;
    }
    Ok(())
}

/// Copy one execution's durable state onto the target shard as an inert
/// `MIGRATING` row.
///
/// Everything is written in **one target-shard transaction**, so a crash
/// mid-copy leaves the target either untouched or fully staged, never
/// half-copied. The staged copy is inert on two independent grounds. Its
/// execution state is `MIGRATING`, which no dispatch path treats as
/// runnable. And it has **no workflow task row at all**. The source holds
/// that row in `harvest_shard_migrations.staged_task` until activation.
///
/// The copy is column-list-free by design: `to_jsonb` on the source and
/// `jsonb_populate_record` on the target. So a new column on
/// `harvest_workflow_executions` is carried automatically. A
/// hand-maintained list could silently drop it if nobody updated the list.
/// [`assert_schema_parity`] closes the converse hazard.
///
/// The source is not modified in any way.
///
/// # Errors
///
/// [`HarvestError::NotFound`] when the execution is not on the source,
/// [`HarvestError::AlreadyExists`] when the target already holds a live row
/// for this id, [`HarvestError::Database`] on failure.
#[allow(clippy::too_many_lines)] // One linear copy sequence: splitting it
// would scatter the single target transaction that makes staging atomic.
pub async fn stage_copy(
    source: &mut AsyncPgConnection,
    target: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    target_shard: ShardId,
) -> HarvestResult<()> {
    assert_schema_parity(source, target).await?;

    let execution = {
        let row: Option<JsonRow> = diesel::sql_query(
            "SELECT to_jsonb(e) AS payload FROM harvest_workflow_executions e WHERE e.id = $1",
        )
        .bind::<SqlUuid, _>(exec_id.as_uuid())
        .get_result(source)
        .await
        .optional_row()?;
        row.ok_or_else(|| HarvestError::NotFound(exec_id.to_string()))?
            .payload
    };

    let events = read_json(
        source,
        "SELECT COALESCE(jsonb_agg(jsonb_build_object( \
             'workflow_exec_id', ev.workflow_exec_id, \
             'event_id', ev.event_id, \
             'event_type', ev.event_type, \
             'event_data', ev.event_data, \
             'timestamp', ev.timestamp) ORDER BY ev.event_id), '[]'::jsonb) AS payload \
         FROM harvest_events ev WHERE ev.workflow_exec_id = $1",
        exec_id,
    )
    .await?;

    let timers = read_json(source, STAGED_TIMERS_SQL, exec_id).await?;

    let signals = read_json(source, STAGED_SIGNALS_SQL, exec_id).await?;

    let payload_refs = read_json(
        source,
        "SELECT COALESCE(jsonb_agg(to_jsonb(p)), '[]'::jsonb) AS payload \
         FROM harvest_payload_refs p WHERE p.workflow_exec_id = $1",
        exec_id,
    )
    .await?;

    // Author-emitted `ctx.logger()` lines. They are copied, not left
    // behind, for a privacy reason as much as an operational one. They are
    // free text, so a classic PII sink. `erase.rs` scrubs them via the
    // execution's own shard. Logs left on the source would be out of reach
    // of an erasure issued against the run.
    let workflow_logs = read_json(
        source,
        "SELECT COALESCE(jsonb_agg(to_jsonb(l)), '[]'::jsonb) AS payload \
         FROM harvest_workflow_logs l WHERE l.workflow_exec_id = $1",
        exec_id,
    )
    .await?;

    // Issue #1996: the agent cost ledger moves with the run. The usage
    // report skips the sealed source, so a row left there drops out.
    let llm_ledger = read_json(
        source,
        "SELECT COALESCE(jsonb_agg(to_jsonb(l)), '[]'::jsonb) AS payload \
         FROM harvest_llm_ledger l WHERE l.workflow_exec_id = $1",
        exec_id,
    )
    .await?;
    // Durable stream chunks (issue #1974). Copied for the same reason as
    // the logs: they are author output, and erasure must reach them on
    // the execution's own shard.
    let stream_chunk_pages = read_stream_chunk_pages(source, exec_id, -1).await?;

    // The parked workflow task, captured but NOT staged (see the doc
    // comment). `to_jsonb` keeps every column, including the sticky hint and
    // the concurrency key, so the restored row is the one that was parked.
    let staged_task: Option<Value> = {
        let row: Option<NullableJsonRow> = diesel::sql_query(STAGED_TASK_SQL)
            .bind::<SqlUuid, _>(exec_id.as_uuid())
            .get_result(source)
            .await
            .optional_row()?;
        row.and_then(|r| r.payload)
    };

    Box::pin(target.transaction::<(), HarvestError, _>(async |conn| {
        // On a REVERSE migration (A -> B -> A) the target is a shard this
        // run has already lived on. So it holds A's `MIGRATED` seal: the
        // forwarding pointer that every id routed to A resolves through.
        // Staging replaces that row, so the pointer is carried onto the
        // staged copy and kept there until activation clears it.
        //
        // Without this, ids routed to A would stop at an inert `MIGRATING`
        // copy for the whole staging window, and not reach live B. An abort
        // would delete even that copy. The execution would then have no row
        // on its origin shard at all: an id that resolves nowhere.
        let prior_seal = existing_seal(&mut *conn, exec_id).await?;
        discard_staged_copy(&mut *conn, exec_id).await?;

        // A retained terminal copy of an UNRELATED execution can already
        // hold the target's active-uniqueness slot for this business key
        // (issue #1317). Reconciliation lets a fresh run start on a shard
        // the key was released on. An old terminal row for the same key can
        // still stay behind on a shard the key visited earlier. Migrating
        // that fresh run onward to the old row's shard must not collide
        // with it.
        //
        // Vacate it exactly like a fresh start replacing a terminal
        // prior does elsewhere (`replace_execution`): seal it
        // `CONTINUED_AS_NEW`. That drops it out of the partial index
        // without touching this migration's own row or its completion
        // timestamp.
        //
        // The seal must be reversible (issue #1317).
        // Staging can succeed while verification or cutover later
        // aborts. The vacated row must then return to exactly the
        // state it had, not stay misreported as a continuation that
        // never happened. `staging_vacated_state` carries that prior
        // state so `discard_staged_copy_restoring_seal` can restore it
        // on abort. A successful `activate_target` just clears the
        // marker, leaving the seal in place.
        //
        // A row that is genuinely live here (RUNNING, PAUSED,
        // MIGRATING, or an unreleased MIGRATED seal) is left untouched.
        // That is a real conflict, not stale history. The insert below
        // fails loudly against it instead of silently displacing a live
        // run.
        let stale_target_row: Option<StaleTargetRow> = diesel::sql_query(
            "SELECT id, state FROM harvest_workflow_executions \
              WHERE workflow_name = $1 AND workflow_id = $2 AND id != $3 \
                AND state NOT IN ('CONTINUED_AS_NEW', 'TERMINATED') \
                AND migrated_run_terminal_at IS NULL \
              FOR UPDATE",
        )
        .bind::<Text, _>(execution["workflow_name"].as_str().unwrap_or_default())
        .bind::<Text, _>(execution["workflow_id"].as_str().unwrap_or_default())
        .bind::<SqlUuid, _>(exec_id.as_uuid())
        .get_result(&mut *conn)
        .await
        .optional_row()?;

        if let Some(stale) = stale_target_row
            && !matches!(
                stale.state.as_str(),
                "RUNNING" | "PAUSED" | "MIGRATING" | "MIGRATED"
            )
        {
            // `staging_vacated_by` names the execution THIS staging is for,
            // i.e. the row that will occupy the slot this vacate frees
            // (issue #1596). Set in the SAME statement as the vacate
            // itself, so the link is exactly as durable as the vacate: no
            // cross-database write, no retry race. `activate_target` reads
            // it back to finalize this row's marker with a direct match on
            // the execution id, no inference or business-key ambiguity
            // possible.
            diesel::sql_query(
                "UPDATE harvest_workflow_executions \
                  SET state = 'CONTINUED_AS_NEW', staging_vacated_state = $2, \
                      staging_vacated_by = $3 \
                  WHERE id = $1",
            )
            .bind::<SqlUuid, _>(stale.id)
            .bind::<Text, _>(&stale.state)
            .bind::<SqlUuid, _>(exec_id.as_uuid())
            .execute(&mut *conn)
            .await
            .map_err(database_error)?;
        }

        // `migrated_from_shards` gets its new hop stamped HERE, at staging
        // time. It is not deferred to `activate_target`'s
        // `MIGRATING -> RUNNING` update.
        //
        // Termination is an operator override with no state-precondition
        // filter. It accepts a `MIGRATING` row and can seal this copy
        // `TERMINATED` before activation ever runs. A history appended
        // only on activation would then leave the array empty. That is
        // indistinguishable, to retention, from a row that never moved.
        // Stamping the hop in this same INSERT closes that window
        // completely, for every staged copy, from the instant it exists.
        //
        // The appended value is this row's OWN current `shard_id`. It is
        // read back out of `$1`, the same `to_jsonb(e)` snapshot the
        // rest of the copy is built from. At staging time that is
        // unambiguous: the row has not moved yet, so its `shard_id`
        // names exactly the shard being staged FROM.
        //
        // `NULLIF(..., 'null'::jsonb)` guards a SQL-NULL column, not an
        // absent key. `to_jsonb(e)` renders a NULL `migrated_from_shards`
        // column as the JSON literal `null`, still present under its
        // key. That value is not SQL NULL, so a plain `COALESCE` never
        // sees it and passes it straight through. Concatenating an
        // array onto a JSON `null` scalar with `||` does not error. It
        // silently produces `[null, shard_id]`. Any later reader then
        // rejects that as an undecodable residence history.
        diesel::sql_query(
            "INSERT INTO harvest_workflow_executions \
                     SELECT * FROM jsonb_populate_record( \
                         NULL::harvest_workflow_executions, \
                         $1::jsonb || jsonb_build_object( \
                             'shard_id', $2::int, \
                             'state', 'MIGRATING', \
                             'migrated_to_shard', $3::int, \
                             'migrated_at', $4::timestamptz, \
                             'migrated_from_shards', \
                                 COALESCE( \
                                     NULLIF($1::jsonb -> 'migrated_from_shards', 'null'::jsonb), \
                                     '[]'::jsonb) \
                                     || to_jsonb(($1::jsonb ->> 'shard_id')::int)))",
        )
        .bind::<Jsonb, _>(&execution)
        .bind::<Integer, _>(target_shard.as_i32())
        .bind::<Nullable<Integer>, _>(prior_seal.map(|(shard, _)| shard))
        .bind::<Nullable<Timestamptz>, _>(prior_seal.map(|(_, at)| at).to_diesel())
        .execute(&mut *conn)
        .await
        .map_err(database_error)?;

        diesel::sql_query(
            "INSERT INTO harvest_events \
                         (workflow_exec_id, event_id, event_type, event_data, timestamp) \
                     SELECT workflow_exec_id, event_id, event_type, event_data, \"timestamp\" \
                     FROM jsonb_to_recordset($1::jsonb) AS r( \
                         workflow_exec_id uuid, event_id integer, event_type text, \
                         event_data jsonb, \"timestamp\" timestamptz) \
                     ORDER BY event_id",
        )
        .bind::<Jsonb, _>(&events)
        .execute(&mut *conn)
        .await
        .map_err(database_error)?;

        for (table, rows) in [
            ("harvest_timers", &timers),
            ("harvest_signals", &signals),
            ("harvest_payload_refs", &payload_refs),
            ("harvest_llm_ledger", &llm_ledger),
        ] {
            diesel::sql_query(format!(
                "INSERT INTO {table} SELECT * FROM \
                         jsonb_populate_recordset(NULL::{table}, $1::jsonb)"
            ))
            .bind::<Jsonb, _>(rows)
            .execute(&mut *conn)
            .await
            .map_err(database_error)?;
        }

        // `harvest_workflow_logs` gets an EXPLICIT column list, for exactly
        // the reason `harvest_events` does: its `id` is a shard-local
        // `BIGSERIAL`. Two independent sequences hand out the same small
        // integers. So the source's value could collide with a row the
        // target already has. Worse, it could land in a gap WITHOUT
        // advancing the target's sequence. A later log insert on the target
        // then collides with the copy. So the target mints the id. `seq`
        // stays, and it is the per-execution ordering that carries the
        // meaning.
        diesel::sql_query(
            "INSERT INTO harvest_workflow_logs \
                 (workflow_exec_id, seq, level, message, occurred_at) \
             SELECT workflow_exec_id, seq, level, message, occurred_at \
             FROM jsonb_to_recordset($1::jsonb) AS r( \
                 workflow_exec_id uuid, seq bigint, level text, \
                 message text, occurred_at timestamptz) \
             ORDER BY seq",
        )
        .bind::<Jsonb, _>(&workflow_logs)
        .execute(&mut *conn)
        .await
        .map_err(database_error)?;

        insert_stream_chunk_pages(&mut *conn, &stream_chunk_pages).await?;

        Ok(())
    }))
    .await?;

    diesel::sql_query(
        "UPDATE harvest_shard_migrations SET staged_task = $2, updated_at = NOW() \
          WHERE execution_id = $1",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .bind::<Nullable<Jsonb>, _>(staged_task)
    .execute(source)
    .await
    .map_err(database_error)?;

    set_phase(
        source,
        exec_id,
        MigrationPhase::Pending,
        MigrationPhase::Copied,
    )
    .await
}
