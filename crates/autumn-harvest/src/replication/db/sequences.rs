//! Sequence advance after a promotion.

use diesel::sql_types::{BigInt, Text};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};

use crate::error::{HarvestResult, database_error};

use super::super::{PROMOTE_STATEMENT_TIMEOUT_MS, qualified, quote_ident};

#[derive(diesel::QueryableByName)]
struct SerialColumn {
    #[diesel(sql_type = Text)]
    table_schema: String,
    #[diesel(sql_type = Text)]
    table_name: String,
    #[diesel(sql_type = Text)]
    column_name: String,
    #[diesel(sql_type = Text)]
    sequence_schema: String,
    #[diesel(sql_type = Text)]
    sequence_name: String,
    /// `pg_sequences.increment_by`. Negative for a descending sequence
    /// (finding 11) — see [`advance_sequences_in_transaction`].
    #[diesel(sql_type = BigInt)]
    increment_by: i64,
    /// `pg_sequences.min_value`: the ascending floor, used in place of a
    /// hardcoded `1` (finding 11).
    #[diesel(sql_type = BigInt)]
    min_value: i64,
    /// `pg_sequences.max_value`: the descending ceiling.
    #[diesel(sql_type = BigInt)]
    max_value: i64,
}

#[derive(diesel::QueryableByName)]
struct SetvalRow {
    #[diesel(sql_type = BigInt)]
    value: i64,
}

/// Advance every sequence to match the data — the mandatory step after
/// promoting a **logical** standby.
///
/// Logical replication copies rows; it does **not** copy sequence values.
/// A promoted logical standby holds a full copy of `harvest_events`. But
/// `harvest_events_id_seq` still sits where it was when the subscription
/// was created. So the very first append of the new primary collides with
/// an already-replicated primary key. The failure is immediate, total, and
/// mystifying on first sight. So this ships as a function the runbook
/// calls, not as a sentence in the runbook that may go unread.
///
/// Physical (streaming) replicas do not need this — they replicate the
/// WAL itself, sequences included. Running it there is harmless. The
/// target folds in `last_value` rather than using the table's extreme
/// value alone. So a sequence already ahead of its table's data is
/// left where it is, never rewound. See the statement below for why
/// "ahead of the table" is an ordinary, expected state rather than
/// corruption.
///
/// # Scope
///
/// **Every** sequence whose owning relation is an ordinary or partitioned
/// table in the connection's `current_schema()`, not only Harvest's. A
/// promoted primary with any stale sequence is broken. The tables of an
/// embedder carry the identical hazard. The `FOR ALL TABLES` publication
/// of the topology doc replicates them too. A helper that fixed only
/// `harvest_*` would leave the operator with a half-promoted database and
/// no signal. Every sequence it touches is returned, so the scope is
/// visible rather than assumed.
///
/// # Why the relation-kind filter is a security control
///
/// `relkind IN ('r','p')` is **not** tidiness. A sequence can be
/// `ALTER SEQUENCE ... OWNED BY <view>.<column>`, and Postgres accepts it.
/// Without the filter a view reaches the `FROM {tbl}` below. Its query
/// body, volatile functions included, then **executes** on the DR
/// connection of the operator. That is the highest-privilege connection
/// anyone opens all quarter. It runs during an incident, on a command
/// whose output nobody reads closely. Anyone with `CREATE` in the schema
/// can plant that view months in advance. The `FOR ALL TABLES` publication
/// even replicates it to the standby. Identifier quoting does not help,
/// because the names of the attacker are already ordinary identifiers.
///
/// Names are quoted with [`quote_ident`] and schema-qualified with
/// [`qualified`] — see those for why screening and unqualified names were
/// both wrong.
///
/// Returns each `(qualified sequence, new_value)` pair it set, so the
/// runbook step has evidence to paste into the incident log.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn advance_sequences_after_promotion(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<Vec<(String, i64)>> {
    Box::pin(
        conn.transaction::<_, crate::error::HarvestError, _>(async move |conn| {
            advance_sequences_in_transaction(conn).await
        }),
    )
    .await
}

/// The body of [`advance_sequences_after_promotion`], inside a transaction.
///
/// The transaction exists for `SET LOCAL`. Outside a transaction block
/// Postgres **ignores** it, with only a `WARNING`. Verified: issued
/// standalone, `statement_timeout` reads back as `0`. The documented
/// ceiling was then silently absent. A `MAX()` scan on a large or blocked
/// table could hang the promotion past the RTO budget with no signal.
///
/// It does **not** make the promotion atomic. Never describe it so.
/// `setval` is explicitly non-transactional in Postgres, so a rollback
/// does not rewind the sequences already advanced. The returned list
/// remains the record of what actually changed.
async fn advance_sequences_in_transaction(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<Vec<(String, i64)>> {
    // Promotion sits on the RTO critical path. `MAX(col)` on a serial
    // column with no index is a full sequential scan of a cold table on a
    // freshly promoted standby. Bound it. A timeout names the table it
    // gave up on, and an operator can act on that. An unbounded hang
    // inside a 15-minute RTO budget looks like a wedge.
    diesel::sql_query(format!(
        "SET LOCAL statement_timeout = '{PROMOTE_STATEMENT_TIMEOUT_MS}ms'"
    ))
    .execute(conn)
    .await
    .map_err(database_error)?;

    // `tn.nspname` names the OWNING TABLE's schema, not `sn.nspname`,
    // the sequence's own schema (finding 5). Postgres keeps an owned
    // sequence in the same schema as its table. The two schemas never
    // diverge in practice. This filter still names the table, since
    // promotion advances sequences for tables in the current schema.
    // The choice keeps intent clear, even though it behaves the same
    // as filtering on the sequence today.
    let columns: Vec<SerialColumn> = diesel::sql_query(
        "SELECT tn.nspname::text AS table_schema, \
                c.relname::text  AS table_name, \
                a.attname::text  AS column_name, \
                sn.nspname::text AS sequence_schema, \
                s.relname::text  AS sequence_name, \
                sq.increment_by  AS increment_by, \
                sq.min_value     AS min_value, \
                sq.max_value     AS max_value \
         FROM pg_class s \
         JOIN pg_depend d ON d.objid = s.oid AND d.classid = 'pg_class'::regclass \
         JOIN pg_class c ON c.oid = d.refobjid \
         JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = d.refobjsubid \
         JOIN pg_namespace sn ON sn.oid = s.relnamespace \
         JOIN pg_namespace tn ON tn.oid = c.relnamespace \
         JOIN pg_sequences sq \
              ON sq.schemaname = sn.nspname AND sq.sequencename = s.relname \
         WHERE s.relkind = 'S' \
           AND d.refclassid = 'pg_class'::regclass \
           AND d.deptype IN ('a', 'i') \
           AND c.relkind IN ('r', 'p') \
           AND tn.nspname = current_schema()",
    )
    .load(conn)
    .await
    .map_err(database_error)?;

    let mut advanced = Vec::with_capacity(columns.len());
    for col in columns {
        // The first argument of `setval` is `regclass`: a *name*, not a
        // relation reference. So the schema-qualified identifier goes in
        // as a single-quoted literal with any `'` doubled.
        let seq = qualified(&col.sequence_schema, &col.sequence_name);
        let seq_literal = seq.replace('\'', "''");
        let tbl = qualified(&col.table_schema, &col.table_name);
        let ident_col = quote_ident(&col.column_name);

        // `is_called = true` so the NEXT value handed out is one step past
        // whichever bound wins.
        //
        // `pg_sequence_last_value` is in the reduction for a reason. A
        // sequence can legitimately sit AHEAD of the table's extreme
        // value — cached values, a rolled-back transaction, deleted
        // rows. A physical replica replicates sequences already, so on
        // that topology this command is meant to be a no-op. Skipping
        // it would let `setval` *rewind* the sequence and re-issue ids
        // the database already handed out. That is a duplicate-key
        // outage caused by the very command that exists to prevent one.
        // Measured on live Postgres: insert two rows, delete the
        // second, and MAX is 1 while last_value is 2.
        //
        // Branches on `increment_by` (finding 11). An ASCENDING
        // sequence's "furthest issued" value is its MAXIMUM. So the
        // reduction is `GREATEST`, bounded below by `min_value` — never
        // a hardcoded `1`, which can sit outside a custom-bounded
        // sequence's own range. A DESCENDING sequence issues in
        // decreasing order, so "furthest issued" is its MINIMUM. The
        // reduction there is `LEAST` bounded above by `max_value`. Using
        // `GREATEST` unconditionally reset a descending sequence that
        // had issued 100 then 99 back to 100. It re-issued 99 next — a
        // collision from the helper whose purpose is preventing one.
        let sql = if col.increment_by > 0 {
            format!(
                "SELECT setval('{seq_literal}', \
                        GREATEST( \
                            COALESCE((SELECT MAX({ident_col}) FROM {tbl}), {min_value}), \
                            COALESCE(pg_sequence_last_value('{seq_literal}'), {min_value})), \
                        true)::bigint AS value",
                min_value = col.min_value,
            )
        } else {
            format!(
                "SELECT setval('{seq_literal}', \
                        LEAST( \
                            COALESCE((SELECT MIN({ident_col}) FROM {tbl}), {max_value}), \
                            COALESCE(pg_sequence_last_value('{seq_literal}'), {max_value})), \
                        true)::bigint AS value",
                max_value = col.max_value,
            )
        };
        let rows: Vec<SetvalRow> = diesel::sql_query(sql)
            .load(conn)
            .await
            .map_err(database_error)?;
        if let Some(row) = rows.into_iter().next() {
            advanced.push((seq, row.value));
        }
    }
    advanced.sort();
    Ok(advanced)
}
