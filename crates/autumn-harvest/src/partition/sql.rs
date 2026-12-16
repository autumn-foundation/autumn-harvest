//! SQL helpers that the layout changes share, and the session limits.

#[cfg(feature = "db")]
use super::catalog::BoolRow;
#[cfg(feature = "db")]
use super::catalog::TextRow;
#[cfg(feature = "db")]
use crate::error::HarvestError;
#[cfg(feature = "db")]
use crate::error::HarvestResult;
#[cfg(feature = "db")]
use crate::error::database_error;
#[cfg(feature = "db")]
use diesel::sql_types::Nullable;
#[cfg(feature = "db")]
use diesel::sql_types::Text;
#[cfg(feature = "db")]
use diesel_async::AsyncPgConnection;
#[cfg(feature = "db")]
use diesel_async::RunQueryDsl;

/// Definitions of every non-constraint index on `harvest_events`, verbatim.
///
/// Replayed against the partitioned parent, each becomes a partitioned index
/// that Postgres propagates to every partition. So a later migration that
/// adds an index needs no change here.
#[cfg(feature = "db")]
pub(super) async fn capture_index_defs(conn: &mut AsyncPgConnection) -> HarvestResult<Vec<String>> {
    let rows = diesel::sql_query(
        "SELECT pg_get_indexdef(i.indexrelid) AS v
           FROM pg_index i
           JOIN pg_class c ON c.oid = i.indrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE c.relname = 'harvest_events' AND n.nspname = current_schema()
            AND NOT EXISTS (
                SELECT 1 FROM pg_constraint con WHERE con.conindid = i.indexrelid
            )",
    )
    .load::<TextRow>(conn)
    .await
    .map_err(database_error)?;
    Ok(rows.into_iter().map(|r| r.v).collect())
}

/// The `harvest_event_cohort` body with `width` baked in as a literal.
///
/// Regenerating the function is how the operator's width choice reaches the
/// append path without a per-row config lookup.
#[must_use]
pub fn cohort_function_sql(width_secs: i64) -> String {
    let width = width_secs.max(1);
    // A NAMED dollar tag, not `$$`. This definition sits in a larger script
    // beside a `DO` block. An anonymous tag there would end at the first
    // nested `$$`, not at its own.
    format!(
        "CREATE OR REPLACE FUNCTION harvest_event_cohort(ts TIMESTAMPTZ)\n\
         RETURNS TIMESTAMPTZ LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $harvest_cohort_fn$\n    \
         SELECT to_timestamp(floor(extract(epoch FROM $1) / {width}) * {width})\n\
         $harvest_cohort_fn$"
    )
}

/// Double-quote an identifier, escaping embedded quotes.
// Same gating as `compare_partitions`: every caller is behind `db`, and the
// escaping test is behind `test`.
#[cfg(any(feature = "db", test))]
pub fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Truncate `s` to at most `max_bytes` bytes, on a `char` boundary.
///
/// Postgres identifiers are conventionally ASCII. But truncating blindly at
/// a byte offset could still split a multi-byte `char` in a quoted
/// identifier and produce invalid UTF-8. Used only by
/// [`bounded_rename_name`]'s Rust-side truncation. The PL/pgSQL path's
/// `left()` is Postgres's own encoding-aware truncation and needs no
/// equivalent.
#[cfg(any(feature = "db", test))]
pub(super) fn truncate_ident(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Rust-side equivalent of [`bounded_rename_fn_sql`] for
/// [`disable_partitioning`], which renames via individual `exec()` calls
/// rather than embedded PL/pgSQL.
///
/// `table` is `None` for an index/relation name. That case checks
/// schema-scoped uniqueness against `pg_class`. `table` is
/// `Some(table_name)` for a constraint name, checked against
/// `pg_constraint.conrelid` and scoped to that one table. See
/// [`bounded_rename_fn_sql`] for why a bare `base || suffix` is unsafe at
/// Postgres's 63-byte identifier limit.
///
/// A constraint candidate free in `pg_constraint` is not
/// necessarily free to rename to. `ALTER TABLE ... RENAME CONSTRAINT`
/// also renames the constraint's backing index, scoped schema-wide in
/// `pg_class`, not per-table. An unrelated relation already holding that
/// name would then make the rename fail on a collision this check never
/// saw. Checked against both catalogs now, matching
/// [`bounded_rename_fn_sql`]'s identical fix for the same gap.
#[cfg(feature = "db")]
pub(super) async fn bounded_rename_name(
    conn: &mut AsyncPgConnection,
    table: Option<&str>,
    base: &str,
    suffix: &str,
) -> HarvestResult<String> {
    let max_base = 63usize.saturating_sub(suffix.len());
    let mut disambig: u32 = 0;
    loop {
        let candidate = if disambig == 0 {
            format!("{}{suffix}", truncate_ident(base, max_base))
        } else {
            let tag = disambig.to_string();
            let room = max_base.saturating_sub(tag.len() + 1).max(1);
            format!("{}_{tag}{suffix}", truncate_ident(base, room))
        };
        let taken = match table {
            Some(table) => {
                diesel::sql_query(
                    "SELECT EXISTS (
                         SELECT 1 FROM pg_constraint
                          WHERE conrelid = ($1::text)::regclass AND conname = $2
                     ) OR EXISTS (
                         SELECT 1 FROM pg_class c
                           JOIN pg_namespace n ON n.oid = c.relnamespace
                          WHERE n.nspname = current_schema() AND c.relname = $2
                     ) AS v",
                )
                .bind::<Text, _>(table)
                .bind::<Text, _>(&candidate)
                .get_result::<BoolRow>(conn)
                .await
            }
            None => {
                diesel::sql_query(
                    "SELECT EXISTS (
                         SELECT 1 FROM pg_class c
                           JOIN pg_namespace n ON n.oid = c.relnamespace
                          WHERE n.nspname = current_schema() AND c.relname = $1
                     ) AS v",
                )
                .bind::<Text, _>(&candidate)
                .get_result::<BoolRow>(conn)
                .await
            }
        }
        .map_err(database_error)?
        .v;
        if !taken {
            return Ok(candidate);
        }
        disambig += 1;
        if disambig > 1000 {
            return Err(HarvestError::Database(format!(
                "could not find a free name for {base} after 1000 attempts"
            )));
        }
    }
}

#[cfg(feature = "db")]
pub async fn exec(conn: &mut AsyncPgConnection, sql: &str) -> HarvestResult<()> {
    diesel::sql_query(sql)
        .execute(conn)
        .await
        .map_err(|e| HarvestError::Database(format!("{e} (while running: {sql})")))?;
    Ok(())
}

/// The session limits in force before [`switch_off_session_limits`].
#[cfg(feature = "db")]
#[derive(diesel::QueryableByName)]
struct SessionLimits {
    #[diesel(sql_type = Text)]
    statement: String,
    #[diesel(sql_type = Text)]
    lock: String,
    /// `None` before PostgreSQL 17, which has no `transaction_timeout`.
    #[diesel(sql_type = Nullable<Text>)]
    transaction: Option<String>,
}

/// Switch off the session statement and transaction limits for the current
/// transaction only (issue #1788). Returns the limits it replaced.
///
/// A drain pass can run longer than a role limit. A limit there would stop
/// every pass, so the backlog would never shrink. `transaction_timeout`
/// exists only on PostgreSQL 17 or later. The guard skips it on an earlier
/// server, where `set_config` would fail on the unknown name.
///
/// Inside a caller's transaction, Diesel runs this transaction as a
/// savepoint. `RELEASE SAVEPOINT` keeps a `SET LOCAL`, so the success path
/// must call [`restore_session_limits`]. A rollback undoes the change itself.
#[cfg(feature = "db")]
async fn switch_off_session_limits(conn: &mut AsyncPgConnection) -> HarvestResult<SessionLimits> {
    let prior = diesel::sql_query(
        "SELECT current_setting('statement_timeout') AS \"statement\", \
         current_setting('lock_timeout') AS \"lock\", \
         current_setting('transaction_timeout', true) AS \"transaction\"",
    )
    .get_result::<SessionLimits>(conn)
    .await
    .map_err(database_error)?;
    exec(conn, "SET LOCAL statement_timeout = 0").await?;
    if prior.transaction.is_some() {
        exec(conn, "SET LOCAL transaction_timeout = 0").await?;
    }
    Ok(prior)
}

/// Run `body` with the session limits switched off, inside the caller's
/// transaction (issue #1788).
///
/// Only a success restores the limits. An error aborts the transaction, so
/// a restore would fail too and hide the cause. The rollback that follows
/// the error restores the limits instead.
#[cfg(feature = "db")]
pub(super) async fn with_session_limits_off<T>(
    conn: &mut AsyncPgConnection,
    body: impl AsyncFnOnce(&mut AsyncPgConnection) -> HarvestResult<T>,
) -> HarvestResult<T> {
    let prior = switch_off_session_limits(conn).await?;
    let value = body(conn).await?;
    restore_session_limits(conn, &prior).await?;
    Ok(value)
}

/// Run one statement through [`with_session_limits_off`]. Tests use it
/// (issue #1788). Call it inside a transaction.
///
/// # Errors
///
/// The statement's error, or an error of the limit switch.
#[cfg(feature = "db")]
#[doc(hidden)]
pub async fn exec_with_session_limits_off(
    conn: &mut AsyncPgConnection,
    sql: &str,
) -> HarvestResult<()> {
    with_session_limits_off(conn, async |conn| exec(conn, sql).await).await
}

/// Put back the limits that [`switch_off_session_limits`] replaced. Also
/// restores `lock_timeout`, which a drain step can set.
#[cfg(feature = "db")]
async fn restore_session_limits(
    conn: &mut AsyncPgConnection,
    prior: &SessionLimits,
) -> HarvestResult<()> {
    diesel::sql_query(
        "SELECT set_config('statement_timeout', $1, true), set_config('lock_timeout', $2, true)",
    )
    .bind::<Text, _>(&prior.statement)
    .bind::<Text, _>(&prior.lock)
    .execute(conn)
    .await
    .map_err(database_error)?;
    if let Some(transaction) = &prior.transaction {
        diesel::sql_query("SELECT set_config('transaction_timeout', $1, true)")
            .bind::<Text, _>(transaction)
            .execute(conn)
            .await
            .map_err(database_error)?;
    }
    Ok(())
}

#[cfg(feature = "db")]
pub(super) async fn scalar_bool(conn: &mut AsyncPgConnection, sql: &str) -> HarvestResult<bool> {
    Ok(diesel::sql_query(sql)
        .get_result::<BoolRow>(conn)
        .await
        .map_err(database_error)?
        .v)
}
