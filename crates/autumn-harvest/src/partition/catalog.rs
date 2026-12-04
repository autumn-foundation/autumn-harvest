//! Layout detection and the partition catalog.

#[cfg(feature = "db")]
use super::cohort::parse_cohort_width;
#[cfg(feature = "db")]
use super::cohort::parse_partition_bound;
#[cfg(feature = "db")]
use super::config::EventLayout;
#[cfg(any(feature = "db", test))]
use super::config::PartitionInfo;
#[cfg(feature = "db")]
use super::sql::exec;
#[cfg(feature = "db")]
use crate::error::HarvestError;
#[cfg(feature = "db")]
use crate::error::HarvestResult;
#[cfg(feature = "db")]
use crate::error::database_error;
#[cfg(feature = "db")]
use diesel::sql_types::BigInt;
#[cfg(feature = "db")]
use diesel::sql_types::Bool;
#[cfg(feature = "db")]
use diesel::sql_types::Nullable;
#[cfg(feature = "db")]
use diesel::sql_types::Text;
#[cfg(feature = "db")]
use diesel::sql_types::Timestamptz;
#[cfg(feature = "db")]
use diesel::sql_types::Uuid as SqlUuid;
#[cfg(feature = "db")]
use diesel_async::AsyncConnection;
#[cfg(feature = "db")]
use diesel_async::AsyncPgConnection;
#[cfg(feature = "db")]
use diesel_async::RunQueryDsl;
#[cfg(feature = "db")]
use jiff::Timestamp;

#[cfg(feature = "db")]
#[derive(diesel::QueryableByName)]
pub(super) struct TextRow {
    #[diesel(sql_type = Text)]
    pub(super) v: String,
}

#[cfg(feature = "db")]
#[derive(diesel::QueryableByName)]
pub(super) struct UuidRow {
    #[diesel(sql_type = SqlUuid)]
    pub(super) id: uuid::Uuid,
}

#[cfg(feature = "db")]
#[derive(diesel::QueryableByName)]
pub(super) struct BoolRow {
    #[diesel(sql_type = Bool)]
    pub(super) v: bool,
}

#[cfg(feature = "db")]
#[derive(diesel::QueryableByName)]
pub(super) struct CohortCountRow {
    #[diesel(sql_type = Nullable<Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    pub(super) v: Option<Timestamp>,
    #[diesel(sql_type = BigInt)]
    pub(super) n: i64,
}

/// Report the current `harvest_events` layout for this shard.
///
/// Shard-local by construction: a shard is a database, and this reads that
/// database's own catalog.
///
/// # Errors
///
/// [`HarvestError::Database`] if the catalog query fails.
#[cfg(feature = "db")]
pub async fn detect_layout(conn: &mut AsyncPgConnection) -> HarvestResult<EventLayout> {
    let relkind = diesel::sql_query(
        "SELECT c.relkind::text AS v
           FROM pg_class c
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE c.relname = 'harvest_events' AND n.nspname = current_schema()",
    )
    .get_result::<TextRow>(conn)
    .await
    .map_err(database_error)?;

    if relkind.v != "p" {
        return Ok(EventLayout::Unpartitioned);
    }
    Ok(EventLayout::Partitioned {
        cohort_width_secs: deployed_cohort_width(conn).await?,
    })
}

/// Read the cohort width back out of the deployed `harvest_event_cohort`
/// function rather than trusting a caller-supplied value.
///
/// The function body is the single source of truth, because it stamps rows.
/// A mismatch between it and a config value would tear an execution's
/// history across partitions. Deriving the width from it makes that
/// impossible.
#[cfg(feature = "db")]
async fn deployed_cohort_width(conn: &mut AsyncPgConnection) -> HarvestResult<i64> {
    let body = diesel::sql_query(
        "SELECT pg_get_functiondef(p.oid) AS v
           FROM pg_proc p
           JOIN pg_namespace n ON n.oid = p.pronamespace
          WHERE p.proname = 'harvest_event_cohort' AND n.nspname = current_schema()",
    )
    .get_result::<TextRow>(conn)
    .await
    .map_err(database_error)?;

    parse_cohort_width(&body.v).ok_or_else(|| {
        HarvestError::Database(
            "harvest_event_cohort() does not have the expected epoch-floor body; \
             the partition layout cannot be trusted"
                .to_string(),
        )
    })
}

/// List every partition of `harvest_events`, oldest cohort first.
///
/// Returns an empty vector on an unpartitioned deployment.
///
/// # Errors
///
/// [`HarvestError::Database`] if the catalog query fails.
#[cfg(feature = "db")]
pub async fn list_partitions(conn: &mut AsyncPgConnection) -> HarvestResult<Vec<PartitionInfo>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = Text)]
        name: String,
        #[diesel(sql_type = Text)]
        bound: String,
    }

    // `pg_get_expr` renders a bound's timestamp literals in the session's
    // `DateStyle`, not a fixed format — issue #1270 item 15. The parser
    // below accepts only ISO year-first forms. A connection (or a pooler
    // that inherited a non-default setting) using, say, `SQL, DMY` would
    // parse every finite bound as `None`. Existing cohorts would then fail
    // the exact-bound check. `ensure_partitions` would error on every tick,
    // and the sweeper would treat bounded partitions as unbounded rather
    // than reclaiming them. `SET LOCAL` inside an explicit transaction
    // scopes the override to this one query, so it never leaks onto a
    // pooled connection reused for something else afterward.
    //
    // That scoping argument holds only when this call opens
    // the outer transaction itself. Diesel implements a nested
    // `.transaction()` as a `SAVEPOINT`, and `RELEASE SAVEPOINT` does not
    // undo a `SET LOCAL` made inside it — only `ROLLBACK TO SAVEPOINT`
    // does. A caller that already had `conn` inside a transaction would see
    // `DateStyle` silently pinned to `ISO, MDY` for the rest of it. Capture
    // the prior value first and restore it, inside this same savepoint,
    // before returning.
    let rows = Box::pin(conn.transaction::<Vec<Row>, HarvestError, _>(async |conn| {
        let prior = diesel::sql_query("SELECT current_setting('DateStyle') AS v")
            .get_result::<TextRow>(conn)
            .await
            .map_err(database_error)?
            .v;
        exec(conn, "SET LOCAL DateStyle = 'ISO, MDY'").await?;
        let rows = diesel::sql_query(
            "SELECT child.relname AS name,
                    pg_get_expr(child.relpartbound, child.oid) AS bound
               FROM pg_inherits i
               JOIN pg_class parent ON parent.oid = i.inhparent
               JOIN pg_class child  ON child.oid  = i.inhrelid
               JOIN pg_namespace n  ON n.oid = parent.relnamespace
              WHERE parent.relname = 'harvest_events' AND n.nspname = current_schema()",
        )
        .load::<Row>(conn)
        .await
        .map_err(database_error)?;
        exec(
            conn,
            &format!("SET LOCAL DateStyle = '{}'", prior.replace('\'', "''")),
        )
        .await?;
        Ok(rows)
    }))
    .await?;

    let mut out: Vec<PartitionInfo> = rows
        .into_iter()
        .map(|r| {
            let (lower, upper, is_default) = parse_partition_bound(&r.bound);
            PartitionInfo {
                name: r.name,
                lower,
                upper,
                is_default,
            }
        })
        .collect();
    out.sort_by(compare_partitions);
    Ok(out)
}

/// Sweep order: oldest closed cohort first, with the `DEFAULT` partition last.
///
/// `DEFAULT` sorting last is load-bearing, not cosmetic. It is the one
/// partition that must never be dropped. An append whose cohort has no
/// partition lands there instead of failing. So a bounded sweep must never
/// spend its budget reaching it.
///
/// [`list_partitions`] and its unit test share this one comparator. A test
/// that re-implements the ordering it guards only tests the copy.
// `list_partitions` is gated on `db`, and its unit test on `test`. Without
// this gate the function is dead code in a `--no-default-features` build.
// Dependent crates (autumn-harvest-sqlite) compile the library that way.
#[cfg(any(feature = "db", test))]
pub(super) fn compare_partitions(a: &PartitionInfo, b: &PartitionInfo) -> std::cmp::Ordering {
    a.is_default
        .cmp(&b.is_default)
        .then(a.upper.cmp(&b.upper))
        .then(a.name.cmp(&b.name))
}
