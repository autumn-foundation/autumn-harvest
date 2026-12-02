//! The workflow list query and its shard fan-out.

use super::children::encode_workflow_list_cursor;
use super::db_access::{PoolConn, acquire_conn};
use super::errors::map_error;
use super::list_filters::{SearchAttrPredicate, WorkflowFilters, WorkflowSortOrder};
use super::state::HarvestApiState;
use super::workflow_list::parse_workflow_filters;
use crate::shard_fanout::{
    self, FanoutRows, FanoutStatus, ShardObservation, UnavailableShard, collect_fanout_rows,
};
use autumn_harvest::error::{HarvestError, HarvestResult, database_error};
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::schema::{harvest_workflow_executions, harvest_workflow_executions_ext};
use autumn_harvest::worker::DbPool;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use diesel::{BoolExpressionMethods, ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff_diesel::ToDiesel;
use serde_json::Value;
use std::collections::BTreeMap;

/// Apply the `min_history_events` threshold filter to a boxed
/// `harvest_workflow_executions` query.
///
/// The filter keeps an execution whose recorded `harvest_events` count is
/// `>= min_events`. It never reads more of a workflow's history than the
/// threshold requires.
///
/// `load_workflows`, `load_stalled_workflows` and the WHERE-clause threshold
/// check in `load_history_bloat_workflows` share it. So all three apply one
/// bounded predicate. They used to hold three hand-copied instances of an
/// unbounded one: `(SELECT COUNT(*) FROM harvest_events WHERE workflow_exec_id
/// = id) >= min_events`.
///
/// # Why `COUNT(*)` was the wrong tool
///
/// A workflow this filter is meant to *find* has an unusually large recorded
/// history. That is exactly the case where `COUNT(*)` is most expensive.
/// Postgres cannot know the threshold is already satisfied until it has
/// counted every single matching row. So a workflow with 500,000 recorded
/// events pays to have all 500,000 counted. It does so merely to answer "yes,
/// that is `>= 10,000`". The profile uses a 5.3M-row `harvest_events` fixture. It
/// holds 5,000 ordinary executions plus 15 long-running ones with 50k-450k
/// events each. `cargo xtask perf history-bloat` builds it, and the
/// artifacts are under `docs/perf-artifacts/history-bloat-filter/`. There,
/// `(SELECT COUNT(*) ...) >= 10000` against a 448,175-event execution reads
/// 3,976 total buffers via a Parallel Index Only Scan. That figure is
/// `pg_stat_statements.total_buffers`. `EXPLAIN (ANALYZE, BUFFERS)` agrees
/// with `shared hit=6 read=3970`. This holds in the current state of the
/// fixture. The access path that Postgres picks for the unbounded scan
/// depends on whether the visibility map of the table is fresh.
/// `docs/performance-history-bloat-filter.md#the-problem` shows a fixture
/// state in which the identical query read 158,593 buffers via a Parallel
/// Seq Scan instead. One fact does not depend on the access path: `COUNT(*)`
/// has no early exit. So every one of the 448,175 matching rows still has to
/// be visited to confirm the threshold.
///
/// # The fix
///
/// `EXISTS (SELECT 1 FROM harvest_events WHERE workflow_exec_id = id ORDER BY
/// event_id OFFSET min_events - 1 LIMIT 1)` is the replacement. It is
/// boolean-equivalent to `COUNT(*) >= min_events` for every `min_events`. That
/// is verified for `0`, `1`, `actual_count - 1`, `actual_count`,
/// `actual_count + 1`, and values far past `actual_count`. But it only reads
/// `min(actual_count, min_events)` rows. On the same fixture it reads 94 total
/// buffers against the identical 448,175-event execution, a 97.64% reduction.
/// It is unchanged for an ordinary, un-bloated execution: 5 buffers either way.
/// Both forms use an Index Only Scan there, since the whole history fits in a
/// handful of rows.
///
/// **The `ORDER BY event_id` is insurance against stale table statistics, not
/// a guaranteed buffer-count win.** Against this fixture's current,
/// freshly-`VACUUM`'d state, dropping the `ORDER BY` costs almost nothing (93
/// buffers vs. 94 -- both via an Index Only Scan, `Heap Fetches: 0`).
/// The visibility map of a table can *not* yet be set by `VACUUM`. Measured
/// against such a table, the identical no-`ORDER BY` query fell back to a
/// plain Seq Scan. It read 2,956,744 non-matching rows first: 88,618 buffers,
/// 228x worse than the `ORDER BY`'d form. An un-set visibility map does not
/// just inflate `Heap Fetches` within a fixed plan. It can also make the
/// planner's *cost estimate* for an Index Only Scan look bad. The planner then
/// rejects that access path shape entirely. `ORDER BY event_id` gives the
/// planner a sort target. The intended composite index is then the correct
/// choice whether or not the visibility map is fresh. `store::load_history`
/// already relies on the same index. The cost is zero when the map is fresh.
/// See `docs/performance-history-bloat-filter.md#why-order-by-is-load-bearing`
/// for the full before/after.
///
/// `min_events == 0` and `min_events == None` both leave `query` unfiltered. A
/// zero threshold is always true for a non-negative count. `None` means the
/// filter was not requested. That matches the old `COUNT(*)` form exactly.
/// `min_events == 0` is handled explicitly rather than emitting `OFFSET -1`,
/// which Postgres rejects.
pub(super) fn apply_min_history_events_filter(
    query: harvest_workflow_executions::BoxedQuery<'_, diesel::pg::Pg>,
    min_events: Option<u64>,
) -> harvest_workflow_executions::BoxedQuery<'_, diesel::pg::Pg> {
    use diesel::dsl::sql;
    use diesel::sql_types::{BigInt, Bool};

    let Some(min_events) = min_events else {
        return query;
    };
    if min_events == 0 {
        return query;
    }
    // `min_events >= 1` here, so `min_events - 1` never underflows.
    let offset = i64::try_from(min_events - 1).unwrap_or(i64::MAX);
    query.filter(
        sql::<Bool>(
            "EXISTS (SELECT 1 FROM harvest_events \
             WHERE workflow_exec_id = harvest_workflow_executions.id \
             ORDER BY event_id OFFSET ",
        )
        .bind::<BigInt, _>(offset)
        .sql(" LIMIT 1)"),
    )
}

/// Apply the legacy `search_attr` containment predicates, the typed
/// `search_attr_filter` comparison/set predicates (issue #506) and the
/// `filter` expressions (issue #1982) to a boxed
/// `harvest_workflow_executions` query. `visibility_query::SqlFilter` holds
/// the SQL for all three.
///
/// All three list loaders share this helper, so each list path filters the
/// same way. Before issue #506, the `no_progress_minutes` (stalled) path
/// ignored every search-attribute filter.
///
/// Every fragment stays on an index path. `@>` (containment) and `?` (key
/// existence) both hit the existing `idx_harvest_we_search` GIN index.
/// Comparison ops narrow on `?`, then recheck a `::numeric` cast. The key is
/// always a *bound* `Text` param (never interpolated), so dynamic keys are
/// injection-safe; the `Cmp` operator literal comes from the fixed `CmpOp` enum.
/// Columns are qualified with `harvest_workflow_executions.` so the fragments
/// are unambiguous inside the stalled loader's correlated-subquery context.
pub(super) fn apply_search_attr_filters<'a>(
    mut query: harvest_workflow_executions::BoxedQuery<'a, diesel::pg::Pg>,
    legacy: &[Value],
    predicates: &[SearchAttrPredicate],
    exprs: &[crate::visibility_query::Expr],
) -> harvest_workflow_executions::BoxedQuery<'a, diesel::pg::Pg> {
    use crate::visibility_query::SqlFilter;

    // Legacy `search_attr=key:value` exact-match containment. Repeated keys
    // narrow the result set (AND).
    for predicate in legacy {
        query = query.filter(SqlFilter::contains(predicate.clone()));
    }
    for predicate in predicates {
        query = query.filter(SqlFilter::from_attr(predicate));
    }
    // The `filter` grammar (issue #1982). Its attribute leaves compile to the
    // same SQL as the predicates above.
    for expr in exprs {
        query = query.filter(SqlFilter::from_expr(expr));
    }
    query
}

/// Whether the default `GET /workflows` list should hide synthetic liveness
/// canary runs (issue #796, AC8).
///
/// Canary rows are excluded by default. A caller that explicitly filters to a
/// canary `workflow_name` opts back in and sees them. Such a name is one that
/// [`autumn_harvest::canary::is_canary_workflow`] matches.
pub(super) fn exclude_canary_from_list(workflow_name: Option<&str>) -> bool {
    !workflow_name.is_some_and(autumn_harvest::canary::is_canary_workflow)
}

/// Apply the synthetic liveness canary list exclusion to a workflow-list query
/// (issue #796, AC8).
///
/// When [`exclude_canary_from_list`] is true, filters out rows whose
/// `workflow_name` starts with the reserved canary prefix, so canary runs never
/// pollute operator views or success-rate dashboards. Uses Postgres
/// `starts_with` on the qualified column so it matches the prefix exactly (no
/// LIKE wildcard ambiguity) and works inside the stalled loader's
/// correlated-subquery context. The prefix is always a *bound* `Text` param,
/// never interpolated.
///
/// A `filter` expression that names a canary workflow with `=` or `IN` also
/// opts back in (issue #1982). Only the canary names that it names pass.
pub(super) fn apply_canary_list_exclusion<'a>(
    query: harvest_workflow_executions::BoxedQuery<'a, diesel::pg::Pg>,
    filters: &WorkflowFilters,
) -> harvest_workflow_executions::BoxedQuery<'a, diesel::pg::Pg> {
    use diesel::dsl::sql;
    use diesel::sql_types::{Array, Bool, Text};

    if !exclude_canary_from_list(filters.workflow_name.as_deref()) {
        return query;
    }
    let named: Vec<String> = filters
        .filter
        .iter()
        .flat_map(crate::visibility_query::workflow_names)
        .filter(|name| autumn_harvest::canary::is_canary_workflow(name))
        .collect();
    let excluded = sql::<Bool>("(NOT starts_with(harvest_workflow_executions.workflow_name, ")
        .bind::<Text, _>(autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX);
    if named.is_empty() {
        query.filter(excluded.sql("))"))
    } else {
        query.filter(
            excluded
                .sql(") OR harvest_workflow_executions.workflow_name = ANY(")
                .bind::<Array<Text>, _>(named)
                .sql("))"),
        )
    }
}

pub async fn load_workflows(
    conn: &mut AsyncPgConnection,
    filters: &WorkflowFilters,
) -> HarvestResult<Vec<WorkflowExecution>> {
    workflow_list_query(filters)
        .select(WorkflowExecution::as_select())
        .load(conn)
        .await
        .map_err(database_error)
}

/// Runs `EXPLAIN` on the default `GET /workflows` query for `raw_query`
/// (issue #1982). Returns one line of the plan for each row.
///
/// A test hook. It parses the query string the same way as the route, and it
/// explains the same SQL that `load_workflows` runs.
///
/// # Errors
///
/// Returns a message when the query string is not valid, or when the
/// database rejects the statement.
#[doc(hidden)]
pub async fn explain_workflow_list(
    conn: &mut AsyncPgConnection,
    raw_query: &str,
) -> Result<Vec<String>, String> {
    let pairs =
        crate::strict_query::decode_or_autumn_error(Some(raw_query)).map_err(|e| e.to_string())?;
    let filters = parse_workflow_filters(&pairs).map_err(|e| e.to_string())?;
    let query = workflow_list_query(&filters).select(WorkflowExecution::as_select());
    Explain(query)
        .load::<String>(conn)
        .await
        .map_err(|e| e.to_string())
}

/// `EXPLAIN` in front of a query.
struct Explain<Q>(Q);

impl<Q: diesel::query_builder::QueryFragment<diesel::pg::Pg>>
    diesel::query_builder::QueryFragment<diesel::pg::Pg> for Explain<Q>
{
    fn walk_ast<'b>(
        &'b self,
        mut out: diesel::query_builder::AstPass<'_, 'b, diesel::pg::Pg>,
    ) -> diesel::QueryResult<()> {
        out.push_sql("EXPLAIN ");
        self.0.walk_ast(out.reborrow())
    }
}

impl<Q> diesel::query_builder::QueryId for Explain<Q> {
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl<Q> diesel::query_builder::Query for Explain<Q> {
    type SqlType = diesel::sql_types::Text;
}

/// Diesel runs only a marked statement type.
impl<Q> diesel::query_dsl::RunQueryDslSupport for Explain<Q> {}

/// Builds the default `GET /workflows` query, with no `SELECT` list.
#[allow(clippy::too_many_lines)]
fn workflow_list_query(
    filters: &WorkflowFilters,
) -> harvest_workflow_executions::BoxedQuery<'static, diesel::pg::Pg> {
    use diesel::dsl::sql;
    use diesel::sql_types::{Bool, Jsonb, Text, Timestamptz, Uuid as SqlUuid};

    // Honor `filters.limit` exactly. Direct callers (e.g. the DAG-runs UI loader
    // `load_dag_runs_from_owning_shard`) render every row returned, so the
    // overflow probe must NOT be baked in here. `load_workflows_from_shards`
    // opts into the `+1` over-fetch by passing a probe filter with `limit + 1`.
    let fetch_limit = filters.limit;

    let mut query = harvest_workflow_executions::table.into_boxed();

    // Apply sort direction (issue #498).
    query = match filters.order {
        WorkflowSortOrder::Desc => query
            .order(harvest_workflow_executions::created_at.desc())
            .then_order_by(harvest_workflow_executions::id.desc()),
        WorkflowSortOrder::Asc => query
            .order(harvest_workflow_executions::created_at.asc())
            .then_order_by(harvest_workflow_executions::id.asc()),
    };
    query = query.limit(fetch_limit);

    // Keyset predicate for cursor-based pagination (issue #498).
    // Uses explicit OR form so it composes cleanly with the boxed query builder.
    if let Some(cursor) = &filters.cursor {
        let ts = cursor.created_at;
        let id = cursor.exec_id;
        query = match filters.order {
            WorkflowSortOrder::Desc => query.filter(
                sql::<Bool>(
                    "(harvest_workflow_executions.created_at, harvest_workflow_executions.id) < (",
                )
                .bind::<Timestamptz, _>(ts.to_diesel())
                .sql(", ")
                .bind::<SqlUuid, _>(id)
                .sql(")"),
            ),
            WorkflowSortOrder::Asc => query.filter(
                sql::<Bool>(
                    "(harvest_workflow_executions.created_at, harvest_workflow_executions.id) > (",
                )
                .bind::<Timestamptz, _>(ts.to_diesel())
                .sql(", ")
                .bind::<SqlUuid, _>(id)
                .sql(")"),
            ),
        };
    }

    if filters.states.is_empty() {
        // Issue #964: a completed migration leaves TWO rows with the same `id`
        // and the same copied `created_at`. One is `MIGRATED` on the source; the
        // other is the live `RUNNING` copy on the target. This listing fans out
        // across every shard. Returning both would show one logical execution
        // twice. Worse, the keyset cursor derives from `(created_at, id)`, which
        // is byte-identical for the two copies. A page boundary between them
        // makes the strict next-page predicate skip the other one permanently.
        // That can leave only the stale `MIGRATED` state visible.
        //
        // The sealed source is a forwarding tombstone, not a workflow, so the
        // DEFAULT listing collapses residences to the live row by excluding it.
        // An explicit `state=MIGRATED` filter still returns it. That keeps the
        // diagnostic view an operator needs mid-decommission. That branch cannot
        // double-count, because it excludes the live copy by the same predicate.
        //
        // `MIGRATING` has the identical hazard during the staging window
        // (issue #1317). The source still holds the live `RUNNING`/`PAUSED`
        // row, while the target holds a staged `MIGRATING` copy with the
        // same `id` and `created_at`. It is NOT excluded here, unlike
        // `MIGRATED` (review). If the process crashes between
        // `commit_cutover` and `activate_target`, the source is already
        // `MIGRATED` and excluded, leaving the `MIGRATING` target as the
        // SOLE copy. Excluding it too would make the execution invisible
        // for as long as that repairable window lasts. The staging-window
        // duplicate this would otherwise double-count is instead collapsed
        // post-merge, in `build_workflow_fanout_page`. It can tell a real
        // duplicate (a live counterpart is also in the page) from an
        // orphaned sole copy (it is not).
        query = query.filter(harvest_workflow_executions::state.ne("MIGRATED"));
    } else {
        query = query.filter(harvest_workflow_executions::state.eq_any(filters.states.clone()));
    }
    if let Some(name) = &filters.workflow_name {
        query = query.filter(harvest_workflow_executions::workflow_name.eq(name.clone()));
    }
    // Issue #796 (AC8): hide synthetic liveness canary runs from the default
    // list unless the caller explicitly filters to a canary workflow name.
    query = apply_canary_list_exclusion(query, filters);
    if let Some(after) = filters.started_after {
        query = query.filter(harvest_workflow_executions::started_at.ge(after.to_diesel()));
    }
    if let Some(before) = filters.started_before {
        query = query.filter(harvest_workflow_executions::started_at.le(before.to_diesel()));
    }
    if let Some(prefix) = &filters.exec_id_prefix {
        // Cast the UUID column to text and apply a case-insensitive prefix match.
        // Uses the `CAST(id AS TEXT) ILIKE $1` form so the query is index-friendly
        // for short prefixes and never requires a full sequential scan.
        let pattern = format!("{}%", prefix.to_lowercase());
        query = query.filter(sql::<Bool>("CAST(id AS TEXT) ILIKE ").bind::<Text, _>(pattern));
    }
    if let Some(owner) = &filters.owner {
        query = query.filter(harvest_workflow_executions::owner.eq(owner.clone()));
    }
    if let Some(severity) = &filters.severity {
        query = query.filter(harvest_workflow_executions::severity.eq(severity.clone()));
    }
    // Legacy `search_attr` containment + typed `search_attr_filter` predicates
    // (issue #506). Centralized so the stalled-workflow loader applies the exact
    // same filtering — see `apply_search_attr_filters`.
    query = apply_search_attr_filters(
        query,
        &filters.search_attrs,
        &filters.search_attr_predicates,
        &filters.filter,
    );
    if let Some(cause) = &filters.failure_cause {
        let predicate = serde_json::json!({ "failure_cause": cause });
        query = query.filter(sql::<Bool>("search_attrs @> ").bind::<Jsonb, _>(predicate));
    }
    if filters.sla_breached {
        query = query.filter(harvest_workflow_executions_ext::sla_breached.eq(true));
    }
    if filters.nd_blocked {
        // Only RUNNING rows: operator cancel/terminate escape hatches
        // intentionally leave the marker in place, and a closed run is no
        // longer "blocked" (issue #603).
        query = query
            .filter(harvest_workflow_executions::nd_blocked_at.is_not_null())
            .filter(harvest_workflow_executions::state.eq("RUNNING"));
    }
    if filters.legal_hold {
        // Active-hold predicate (issue #747, mirrors `legal_hold_active`):
        // set_at IS NOT NULL AND (until IS NULL OR until > now). Plain column
        // predicates, cross-shard safe. Composes (AND) with all other filters.
        let now = jiff::Timestamp::now();
        query = query
            .filter(harvest_workflow_executions_ext::legal_hold_set_at.is_not_null())
            .filter(
                harvest_workflow_executions::legal_hold_until
                    .is_null()
                    .or(harvest_workflow_executions::legal_hold_until.gt(now.to_diesel())),
            );
    }
    if let Some(src) = &filters.start_source {
        // Issue #740: provenance filter. "unknown" matches NULL / pre-upgrade
        // rows *or* a literal "unknown". A workflow-level retry of a pre-upgrade
        // NULL predecessor round-trips through from_str→Unknown→as_str()="unknown"
        // and could store the literal string. Any other value is an exact column
        // match. Plain column predicate, cross-shard safe.
        if src == "unknown" {
            query = query.filter(
                harvest_workflow_executions::start_source
                    .is_null()
                    .or(harvest_workflow_executions::start_source.eq("unknown")),
            );
        } else {
            query = query.filter(harvest_workflow_executions::start_source.eq(src.clone()));
        }
    }
    // Correlated existence check bounded to `min_events` rows (see
    // `apply_min_history_events_filter`) rather than an unbounded
    // `COUNT(*)`. No schema migration is required — it reads from the
    // existing `harvest_events` table via the existing composite index.
    apply_min_history_events_filter(query, filters.min_history_events)
}

// ── Issue #756: partial-availability for cross-shard fan-out reads ───────────
//
// A single unreachable shard used to `?`-propagate into a whole-request `500`
// on every cross-shard *read* endpoint (`GET /workflows`, `/workers`,
// `/admin/schedules`, `/dead-letters`, …). These helpers make those fan-outs
// collect-and-continue. A reachable shard's rows still flow, and an unreachable
// shard is named in `unavailable_shards`. The endpoint returns `200 OK` with
// the union plus a `status` verdict rather than failing wholesale. Writes keep
// strict `?` semantics.

/// Resolve each expected shard to its EXACT pool (no default fallback).
///
/// [`shard_fanout::expected_shards`] deliberately surfaces a shard the router
/// advertises even when this process has no pool for it yet (mid a shard-add
/// rollout). That shard resolves to `None` here, so the caller folds it into
/// `unavailable_shards`. Resolving through [`ShardedDbPool::pool_for`] instead
/// would be a bug. Its default-shard fallback would silently query the DEFAULT
/// shard's DB in the poolless shard's place. That duplicates default-shard rows
/// and lets `status` read `complete` though that shard was never inspected
/// (issue #756 review). This mirrors the exact-resolution
/// `pools.get(&shard_id)` guard `resolve_workflow_by_business_id` already uses.
///
/// `pub(crate)` so the Vantage Workers-page pause loader resolves shards through
/// this exact function rather than a second copy of the rule. Iterating only
/// `pool.iter_shards()` there would give a router-known-but-poolless shard no
/// future at all. It could then never be reported unreadable. That is the same
/// presence-vs-coverage gap, reached from the UI side (issue #619).
pub fn resolve_expected_shard_pools<'a>(
    expected: &std::collections::BTreeSet<i32>,
    pools: &'a BTreeMap<i32, DbPool>,
) -> Vec<(i32, Option<&'a DbPool>)> {
    expected
        .iter()
        .map(|&shard_id| (shard_id, pools.get(&shard_id)))
        .collect()
}

/// Fan out a per-shard query across every shard the router knows about.
///
/// Each shard's rows or error go into a [`ShardObservation`]. A single shard's
/// failure never propagates.
///
/// Iterates [`shard_fanout::expected_shards`]: every shard with a live pool
/// *and* every shard the router advertises via `readable_shards`/`default_shard`.
/// So a shard mid a shard-add rollout with no pool yet is reported
/// `unavailable`, not silently omitted. Omitting it would let `status` read
/// `complete` while a known shard was never queried.
pub(super) async fn observe_shards<R, F, Fut>(
    api_state: &HarvestApiState,
    query_shard: F,
) -> Result<Vec<ShardObservation<R>>, AutumnError>
where
    F: Fn(i32, PoolConn) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<R>, String>>,
{
    // Total storage-layer unavailability is an honest 503, NOT "one shard
    // down". It means no pool is installed at all: a misconfiguration or the
    // boot window. Shards cannot even be enumerated then, so a bare `200 []`
    // would silently mask a whole-storage outage. Trunk `?`-propagated the
    // `storage_pool()` error here. This keeps that fail-closed behavior and
    // makes it an explicit 503 (issue #756 review). Per-SHARD unreachability
    // below still degrades to `200 partial`.
    if api_state.storage_pool().is_err() {
        return Err(AutumnError::service_unavailable_msg(
            "harvest storage pool is not configured".to_string(),
        ));
    }
    let pools = shard_fanout::pools_by_shard(api_state);
    let expected = shard_fanout::expected_shards(api_state, &pools);

    let mut observations = Vec::with_capacity(expected.len());
    for (shard_id, maybe_pool) in resolve_expected_shard_pools(&expected, &pools) {
        // A shard the router advertises but this process has no pool for yet
        // (mid a shard-add rollout) is folded into `unavailable_shards` here.
        // It is never resolved through `pool_for`'s default-shard fallback,
        // which would query the wrong DB and falsely read `complete`.
        let Some(shard_pool) = maybe_pool else {
            observations.push(ShardObservation {
                shard_id,
                rows: Vec::new(),
                error: Some(format!("shard {shard_id} has no configured storage pool")),
            });
            continue;
        };
        match acquire_conn(shard_pool).await {
            Ok(conn) => match query_shard(shard_id, conn).await {
                Ok(rows) => observations.push(ShardObservation {
                    shard_id,
                    rows,
                    error: None,
                }),
                Err(reason) => observations.push(ShardObservation {
                    shard_id,
                    rows: Vec::new(),
                    error: Some(reason),
                }),
            },
            Err(_) => observations.push(ShardObservation {
                shard_id,
                rows: Vec::new(),
                error: Some(format!(
                    "database connection for shard {shard_id} could not be acquired"
                )),
            }),
        }
    }
    Ok(observations)
}

/// Serialize a list-style cross-shard fan-out result (issue #756).
///
/// On the happy path (`status == Complete`, every expected shard inspected),
/// the **bare array** is returned unchanged. So existing clients and the legacy
/// response contract are byte-for-byte preserved (AC3). Otherwise a degraded
/// envelope is returned, still `200 OK` (AC1/AC2):
/// `{ <items_key>: [...], "status": "...", "unavailable_shards": [...] }`.
/// The machine-readable partiality indicator appears on every degraded response.
/// AC2 specifies exactly that: "*every degraded* response carries [the indicator]".
///
/// Keying on `status != Complete` (not `unavailable_shards.is_empty()`) is
/// deliberate and load-bearing. An `Unavailable` verdict can carry an *empty*
/// `unavailable_shards` list, for example when no expected shard could be
/// resolved. It must still surface as an envelope, not a silently-empty bare
/// `[]` (issue #756 review).
pub(super) fn fanout_list_json<T: serde::Serialize>(
    items_key: &'static str,
    rows: Vec<T>,
    status: FanoutStatus,
    unavailable_shards: &[UnavailableShard],
) -> Result<Json<Value>, AutumnError> {
    let arr = serde_json::to_value(rows).map_err(|e| map_error(HarvestError::from(e)))?;
    if status == FanoutStatus::Complete {
        Ok(Json(arr))
    } else {
        let mut map = serde_json::Map::new();
        map.insert(items_key.to_string(), arr);
        map.insert(
            "status".to_string(),
            serde_json::to_value(status).map_err(|e| map_error(HarvestError::from(e)))?,
        );
        map.insert(
            "unavailable_shards".to_string(),
            serde_json::to_value(unavailable_shards)
                .map_err(|e| map_error(HarvestError::from(e)))?,
        );
        Ok(Json(Value::Object(map)))
    }
}

/// Load workflows from all shards with keyset pagination support (issue #498).
///
/// Each shard is queried for `limit+1` rows beyond the cursor (the extra row is
/// the overflow probe).  After the k-way merge, if the total exceeds `limit` a
/// `next_cursor` is derived from the last kept row and the extra row is dropped.
/// The full execution set is therefore reachable across successive pages.
///
/// Cross-shard contract: with N shards, up to `N * (limit+1)` rows are read per
/// page but at most `limit` rows are returned.
///
/// Partial availability (issue #756): a single unreachable shard no longer
/// fails the whole request. Its `unavailable_shards` entry rides on the
/// returned [`WorkflowFanoutPage`], and reachable shards' rows still merge and
/// paginate normally.
pub async fn load_workflows_from_shards(
    api_state: &HarvestApiState,
    filters: &WorkflowFilters,
) -> Result<WorkflowFanoutPage, AutumnError> {
    // Over-fetch one extra row per shard so the post-merge step can detect
    // whether a next page exists. The probe row is dropped after truncation.
    // `saturating_add` guards against `i64::MAX` overflow.
    let probe_filters = filters.clone().with_limit(filters.limit.saturating_add(1));

    let observations = observe_shards(api_state, |_shard_id, mut conn| {
        let probe_filters = probe_filters.clone();
        async move {
            load_workflows(&mut conn, &probe_filters)
                .await
                .map_err(|e| e.to_string())
        }
    })
    .await?;

    Ok(build_workflow_fanout_page(
        observations,
        filters.order,
        filters.limit,
        filters.states.is_empty(),
    ))
}

/// A merged, paginated page of workflows plus a cross-shard completeness
/// verdict (issue #756).
pub struct WorkflowFanoutPage {
    /// Merged, sorted, truncated executions.
    pub(crate) executions: Vec<WorkflowExecution>,
    /// Keyset cursor for the next page, when more rows exist.
    pub(crate) next_cursor: Option<String>,
    /// Cross-shard completeness of this page.
    pub(crate) status: FanoutStatus,
    /// Shards that could not be queried (empty on the happy path).
    pub(crate) unavailable_shards: Vec<UnavailableShard>,
}

/// Collapse a staging-window migration's source/target pair to the live row
/// (issue #1317 review).
///
/// `load_workflows`'s default-listing predicate excludes `MIGRATED` but not
/// `MIGRATING`. A mid-migration execution can therefore appear twice in
/// this merged page. It shows once as the source's live `RUNNING`/`PAUSED`
/// row, once as the target's staged `MIGRATING` copy, both sharing the
/// same `id`. Drop the `MIGRATING` one, but ONLY when its live counterpart
/// is also present in this page. A `MIGRATING` row with no such
/// counterpart is the SOLE surviving copy. The source has already sealed
/// to `MIGRATED` and was excluded upstream. It must stay visible.
fn dedupe_staging_migration_pairs(rows: Vec<WorkflowExecution>) -> Vec<WorkflowExecution> {
    let live_ids: std::collections::HashSet<uuid::Uuid> = rows
        .iter()
        .filter(|row| row.state != "MIGRATING")
        .map(|row| row.id)
        .collect();
    rows.into_iter()
        .filter(|row| row.state != "MIGRATING" || !live_ids.contains(&row.id))
        .collect()
}

/// Merge, sort, and paginate per-shard workflow observations (pure, no DB).
///
/// Ordering, keyset cursor and truncation apply over the union of
/// **reachable** shards' rows. That is identical to the pre-#756 behavior when
/// every shard is reachable. A folded [`FanoutStatus`]/`unavailable_shards`
/// lets the caller answer `200 partial` instead of `500` on an unreachable
/// shard.
pub fn build_workflow_fanout_page(
    observations: Vec<ShardObservation<WorkflowExecution>>,
    order: WorkflowSortOrder,
    limit_raw: i64,
    dedupe_staging_pairs: bool,
) -> WorkflowFanoutPage {
    let FanoutRows {
        mut rows,
        status,
        unavailable_shards,
    } = collect_fanout_rows(observations);

    if dedupe_staging_pairs {
        rows = dedupe_staging_migration_pairs(rows);
    }

    // Sort by the requested direction; tie-break on id for total ordering.
    match order {
        WorkflowSortOrder::Desc => {
            rows.sort_by(|left, right| {
                right
                    .created_at
                    .cmp(&left.created_at)
                    .then_with(|| right.id.cmp(&left.id))
            });
        }
        WorkflowSortOrder::Asc => {
            rows.sort_by(|left, right| {
                left.created_at
                    .cmp(&right.created_at)
                    .then_with(|| left.id.cmp(&right.id))
            });
        }
    }

    let limit = usize::try_from(limit_raw).unwrap_or(usize::MAX);
    // Guard `limit > 0` so a hand-built filter with `limit == 0` can never
    // underflow `limit - 1`. The HTTP path always clamps to >= 1, but this is a
    // `pub(crate)` entry point.
    let next_cursor = if limit > 0 && rows.len() > limit {
        let last_kept = &rows[limit - 1];
        let cursor = encode_workflow_list_cursor(last_kept);
        rows.truncate(limit);
        Some(cursor)
    } else {
        None
    };

    WorkflowFanoutPage {
        executions: rows,
        next_cursor,
        status,
        unavailable_shards,
    }
}
