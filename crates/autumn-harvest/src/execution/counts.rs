//! Counts of workflow executions by state and by workflow type (issue #544).

use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

use crate::error::HarvestResult;
use crate::error::database_error;

/// Maximum number of representative non-terminal execution ids returned per
/// workflow type by [`non_terminal_counts_by_workflow_name`] (issue #700 AC2).
///
/// A bounded sample lets an operator drill straight into stuck runs of an
/// orphaned type without paginating `GET /workflows`. The per-shard SQL caps
/// the contribution of each shard with a hardcoded `ARRAY_AGG(...)[1:5]`
/// slice. Diesel `sql_query` cannot interpolate this const, so a guard unit
/// test keeps the literal `5` in sync with `REACHABILITY_SAMPLE_CAP`. The
/// plugin caps the cross-shard union to the same value.
pub const REACHABILITY_SAMPLE_CAP: usize = 5;

/// One workflow-type row from the per-shard non-terminal execution count
/// (issue #520, workflow-type reachability).
///
/// Each row groups the **non-terminal** executions on a single shard by
/// `workflow_name`. A non-terminal execution has a state outside the terminal
/// set of [`crate::erase::is_terminal_state`]
/// (`COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT`/`CONTINUED_AS_NEW`/`TERMINATED`).
/// That is a `RUNNING`, `SUSPENDED`, or `PAUSED` run. Its next replay still
/// requires the `#[workflow]` handler that `workflow_name` names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowTypeNonTerminalCount {
    /// Workflow type name — the handler its non-terminal executions replay against.
    pub workflow_name: String,
    /// Count of non-terminal executions of this type on the queried shard.
    pub non_terminal_count: i64,
    /// Start time of the oldest non-terminal execution of this type on the shard.
    pub oldest_started_at: jiff::Timestamp,
    /// A bounded (`REACHABILITY_SAMPLE_CAP`) set of representative non-terminal
    /// execution ids of this type on the shard, ordered oldest-first
    /// (`started_at ASC, id ASC`). Never empty here, as a row exists only when
    /// `non_terminal_count >= 1`. The aggregating plugin returns an empty vec
    /// for `safe_to_remove` types with no rows at all.
    pub sample_execution_ids: Vec<Uuid>,
}

#[derive(Debug, diesel::QueryableByName)]
struct WorkflowTypeNonTerminalSqlRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    workflow_name: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    non_terminal_count: i64,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    oldest_started_at: jiff::Timestamp,
    #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Uuid>)]
    sample_execution_ids: Vec<Uuid>,
}

/// SQL for [`non_terminal_counts_by_workflow_name`].
///
/// Read-only `GROUP BY workflow_name` over `harvest_workflow_executions`,
/// filtered to non-terminal states. The state set is the exact complement of
/// [`crate::erase::is_terminal_state`]. `$1` optionally narrows to a single
/// workflow type. `$2` scopes the query to a single logical shard. That mirrors
/// the `shard_id` predicate in the version-usage query, so two logical shards
/// that share one Postgres database are never double-counted. Both params are
/// nullable; `NULL` means "no filter". Side-effect-free: no claims, no writes,
/// no events appended.
///
/// `sample_execution_ids` (issue #700 AC2) is a bounded, oldest-first sample of
/// the non-terminal execution ids of the group. `ARRAY_AGG(id ORDER BY
/// started_at ASC, id ASC)` materialises the full ordered id array of the
/// group. Then the `[1:5]` (`REACHABILITY_SAMPLE_CAP`) slice keeps only the
/// first few. Transient memory grows with group size. That is acceptable at the
/// target scale (well under the < 2 s / 100k-execution budget). If full-array
/// materialisation of a very large group becomes a concern, the drop-in
/// fallback is a `LATERAL (SELECT ... ORDER BY started_at LIMIT n)` per group.
const NON_TERMINAL_COUNTS_SQL_TEMPLATE: &str = r"
SELECT
    workflow_name::TEXT AS workflow_name,
    COUNT(*)::BIGINT AS non_terminal_count,
    MIN(started_at) AS oldest_started_at,
    -- [1:5] MUST stay in sync with REACHABILITY_SAMPLE_CAP (guarded by a unit test)
    (ARRAY_AGG(id ORDER BY started_at ASC, id ASC))[1:5] AS sample_execution_ids
FROM harvest_workflow_executions
WHERE state NOT IN ({states})
  AND ($1::TEXT IS NULL OR workflow_name = $1::TEXT)
  AND ($2::INT4 IS NULL OR shard_id = $2::INT4)
GROUP BY workflow_name
ORDER BY workflow_name
";

static NON_TERMINAL_COUNTS_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    crate::erase::render_states(
        NON_TERMINAL_COUNTS_SQL_TEMPLATE,
        crate::erase::TERMINAL_STATES_WITHOUT_MIGRATED,
    )
});

/// Returns the reachability query, rendered once.
///
/// `MIGRATED` stays outside the list, so a seal counts as active here.
fn non_terminal_counts_sql() -> &'static str {
    &NON_TERMINAL_COUNTS_SQL
}

/// Count non-terminal workflow executions grouped by `workflow_name` on one shard.
///
/// Powers the workflow-type reachability check (issue #520). Through
/// `workflow_name`, a non-terminal execution names the `#[workflow]` handler
/// its next replay requires. So a non-zero count means that a delete or rename
/// of that handler strands in-flight runs in permanent replay failure.
///
/// `shard_id` scopes the query to a single logical shard. Pass `Some(id)` from
/// the per-shard fan-out so that two logical shards sharing the same Postgres
/// database are never double-counted (mirrors the `shard_id` predicate in
/// `load_version_usage`). Pass `None` only in tests or single-shard contexts
/// where the database is exclusively owned by one shard.
///
/// The optional `workflow_type` filter narrows to a single type. The result
/// shape is unchanged: an empty `Vec` when that type has no non-terminal
/// executions on this shard.
///
/// This is a read-only query: it claims nothing, mutates no state, and appends
/// no [`WorkflowEvent`].
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the query fails.
pub async fn non_terminal_counts_by_workflow_name(
    conn: &mut AsyncPgConnection,
    shard_id: Option<i32>,
    workflow_type: Option<&str>,
) -> HarvestResult<Vec<WorkflowTypeNonTerminalCount>> {
    let rows = diesel::sql_query(non_terminal_counts_sql())
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(workflow_type)
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Integer>, _>(shard_id)
        .load::<WorkflowTypeNonTerminalSqlRow>(conn)
        .await
        .map_err(database_error)?;

    Ok(rows
        .into_iter()
        .map(|row| WorkflowTypeNonTerminalCount {
            workflow_name: row.workflow_name,
            non_terminal_count: row.non_terminal_count,
            oldest_started_at: row.oldest_started_at,
            sample_execution_ids: row.sample_execution_ids,
        })
        .collect())
}

// ---------------------------------------------------------------------------
// Grouped workflow-count snapshot (issue #544)
// ---------------------------------------------------------------------------
//
// Answers "how many RUNNING/FAILED/... per workflow type, right now, across
// every shard?" in one request instead of paginating `GET /workflows` or
// hand-querying every shard database. A real SQL `GROUP BY … COUNT(*)`
// computes the count, so the response stays cheap even at millions of live
// executions. It never loads per-execution rows into the app layer.

/// Dimension to group `GET /workflows/count` results by (issue #544).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowCountDimension {
    /// Group by `state`.
    State,
    /// Group by `workflow_name`.
    WorkflowName,
}

impl WorkflowCountDimension {
    /// Wire name used in the `group_by` query parameter and response keys.
    #[must_use]
    pub const fn as_wire(self) -> &'static str {
        match self {
            Self::State => "state",
            Self::WorkflowName => "workflow_name",
        }
    }

    /// Parse a dimension from its wire name, or `None` if unknown.
    #[must_use]
    pub fn from_wire(s: &str) -> Option<Self> {
        match s {
            "state" => Some(Self::State),
            "workflow_name" => Some(Self::WorkflowName),
            _ => None,
        }
    }
}

/// Filters + grouping dimensions for the grouped workflow-count snapshot (issue #544).
///
/// Shard-local: the plugin layer fans this out across `iter_shards()` and
/// sums per-group counts across shards.
#[derive(Debug, Clone, Default)]
pub struct WorkflowCountQuery {
    /// Ordered, de-duplicated grouping dimensions. Empty means "no grouping"
    /// (a single total row).
    pub group_by: Vec<WorkflowCountDimension>,
    /// Filter: exact workflow name.
    pub workflow_name: Option<String>,
    /// Filter: restrict to these states (empty = all states).
    pub states: Vec<String>,
    /// Filter: inclusive lower bound on `started_at`.
    pub started_after: Option<jiff::Timestamp>,
    /// Filter: inclusive upper bound on `started_at` (mirrors the `/workflows`
    /// list endpoint's `started_before`, which is also inclusive).
    pub started_before: Option<jiff::Timestamp>,
}

/// One grouped count row, either raw from a single shard or already summed across shards (issue #544).
///
/// `state`/`workflow_name` are `None` exactly when that dimension was not
/// part of the query's `group_by`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowCountRow {
    /// Grouped state value, or `None` when not grouping by state.
    pub state: Option<String>,
    /// Grouped workflow name value, or `None` when not grouping by workflow name.
    pub workflow_name: Option<String>,
    /// Number of executions in this group on the queried shard.
    pub count: i64,
}

/// `WHERE` clause shared by all four `COUNT_*_SQL` shapes below (issue #544).
///
/// One constant, so a future filter (e.g. `queue_name`) is added in exactly one
/// place, not in four SQL strings kept in lockstep by hand. A mismatch between
/// them would silently give a filter that works for some `group_by`
/// combinations but not others. No compiler check would catch the omission.
// The trailing `starts_with(...)` clause UNCONDITIONALLY excludes built-in
// synthetic liveness-canary runs (issue #796, AC8) so probe executions never
// pollute fleet-count snapshots. The literal mirrors
// `canary::CANARY_WORKFLOW_NAME_PREFIX` (kept in sync by
// `count_where_clause_excludes_the_canary_prefix`). `starts_with` is used, not
// `LIKE '…%'`, because `_` is a single-character wildcard in SQL `LIKE` and the
// prefix is underscore-heavy — a `LIKE` form would over-match. Distinct from
// the #512 replay canary.
const COUNT_WHERE_CLAUSE: &str = r"
WHERE shard_id = $1::INT4
  AND ($2::TEXT IS NULL OR workflow_name = $2::TEXT)
  AND ($3::TEXT[] IS NULL OR state = ANY($3::TEXT[]))
  AND ($4::TIMESTAMPTZ IS NULL OR started_at >= $4::TIMESTAMPTZ)
  AND ($5::TIMESTAMPTZ IS NULL OR started_at <= $5::TIMESTAMPTZ)
  AND NOT starts_with(workflow_name, '__harvest_canary_probe')
";

fn count_total_sql() -> String {
    format!(
        "SELECT COUNT(*)::BIGINT AS count\nFROM harvest_workflow_executions\n{COUNT_WHERE_CLAUSE}"
    )
}

fn count_by_state_sql() -> String {
    format!(
        "SELECT state::TEXT AS state, COUNT(*)::BIGINT AS count\n\
         FROM harvest_workflow_executions\n\
         {COUNT_WHERE_CLAUSE}GROUP BY state"
    )
}

fn count_by_workflow_name_sql() -> String {
    format!(
        "SELECT workflow_name::TEXT AS workflow_name, COUNT(*)::BIGINT AS count\n\
         FROM harvest_workflow_executions\n\
         {COUNT_WHERE_CLAUSE}GROUP BY workflow_name"
    )
}

fn count_by_state_and_workflow_name_sql() -> String {
    format!(
        "SELECT state::TEXT AS state, workflow_name::TEXT AS workflow_name, COUNT(*)::BIGINT AS count\n\
         FROM harvest_workflow_executions\n\
         {COUNT_WHERE_CLAUSE}GROUP BY state, workflow_name"
    )
}

#[derive(Debug, diesel::QueryableByName)]
struct CountTotalSqlRow {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    count: i64,
}

#[derive(Debug, diesel::QueryableByName)]
struct CountByStateSqlRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    count: i64,
}

#[derive(Debug, diesel::QueryableByName)]
struct CountByWorkflowNameSqlRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    workflow_name: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    count: i64,
}

#[derive(Debug, diesel::QueryableByName)]
struct CountByStateAndWorkflowNameSqlRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    workflow_name: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    count: i64,
}

/// Count workflow executions grouped by the requested dimensions on one shard
/// (issue #544).
///
/// Uses a real SQL `GROUP BY … COUNT(*)`, one of four static queries selected
/// by the requested dimensions. So the response stays cheap at any execution
/// volume. This function never loads per-execution rows into the app layer.
/// `shard_id` scopes the query to a single logical shard. So two logical shards
/// that share one physical database are never double-counted (mirrors
/// [`non_terminal_counts_by_workflow_name`] and [`schedule_run_state_summary`]).
///
/// This is a read-only, eventually-consistent point-in-time snapshot: it
/// reflects committed `harvest_workflow_executions.state` at query time and
/// carries no replay or ordering guarantee under concurrent writes.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the query fails.
pub async fn count_workflow_executions_grouped(
    conn: &mut AsyncPgConnection,
    shard_id: i32,
    query: &WorkflowCountQuery,
) -> HarvestResult<Vec<WorkflowCountRow>> {
    use diesel::sql_types::{Array, Integer, Nullable, Text, Timestamptz};

    let workflow_name = query.workflow_name.clone();
    let states: Option<Vec<String>> = if query.states.is_empty() {
        None
    } else {
        Some(query.states.clone())
    };
    let started_after = query.started_after;
    let started_before = query.started_before;

    let group_state = query.group_by.contains(&WorkflowCountDimension::State);
    let group_workflow_name = query
        .group_by
        .contains(&WorkflowCountDimension::WorkflowName);

    match (group_state, group_workflow_name) {
        (true, true) => {
            let rows = diesel::sql_query(count_by_state_and_workflow_name_sql())
                .bind::<Integer, _>(shard_id)
                .bind::<Nullable<Text>, _>(workflow_name)
                .bind::<Nullable<Array<Text>>, _>(states)
                .bind::<Nullable<Timestamptz>, _>(started_after.to_diesel())
                .bind::<Nullable<Timestamptz>, _>(started_before.to_diesel())
                .load::<CountByStateAndWorkflowNameSqlRow>(conn)
                .await
                .map_err(database_error)?;
            Ok(rows
                .into_iter()
                .map(|r| WorkflowCountRow {
                    state: Some(r.state),
                    workflow_name: Some(r.workflow_name),
                    count: r.count,
                })
                .collect())
        }
        (true, false) => {
            let rows = diesel::sql_query(count_by_state_sql())
                .bind::<Integer, _>(shard_id)
                .bind::<Nullable<Text>, _>(workflow_name)
                .bind::<Nullable<Array<Text>>, _>(states)
                .bind::<Nullable<Timestamptz>, _>(started_after.to_diesel())
                .bind::<Nullable<Timestamptz>, _>(started_before.to_diesel())
                .load::<CountByStateSqlRow>(conn)
                .await
                .map_err(database_error)?;
            Ok(rows
                .into_iter()
                .map(|r| WorkflowCountRow {
                    state: Some(r.state),
                    workflow_name: None,
                    count: r.count,
                })
                .collect())
        }
        (false, true) => {
            let rows = diesel::sql_query(count_by_workflow_name_sql())
                .bind::<Integer, _>(shard_id)
                .bind::<Nullable<Text>, _>(workflow_name)
                .bind::<Nullable<Array<Text>>, _>(states)
                .bind::<Nullable<Timestamptz>, _>(started_after.to_diesel())
                .bind::<Nullable<Timestamptz>, _>(started_before.to_diesel())
                .load::<CountByWorkflowNameSqlRow>(conn)
                .await
                .map_err(database_error)?;
            Ok(rows
                .into_iter()
                .map(|r| WorkflowCountRow {
                    state: None,
                    workflow_name: Some(r.workflow_name),
                    count: r.count,
                })
                .collect())
        }
        (false, false) => {
            let row = diesel::sql_query(count_total_sql())
                .bind::<Integer, _>(shard_id)
                .bind::<Nullable<Text>, _>(workflow_name)
                .bind::<Nullable<Array<Text>>, _>(states)
                .bind::<Nullable<Timestamptz>, _>(started_after.to_diesel())
                .bind::<Nullable<Timestamptz>, _>(started_before.to_diesel())
                .get_result::<CountTotalSqlRow>(conn)
                .await
                .map_err(database_error)?;
            Ok(vec![WorkflowCountRow {
                state: None,
                workflow_name: None,
                count: row.count,
            }])
        }
    }
}

#[cfg(test)]
mod workflow_count_tests {
    use super::WorkflowCountDimension;

    #[test]
    fn dimension_wire_round_trips() {
        for dim in [
            WorkflowCountDimension::State,
            WorkflowCountDimension::WorkflowName,
        ] {
            assert_eq!(WorkflowCountDimension::from_wire(dim.as_wire()), Some(dim));
        }
    }

    #[test]
    fn dimension_from_wire_rejects_unknown() {
        assert_eq!(WorkflowCountDimension::from_wire("queue_name"), None);
        assert_eq!(WorkflowCountDimension::from_wire(""), None);
    }

    #[test]
    fn dimension_as_wire_matches_query_param_vocabulary() {
        // AC2: group_by accepts 'state', 'workflow_name', or 'state,workflow_name'.
        assert_eq!(WorkflowCountDimension::State.as_wire(), "state");
        assert_eq!(
            WorkflowCountDimension::WorkflowName.as_wire(),
            "workflow_name"
        );
    }

    /// Synthetic liveness-canary runs (issue #796) must be excluded from every
    /// fleet-count snapshot shape (AC8). All four SQL variants share
    /// `COUNT_WHERE_CLAUSE`, so the exclusion appears in each; the literal
    /// prefix must stay in sync with `canary::CANARY_WORKFLOW_NAME_PREFIX`.
    #[test]
    fn count_where_clause_excludes_the_canary_prefix() {
        let prefix = crate::canary::CANARY_WORKFLOW_NAME_PREFIX;
        let clause = format!("NOT starts_with(workflow_name, '{prefix}')");
        for sql in [
            super::count_total_sql(),
            super::count_by_state_sql(),
            super::count_by_workflow_name_sql(),
            super::count_by_state_and_workflow_name_sql(),
        ] {
            assert!(
                sql.contains(&clause),
                "count SQL must exclude the canary prefix `{prefix}` from fleet \
                 counts (AC8); missing `{clause}` in:\n{sql}"
            );
        }
    }
}

#[cfg(test)]
mod non_terminal_sql_tests {
    use super::{
        NON_TERMINAL_COUNTS_SQL_TEMPLATE, REACHABILITY_SAMPLE_CAP, non_terminal_counts_sql,
    };
    use crate::erase::{TERMINAL_STATES_WITHOUT_MIGRATED, is_terminal_state};

    /// Diesel `sql_query` cannot interpolate a Rust const into the SQL string,
    /// so the per-shard sample slice is a hardcoded `[1:5]` literal. This guard
    /// binds that literal to `REACHABILITY_SAMPLE_CAP`: if either the SQL slice
    /// or the const changes without the other, this test fails.
    #[test]
    fn sql_sample_slice_matches_reachability_sample_cap() {
        assert!(
            non_terminal_counts_sql().contains(&format!("[1:{REACHABILITY_SAMPLE_CAP}]")),
            "SQL sample-slice cap drifted from REACHABILITY_SAMPLE_CAP \
             ({REACHABILITY_SAMPLE_CAP}); the hardcoded [1:N] literal in \
             non_terminal_counts_sql must equal it"
        );
    }

    /// The `NOT IN (...)` list in `non_terminal_counts_sql` renders the terminal states
    /// except the `MIGRATED` seal, which counts as active here.
    ///
    /// This test guards the rendering. A new terminal state fails
    /// `erase::tests::states_without_migrated_equal_terminal_states_minus_migrated`.
    #[test]
    fn non_terminal_sql_excludes_exactly_terminal_states() {
        assert!(!NON_TERMINAL_COUNTS_SQL_TEMPLATE.contains("'COMPLETED'"));
        for state in TERMINAL_STATES_WITHOUT_MIGRATED {
            assert!(
                is_terminal_state(state),
                "'{state}' is listed but is_terminal_state returns false"
            );
            assert!(
                non_terminal_counts_sql().contains(&format!("'{state}'")),
                "is_terminal_state returns true for '{state}' but the query omits it"
            );
        }
        assert!(
            !non_terminal_counts_sql().contains("'MIGRATED'"),
            "a seal counts as active in the reachability query"
        );
        let candidate_non_terminal = ["RUNNING", "SUSPENDED", "PAUSED"];
        for state in &candidate_non_terminal {
            assert!(
                !is_terminal_state(state),
                "State '{state}' appears in the non-terminal candidate list \
                 but is_terminal_state returned true — remove it from this test"
            );
            assert!(
                !non_terminal_counts_sql().contains(&format!("'{state}'")),
                "State '{state}' appears in the NOT IN clause of non_terminal_counts_sql \
                 but should be non-terminal — remove it from the exclusion list"
            );
        }
    }
}
