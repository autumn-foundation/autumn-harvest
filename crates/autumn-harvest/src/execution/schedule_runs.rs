//! The runs of a schedule, and their state summary.

use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

use crate::error::HarvestResult;
use crate::error::database_error;

/// One row of the per-schedule run-history listing (issue #534).
///
/// Each row is one workflow execution that a schedule launched (attributed via
/// [`StartWorkflowParams::schedule_id`]). It has the columns an operator needs to
/// triage a flaky cron: the originating slot, its timing, and its terminal
/// `state`. It also has the dispatch [`origin`](StartWorkflowParams::origin)
/// marker, so a backfill storm or manual fire does not look like normal cadence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleRunRow {
    /// Execution id of the run.
    pub execution_id: Uuid,
    /// Logical schedule slot this run fired for (`scheduled_for`). `None` for a
    /// `manual_trigger` fire, which is attributed to the schedule but carries no slot.
    pub nominal_fire_time: Option<jiff::Timestamp>,
    /// When the run started.
    pub started_at: jiff::Timestamp,
    /// When the run reached a terminal state, or `None` while still active.
    pub completed_at: Option<jiff::Timestamp>,
    /// Current execution state (`RUNNING`/`COMPLETED`/`FAILED`/`TIMED_OUT`/…).
    pub state: String,
    /// Dispatch origin: `scheduled` / `backfill` / `manual_trigger`. `None` only for
    /// pre-migration rows whose origin could not be reconstructed.
    pub origin: Option<String>,
    /// Terminal failure cause, as stored on the execution row. Carries the raw
    /// `error` column verbatim. The plugin layer gates it to terminally-failed
    /// runs and truncates it to the first line for display. `None` when the run
    /// has no recorded error.
    pub error: Option<String>,
}

impl ScheduleRunRow {
    /// The logical-slot sort key: the run's `scheduled_for` slot, falling back to
    /// `started_at` for a slot-less (`manual_trigger`) fire.
    ///
    /// This is the newest-slot-first ordering key (issue #762). Runs are ordered by
    /// `COALESCE(scheduled_for, started_at) DESC`. So a scheduled run sorts by the
    /// slot it fired for, like the carryover ordering of #488, not by completion or
    /// start time. A slot-less manual fire keeps a deterministic position via its
    /// `started_at`. The plugin cross-shard merge and keyset cursor use the same
    /// key so pagination stays consistent.
    #[must_use]
    pub fn sort_key(&self) -> jiff::Timestamp {
        self.nominal_fire_time.unwrap_or(self.started_at)
    }
}

/// Filters + keyset cursor for [`list_schedule_runs`] (issue #534).
///
/// Mirrors the #514 execution-list conventions. It has `state` and `origin`
/// filters and optional time bounds on `started_at`. A `(sort_key, id)` keyset cursor on the
/// logical-slot key `COALESCE(scheduled_for, started_at)` gives stable
/// newest-first pagination that merges cleanly across shards.
#[derive(Debug, Clone, Default)]
pub struct ScheduleRunQuery {
    /// Restrict to these terminal/active states. Empty = all states.
    pub states: Vec<String>,
    /// Restrict to these origins (`scheduled`/`backfill`/`manual_trigger`). Empty = all.
    pub origins: Vec<String>,
    /// Lower bound (inclusive) on `started_at`.
    pub since: Option<jiff::Timestamp>,
    /// Upper bound (exclusive) on `started_at`.
    pub until: Option<jiff::Timestamp>,
    /// Keyset cursor: return only rows strictly before `(sort_key, id)` in the
    /// `COALESCE(scheduled_for, started_at) DESC, id DESC` ordering, where `sort_key`
    /// is the logical-slot key ([`ScheduleRunRow::sort_key`]).
    pub cursor: Option<(jiff::Timestamp, Uuid)>,
    /// Maximum rows to return. The caller typically passes `limit + 1` to detect
    /// whether a further page exists.
    pub limit: i64,
}

/// SQL for [`list_schedule_runs`] (issue #762).
///
/// Ordered by the logical-slot key `COALESCE(scheduled_for, started_at) DESC, id
/// DESC`. That is newest-slot-first, like the carryover ordering of #488. A
/// slot-less `manual_trigger` fire keeps a deterministic position via its
/// `started_at`. The same coalesced key drives the keyset cursor, so pagination is
/// stable and the cross-shard merge is well-defined.
///
/// Params:
/// - `$1` = `schedule_id`.
/// - `$2` = `shard_id`. It prevents double counts when two logical shards share
///   one physical database.
/// - `$3` = state filter array (empty = all).
/// - `$4` = origin filter array (empty = all).
/// - `$5`/`$6` = optional `since`/`until` bounds on `started_at`.
/// - `$7`/`$8` = optional keyset cursor `(sort_key, id)`.
/// - `$9` = row limit.
const LIST_SCHEDULE_RUNS_SQL: &str = "
SELECT
    id,
    scheduled_for,
    started_at,
    completed_at,
    state::TEXT AS state,
    origin,
    error
FROM harvest_workflow_executions
WHERE schedule_id = $1::UUID
  AND shard_id    = $2::INT4
  AND (cardinality($3::TEXT[]) = 0 OR state = ANY($3::TEXT[]))
  AND (cardinality($4::TEXT[]) = 0 OR origin = ANY($4::TEXT[]))
  AND ($5::TIMESTAMPTZ IS NULL OR started_at >= $5::TIMESTAMPTZ)
  AND ($6::TIMESTAMPTZ IS NULL OR started_at <  $6::TIMESTAMPTZ)
  AND ($7::TIMESTAMPTZ IS NULL
       OR COALESCE(scheduled_for, started_at) < $7::TIMESTAMPTZ
       OR (COALESCE(scheduled_for, started_at) = $7::TIMESTAMPTZ AND id < $8::UUID))
ORDER BY COALESCE(scheduled_for, started_at) DESC, id DESC
LIMIT $9::BIGINT
";

#[derive(Debug, diesel::QueryableByName)]
struct ScheduleRunSqlRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: Uuid,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    scheduled_for: Option<jiff::Timestamp>,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    started_at: jiff::Timestamp,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    completed_at: Option<jiff::Timestamp>,
    #[diesel(sql_type = diesel::sql_types::Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    origin: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    error: Option<String>,
}

/// List the executions a schedule launched, newest-slot-first (issues #534, #762).
///
/// Shard-local. The runs of a schedule may span shards, so the plugin layer fans
/// this out across `iter_shards()` and merges the per-shard results by keyset.
/// Ordered `COALESCE(scheduled_for, started_at) DESC, id DESC` (the
/// logical-slot key) so the cursor is stable, slot-less manual fires keep a
/// deterministic position, and the cross-shard merge is well-defined.
pub async fn list_schedule_runs(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    shard_id: i32,
    query: &ScheduleRunQuery,
) -> HarvestResult<Vec<ScheduleRunRow>> {
    use diesel::sql_types::Uuid as SqlUuid;
    use diesel::sql_types::{Array, BigInt, Integer, Nullable, Text, Timestamptz};
    use diesel_async::RunQueryDsl;

    let (cursor_ts, cursor_id) = match query.cursor {
        Some((ts, id)) => (Some(ts), Some(id)),
        None => (None, None),
    };

    let rows = diesel::sql_query(LIST_SCHEDULE_RUNS_SQL)
        .bind::<SqlUuid, _>(schedule_id)
        .bind::<Integer, _>(shard_id)
        .bind::<Array<Text>, _>(query.states.clone())
        .bind::<Array<Text>, _>(query.origins.clone())
        .bind::<Nullable<Timestamptz>, _>(query.since.to_diesel())
        .bind::<Nullable<Timestamptz>, _>(query.until.to_diesel())
        .bind::<Nullable<Timestamptz>, _>(cursor_ts.to_diesel())
        .bind::<Nullable<SqlUuid>, _>(cursor_id)
        .bind::<BigInt, _>(query.limit.max(0).saturating_add(1))
        .load::<ScheduleRunSqlRow>(conn)
        .await
        .map_err(database_error)?;

    Ok(rows
        .into_iter()
        .map(|r| ScheduleRunRow {
            execution_id: r.id,
            nominal_fire_time: r.scheduled_for,
            started_at: r.started_at,
            completed_at: r.completed_at,
            state: r.state,
            origin: r.origin,
            error: r.error,
        })
        .collect())
}

/// A `(state, count)` pair from the per-schedule cadence summary (issue #534).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleRunStateCount {
    /// Execution state.
    pub state: String,
    /// Number of `scheduled`-origin runs in this state within the window.
    pub count: i64,
}

/// SQL for [`schedule_run_state_summary`].
///
/// `GROUP BY state` + `COUNT(*)` in the database so the admin endpoint never
/// transfers millions of rows for a high-frequency schedule. Restricted to
/// `origin = 'scheduled'` so backfill/manual fires never inflate cadence counts.
///
/// Params:
/// - `$1` = `schedule_id`.
/// - `$2` = `shard_id`. It prevents double counts when two logical shards share
///   one physical Postgres database.
/// - `$3` = optional `since` bound on `started_at`.
/// - `$4` = optional `until` bound on `started_at`.
const SCHEDULE_RUN_SUMMARY_SQL: &str = "
SELECT
    state::TEXT AS state,
    COUNT(*)::BIGINT AS count
FROM harvest_workflow_executions
WHERE schedule_id  = $1::UUID
  AND shard_id     = $2::INT4
  AND origin       = 'scheduled'
  AND ($3::TIMESTAMPTZ IS NULL OR started_at >= $3::TIMESTAMPTZ)
  AND ($4::TIMESTAMPTZ IS NULL OR started_at <  $4::TIMESTAMPTZ)
GROUP BY state
ORDER BY state
";

#[derive(Debug, diesel::QueryableByName)]
struct ScheduleRunStateSqlRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    count: i64,
}

/// Count a schedule's **scheduled-origin** runs by terminal state (issue #534).
///
/// Restricted to `origin = 'scheduled'` so a backfill storm or ad-hoc manual fire
/// never inflates the failure ratio an operator reads off the cadence summary.
/// Shard-local; the plugin sums the per-shard counts. Uses a SQL `GROUP BY` so
/// a high-frequency schedule never transfers millions of rows to the app layer.
pub async fn schedule_run_state_summary(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    shard_id: i32,
    since: Option<jiff::Timestamp>,
    until: Option<jiff::Timestamp>,
) -> HarvestResult<Vec<ScheduleRunStateCount>> {
    let rows = diesel::sql_query(SCHEDULE_RUN_SUMMARY_SQL)
        .bind::<diesel::sql_types::Uuid, _>(schedule_id)
        .bind::<diesel::sql_types::Integer, _>(shard_id)
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>, _>(since.to_diesel())
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>, _>(until.to_diesel())
        .load::<ScheduleRunStateSqlRow>(conn)
        .await
        .map_err(database_error)?;

    Ok(rows
        .into_iter()
        .map(|r| ScheduleRunStateCount {
            state: r.state,
            count: r.count,
        })
        .collect())
}
