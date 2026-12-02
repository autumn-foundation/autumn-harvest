//! Stalled and history-bloat workflow loads.

use super::list_filters::WorkflowFilters;
use super::list_query::{
    apply_canary_list_exclusion, apply_min_history_events_filter, apply_search_attr_filters,
    observe_shards,
};
use super::state::HarvestApiState;
use super::workflow_detail::{StallReason, StalledWorkflowRow};
use crate::shard_fanout::{FanoutRows, ShardObservation, collect_fanout_rows};
use autumn_harvest::erase;
use autumn_harvest::error::{HarvestResult, database_error};
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::schema::{
    harvest_events, harvest_signals, harvest_task_queue, harvest_timers,
    harvest_workflow_executions, harvest_workflow_executions_ext,
};
use autumn_harvest::time::sql::SqlTimestamp;
use autumn_web::error::AutumnError;
use diesel::{BoolExpressionMethods, ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff_diesel::ToDiesel;

/// Per-shard stall-discovery query (issue #486).
///
/// Returns executions in a non-terminal state whose most recent
/// `harvest_events` row is older than `no_progress_minutes`. By default,
/// executions whose only pending work is a future-dated durable timer are
/// excluded (correctly sleeping ≠ stalled); `include_sleeping = true` opts
/// them back in. Executions with overdue unfired timers are always included
/// regardless of `include_sleeping`.
///
/// Implementation uses five queries per shard:
/// 1. Stalled candidates — Diesel boxed query with a raw `NOT EXISTS` filter
///    for the age check (efficient via `idx_harvest_events_exec_last`)
/// 2. Batch last-event-at via `GROUP BY MAX(timestamp)`
/// 3. Pending activity, child, signal, and future-timer sets via `.eq_any`
#[allow(clippy::too_many_lines)]
pub async fn load_stalled_workflows(
    conn: &mut AsyncPgConnection,
    filters: &WorkflowFilters,
) -> HarvestResult<Vec<StalledWorkflowRow>> {
    use diesel::dsl::{max, sql};
    use diesel::sql_types::{BigInt, Bool, Text};
    use std::collections::{HashMap, HashSet};

    let Some(minutes) = filters.no_progress_minutes else {
        return Ok(vec![]);
    };

    // PAUSED executions are intentionally blocked from making progress at the
    // claim layer, so after N minutes they are always "stalled" — a guaranteed
    // false positive.  Exclude them from the default scan; callers that want to
    // surface long-running pauses can filter explicitly with state=PAUSED.
    let active_states: Vec<&str> = if filters.states.is_empty() {
        vec!["RUNNING", "SUSPENDED"]
    } else {
        filters
            .states
            .iter()
            .map(String::as_str)
            .filter(|s| matches!(*s, "RUNNING" | "SUSPENDED" | "PAUSED"))
            .collect()
    };
    if active_states.is_empty() {
        return Ok(vec![]);
    }

    // ── Step 1: find stalled candidate executions ──────────────────────────
    // No per-shard limit here. The global limit is applied after cross-shard
    // sorting in load_stalled_workflows_from_shards. So oldest stalls are never
    // dropped by a premature per-shard truncation.
    let mut query = harvest_workflow_executions::table
        .into_boxed()
        .filter(harvest_workflow_executions::state.eq_any(active_states))
        // No event newer than N minutes — O(1) per candidate with the covering index.
        // Qualify the outer table's id to avoid ambiguity with harvest_events.id (Int8).
        .filter(
            sql::<Bool>(
                "NOT EXISTS (\
                    SELECT 1 FROM harvest_events \
                    WHERE workflow_exec_id = harvest_workflow_executions.id \
                    AND timestamp >= NOW() - ",
            )
            .bind::<BigInt, _>(minutes)
            .sql(" * INTERVAL '1 minute')"),
        )
        .order(harvest_workflow_executions::created_at.desc());

    if let Some(name) = &filters.workflow_name {
        query = query.filter(harvest_workflow_executions::workflow_name.eq(name.as_str()));
    }
    // Issue #796 (AC8): hide synthetic liveness canary runs from the stalled
    // view too, unless the caller explicitly filters to a canary workflow name.
    // Without this, a canary stuck RUNNING would surface in
    // `GET /workflows?no_progress_minutes=N`, the same endpoint AC8 excludes.
    // A wedged timeout scanner, a failure the canary exists to detect, causes
    // exactly that.
    query = apply_canary_list_exclusion(query, filters);
    if let Some(owner) = &filters.owner {
        query = query.filter(harvest_workflow_executions::owner.eq(owner.as_str()));
    }
    if let Some(severity) = &filters.severity {
        query = query.filter(harvest_workflow_executions::severity.eq(severity.as_str()));
    }
    // Honor the soft-SLA filter on the stalled path too (issue #487): without
    // this, `?sla_breached=true&no_progress_minutes=N` would return unbreached
    // stalled rows because this loader bypasses `load_workflows`.
    if filters.sla_breached {
        query = query.filter(harvest_workflow_executions_ext::sla_breached.eq(true));
    }
    // Honor the ND-block filter on the stalled path too (issue #603), for the
    // same bypass reason as sla_breached above.
    if filters.nd_blocked {
        query = query
            .filter(harvest_workflow_executions::nd_blocked_at.is_not_null())
            .filter(harvest_workflow_executions::state.eq("RUNNING"));
    }
    // Honor the legal-hold filter on the stalled path too (issue #747), for the
    // same bypass reason as sla_breached/nd_blocked above.
    if filters.legal_hold {
        let now = jiff::Timestamp::now();
        query = query
            .filter(harvest_workflow_executions_ext::legal_hold_set_at.is_not_null())
            .filter(
                harvest_workflow_executions::legal_hold_until
                    .is_null()
                    .or(harvest_workflow_executions::legal_hold_until.gt(now.to_diesel())),
            );
    }
    // Honor the start_source provenance filter (issue #740) on the stalled path
    // too, for the same bypass reason as sla_breached/nd_blocked/legal_hold above.
    // "unknown" matches NULL / pre-upgrade rows or a literal "unknown" (a retry of
    // a NULL predecessor could store the literal string); see load_workflows.
    if let Some(src) = &filters.start_source {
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
    // Honor the time-range and exec-id-prefix filters (issue #498) on the
    // stalled path too. This loader bypasses `load_workflows`. Without these,
    // `?no_progress_minutes=N&started_after=…` (or `&exec_id_prefix=…`) would
    // return rows outside the requested bounds.
    if let Some(after) = filters.started_after {
        query = query.filter(harvest_workflow_executions::started_at.ge(after.to_diesel()));
    }
    if let Some(before) = filters.started_before {
        query = query.filter(harvest_workflow_executions::started_at.le(before.to_diesel()));
    }
    if let Some(prefix) = &filters.exec_id_prefix {
        let pattern = format!("{}%", prefix.to_lowercase());
        query = query.filter(sql::<Bool>("CAST(id AS TEXT) ILIKE ").bind::<Text, _>(pattern));
    }

    // Same bounded existence check as `load_workflows` — see
    // `apply_min_history_events_filter`.
    query = apply_min_history_events_filter(query, filters.min_history_events);

    // Honor the search-attribute filters on the stalled path too (issue #506
    // review). This loader bypasses `load_workflows`. Without this,
    // `?no_progress_minutes=N&search_attr_filter=…` (or the legacy
    // `&search_attr=…`) returned every stalled row.
    query = apply_search_attr_filters(
        query,
        &filters.search_attrs,
        &filters.search_attr_predicates,
        &filters.filter,
    );

    if !filters.include_sleeping {
        // Include an execution if it has any non-timer pending work. Also
        // include it if it has no future-dated unfired timer (nothing to sleep
        // on), or an overdue unfired timer (it should have progressed). The only
        // excluded case is "correctly sleeping": a future-dated timer is the
        // sole pending item and no timers are overdue.
        query = query.filter(sql::<Bool>(
            "(\
                EXISTS(\
                    SELECT 1 FROM harvest_task_queue \
                    WHERE workflow_exec_id = harvest_workflow_executions.id \
                    AND state IN ('PENDING','CLAIMED','RUNNING','BACKOFF')\
                ) \
             OR EXISTS(\
                    SELECT 1 FROM harvest_workflow_executions c \
                    WHERE c.parent_id = harvest_workflow_executions.id \
                    AND c.state NOT IN (\
                        'COMPLETED','FAILED','CANCELLED',\
                        'TIMED_OUT','CONTINUED_AS_NEW','TERMINATED'\
                    )\
                ) \
             OR EXISTS(\
                    SELECT 1 FROM harvest_signals \
                    WHERE workflow_exec_id = harvest_workflow_executions.id AND consumed = false\
                ) \
             OR NOT EXISTS(\
                    SELECT 1 FROM harvest_timers \
                    WHERE workflow_exec_id = harvest_workflow_executions.id \
                    AND fired = false AND fires_at > NOW()\
                )\
             OR EXISTS(\
                    SELECT 1 FROM harvest_timers \
                    WHERE workflow_exec_id = harvest_workflow_executions.id \
                    AND fired = false AND fires_at <= NOW()\
                )\
            )",
        ));
    }

    let candidates: Vec<WorkflowExecution> = query
        .select(WorkflowExecution::as_select())
        .load(conn)
        .await
        .map_err(database_error)?;

    if candidates.is_empty() {
        return Ok(vec![]);
    }

    let exec_ids: Vec<uuid::Uuid> = candidates.iter().map(|e| e.id).collect();

    // ── Step 2: batch-fetch last_event_at per execution ────────────────────
    let last_event_ats: HashMap<uuid::Uuid, jiff::Timestamp> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq_any(&exec_ids))
        .group_by(harvest_events::workflow_exec_id)
        .select((
            harvest_events::workflow_exec_id,
            max(harvest_events::timestamp),
        ))
        .load::<(uuid::Uuid, Option<SqlTimestamp>)>(conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .filter_map(|(id, ts)| ts.map(|t| (id, t.to_jiff())))
        .collect();

    // Issue #704 (PR #1139 review): `history_event_count` is populated ONLY
    // when the request set `history_bloat_min_events`, per
    // `docs/api-contract.json`. That is the dedicated AC2 discovery path,
    // served by `load_history_bloat_workflows`. `list_workflows` routes to that
    // loader *instead of* this one. The two are mutually exclusive: a request
    // with both `history_bloat_min_events` and `no_progress_minutes` gets 400.
    //
    // This function (`load_stalled_workflows`, the `no_progress_minutes` path)
    // must therefore NEVER populate the field. That holds even when the general
    // `min_history_events` filter (issue #493) is also supplied. It composes as
    // a pure row FILTER here (applied above) and never changes the response
    // shape. An earlier cut ran an extra batch `COUNT(*)` query and populated
    // `history_event_count` whenever `min_history_events` was set. That changed
    // the JSON shape for existing `?no_progress_minutes=N&min_history_events=M`
    // callers and paid for a query the response never needed.

    // ── Step 3: any runnable task queue row (activity or workflow type) ────────
    // Checking all task_type values mirrors the sleeping-filter predicate. So an
    // execution with a stuck workflow task is not mislabelled no_pending_work.
    let has_activity: HashSet<uuid::Uuid> = harvest_task_queue::table
        .filter(
            harvest_task_queue::workflow_exec_id
                .eq_any(exec_ids.iter().map(|id| Some(*id)).collect::<Vec<_>>()),
        )
        .filter(harvest_task_queue::state.eq_any(["PENDING", "CLAIMED", "RUNNING", "BACKOFF"]))
        .select(harvest_task_queue::workflow_exec_id)
        .distinct()
        .load::<Option<uuid::Uuid>>(conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .flatten()
        .collect();

    // ── Step 4: non-terminal child workflows ────────────────────────────────
    let has_child: HashSet<uuid::Uuid> = harvest_workflow_executions::table
        .filter(
            harvest_workflow_executions::parent_id
                .eq_any(exec_ids.iter().map(|id| Some(*id)).collect::<Vec<_>>()),
        )
        .filter(harvest_workflow_executions::state.ne_all([
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
            "CONTINUED_AS_NEW",
            "TERMINATED",
        ]))
        .select(harvest_workflow_executions::parent_id)
        .distinct()
        .load::<Option<uuid::Uuid>>(conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .flatten()
        .collect();

    // ── Step 5: unconsumed (buffered) signals ───────────────────────────────
    let has_signal: HashSet<uuid::Uuid> = harvest_signals::table
        .filter(harvest_signals::workflow_exec_id.eq_any(&exec_ids))
        .filter(diesel::dsl::not(harvest_signals::consumed))
        .select(harvest_signals::workflow_exec_id)
        .distinct()
        .load::<uuid::Uuid>(conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .collect();

    // Capture now once — reused for timer comparison and age calculation to
    // ensure temporal consistency across both.
    let now = jiff::Timestamp::now();

    // ── Step 6: any unfired timer (future-dated OR overdue) ─────────────────
    // The sleeping-filter SQL restricts "correctly sleeping" to fires_at > NOW().
    // So overdue timers are never excluded from candidates. Checking
    // fired = false without a fires_at bound classifies those executions as
    // SleepingTimer rather than letting them fall through to NoPendingWork.
    let has_unfired_timer: HashSet<uuid::Uuid> = harvest_timers::table
        .filter(harvest_timers::workflow_exec_id.eq_any(&exec_ids))
        .filter(harvest_timers::fired.eq(false))
        .select(harvest_timers::workflow_exec_id)
        .distinct()
        .load::<uuid::Uuid>(conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .collect();

    Ok(candidates
        .into_iter()
        .map(|execution| {
            let id = execution.id;
            let last_event_at = last_event_ats.get(&id).copied();
            let last_event_age_seconds = last_event_at
                .map(|ts| std::time::Duration::try_from(now - ts).map_or(0.0, |d| d.as_secs_f64()));
            let stall_reason = Some(if has_activity.contains(&id) {
                StallReason::PendingActivity
            } else if has_child.contains(&id) {
                StallReason::PendingChild
            } else if has_signal.contains(&id) {
                StallReason::AwaitingSignal
            } else if has_unfired_timer.contains(&id) {
                StallReason::SleepingTimer
            } else {
                StallReason::NoPendingWork
            });
            StalledWorkflowRow {
                execution,
                last_event_at,
                last_event_age_seconds,
                stall_reason,
                // Never populated on this (`no_progress_minutes`) path. See the
                // issue #704 note above.
                history_event_count: None,
            }
        })
        .collect())
}

// ── Issue #704: operator early-warning discovery for workflow history bloat
// ─────────────────────────────────────────────────────────────────────────
//
// A dedicated `history_bloat_min_events` discovery path. Its query parameter
// is DISTINCT from the general `min_history_events` filter (issue #493), which
// already composes on `load_workflows`/`load_stalled_workflows`. AC1 requires
// the response be (a) restricted to live (non-terminal) executions and (b)
// sorted by history size descending. The general filter does neither. It
// composes with the caller's own `state=`/`order=`/pagination choice, and must
// keep doing so. A separate param is deliberate: repurposing
// `min_history_events` for this behavior broke callers combining it with
// `state=`/pagination (see the PR #1139 review). This path mirrors
// `load_stalled_workflows`'s multi-step-query shape rather than retrofitting
// the general loader. So the existing `min_history_events` composition on the
// default/stalled paths stays byte-for-byte unchanged.

/// Per-shard history-bloat discovery query (issue #704, AC1/AC2).
///
/// Returns non-terminal (live) executions whose current recorded
/// `harvest_events` count is `>= filters.history_bloat_min_events`. When
/// `filters.min_history_events` is also supplied, the count must meet it too.
/// The two thresholds compose; neither silently overrides the other (PR #1139
/// review). Each row carries its `history_event_count`, so the caller can
/// rank/triage without a second round-trip. Returns `Ok(vec![])` immediately
/// when `history_bloat_min_events` is unset.
///
/// Non-terminal is enforced unconditionally (`state NOT IN` the six terminal
/// states), in addition to any caller-supplied `state=` filter. The two AND
/// together. So a `state=RUNNING` request narrows further as expected. A
/// `state=COMPLETED` request yields zero rows (an incompatible combination)
/// rather than silently overriding the caller's explicit choice.
///
/// Bounded per-shard (PR #1139 review). Rows are ordered by the current event
/// count descending, with an `id` ascending tie-break matching
/// [`build_history_bloat_fanout`]'s cross-shard merge order. They are limited
/// to `filters.limit` rows *before* any full [`WorkflowExecution`] row loads.
/// Otherwise a shard with a large live population could make this query
/// materialize, transfer and JSON-decode rows that the final, truncated
/// response never shows.
#[allow(clippy::too_many_lines)]
pub async fn load_history_bloat_workflows(
    conn: &mut AsyncPgConnection,
    filters: &WorkflowFilters,
) -> HarvestResult<Vec<StalledWorkflowRow>> {
    use diesel::dsl::sql;
    use diesel::sql_types::{BigInt, Bool, Jsonb, Text};

    // Correlated subquery computing each candidate's EXACT current recorded
    // event count, for the `SELECT`/`ORDER BY` pair below. AC2 needs the real
    // number for ranking/reporting, so this instance is inherent: there is no
    // threshold to bound it against. `ORDER BY` references the `SELECT`'s
    // output alias (`HISTORY_EVENT_COUNT_ALIAS`, below) rather than re-stating
    // the subquery text, so the two share exactly one evaluation.
    //
    // The WHERE-clause threshold check below is a SEPARATE, bounded predicate
    // (`apply_min_history_events_filter`). Postgres evaluates WHERE before the
    // SELECT list/ORDER BY in logical processing order. Sharing one physical
    // scan across that boundary would need a `LATERAL`/CTE join. That rewrite
    // was judged too invasive for this fix (PR #1139 review). The two
    // count-threshold filters in WHERE (this parameter and the composed
    // `min_history_events`) collapse into ONE combined, bounded existence
    // check. So a non-bloated candidate (the common case) is rejected by a scan
    // capped at `effective_min_events` rows, not two unbounded `COUNT(*)`
    // scans. A bloated candidate still pays one EXACT count afterward, for
    // ranking. That is inherent to what this endpoint reports. See
    // `apply_min_history_events_filter`'s doc comment for the mechanism and
    // measurements.
    const HISTORY_EVENT_COUNT_SUBQUERY: &str = "(SELECT COUNT(*) FROM harvest_events \
         WHERE workflow_exec_id = harvest_workflow_executions.id)";
    const HISTORY_EVENT_COUNT_ALIAS: &str = "history_event_count";

    let Some(min_events) = filters.history_bloat_min_events else {
        return Ok(vec![]);
    };
    // PR #1139 review: `count >= a AND count >= b` is exactly
    // `count >= max(a, b)`. So the stricter of the two count-threshold filters
    // always wins, whichever parameter supplies it. It is computed here, in
    // Rust, rather than as two ANDed SQL predicates. One predicate halves the
    // WHERE-clause evaluation count when both filters are supplied. The
    // semantics are identical either way.
    let effective_min_events = filters
        .min_history_events
        .map_or(min_events, |min_history| min_history.max(min_events));

    // ── Step 1: find candidate executions, bounded per-shard (AC1/AC2) ──────
    // PR #1139 review: each shard used to `.load()` every live match, unbounded.
    // It truncated only after the cross-shard merge. A shard with a large live
    // population could then materialize thousands of full `WorkflowExecution`
    // rows, JSON payload columns included. All but `filters.limit` of them were
    // then discarded.
    //
    // The fix orders by the same count expression the final merge sorts by
    // (`build_history_bloat_fanout`), with the identical `id` ASC tie-break. It
    // applies `.limit(filters.limit)` per shard. That is a correct
    // top-K-per-partition-then-merge. A row outside a shard's local
    // top-`filters.limit` under this order has `filters.limit` rows on that
    // shard ranked at or above it. So it can never be in the global top-K after
    // the merge, and excluding it here changes nothing in the final result.
    let mut query = harvest_workflow_executions::table
        .into_boxed()
        // AC1: "live (non-terminal)", unconditional, ANDed with any explicit
        // `state=` filter below. Derives from `erase::TERMINAL_STATES`, the
        // engine's single source of truth for terminal states. So this filter
        // never drifts from the states that `is_terminal_state` and
        // `resolve_execution_id_by_workflow_id` (issue #805) treat as terminal.
        .filter(harvest_workflow_executions::state.ne_all(erase::TERMINAL_STATES));
    // Bounded existence check — see `apply_min_history_events_filter`. Reads
    // at most `effective_min_events` rows from `harvest_events` regardless of
    // how large a candidate's true recorded history is, rather than an
    // unbounded `COUNT(*)`.
    query = apply_min_history_events_filter(query, Some(effective_min_events));

    if !filters.states.is_empty() {
        query = query.filter(harvest_workflow_executions::state.eq_any(filters.states.clone()));
    }
    if let Some(name) = &filters.workflow_name {
        query = query.filter(harvest_workflow_executions::workflow_name.eq(name.as_str()));
    }
    // Issue #796 (AC8): hide synthetic liveness canary runs unless the caller
    // explicitly filters to a canary workflow name.
    query = apply_canary_list_exclusion(query, filters);
    if let Some(owner) = &filters.owner {
        query = query.filter(harvest_workflow_executions::owner.eq(owner.as_str()));
    }
    if let Some(severity) = &filters.severity {
        query = query.filter(harvest_workflow_executions::severity.eq(severity.as_str()));
    }
    query = apply_search_attr_filters(
        query,
        &filters.search_attrs,
        &filters.search_attr_predicates,
        &filters.filter,
    );
    // PR #1139 review: mirror `load_workflows`'s `failure_cause` handling.
    // Omitting it broadened the result to unrelated bloated executions when the
    // two filters are combined. It must narrow to the ones blocked by the named
    // cause (e.g. non-determinism).
    if let Some(cause) = &filters.failure_cause {
        let predicate = serde_json::json!({ "failure_cause": cause });
        query = query.filter(sql::<Bool>("search_attrs @> ").bind::<Jsonb, _>(predicate));
    }
    if filters.sla_breached {
        query = query.filter(harvest_workflow_executions_ext::sla_breached.eq(true));
    }
    if filters.nd_blocked {
        query = query
            .filter(harvest_workflow_executions::nd_blocked_at.is_not_null())
            .filter(harvest_workflow_executions::state.eq("RUNNING"));
    }
    if filters.legal_hold {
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
    if let Some(after) = filters.started_after {
        query = query.filter(harvest_workflow_executions::started_at.ge(after.to_diesel()));
    }
    if let Some(before) = filters.started_before {
        query = query.filter(harvest_workflow_executions::started_at.le(before.to_diesel()));
    }
    if let Some(prefix) = &filters.exec_id_prefix {
        let pattern = format!("{}%", prefix.to_lowercase());
        query = query.filter(sql::<Bool>("CAST(id AS TEXT) ILIKE ").bind::<Text, _>(pattern));
    }

    // ── Step 2: order by history size, bound, and fetch the count alongside
    // each row in the SAME query (AC2). There is no separate batch-count round
    // trip, and no full row materializes beyond the per-shard `LIMIT`.
    // `ORDER BY` references the `SELECT`'s output alias by name (PR #1139
    // review) rather than re-stating the correlated subquery. Postgres
    // documents that a bare, simple-name `ORDER BY` expression resolves to a
    // matching output column. It falls back to a same-named input column only
    // when no output alias matches. So the two clauses share exactly one
    // evaluation of the subquery per candidate row.
    let rows: Vec<(WorkflowExecution, i64)> = query
        .order(sql::<BigInt>(HISTORY_EVENT_COUNT_ALIAS).desc())
        .then_order_by(harvest_workflow_executions::id.asc())
        .limit(filters.limit)
        .select((
            WorkflowExecution::as_select(),
            sql::<BigInt>(&format!(
                "{HISTORY_EVENT_COUNT_SUBQUERY} AS {HISTORY_EVENT_COUNT_ALIAS}"
            )),
        ))
        .load(conn)
        .await
        .map_err(database_error)?;

    Ok(rows
        .into_iter()
        .map(|(execution, history_event_count)| StalledWorkflowRow {
            execution,
            last_event_at: None,
            last_event_age_seconds: None,
            stall_reason: None,
            history_event_count: Some(history_event_count),
        })
        .collect())
}

/// Fan-out `load_history_bloat_workflows` across all configured shards and
/// merge results sorted by `history_event_count` descending, truncated to
/// `filters.limit` (issue #704, AC1).
///
/// Partial availability (issue #756): an unreachable shard is folded into the
/// returned [`FanoutRows`] rather than failing the whole request. Reachable
/// shards' rows still merge, sort, and truncate normally.
pub async fn load_history_bloat_workflows_from_shards(
    api_state: &HarvestApiState,
    filters: &WorkflowFilters,
) -> Result<FanoutRows<StalledWorkflowRow>, AutumnError> {
    let observations = observe_shards(api_state, |_shard_id, mut conn| {
        let filters = filters.clone();
        async move {
            load_history_bloat_workflows(&mut conn, &filters)
                .await
                .map_err(|e| e.to_string())
        }
    })
    .await?;

    Ok(build_history_bloat_fanout(observations, filters.limit))
}

/// Merge, sort by `history_event_count` descending, and truncate per-shard
/// history-bloat observations (pure, no DB) — issue #704.
///
/// Ties break on `execution.id` for a total, deterministic order across
/// repeated calls. A row with no computed count sorts as `0` and never panics.
/// That is unreachable in practice: every candidate is fetched with its count
/// in the same loader pass.
pub fn build_history_bloat_fanout(
    observations: Vec<ShardObservation<StalledWorkflowRow>>,
    limit_raw: i64,
) -> FanoutRows<StalledWorkflowRow> {
    let FanoutRows {
        mut rows,
        status,
        unavailable_shards,
    } = collect_fanout_rows(observations);

    rows.sort_by(|a, b| {
        b.history_event_count
            .unwrap_or(0)
            .cmp(&a.history_event_count.unwrap_or(0))
            .then_with(|| a.execution.id.cmp(&b.execution.id))
    });
    rows.truncate(usize::try_from(limit_raw).unwrap_or(usize::MAX));
    FanoutRows {
        rows,
        status,
        unavailable_shards,
    }
}

/// Fan-out `load_stalled_workflows` across all configured shards and merge
/// results sorted oldest-stall-first, truncated to `filters.limit`.
///
/// Partial availability (issue #756): an unreachable shard is folded into the
/// returned [`FanoutRows`] rather than failing the whole request. Reachable
/// shards' rows still merge, sort, and truncate normally.
pub async fn load_stalled_workflows_from_shards(
    api_state: &HarvestApiState,
    filters: &WorkflowFilters,
) -> Result<FanoutRows<StalledWorkflowRow>, AutumnError> {
    let observations = observe_shards(api_state, |_shard_id, mut conn| {
        let filters = filters.clone();
        async move {
            load_stalled_workflows(&mut conn, &filters)
                .await
                .map_err(|e| e.to_string())
        }
    })
    .await?;

    Ok(build_stalled_fanout(observations, filters.limit))
}

/// Merge, sort oldest-stall-first, and truncate per-shard stalled observations
/// (pure, no DB) — issue #756.
pub fn build_stalled_fanout(
    observations: Vec<ShardObservation<StalledWorkflowRow>>,
    limit_raw: i64,
) -> FanoutRows<StalledWorkflowRow> {
    let FanoutRows {
        mut rows,
        status,
        unavailable_shards,
    } = collect_fanout_rows(observations);

    // Sort oldest-stall-first: the most actionable workflows appear at the top.
    rows.sort_by(|a, b| {
        a.last_event_at
            .cmp(&b.last_event_at)
            .then_with(|| a.execution.id.cmp(&b.execution.id))
    });
    rows.truncate(usize::try_from(limit_raw).unwrap_or(usize::MAX));
    FanoutRows {
        rows,
        status,
        unavailable_shards,
    }
}
