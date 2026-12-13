//! Resolution of the latest run of a business id (issue #805).

use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

use crate::cached_stmt::CachePreparedDsl as _;
use uuid::Uuid;

use super::cancel::cancel_workflow_execution_collect;
use super::params::CancelledWorkflowExecution;
use crate::completion_trigger::DeferredTriggerStart;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::schema::harvest_workflow_executions;
use crate::types::ExecutionId;

// ─────────────────────────────────────────────────────────────────────────────
// Business-id ("latest run") resolution (issue #805)
// ─────────────────────────────────────────────────────────────────────────────

/// A single candidate run resolved for a `(workflow_name, workflow_id)` pair
/// on one shard (issue #805).
///
/// Deliberately lightweight — only the fields the "latest run" ranking needs —
/// so business-id resolution never loads a full [`WorkflowExecution`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRun {
    /// The internal execution id of the resolved run.
    pub exec_id: ExecutionId,
    /// The run's execution state (e.g. `RUNNING`, `COMPLETED`).
    pub state: String,
    /// When the run started; used to break ties among terminal runs.
    pub started_at: jiff::Timestamp,
}

/// The terminal states used by the SQL ranking filter in
/// [`resolve_execution_id_by_workflow_id`].
///
/// This is an alias for [`crate::erase::TERMINAL_STATES`], the single source of
/// truth for terminal-state classification. The SQL filter and the pure
/// [`select_resolved_run`] ranking both derive from this constant. The ranking
/// delegates to [`crate::erase::is_terminal_state`], a
/// `TERMINAL_STATES.contains`. So the two can never disagree about which
/// states are terminal. The drift is gone by construction, not only guarded by
/// a test.
const RESOLVE_TERMINAL_STATES: &[&str] = crate::erase::TERMINAL_STATES;

/// Pick the single best "latest run" from per-shard candidates (issue #805).
///
/// Ranking, matching the business-id resolution rule:
/// 1. the **non-terminal** candidate with the greatest `started_at`. This is
///    an active run, and at most one should exist per
///    `(workflow_name, workflow_id)`.
/// 2. otherwise the **most recent terminal** run by `started_at`.
/// 3. otherwise `None`.
///
/// Pure and no-DB: the plugin resolver fans out across shards, collects each
/// shard's best candidate, and calls this to pick the global winner. Terminal
/// classification delegates to [`crate::erase::is_terminal_state`] so it cannot
/// drift from the rest of the engine.
#[must_use]
pub fn select_resolved_run(candidates: Vec<ResolvedRun>) -> Option<ResolvedRun> {
    if let Some(active) = candidates
        .iter()
        .filter(|c| !crate::erase::is_terminal_state(&c.state))
        .max_by_key(|c| c.started_at)
        .cloned()
    {
        return Some(active);
    }
    candidates.into_iter().max_by_key(|c| c.started_at)
}

/// Resolve the best "latest run" for `(workflow_name, workflow_id)` on ONE
/// shard (issue #805).
///
/// Returns the single best candidate of the shard, ranked as in
/// [`select_resolved_run`]. Read-only.
///
/// The plugin fans this out across every shard and merges the results with
/// [`select_resolved_run`]. So a terminal here, while another shard holds an
/// active run, still resolves correctly.
///
/// Both queries are index-backed, but not by the same index — worth stating
/// since issue #1146 multiplies this lookup by the shard count. The active-run
/// probe's predicate implies that of the partial unique index
/// `harvest_we_workflow_name_workflow_id_active_key`. The terminal fallback has
/// no state predicate and so cannot use it; it is covered by the non-partial
/// `idx_harvest_wfx_workflow_identity (workflow_name, workflow_id, shard_id)`.
/// (The plain `UNIQUE (workflow_name, workflow_id)` this comment used to name
/// was dropped by the `20260427000000_harvest_continue_as_new` migration.)
pub async fn resolve_execution_id_by_workflow_id(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
) -> HarvestResult<Option<ResolvedRun>> {
    // Active-first: a non-terminal run for this key (at most one per shard via
    // the partial unique index). `started_at DESC` is defensive.
    let active = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_workflow_executions::state.ne_all(RESOLVE_TERMINAL_STATES))
        .order(harvest_workflow_executions::started_at.desc())
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::state,
            harvest_workflow_executions::started_at,
        ))
        .first::<(Uuid, String, crate::time::sql::SqlTimestamp)>(conn)
        .await
        .optional()
        .map_err(database_error)?;
    if let Some((id, state, started_at)) = active {
        return Ok(Some(ResolvedRun {
            exec_id: ExecutionId::from_uuid(id),
            state,
            started_at: started_at.to_jiff(),
        }));
    }

    // No active run on this shard: the most-recently-started row is the
    // most-recent terminal.
    //
    // A reconciled `MIGRATED` seal (`migrated_run_terminal_at` set) is
    // excluded outright rather than left to lose an ordinary `started_at`
    // tie-break (issue #1317 review, P1 follow-up). In practice a fresh
    // same-key run can only start after this seal's business key was
    // released. Its own `started_at` is therefore always later and already
    // wins here. The explicit exclusion removes the dependency on that
    // timing invariant instead of relying on it. It matches every other
    // "is this key still occupied" predicate in the engine.
    let terminal = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_workflow_executions::migrated_run_terminal_at.is_null())
        .order(harvest_workflow_executions::started_at.desc())
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::state,
            harvest_workflow_executions::started_at,
        ))
        .first::<(Uuid, String, crate::time::sql::SqlTimestamp)>(conn)
        .await
        .optional()
        .map_err(database_error)?;
    Ok(terminal.map(|(id, state, started_at)| ResolvedRun {
        exec_id: ExecutionId::from_uuid(id),
        state,
        started_at: started_at.to_jiff(),
    }))
}

/// The largest page that [`list_runs_by_workflow_id`] returns.
pub const MAX_RUNS_BY_WORKFLOW_ID: u32 = 1000;

/// List the runs of `(workflow_name, workflow_id)` in any state, oldest
/// start first, on ONE shard (issue #3048).
///
/// A page holds at most `limit` rows, capped at [`MAX_RUNS_BY_WORKFLOW_ID`].
/// The non-partial index `idx_harvest_wfx_workflow_identity` serves the
/// filter. A reconciled `MIGRATED` seal is left out, because its copy on
/// the target shard is the same run.
///
/// The agent crate reads the earlier runs of one compensation tree with it.
/// Each run of `agent_compensation:<root>` records the statuses that it
/// folded, so a restart never compensates a token twice.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the query fails.
pub async fn list_runs_by_workflow_id(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    limit: u32,
) -> HarvestResult<Vec<ResolvedRun>> {
    let rows = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::workflow_id.eq(workflow_id))
        .filter(harvest_workflow_executions::migrated_run_terminal_at.is_null())
        .order((
            harvest_workflow_executions::started_at.asc(),
            harvest_workflow_executions::id.asc(),
        ))
        .limit(i64::from(limit.min(MAX_RUNS_BY_WORKFLOW_ID)))
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::state,
            harvest_workflow_executions::started_at,
        ))
        .load::<(Uuid, String, crate::time::sql::SqlTimestamp)>(conn)
        .await
        .map_err(database_error)?;
    Ok(rows
        .into_iter()
        .map(|(id, state, started_at)| ResolvedRun {
            exec_id: ExecutionId::from_uuid(id),
            state,
            started_at: started_at.to_jiff(),
        })
        .collect())
}

/// The largest page that [`list_running_with_search_attrs`] returns.
pub const MAX_SEARCH_ATTR_PAGE: u32 = 1000;

/// List the running executions of `workflow_name` whose search attributes
/// contain `attrs`, in execution id order, on ONE shard.
///
/// `after` is the last execution id of the previous page, or `None` for the
/// first page. A page holds at most `limit` rows, capped at
/// [`MAX_SEARCH_ATTR_PAGE`]. The test is JSON containment, so
/// `{"agent_mesh": "desk"}` matches each run that carries that pair. The GIN
/// index `idx_harvest_we_search` serves the containment test.
///
/// The agent crate pauses a mesh with this scan. It returns the workflow id
/// of each run too, because the agent id is the workflow id.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the query fails.
pub async fn list_running_with_search_attrs(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    attrs: &serde_json::Value,
    after: Option<ExecutionId>,
    limit: u32,
) -> HarvestResult<Vec<(ExecutionId, String)>> {
    use diesel::PgJsonbExpressionMethods as _;

    let mut query = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::state.eq("RUNNING"))
        .filter(harvest_workflow_executions::search_attrs.contains(attrs.clone()))
        .order(harvest_workflow_executions::id.asc())
        .limit(i64::from(limit.min(MAX_SEARCH_ATTR_PAGE)))
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::workflow_id,
        ))
        .into_boxed();
    if let Some(after) = after {
        query = query.filter(harvest_workflow_executions::id.gt(after.as_uuid()));
    }
    let rows = query
        .load::<(Uuid, String)>(conn)
        .await
        .map_err(database_error)?;
    Ok(rows
        .into_iter()
        .map(|(id, workflow_id)| (ExecutionId::from_uuid(id), workflow_id))
        .collect())
}

/// The state and start time of the newest execution of `workflow_name`
/// whose search attributes contain `attrs`, on ONE shard (issue #2540).
///
/// A running execution comes first, so the state reads `RUNNING` when any
/// match still runs. Else the newest start wins. The test is JSON
/// containment, as in [`list_running_with_search_attrs`]. The agent crate
/// reads the last consolidation pass of an agent with it.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the query fails.
pub async fn latest_with_search_attrs(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    attrs: &serde_json::Value,
) -> HarvestResult<Option<(String, jiff::Timestamp)>> {
    use diesel::PgJsonbExpressionMethods as _;

    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .filter(harvest_workflow_executions::search_attrs.contains(attrs.clone()))
        .order((
            harvest_workflow_executions::state.eq("RUNNING").desc(),
            harvest_workflow_executions::started_at.desc(),
        ))
        .select((
            harvest_workflow_executions::state,
            harvest_workflow_executions::started_at,
        ))
        .first::<(String, crate::time::sql::SqlTimestamp)>(conn)
        .await
        .optional()
        .map(|row| row.map(|(state, started_at)| (state, started_at.to_jiff())))
        .map_err(database_error)
}

/// The search attribute that names the agent of a consolidation pass.
///
/// The agent crate publishes it on each pass that no agent run started
/// (issue #2540). `idx_harvest_we_consolidation_pass` keys on it.
pub const CONSOLIDATION_PASS_ATTR: &str = "agent_consolidation_of";

/// SQL for [`latest_consolidation_pass`].
///
/// `$1` is the workflow name. `$2` is the agent id as a JSON string. The
/// read returns what [`latest_with_search_attrs`] returns for
/// `{"agent_consolidation_of": agent}`, with the same order.
///
/// The containment read found the passes through the GIN index on
/// `search_attrs`. That index names every pass of the agent that retention
/// keeps. So the read fetched each of them from the heap, then sorted them to
/// return one row.
///
/// `idx_harvest_we_consolidation_pass` holds the same sort key in its order.
/// A backward scan of it returns the first row and stops. The `ORDER BY`
/// writes `state = 'RUNNING'` as a literal on purpose. A bound state value
/// does not match the index expression, so the plan would sort again.
///
/// For a scalar value, `@>` and the equality of `->` match the same runs.
/// An array or an object under the key matches neither.
pub const LATEST_CONSOLIDATION_PASS_SQL: &str = "SELECT state, started_at \
     FROM harvest_workflow_executions \
     WHERE workflow_name = $1 \
       AND (search_attrs -> 'agent_consolidation_of') = $2 \
     ORDER BY (state = 'RUNNING') DESC, started_at DESC \
     LIMIT 1";

/// The state and start time of the newest consolidation pass of `agent`, on
/// ONE shard (issue #2540).
///
/// It equals [`latest_with_search_attrs`] with
/// `{"agent_consolidation_of": agent}`. A running pass comes first, so the
/// state reads `RUNNING` when any pass of the agent still runs. Else the
/// newest start wins. Its cost does not grow with the passes that
/// retention keeps. See [`LATEST_CONSOLIDATION_PASS_SQL`].
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the query fails.
pub async fn latest_consolidation_pass(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    agent: &str,
) -> HarvestResult<Option<(String, jiff::Timestamp)>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
        started_at: jiff::Timestamp,
    }

    let rows: Vec<Row> = diesel::sql_query(LATEST_CONSOLIDATION_PASS_SQL)
        .bind::<diesel::sql_types::Text, _>(workflow_name)
        .bind::<diesel::sql_types::Jsonb, _>(serde_json::Value::String(agent.to_owned()))
        .cache_prepared()
        .load(conn)
        .await
        .map_err(database_error)?;
    Ok(rows
        .into_iter()
        .next()
        .map(|row| (row.state, row.started_at)))
}

/// Returns `true` when `err` reports that a target resolved by
/// [`resolve_execution_id_by_workflow_id`] raced to `CONTINUED_AS_NEW`
/// between resolution and a delivery/cancel attempt on it (issue #751).
///
/// A `CONTINUED_AS_NEW` predecessor always commits atomically with its
/// successor (see [`crate::worker::persist_workflow_continue_as_new`]). So
/// when this fires, a live successor already exists under the same
/// `(workflow_name, workflow_id)` key. The caller must re-resolve and retry.
/// It must not treat this as success (cancel) or as a definitive failure
/// (signal). Every *other* terminal state is a conclusive dead end.
///
/// Both [`cancel_workflow_execution_collect`] and
/// [`crate::signal::send_signal_idempotent`] report this as a
/// [`HarvestError::Config`] whose message ends in `"(CONTINUED_AS_NEW)"`. The
/// two prefixes are worded independently. So a match on the suffix alone is
/// stable across both call sites and couples to neither wording.
pub fn is_continued_as_new_race(err: &HarvestError) -> bool {
    matches!(err, HarvestError::Config(msg) if msg.ends_with("(CONTINUED_AS_NEW)"))
}

/// Outcome of resolving a `workflow_id`-targeted cancel request to a concrete
/// execution and attempting to cancel it (issue #751).
#[derive(Debug)]
pub enum ByIdCancelOutcome {
    /// The resolved run was cancelled. Carries the same payload
    /// [`cancel_workflow_execution_collect`] returns on success, so callers
    /// can spawn deferred starts / record metrics identically to the
    /// `ExecutionId`-targeted path.
    Cancelled {
        cancelled: Box<CancelledWorkflowExecution>,
        deferred: Vec<DeferredTriggerStart>,
        closed_children: Vec<(ExecutionId, String)>,
        metrics: Option<(String, String)>,
    },
    /// No run has ever existed for this `(workflow_name, workflow_id)`.
    /// Callers apply the same grace-window policy used for an unrecognized
    /// `ExecutionId` before reporting a definitive `target_unknown` failure.
    NoRunFound,
    /// The resolved run — whichever run was "current" at resolution time —
    /// is already terminal. The goal ("nothing is running under this
    /// business key") is already met: a no-op success, never an error.
    AlreadyTerminal,
    /// The resolved run raced to `CONTINUED_AS_NEW` between resolution and
    /// the cancel attempt: a live successor now exists under the same
    /// business key. Not success, not failure. The caller should leave this
    /// attempt unresolved. A later attempt (an inline retry or the next
    /// outbox tick) then re-resolves and finds the live successor.
    RacedToSuccessor,
}

/// Resolve a `(workflow_name, workflow_id)` target to its current run and
/// cancel it, closing the continue-as-new race by construction (issue #751,
/// AC2/AC3/AC5).
///
/// The "active" query of [`resolve_execution_id_by_workflow_id`] excludes
/// every [`crate::erase::TERMINAL_STATES`] state, `CONTINUED_AS_NEW`
/// included. The successor of a `CONTINUED_AS_NEW` predecessor always commits
/// in the same transaction. So a **direct** resolution never returns
/// `state == "CONTINUED_AS_NEW"`. The successor wins the "active" query. If
/// the successor is terminal too, it sorts later and wins the "most recent"
/// fallback query. So a terminal state seen directly here is genuine, not a
/// masked live run.
///
/// The one race to handle is the small window between the resolve step and
/// the cancel attempt. If the resolved run continues-as-new in that window,
/// [`is_continued_as_new_race`] recognises it. This function then reports
/// [`ByIdCancelOutcome::RacedToSuccessor`], not success or failure.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] for persistence failures. Every other
/// outcome (no run found, already terminal, raced to a successor, or
/// cancelled) is reported as `Ok`.
pub async fn resolve_and_cancel_by_workflow_id(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    reason: &str,
) -> HarvestResult<ByIdCancelOutcome> {
    let Some(run) = resolve_execution_id_by_workflow_id(conn, workflow_name, workflow_id).await?
    else {
        return Ok(ByIdCancelOutcome::NoRunFound);
    };
    if crate::erase::is_terminal_state(&run.state) {
        return Ok(ByIdCancelOutcome::AlreadyTerminal);
    }
    match cancel_workflow_execution_collect(conn, run.exec_id, reason, None).await {
        Ok((cancelled, deferred, closed_children, metrics)) => Ok(ByIdCancelOutcome::Cancelled {
            cancelled: Box::new(cancelled),
            deferred,
            closed_children,
            metrics,
        }),
        Err(HarvestError::NotFound(_)) => {
            // Vanishingly unlikely (the row existed a moment ago under this
            // same connection) but not impossible under a concurrent retention
            // sweep; treat identically to "never existed".
            Ok(ByIdCancelOutcome::NoRunFound)
        }
        Err(ref e) if is_continued_as_new_race(e) => Ok(ByIdCancelOutcome::RacedToSuccessor),
        Err(HarvestError::Config(_)) => {
            // Any other terminal state discovered via the race window between
            // our resolve and the cancel attempt's own lock — the target
            // completed/failed/etc. on its own; goal still met.
            Ok(ByIdCancelOutcome::AlreadyTerminal)
        }
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod resolve_by_workflow_id_tests {
    use super::{ResolvedRun, select_resolved_run};
    use crate::types::ExecutionId;
    use jiff::Timestamp;

    fn run(state: &str, minute: u32) -> ResolvedRun {
        ResolvedRun {
            exec_id: ExecutionId::new(),
            state: state.to_string(),
            started_at: at(minute),
        }
    }

    fn at(minute: u32) -> Timestamp {
        crate::time::utc_ymd_hms(2026, 1, 1, 0, minute, 0).unwrap()
    }

    #[test]
    fn empty_yields_none() {
        assert_eq!(select_resolved_run(Vec::new()), None);
    }

    #[test]
    fn single_terminal_is_returned() {
        let r = run("COMPLETED", 5);
        assert_eq!(select_resolved_run(vec![r.clone()]), Some(r));
    }

    #[test]
    fn only_active_is_returned() {
        let active = run("RUNNING", 3);
        assert_eq!(select_resolved_run(vec![active.clone()]), Some(active));
    }

    #[test]
    fn active_wins_over_terminals_regardless_of_started_at() {
        // The active run is OLDER than a terminal — it must still win (AC2).
        let active = run("RUNNING", 1);
        let newer_terminal = run("COMPLETED", 9);
        let older_terminal = run("FAILED", 2);
        let picked = select_resolved_run(vec![older_terminal, newer_terminal, active.clone()])
            .expect("some");
        assert_eq!(picked, active, "the non-terminal run wins even when older");
    }

    #[test]
    fn no_active_picks_most_recent_terminal_by_started_at() {
        let oldest = run("FAILED", 1);
        let newest = run("COMPLETED", 8);
        let middle = run("CANCELLED", 4);
        let picked = select_resolved_run(vec![oldest, newest.clone(), middle]).expect("some");
        assert_eq!(picked, newest, "most recent terminal by started_at");
    }

    #[test]
    fn paused_counts_as_active() {
        // PAUSED is a non-terminal active state (issue #383).
        let paused = run("PAUSED", 2);
        let terminal = run("COMPLETED", 7);
        let picked = select_resolved_run(vec![terminal, paused.clone()]).expect("some");
        assert_eq!(picked, paused);
    }

    #[test]
    fn sealed_states_are_terminal() {
        // CONTINUED_AS_NEW and TERMINATED are terminal (is_terminal_state), so a
        // fresh RUNNING successor must win over a sealed predecessor.
        let can = run("CONTINUED_AS_NEW", 1);
        let terminated = run("TERMINATED", 2);
        let successor = run("RUNNING", 3);
        let picked = select_resolved_run(vec![can, terminated, successor.clone()]).expect("some");
        assert_eq!(picked, successor);
    }

    #[test]
    fn two_actives_picks_most_recent_defensively() {
        // At most one active run should exist per (name,id), but if two are
        // observed across shards (writable-subset drift), pick the newest.
        let older = run("RUNNING", 1);
        let newer = run("PAUSED", 5);
        let picked = select_resolved_run(vec![older, newer.clone()]).expect("some");
        assert_eq!(picked, newer);
    }

    #[test]
    fn resolve_terminal_states_matches_is_terminal_state() {
        // The SQL filter list and the pure classification in
        // select_resolved_run both derive from crate::erase::TERMINAL_STATES.
        // So they are equal *by construction* (RESOLVE_TERMINAL_STATES is an
        // alias for that constant). This test asserts that identity plus exact
        // set equality against is_terminal_state in both directions. So a
        // future refactor that reintroduces a second literal list is caught.
        assert!(
            std::ptr::eq(
                super::RESOLVE_TERMINAL_STATES,
                crate::erase::TERMINAL_STATES
            ),
            "RESOLVE_TERMINAL_STATES must alias crate::erase::TERMINAL_STATES \
             (single source of truth)"
        );
        // Every state in the list is terminal.
        for state in super::RESOLVE_TERMINAL_STATES {
            assert!(
                crate::erase::is_terminal_state(state),
                "{state} in RESOLVE_TERMINAL_STATES must be terminal"
            );
        }
        // Every terminal state (per is_terminal_state) is in the list — the
        // reverse direction, so the two sets are exactly equal.
        for state in [
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
            "CONTINUED_AS_NEW",
            "TERMINATED",
        ] {
            assert!(
                crate::erase::is_terminal_state(state),
                "{state} must be terminal per is_terminal_state"
            );
            assert!(
                super::RESOLVE_TERMINAL_STATES.contains(&state),
                "{state} must be in RESOLVE_TERMINAL_STATES"
            );
        }
        for active in ["RUNNING", "PAUSED"] {
            assert!(
                !crate::erase::is_terminal_state(active),
                "{active} must not be terminal"
            );
            assert!(
                !super::RESOLVE_TERMINAL_STATES.contains(&active),
                "{active} must not be in RESOLVE_TERMINAL_STATES"
            );
        }
    }
}
