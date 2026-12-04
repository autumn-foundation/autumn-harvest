//! DAG triggers and the `harvest_schedules` rows of DAG schedules.

use crate::schema::harvest_schedules_ext;
use crate::table_split::SetExt;
use jiff_diesel::ToDiesel;

use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel::{BoolExpressionMethods, ExpressionMethods};
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use serde_json::Value;

use crate::error::{HarvestError, HarvestResult};
use crate::execution::{StartWorkflowParams, StartedWorkflowExecution};
use crate::models::{HarvestSchedule, NewHarvestSchedule};
use crate::policy::{OverlapPolicy, Schedule};
use crate::schema::harvest_schedules;
use crate::types::ExecutionId;
use crate::worker::{DbPool, DispatchDeadline};

use super::cadence::next_run_after;
use super::cadence::schedule_expr;
use super::overdue::schedule_running_basis;
use super::overlap::buffered_runs_to_json;
use super::overlap::parse_buffered_runs;
use super::runtime::RegisteredDag;
use super::schedule_rows::dag_schedule_row_is_converged;

/// Trigger a DAG run as a workflow execution (issue #256 Step 5).
///
/// All DAGs run on the unified workflow execution path. This starts a workflow
/// execution for the named DAG using `start_or_load_workflow_execution`.
///
/// # Errors
///
/// Returns [`HarvestError`] if the DB pool is exhausted or the workflow start
/// transaction fails.
#[allow(clippy::too_many_arguments)]
// Issue #617 added three chain-cap fields to the StartWorkflowParams literal here.
#[allow(clippy::too_many_lines)]
pub async fn trigger_unified_dag(
    pool: DbPool,
    dag_name: &str,
    run_conf: Option<Value>,
    shard: crate::types::ShardId,
    default_queue: &str,
    owner: Option<&str>,
    runbook_url: Option<&str>,
    severity: Option<&str>,
    // Issue #743 (PR #1141): a manual/MCP trigger threads the DAG's declared
    // `execution_timeout`/`sla` and the fleet-wide
    // `max_workflow_execution_timeout` ceiling. It does so the SAME way as the
    // scheduler tick's main dispatch path. Both resolve from the DAG's own
    // shadow `WorkflowInfo`. `DagInfo::as_workflow_info()` registers it under
    // `dag_name` in `registry.workflows`.
    registry: &crate::worker::HandlerRegistry,
    // Workflow-start provenance for this DAG run (issue #740). The caller
    // decides: a manual HTTP/UI trigger passes `Schedule`, a scheduler tick
    // `Schedule`, a backfill `Backfill`. `started_by` carries the operator
    // actor when the trigger is human-initiated.
    start_source: crate::types::StartSource,
    started_by: Option<&str>,
) -> HarvestResult<StartedWorkflowExecution> {
    use diesel_async::AsyncConnection;

    let mut db = crate::replication::fenced_checkout(&pool)
        .await
        .map_err(|error| HarvestError::Database(error.to_string()))?;

    let exec_id = ExecutionId::new_for_shard(shard);
    // Use the exec_id UUID as the deduplication key so back-to-back manual
    // triggers always produce distinct workflow IDs regardless of clock resolution.
    let workflow_id = format!("{dag_name}-{exec_id}");

    // Resolve the DAG schedule row by its DAG marker first. Some upgrade paths
    // can still have workflow-only rows, so use those as a fallback until
    // registration merges them.
    //
    // The pause and `max_active_runs` checks and the start run in one
    // transaction, under a lock on the schedule rows. Two concurrent manual
    // triggers once read the same count, and both started, so the DAG ran
    // over its limit. The lock makes the second trigger count the first run.
    let (collected, hints) = Box::pin(crate::dispatch::buffered(Box::pin(db.transaction::<_, HarvestError, _>(async |conn| {
    let schedule = {
        use crate::schema::harvest_schedules::dsl;
        let rows = dsl::harvest_schedules
            .filter(
                dsl::dag_name
                    .eq(dag_name)
                    .or(dsl::workflow_name.eq(dag_name)),
            )
            .order(dsl::id)
            .select(HarvestSchedule::as_select())
            .for_update()
            .load::<HarvestSchedule>(conn)
            .await
            .map_err(crate::error::database_error)?;
        rows.iter()
            .find(|row| row.dag_name.as_deref() == Some(dag_name))
            .cloned()
            .or_else(|| rows.into_iter().next())
    };

    if let Some(schedule) = schedule.as_ref() {
        if schedule.is_paused {
            return Err(HarvestError::UpdateRejected {
                reason: format!(
                    "DAG '{dag_name}' is paused; manual trigger is deferred until the schedule is resumed"
                ),
            });
        }

        // Tick-exact basis (issue #1160): this also counts a cross-type
        // continue-as-new successor of this schedule. A manual trigger must not
        // double-dispatch a schedule whose active run changed type mid-chain.
        // `AllowAll` ignores `max_active_runs` here too (issue #1985). It skips
        // the count, so a failed count query cannot block its trigger.
        let allow_all =
            OverlapPolicy::from_db(&schedule.overlap_policy) == OverlapPolicy::AllowAll;
        if !allow_all {
            let running: i64 = schedule_running_basis(conn, dag_name, schedule.id).await?;
            if running >= i64::from(schedule.max_active_runs) {
                return Err(HarvestError::UpdateRejected {
                    reason: format!(
                        "DAG '{dag_name}' max_active_runs reached ({running}/{}); manual trigger is deferred",
                        schedule.max_active_runs
                    ),
                });
            }
        }
    }

    let queue_name = schedule
        .as_ref()
        .and_then(|schedule| schedule.queue_name.clone())
        .unwrap_or_else(|| default_queue.to_string());
    let input = run_conf.unwrap_or(Value::Null);

    // Provenance ref is the triggering schedule id when this DAG is
    // schedule-associated (issue #740).
    let schedule_ref = schedule.as_ref().map(|s| s.id.to_string());

    // Issue #1412: resolve the DAG's declared execution_timeout/sla/ceiling
    // from its shadow WorkflowInfo. `tick_one_workflow_schedule`'s main
    // dispatch path performs the SAME lookup. A manual/MCP trigger then
    // gets the same deadline enforcement as a scheduled tick or a manual
    // HTTP `/workflows/{name}/start`.
    let DispatchDeadline {
        execution_timeout,
        sla,
        max_execution_timeout_ceiling,
    } = registry.resolve_dispatch_deadline(dag_name);

    crate::execution::start_or_load_workflow_execution_collect_with_codecs(
        conn,
        StartWorkflowParams {
            execution_timeout,
            max_execution_timeout_ceiling,
            owner,
            runbook_url,
            severity,
            sla,
            // Attribute the manual API trigger to the schedule so it appears in
            // GET /admin/schedules/{id}/runs with origin='manual_trigger'.
            // scheduled_for stays None so resolve_carryover (issue #488) still
            // short-circuits — NULL slot comparisons are false.
            schedule_id: schedule.as_ref().map(|s| s.id),
            origin: schedule
                .as_ref()
                .map(|_| crate::execution::ORIGIN_MANUAL_TRIGGER),
            start_source,
            start_source_ref: schedule_ref.as_deref(),
            started_by,
            ..StartWorkflowParams::new(dag_name, &workflow_id, exec_id, input, &queue_name)
        },
        /* in_outer_transaction = */ true,
        /* reject_fresh_if_debounced = */ false,
        None,
        None,
        registry.payload_codecs(),
    )
    .await
    })))).await;
    let (started, deferred_starts, deferred_checks, _cancel_metrics) = collected?;
    // Side effects run only after the commit, so a rollback starts nothing.
    crate::dispatch::publish_now(hints).await;
    for start in deferred_starts {
        start.spawn();
    }
    for (check_id, check_name) in deferred_checks {
        let _ = crate::execution::check_and_report_unfinished_handlers(
            &mut db,
            check_id,
            &check_name,
            None,
        )
        .await;
    }
    Ok(started)
}

/// Upsert the durable schedule row for one registered DAG.
///
/// This is used by management API paths that need pause metadata even before
/// the background scheduler has run its registration tick.
///
/// `dag` is the code value. The row converges to the effective value: the
/// code value with the operator override of the DAG (issue #2385). A
/// convergence to the code value would undo the override until the next
/// tick, and recompute `next_run_at` twice.
///
/// `conn` must be a connection to the shard that owns the DAG.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] if the schedule row cannot be read or
/// written, and [`HarvestError::Config`] if the stored override does not
/// decode.
pub async fn ensure_dag_schedule(
    conn: &mut AsyncPgConnection,
    dag: &RegisteredDag,
) -> HarvestResult<HarvestSchedule> {
    let effective = crate::schedule_override::effective_dag_from_db(conn, dag).await?;
    upsert_schedule(conn, &effective).await
}

pub(super) async fn merge_pause_metadata_into_schedule(
    conn: &mut AsyncPgConnection,
    target: &HarvestSchedule,
    source: &HarvestSchedule,
) -> HarvestResult<HarvestSchedule> {
    use crate::schema::harvest_schedules::dsl;

    let paused_at_value = target.paused_at.or(source.paused_at);
    let paused_by_value = target
        .paused_by
        .clone()
        .or_else(|| source.paused_by.clone());
    let pause_reason_value = target
        .pause_reason
        .clone()
        .or_else(|| source.pause_reason.clone());

    diesel::update(dsl::harvest_schedules.find(target.id))
        .set((
            dsl::is_paused.eq(target.is_paused || source.is_paused),
            dsl::paused_at.eq(paused_at_value.to_diesel()),
            dsl::paused_by.eq(paused_by_value.as_deref()),
            dsl::pause_reason.eq(pause_reason_value.as_deref()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

    dsl::harvest_schedules
        .find(target.id)
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .map_err(crate::error::database_error)
}

async fn find_reusable_dag_schedule(
    conn: &mut AsyncPgConnection,
    dag_name: &str,
) -> HarvestResult<Option<HarvestSchedule>> {
    use crate::schema::harvest_schedules::dsl;

    let dag_row = dsl::harvest_schedules
        .filter(dsl::dag_name.eq(dag_name))
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    let workflow_only_row = dsl::harvest_schedules
        .filter(dsl::workflow_name.eq(dag_name))
        .filter(dsl::dag_name.is_null())
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;

    match (dag_row, workflow_only_row) {
        (Some(dag_row), Some(workflow_only_row)) if dag_row.id != workflow_only_row.id => {
            let merged =
                merge_pause_metadata_into_schedule(conn, &dag_row, &workflow_only_row).await?;
            diesel::delete(dsl::harvest_schedules.find(workflow_only_row.id))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
            Ok(Some(merged))
        }
        (Some(dag_row), _) => Ok(Some(dag_row)),
        (None, Some(workflow_only_row)) => Ok(Some(workflow_only_row)),
        (None, None) => Ok(None),
    }
}

#[allow(clippy::too_many_lines)]
pub(super) async fn upsert_schedule(
    conn: &mut AsyncPgConnection,
    dag: &RegisteredDag,
) -> HarvestResult<HarvestSchedule> {
    use crate::schema::harvest_schedules::dsl;

    let existing = find_reusable_dag_schedule(conn, &dag.name).await?;
    let now = Timestamp::now();
    let expr = schedule_expr(dag.schedule.as_ref());

    if let Some(existing) = existing {
        // Issue #1157, defect 3: skip the write when the row already matches.
        if dag_schedule_row_is_converged(&existing, dag, Timestamp::now()) {
            return Ok(existing);
        }
        let schedule_changed = existing.schedule_expr != expr;
        let next_run_at = if schedule_changed {
            next_run_after(dag.schedule.as_ref(), now)
        } else {
            existing
                .next_run_at
                .or_else(|| next_run_after(dag.schedule.as_ref(), now))
        };
        // Clear buffered slots when the cadence changes or the operator leaves
        // a buffering policy. Stale firings must not dispatch under a
        // configuration that never produced them. Also trim to the new cap
        // when tightening the policy or buffer_all_max.
        let is_buffering_policy = matches!(
            dag.overlap_policy,
            OverlapPolicy::BufferOne | OverlapPolicy::BufferAll
        );
        let new_buffered_runs = if is_buffering_policy && !schedule_changed {
            let cap = if dag.overlap_policy == OverlapPolicy::BufferOne {
                1usize
            } else {
                usize::try_from(dag.buffer_all_max.max(1)).unwrap_or(usize::MAX)
            };
            let mut existing_buffered = parse_buffered_runs(&existing.buffered_runs);
            existing_buffered.truncate(cap);
            buffered_runs_to_json(&existing_buffered)
        } else {
            serde_json::json!([])
        };
        let tz = dag.schedule.as_ref().map_or("UTC", Schedule::timezone_str);
        diesel::update(dsl::harvest_schedules.find(existing.id))
            .set((
                dsl::schedule_expr.eq(expr.clone()),
                dsl::timezone.eq(tz),
                dsl::catchup.eq(dag.catchup),
                // DAGs use the legacy `catchup` bool, not the bounded-catchup
                // policy columns. This registration can reuse a former workflow
                // schedule row with a `most_recent` / `window` policy. Clear the
                // stale policy columns. Otherwise `CatchupPolicy::from_db`, where
                // the policy takes precedence, keeps driving ticks off the old
                // bounded policy and ignores the DAG's `catchup` setting
                // (issue #484 / #1552).
                SetExt(harvest_schedules_ext::catchup_policy.eq(Option::<String>::None)),
                SetExt(harvest_schedules_ext::catchup_window_secs.eq(Option::<i64>::None)),
                dsl::max_active_runs.eq(i32::try_from(dag.max_active_runs).unwrap_or(i32::MAX)),
                dsl::dag_name.eq(Some(dag.name.as_str())),
                dsl::updated_at.eq(now.to_diesel()),
                dsl::next_run_at.eq(next_run_at.to_diesel()),
                dsl::jitter_secs.eq(i64::try_from(dag.jitter.as_secs()).unwrap_or(i64::MAX)),
                dsl::overlap_policy.eq(dag.overlap_policy.as_str()),
                dsl::buffer_all_max.eq(i32::try_from(dag.buffer_all_max).unwrap_or(i32::MAX)),
                dsl::buffered_runs.eq(new_buffered_runs),
                // calendar_name and skip_policy are not set by DAG registration;
                // they are operator-managed via the CRUD API.
            ))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;

        dsl::harvest_schedules
            .find(existing.id)
            .select(HarvestSchedule::as_select())
            .first(conn)
            .await
            .map_err(crate::error::database_error)
    } else {
        let row = NewHarvestSchedule {
            id: uuid::Uuid::new_v4(),
            dag_name: Some(&dag.name),
            schedule_expr: expr.as_deref(),
            timezone: dag.schedule.as_ref().map_or("UTC", Schedule::timezone_str),
            catchup: dag.catchup,
            max_active_runs: i32::try_from(dag.max_active_runs).unwrap_or(i32::MAX),
            is_paused: false,
            workflow_name: None,
            workflow_input: None,
            queue_name: None,
            jitter_secs: i64::try_from(dag.jitter.as_secs()).unwrap_or(i64::MAX),
            overlap_policy: dag.overlap_policy.as_str(),
            buffered_runs: serde_json::json!([]),
            buffer_all_max: i32::try_from(dag.buffer_all_max).unwrap_or(i32::MAX),
            calendar_name: None,
            skip_policy: crate::policy::SkipPolicy::Skip.as_str(),
        };
        // A manual trigger and the scheduler can register the same DAG at the
        // same time. Both find no row, and both insert. The second insert
        // uses the committed row and does not fail on the unique key (#1959).
        let inserted_rows = diesel::insert_into(harvest_schedules::table)
            .values(&row)
            .on_conflict(dsl::dag_name)
            .do_nothing()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;

        let inserted = dsl::harvest_schedules
            .filter(dsl::dag_name.eq(&dag.name))
            .select(HarvestSchedule::as_select())
            .first(conn)
            .await
            .map_err(crate::error::database_error)?;
        if inserted_rows == 0 {
            // The other writer owns this row and sets its `next_run_at`.
            // A later registration tick reconciles the row.
            return Ok(inserted);
        }
        let initial_next_run = next_run_after(dag.schedule.as_ref(), now);
        diesel::update(dsl::harvest_schedules.find(inserted.id))
            .set(dsl::next_run_at.eq(initial_next_run.to_diesel()))
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;

        dsl::harvest_schedules
            .find(inserted.id)
            .select(HarvestSchedule::as_select())
            .first(conn)
            .await
            .map_err(crate::error::database_error)
    }
}
