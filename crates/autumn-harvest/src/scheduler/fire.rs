//! Due schedules, the fire claim, overlap cleanup and catchup drops.

use crate::schema::{harvest_schedules_ext, harvest_workflow_executions_ext};
use crate::table_split::SetExt;
use jiff_diesel::ToDiesel;
use std::collections::BTreeSet;
use std::sync::Arc;

use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel::{BoolExpressionMethods, ExpressionMethods};
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

use crate::error::HarvestResult;
use crate::models::HarvestSchedule;
use crate::schema::harvest_workflow_executions;
use crate::types::{ExecutionId, ShardId};

use super::cadence::next_run_after;
use super::fire_id::parse_schedule_from_expr;
use super::routing::fired_by_a_peer;
use super::runtime::DagCatalog;
use super::tick_one::tick_one_workflow_schedule;

/// The workflow schedules due at `now`, oldest slot first.
///
/// The tick fires each of them through
/// [`claim_and_fire_workflow_schedule`]. The world simulation of issue #2002
/// reads the due list with this function too, so its scan cannot drift
/// from the tick.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the read fails.
#[doc(hidden)]
pub async fn due_workflow_schedules(
    conn: &mut AsyncPgConnection,
    now: Timestamp,
) -> HarvestResult<Vec<HarvestSchedule>> {
    use crate::schema::harvest_schedules::dsl;

    dsl::harvest_schedules
        .filter(dsl::workflow_name.is_not_null())
        .filter(dsl::is_paused.eq(false))
        // Auto-paused schedules (issue #360) are excluded from the due list.
        .filter(dsl::auto_paused_at.is_null())
        // Exhausted schedules (issue #478) are permanently terminal — never re-fire.
        .filter(dsl::exhausted_at.is_null())
        .filter(dsl::next_run_at.is_not_null())
        .filter(dsl::next_run_at.le(now.to_diesel()))
        .order(dsl::next_run_at.asc())
        .select(HarvestSchedule::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

#[allow(clippy::too_many_lines)]
pub(super) async fn tick_workflow_schedules(
    conn: &mut AsyncPgConnection,
    current_shard: ShardId,
    registered_dags: &DagCatalog,
    peer_dags: &BTreeSet<String>,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    active_gates: &[crate::admission_gate::AdmissionGate],
) -> HarvestResult<()> {
    use crate::schema::harvest_schedules::dsl;

    let now = Timestamp::now();

    let due = due_workflow_schedules(conn, now).await?;

    for schedule in due {
        let Some(ref wf_name) = schedule.workflow_name else {
            continue;
        };
        if fired_by_a_peer(schedule.dag_name.as_ref(), peer_dags) {
            continue;
        }

        if let Some(ref dag_name) = schedule.dag_name
            && !registered_dags.contains_key(dag_name)
        {
            tracing::info!(
                workflow_name = %wf_name,
                dag_name = %dag_name,
                "harvest DAG workflow schedule skipped: DAG is no longer registered"
            );
            metrics.record_schedule_skipped("dag", dag_name, "dag_not_registered");
            crate::schedule_decision::record_decision_graceful(
                conn,
                Some(&**metrics),
                Some(schedule.id),
                dag_name,
                "dag",
                "skipped",
                "dag_not_registered",
                Some(serde_json::json!({
                    "workflow_name": wf_name,
                })),
                now,
                now,
                i16::try_from(current_shard.as_i32()).unwrap_or(0),
            )
            .await;
            diesel::update(dsl::harvest_schedules.find(schedule.id))
                .set((
                    dsl::next_run_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
                    dsl::updated_at.eq(now.to_diesel()),
                ))
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
            continue;
        }

        claim_and_fire_workflow_schedule(
            conn,
            &schedule,
            now,
            current_shard,
            registered_dags,
            registry,
            metrics,
            active_gates,
        )
        .await?;
    }

    Ok(())
}

/// Claim one due workflow-schedule slot (issue #350 HA claim) and fire it from
/// a **fresh post-claim read** of the row (issue #771 AC7).
///
/// `snapshot` is the row as loaded by the caller's due-list SELECT. It can be
/// stale by the time the claim is attempted. An in-place edit
/// (`PATCH /admin/schedules/{id}`, issue #771) that does not rewrite
/// `next_run_at` is an input/queue/policy-only edit. It can commit between the
/// due-list SELECT and the claim UPDATE without invalidating the claim's
/// `next_run_at` guard. A fire from the pre-claim snapshot then dispatches
/// the slot with the pre-edit input/queue/policies. So after it wins the claim,
/// this function re-reads the row. It re-derives everything the fire consumes
/// from the fresh row: input, queue, parsed schedule expression, and the
/// catchup/overlap/retry policies. The PATCH's own live-claim guard
/// (`ClaimLive` → 409) fences edits that arrive *after* the claim. So the
/// fresh row is authoritative for the whole fire. Cadence edits (which rewrite
/// `next_run_at`) were already fenced by the claim's `next_run_at` guard.
///
/// This mirrors the pre-existing fresh re-read of `consecutive_failure_count`
/// / `auto_paused_at` inside `tick_one_workflow_schedule`. That re-read exists
/// for exactly this stale-snapshot bug class (issue #360 / #1928).
///
/// Exposed `#[doc(hidden)] pub` so integration tests can drive the
/// stale-snapshot race deterministically. A test hands in a stale snapshot
/// while the DB row already carries the edited values.
///
/// # Errors
///
/// Returns [`HarvestError::Database`] when the claim UPDATE or the post-claim
/// re-read fails. A `tick_one_workflow_schedule` failure is logged and the
/// claim released, not propagated. That matches the caller's pre-existing
/// continue-to-next-schedule semantics.
#[doc(hidden)]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub async fn claim_and_fire_workflow_schedule(
    conn: &mut AsyncPgConnection,
    snapshot: &HarvestSchedule,
    now: Timestamp,
    current_shard: ShardId,
    registered_dags: &DagCatalog,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    active_gates: &[crate::admission_gate::AdmissionGate],
) -> HarvestResult<()> {
    use crate::schema::harvest_schedules::dsl;

    let Some(snapshot_wf_name) = snapshot.workflow_name.as_deref() else {
        return Ok(());
    };
    let Some(logical_date) = snapshot.next_run_at else {
        return Ok(());
    };

    // ── HA claim (issue #350) ─────────────────────────────────────────────
    // Atomically claim this due slot so concurrent replicas in a multi-
    // replica deployment never double-fire the same schedule.
    //
    // The UPDATE guards on both the claim expiry (fire_claim_token IS NULL
    // OR fire_claimed_until < NOW()) AND the logical slot (next_run_at =
    // logical_date). The next_run_at guard prevents a stale-snapshot race.
    // If a peer has already fired this slot and advanced next_run_at, this
    // claim UPDATE matches zero rows and the tick skips cleanly.
    //
    // The token is generated client-side so the error cleanup path can
    // reference it. A slow late-running tick then cannot clear a successor
    // replica's live claim after the 30 s TTL expires.
    //
    // Crash-recovery window: if this replica crashes after the claim but
    // before it advances next_run_at, the claim expires after 30 s. Any
    // healthy peer then retries the slot on its next tick.
    let my_claim_token = uuid::Uuid::new_v4();
    let claim_rows_affected: usize = diesel::sql_query(
        "UPDATE harvest_schedules \
         SET fire_claim_token = $1, \
             fire_claimed_until = NOW() + INTERVAL '30 seconds' \
         WHERE id = $2 \
           AND next_run_at = $3 \
           AND (fire_claim_token IS NULL OR fire_claimed_until < NOW())",
    )
    .bind::<diesel::sql_types::Uuid, _>(my_claim_token)
    .bind::<diesel::sql_types::Uuid, _>(snapshot.id)
    .bind::<diesel::sql_types::Timestamptz, _>(logical_date.to_diesel())
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;

    if claim_rows_affected == 0 {
        metrics.record_schedule_fire_attempt(
            snapshot_wf_name,
            crate::telemetry::FIRE_ATTEMPT_LOST_RACE,
        );
        tracing::debug!(
            schedule_id = %snapshot.id,
            workflow_name = %snapshot_wf_name,
            "harvest: schedule slot claim lost to peer replica; skipping this tick"
        );
        return Ok(());
    }
    metrics.record_schedule_fire_attempt(snapshot_wf_name, crate::telemetry::FIRE_ATTEMPT_CLAIMED);

    // Chaos: kill/delay after the HA claim UPDATE commits but before the fire —
    // the #350 window where the claiming replica crashes mid-fire. The 30 s
    // claim TTL must expire and a healthy peer must re-fire the slot exactly
    // once (AC4).
    crate::chaos_point!(SCHED_AFTER_CLAIM);

    // ── Post-claim refresh (issue #771 AC7) ───────────────────────────────
    // Never fire from the pre-claim snapshot. Re-read the row now that the
    // claim is held. A non-cadence edit that committed between the due-list
    // SELECT and the claim then reaches this very fire.
    let fresh: Option<HarvestSchedule> = dsl::harvest_schedules
        .find(snapshot.id)
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    let Some(schedule) = fresh else {
        // The row was deleted between the claim and the re-read; the claim
        // died with the row and there is nothing to fire or release.
        return Ok(());
    };
    let schedule = &schedule;
    let Some(ref wf_name) = schedule.workflow_name else {
        // Defensive only: workflow_name is immutable through every mutation
        // path (the PATCH route rejects it as not editable).
        return Ok(());
    };
    // Parse the schedule expression stored in the DB row. This covers both
    // in-process registered schedules and schedules created via the API
    // (which are DB-only and do not appear in the in-memory list).
    let parsed_schedule = schedule
        .schedule_expr
        .as_deref()
        .and_then(parse_schedule_from_expr);
    let catchup_policy = crate::policy::CatchupPolicy::from_db(
        schedule.catchup_policy.as_deref(),
        schedule.catchup_window_secs,
        schedule.catchup,
    );

    // issue #377: the gate check runs AFTER the HA claim. Otherwise every
    // replica records a skip metric and advances next_run_at for the same
    // slot. Only the replica that wins the claim skips or fires the slot.
    {
        let queue_name = schedule.queue_name.as_deref().unwrap_or("default");
        // Look up DAG metadata by dag_name, not wf_name. An owner-scoped gate
        // then matches even when the workflow name differs from the DAG name
        // (e.g. unified DAG aliases).
        let dag_lookup_key = schedule.dag_name.as_deref().unwrap_or(wf_name.as_str());
        let owner = registry
            .workflows
            .get(wf_name.as_str())
            .and_then(|i| i.owner)
            .or_else(|| {
                registered_dags
                    .get(dag_lookup_key)
                    .and_then(|d| d.owner.as_deref())
            });
        if let Some(gate) = crate::admission_gate::check_admission(
            active_gates,
            wf_name,
            queue_name,
            current_shard.as_i32(),
            owner,
        ) {
            let gate_id_str = gate.id.to_string();
            tracing::info!(
                workflow_name = %wf_name,
                gate_id = %gate_id_str,
                reason = %gate.reason,
                "harvest: schedule fire skipped due to admission gate"
            );
            metrics.record_schedule_skipped("workflow", wf_name, "admission_blocked");
            // issue #618: the scheduler is a *gated* producer. A schedule fire
            // blocked by an active gate must ALSO appear in
            // harvest.admission.blocked (the "zero-uncounted gated producer"
            // contract), besides the schedule_skipped signal above. Pass the
            // matched gate's scope kind + reason, as every other gated producer's
            // block-count call does.
            metrics.record_admission_blocked(
                gate.scope.kind_str(),
                crate::admission_gate::reason_label(&gate.reason),
            );
            crate::schedule_decision::record_decision_graceful(
                conn,
                Some(&**metrics),
                Some(schedule.id),
                wf_name,
                "workflow",
                "skipped",
                "admission_blocked",
                Some(serde_json::json!({
                    "gate_id": gate_id_str,
                    "reason": gate.reason,
                })),
                now,
                now,
                i16::try_from(current_shard.as_i32()).unwrap_or(0),
            )
            .await;
            // Advance next_run_at and clear the claim token so the next
            // tick can re-claim this schedule immediately. Without clearing
            // the token, the claim would block other replicas for up to the
            // full 30 s TTL before they could re-examine the slot.
            let next_run = next_run_after(parsed_schedule.as_ref(), now);
            let _ = diesel::sql_query(
                "UPDATE harvest_schedules \
                 SET next_run_at = $1, \
                     updated_at = $2, \
                     fire_claim_token = NULL, \
                     fire_claimed_until = NULL \
                 WHERE id = $3 AND fire_claim_token = $4",
            )
            .bind::<diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>, _>(
                next_run.to_diesel(),
            )
            .bind::<diesel::sql_types::Timestamptz, _>(now.to_diesel())
            .bind::<diesel::sql_types::Uuid, _>(schedule.id)
            .bind::<diesel::sql_types::Uuid, _>(my_claim_token)
            .execute(conn)
            .await;
            return Ok(());
        }
    }

    if let Err(error) = tick_one_workflow_schedule(
        conn,
        wf_name,
        catchup_policy,
        parsed_schedule.as_ref(),
        schedule,
        logical_date,
        now,
        current_shard,
        my_claim_token,
        registered_dags,
        registry,
        metrics,
    )
    .await
    {
        tracing::warn!(
            error = %error, workflow_name = %wf_name,
            "harvest: workflow schedule tick failed; continuing to next schedule"
        );
        // Release this tick's claim on error, so a peer can retry promptly.
        release_fire_claim(conn, schedule.id, my_claim_token).await;
    }

    Ok(())
}

/// Clear a fire claim, but only while `claim_token` still holds it.
///
/// The token fence stops a late caller from clearing a peer's claim after the
/// 30 s TTL. This is best effort: a claim that is not cleared expires.
pub(super) async fn release_fire_claim(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    claim_token: uuid::Uuid,
) {
    if let Err(error) = diesel::sql_query(
        "UPDATE harvest_schedules \
         SET fire_claim_token = NULL, fire_claimed_until = NULL \
         WHERE id = $1 AND fire_claim_token = $2",
    )
    .bind::<diesel::sql_types::Uuid, _>(schedule_id)
    .bind::<diesel::sql_types::Uuid, _>(claim_token)
    .execute(conn)
    .await
    {
        tracing::debug!(
            error = %error,
            schedule_id = %schedule_id,
            "harvest: could not release the fire claim; it expires after its TTL"
        );
    }
}

/// Load up to `limit` of the oldest scheduled RUNNING/PAUSED execution ids
/// under `schedule_id`, shared by `cancel_in_flight_runs` and
/// `terminate_in_flight_runs`.
///
/// Filters by `schedule_id` alone -- NOT also by `workflow_name` -- rather than the
/// `sched:` workflow-id prefix. Workflow-retry executions carry a UUID `workflow_id`
/// but link back to the originating schedule via the `schedule_id` FK, so they are
/// included. Operator-triggered manual runs have `schedule_id = NULL`, so they are
/// not targeted. `schedule_id` is unique to one schedule, so it alone is the correct,
/// sufficient scope. A workflow-name filter on top of it is redundant for a
/// same-type schedule. It is wrong for one whose `ctx.continue_as_new_as(...)` (#803)
/// successor carries this `schedule_id` under a DIFFERENT `workflow_name`. That
/// filter silently excludes such a successor from overlap cleanup (issue #1160).
/// Orders by `started_at ASC` (oldest first) and pushes `limit` into the query
/// itself rather than loading every match and truncating in Rust.
#[cfg(feature = "db")]
async fn load_overlap_cleanup_targets(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    limit: u32,
) -> HarvestResult<Vec<uuid::Uuid>> {
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::schedule_id.eq(Some(schedule_id)))
        .filter(harvest_workflow_executions::state.eq_any(["RUNNING", "PAUSED"]))
        // Exclude manual-trigger runs: attributing them to the schedule (issue #534)
        // must not make them targets for automatic overlap-cleanup. Scheduled and
        // backfill runs remain eligible; NULL origin (pre-migration) is included for
        // backward compatibility.
        .filter(harvest_workflow_executions_ext::origin.is_null().or(
            harvest_workflow_executions_ext::origin.ne(crate::execution::ORIGIN_MANUAL_TRIGGER),
        ))
        .order(harvest_workflow_executions::started_at.asc())
        .limit(i64::from(limit))
        .select(harvest_workflow_executions::id)
        .load(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Cancel up to `max_to_cancel` of the oldest in-flight runs under `schedule_id`
/// (see [`load_overlap_cleanup_targets`] for selection).
#[cfg(feature = "db")]
pub(super) async fn cancel_in_flight_runs(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    reason: &str,
    max_to_cancel: u32,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<u32> {
    use crate::execution::cancel_workflow_execution;

    let running_ids = load_overlap_cleanup_targets(conn, schedule_id, max_to_cancel).await?;

    let mut count: u32 = 0;
    for raw_id in running_ids {
        let exec_id = ExecutionId::from_uuid(raw_id);
        match cancel_workflow_execution(conn, exec_id, reason, metrics).await {
            // Issue #1984: a deferred cancel frees no slot until the run's
            // open non-cancellable block closes.
            Ok(cancelled) if cancelled.deferred => {}
            Ok(_) => count += 1,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    exec_id = %exec_id,
                    "harvest: CancelOther could not cancel in-flight execution; skipping"
                );
            }
        }
    }
    Ok(count)
}

/// Terminate up to `max_to_terminate` of the oldest in-flight runs under
/// `schedule_id` (see [`load_overlap_cleanup_targets`] for selection).
#[cfg(feature = "db")]
pub(super) async fn terminate_in_flight_runs(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    reason: &str,
    max_to_terminate: u32,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<u32> {
    use crate::execution::terminate_workflow_execution;

    let active_ids = load_overlap_cleanup_targets(conn, schedule_id, max_to_terminate).await?;

    let mut count: u32 = 0;
    for raw_id in active_ids {
        let exec_id = ExecutionId::from_uuid(raw_id);
        match terminate_workflow_execution(conn, exec_id, reason, metrics).await {
            Ok(_) => count += 1,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    exec_id = %exec_id,
                    "harvest: TerminateOther could not terminate in-flight execution; skipping"
                );
            }
        }
    }
    Ok(count)
}

/// Emit the bounded-catchup drop audit for a recovery tick that dropped
/// `dropped` missed slots.
///
/// The audit is skip metrics, one aggregated decision row, and the
/// `last_catchup_dropped`/`last_catchup_at` recovery columns.
///
/// Call this **only** on a path that commits an advanced `next_run_at` past the
/// dropped slots (overlap Drop/Buffer early-returns and the dispatch finalize).
/// Never call it before a fallible dispatch. A transient failure can leave
/// `next_run_at` unchanged, and the drops are then re-recorded when the same
/// slots are retried (issue #484 / #2174). No-op when `dropped == 0`, so
/// ordinary (non-recovery) ticks never touch the recovery audit columns.
#[allow(clippy::too_many_arguments)]
pub(super) async fn record_catchup_drops(
    conn: &mut AsyncPgConnection,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    schedule_id: uuid::Uuid,
    wf_name: &str,
    catchup_policy: crate::policy::CatchupPolicy,
    catchup_window_secs: Option<i64>,
    dropped: u64,
    now: Timestamp,
    current_shard: ShardId,
    claim_token: uuid::Uuid,
) {
    use crate::schema::harvest_schedules::dsl;

    if dropped == 0 {
        return;
    }
    // Count every dropped slot exactly with a single batched increment, not an
    // O(dropped) loop. A large recovery then never stalls the tick, and the
    // counter does not under-report the outage (issue #484 / #1837).
    metrics.record_schedule_skipped_n("workflow", wf_name, "catchup_window_exceeded", dropped);
    crate::schedule_decision::record_decision_graceful(
        conn,
        Some(&**metrics),
        Some(schedule_id),
        wf_name,
        "workflow",
        "skipped",
        "catchup_window_exceeded",
        Some(serde_json::json!({
            "catchup_policy": catchup_policy.as_str(),
            "catchup_window_secs": catchup_window_secs,
            "dropped": dropped,
        })),
        now,
        now,
        i16::try_from(current_shard.as_i32()).unwrap_or(0),
    )
    .await;

    // Persist the catchup-drop summary as a separate, conditional update, NOT
    // part of the main finalize update. Ordinary (zero-drop) ticks then never
    // reset this recovery audit trail back to 0 / NULL. The HA claim token
    // guards it, like the final update. A stale tick that lost its claim then
    // cannot stamp obsolete recovery audit fields over a successor replica's
    // row (issue #484 / #2297).
    let _ = diesel::update(
        dsl::harvest_schedules
            .find(schedule_id)
            .filter(dsl::fire_claim_token.eq(Some(claim_token))),
    )
    .set((
        dsl::last_catchup_dropped.eq(i32::try_from(dropped).unwrap_or(i32::MAX)),
        SetExt(harvest_schedules_ext::last_catchup_at.eq(Some(now).to_diesel())),
    ))
    .execute(conn)
    .await;
}
