//! The drain of buffered schedule runs.

use jiff_diesel::ToDiesel;
use std::collections::BTreeSet;
use std::sync::Arc;

use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;

use crate::error::{HarvestError, HarvestResult};
use crate::models::HarvestSchedule;
use crate::policy::OverlapPolicy;
use crate::types::ShardId;
use crate::worker::DispatchDeadline;

use super::fire::release_fire_claim;
use super::fire_id::scheduled_start_outcome;
use super::fire_id::scheduled_workflow_id;
use super::fire_id::scheduled_workflow_reuse_policy;
use super::overdue::schedule_running_basis;
use super::overlap::ALLOW_ALL_MAX_STARTS_PER_TICK;
use super::overlap::buffered_runs_to_json;
use super::overlap::parse_buffered_runs;
use super::routing::fired_by_a_peer;
use super::routing::scheduled_fire_exec_id;
use super::runtime::DagCatalog;

/// Drain buffered runs for all schedules that have pending buffer entries.
///
/// Called on every scheduler tick. For each schedule with a non-empty
/// `buffered_runs` column, dispatches buffered fire times in order until
/// `max_active_runs` is reached, then updates the `buffered_runs` column.
/// [`claim_and_drain_buffered_schedule`] drains each row under its fire claim
/// (issue #1820).
#[cfg(feature = "db")]
pub(super) async fn drain_buffered_schedule_runs(
    conn: &mut AsyncPgConnection,
    current_shard: ShardId,
    registered_dags: &DagCatalog,
    peer_dags: &BTreeSet<String>,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    active_gates: &[crate::admission_gate::AdmissionGate],
) -> HarvestResult<()> {
    use crate::schema::harvest_schedules::dsl;
    use diesel_async::RunQueryDsl;

    let now = Timestamp::now();

    // Query schedules that have buffered runs and are not paused or exhausted.
    let pending: Vec<HarvestSchedule> = dsl::harvest_schedules
        .filter(dsl::workflow_name.is_not_null())
        .filter(dsl::is_paused.eq(false))
        .filter(dsl::auto_paused_at.is_null())
        // Exhausted schedules (issue #478) must not drain buffered slots — the
        // schedule has reached its terminal state and no further runs should start.
        .filter(dsl::exhausted_at.is_null())
        .filter(diesel::dsl::sql::<diesel::sql_types::Bool>(
            "jsonb_array_length(buffered_runs) > 0",
        ))
        .select(HarvestSchedule::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    for snapshot in pending {
        let Some(ref wf_name) = snapshot.workflow_name else {
            continue;
        };
        if fired_by_a_peer(snapshot.dag_name.as_ref(), peer_dags) {
            continue;
        }

        // Skip DAG-backed schedules whose DAG is no longer registered so that
        // removing a DAG does not cause its stale buffered slots to be dispatched.
        if let Some(ref dag_name) = snapshot.dag_name
            && !registered_dags.contains_key(dag_name)
        {
            tracing::debug!(
                workflow_name = %wf_name,
                dag_name = %dag_name,
                "harvest: skipping buffered drain for unregistered DAG"
            );
            continue;
        }

        // Run the skip checks on the snapshot before the claim. A row that
        // cannot drain then costs no write, and a PATCH meets no claim.
        // A stale result delays the drain by one tick. The claimed pass
        // checks the capacity again.
        if buffered_drain_capacity(conn, &snapshot, wf_name)
            .await?
            .is_none()
            || buffered_drain_gated(
                &snapshot,
                wf_name,
                current_shard,
                registered_dags,
                registry,
                metrics,
                active_gates,
            )
        {
            continue;
        }

        claim_and_drain_buffered_schedule(
            conn,
            snapshot.id,
            now,
            current_shard,
            registered_dags,
            registry,
            metrics,
        )
        .await?;
    }

    Ok(())
}

/// Return the free run slots of a buffered row, or `None` if it cannot drain.
///
/// A row cannot drain when its buffer is empty or it is at `max_active_runs`.
/// An `AllowAll` row always drains.
#[cfg(feature = "db")]
async fn buffered_drain_capacity(
    conn: &mut AsyncPgConnection,
    schedule: &HarvestSchedule,
    wf_name: &str,
) -> HarvestResult<Option<i64>> {
    if parse_buffered_runs(&schedule.buffered_runs).is_empty() {
        return Ok(None);
    }
    // `AllowAll` ignores `max_active_runs` (issue #1985). A policy switch
    // clears the buffer, but a tick that races the switch can still leave a
    // slot in it. Drain it under the per-tick limit.
    if OverlapPolicy::from_db(&schedule.overlap_policy) == OverlapPolicy::AllowAll {
        return Ok(Some(i64::from(ALLOW_ALL_MAX_STARTS_PER_TICK)));
    }
    // Tick-exact running basis (RUNNING/PAUSED count, `schedule_id`-scoped
    // cross-type successors included per issue #1160, plus the #607
    // pending-throttle backlog) -- see `schedule_running_basis`.
    let running: i64 = schedule_running_basis(conn, wf_name, schedule.id).await?;
    let available = i64::from(schedule.max_active_runs).saturating_sub(running);
    Ok((available > 0).then_some(available))
}

/// Return `true` if an active admission gate blocks a buffered drain (#377).
///
/// A block records the skip metrics.
#[cfg(feature = "db")]
pub(super) fn buffered_drain_gated(
    schedule: &HarvestSchedule,
    wf_name: &str,
    current_shard: ShardId,
    registered_dags: &DagCatalog,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
    active_gates: &[crate::admission_gate::AdmissionGate],
) -> bool {
    let dispatch_queue = schedule.queue_name.as_deref().unwrap_or("default");
    let dag_lookup_key = schedule.dag_name.as_deref().unwrap_or(wf_name);
    let owner = registry
        .workflows
        .get(wf_name)
        .and_then(|i| i.owner)
        .or_else(|| {
            registered_dags
                .get(dag_lookup_key)
                .and_then(|d| d.owner.as_deref())
        });
    let Some(gate) = crate::admission_gate::check_admission(
        active_gates,
        wf_name,
        dispatch_queue,
        current_shard.as_i32(),
        owner,
    ) else {
        return false;
    };
    tracing::info!(
        workflow_name = %wf_name,
        gate_id = %gate.id,
        reason = %gate.reason,
        "harvest: buffered drain skipped due to admission gate"
    );
    metrics.record_schedule_skipped("workflow", wf_name, "admission_blocked");
    // issue #618: also count the block in harvest.admission.blocked (see the
    // tick path above). The scheduler's buffered/overlap drain blocks then
    // appear like every other gated producer's.
    metrics.record_admission_blocked(gate.scope.kind_str(), &gate.reason);
    true
}

/// Whether a buffered drain pass cleared its own fire claim.
#[cfg(feature = "db")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainClaim {
    /// The final write cleared the claim, or the row is gone.
    Released,
    /// This pass can still hold the claim. The caller must release it.
    Held,
}

/// Claim one buffered row, drain it, then release the claim (issue #1820).
///
/// The drain takes the same fire claim as the tick fire path. If a peer holds
/// a live claim, this call skips the row. Thus, while a claim is live, no other
/// drain or fire uses that row.
/// Without the claim, two replicas can start the same slot. Both then add it
/// to `runs_started`. `RejectDuplicate` stops the second execution, but not the
/// second count.
///
/// The claim lasts 30 s, and the drain does not renew it. A drain that runs
/// longer can lose the claim to a peer. Its final write then matches no row,
/// so `runs_started` still counts each slot once.
///
/// # Errors
///
/// Returns an error when the claim, the re-read, a start-path call or the
/// final write fails. The call tries to release the claim first.
#[cfg(feature = "db")]
#[allow(clippy::too_many_arguments)]
async fn claim_and_drain_buffered_schedule(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    now: Timestamp,
    current_shard: ShardId,
    registered_dags: &DagCatalog,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
) -> HarvestResult<()> {
    // Same claim SQL as `claim_and_fire_workflow_schedule`, without the
    // `next_run_at` guard. A buffered slot is not the row's next cadence slot.
    let my_claim_token = uuid::Uuid::new_v4();
    let claimed: usize = diesel::sql_query(
        "UPDATE harvest_schedules \
         SET fire_claim_token = $1, \
             fire_claimed_until = NOW() + INTERVAL '30 seconds' \
         WHERE id = $2 \
           AND (fire_claim_token IS NULL OR fire_claimed_until < NOW())",
    )
    .bind::<diesel::sql_types::Uuid, _>(my_claim_token)
    .bind::<diesel::sql_types::Uuid, _>(schedule_id)
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;
    if claimed == 0 {
        tracing::debug!(
            schedule_id = %schedule_id,
            "harvest: buffered drain skipped; a peer holds the fire claim"
        );
        return Ok(());
    }

    let result = drain_claimed_buffered_schedule(
        conn,
        schedule_id,
        my_claim_token,
        now,
        current_shard,
        registered_dags,
        registry,
        metrics,
    )
    .await;
    if !matches!(result, Ok(DrainClaim::Released)) {
        release_fire_claim(conn, schedule_id, my_claim_token).await;
    }
    result.map(|_| ())
}

/// Drain the buffered slots of one row while `claim_token` holds its claim.
///
/// Reads the row again first, so the drain uses the current buffer, budget
/// and capacity. The registered-DAG and admission-gate checks use the
/// pre-claim snapshot.
#[cfg(feature = "db")]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn drain_claimed_buffered_schedule(
    conn: &mut AsyncPgConnection,
    schedule_id: uuid::Uuid,
    claim_token: uuid::Uuid,
    now: Timestamp,
    current_shard: ShardId,
    registered_dags: &DagCatalog,
    registry: &crate::worker::HandlerRegistry,
    metrics: &Arc<dyn crate::telemetry::MetricsRecorder>,
) -> HarvestResult<DrainClaim> {
    use crate::schema::harvest_schedules::dsl;
    use diesel_async::RunQueryDsl;

    let fresh: Option<HarvestSchedule> = dsl::harvest_schedules
        .find(schedule_id)
        .select(HarvestSchedule::as_select())
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    let Some(schedule) = fresh else {
        // The row is gone, and the claim went with it.
        return Ok(DrainClaim::Released);
    };
    // The row can change between the pending SELECT and the claim.
    if schedule.is_paused || schedule.auto_paused_at.is_some() || schedule.exhausted_at.is_some() {
        return Ok(DrainClaim::Held);
    }
    let Some(ref wf_name) = schedule.workflow_name else {
        return Ok(DrainClaim::Held);
    };

    let mut buffered = parse_buffered_runs(&schedule.buffered_runs);
    let Some(available) = buffered_drain_capacity(conn, &schedule, wf_name).await? else {
        return Ok(DrainClaim::Held);
    };
    let dispatch_queue = schedule.queue_name.as_deref().unwrap_or("default");

    let mut dispatched: u32 = 0;
    // Set to true when the whole buffer is cleared because the first slot is already
    // past end_at. Used below to decide whether to exhaust the schedule even though
    // `buffered` is empty after the clear (normal empty-after-drain must not exhaust).
    let mut all_buffered_past_end_at = false;

    while dispatched < u32::try_from(available).unwrap_or(u32::MAX) && !buffered.is_empty() {
        let scheduled_for = buffered[0];

        // Per-slot end_at guard (issue #478): skip buffered slots past the cutoff.
        if let Some(end_at) = schedule.end_at
            && scheduled_for >= end_at
        {
            buffered.clear(); // all remaining buffered slots are also past end_at
            all_buffered_past_end_at = true;
            break;
        }
        // Budget cap (issue #478): buffered drains must not exceed max_runs.
        if let Some(max_runs) = schedule.max_runs {
            let already = schedule
                .runs_started
                .saturating_add(i32::try_from(dispatched).unwrap_or(i32::MAX));
            if max_runs > 0 && already >= max_runs {
                break;
            }
        }

        buffered.remove(0);
        // Clone-class note: the concurrency-key resolution and the
        // owner/runbook/severity merge below repeat verbatim in
        // `tick_one_workflow_schedule`. Apply any change to either
        // block to both functions. Two instances only, so the merge
        // bar is not met yet. See the note in
        // `tick_one_workflow_schedule`.
        let workflow_id = scheduled_workflow_id(schedule.id, wf_name, scheduled_for);
        let exec_id = scheduled_fire_exec_id(wf_name, schedule.dag_name.is_some(), current_shard);
        // A stored input that does not decode never starts a run. The error
        // leaves the slot unclaimed, so the next tick retries it (issue #2043).
        let input = match schedule.workflow_input.as_ref() {
            Some(stored) => registry.payload_codecs().decode_column(stored)?,
            None => serde_json::Value::Null,
        };
        let wf_info = registry.workflows.get(wf_name);
        // Issue #2407: an operator override wins over the declared limit.
        let (concurrency_key, concurrency_limit, concurrency_on_conflict) =
            registry.concurrency_policy(wf_name).map_or(
                (None, None, crate::concurrency::ConcurrencyOnConflict::Defer),
                |policy| {
                    let key = crate::concurrency::resolve_concurrency_key(policy.key_expr, &input);
                    (key, Some(policy.limit), policy.on_conflict)
                },
            );
        let (owner, runbook_url, severity) = {
            let wf_meta = wf_info.map(|info| (info.owner, info.runbook_url, info.severity));
            let dag_meta = registered_dags.get(wf_name).map(|dag| {
                (
                    dag.owner.as_deref(),
                    dag.runbook_url.as_deref(),
                    dag.severity.as_deref(),
                )
            });
            match (wf_meta, dag_meta) {
                (Some((o, r, s)), Some((dag_owner, dag_runbook, dag_severity))) => {
                    (o.or(dag_owner), r.or(dag_runbook), s.or(dag_severity))
                }
                (Some((o, r, s)), None) => (o, r, s),
                (None, Some((dag_owner, dag_runbook, dag_severity))) => {
                    (dag_owner, dag_runbook, dag_severity)
                }
                (None, None) => (None, None, None),
            }
        };
        // Issue #1412: one shared lookup resolves the declared execution_timeout,
        // sla, and fleet-wide ceiling. A buffered/overlap-drained fire then gets
        // the same deadline enforcement as a normal tick dispatch or a manual
        // trigger. A DAG's own shadow `WorkflowInfo` carries these fields
        // identically to a `#[workflow]`. `DagInfo::as_workflow_info()` registers
        // that shadow entry under the DAG's own name, so this covers both kinds.
        let DispatchDeadline {
            execution_timeout,
            sla,
            max_execution_timeout_ceiling,
        } = registry.resolve_dispatch_deadline(wf_name);

        tracing::info!(
            workflow_name = %wf_name,
            workflow_id = %workflow_id,
            buffered_for = %scheduled_for,
            "harvest: dispatching buffered scheduled workflow run"
        );

        // Effective per-workflow input cap (issue #607). This loop previously
        // enforced no cap on either the throttle or the immediate path.
        // `None`/`0` are both "no cap" sentinels to
        // `StartWorkflowParams`/`DebounceStartOptions`. Mirrors the
        // scheduler-tick path's `effective_cap` computation.
        let effective_cap = wf_info
            .and_then(|info| info.max_input_bytes)
            .map_or(registry.max_workflow_input_bytes, |per| {
                per.max(registry.max_workflow_input_bytes)
            });

        // Start-throttle admission (issue #607): pace buffered/backfilled fires,
        // defer the excess. A deferred fire counts as dispatched (advances the
        // slot) and is admitted later by the throttle scanner with its
        // schedule_id/scheduled_for/origin preserved for carryover (#488).
        let mut buffered_throttle_bucket: Option<String> = None;
        if let Some(throttle_policy) = wf_info.and_then(|info| info.throttle) {
            let throttle_key = throttle_policy.key_expr.map_or_else(
                || Some(String::new()),
                |k| crate::throttle::resolve_throttle_key(k, &input),
            );
            if let Some(resolved_throttle_key) = throttle_key {
                // Fail fast on an oversized input rather than persisting a
                // pending row that would fail at fire time on every
                // scanner tick. `break` (not `return Err`) matches this
                // loop's own failure-handling convention below. Drop this
                // and any remaining buffered slots this tick. Do not retry a
                // permanently-failing input forever. Skipped
                // when `reserve_or_defer` would resolve via `Bypassed` or
                // an idempotent attach to an already-pending row.
                let skip_cap_check = crate::throttle::skip_size_check(
                    conn,
                    wf_name,
                    &workflow_id,
                    Some("reject_duplicate"),
                )
                .await?;
                if !skip_cap_check && effective_cap > 0 {
                    let observed = serde_json::to_string(&input).map_or(0u64, |s| s.len() as u64);
                    if observed > effective_cap {
                        tracing::warn!(
                            workflow_name = %wf_name,
                            workflow_id = %workflow_id,
                            buffered_for = %scheduled_for,
                            observed_bytes = observed,
                            cap_bytes = effective_cap,
                            "harvest: buffered scheduled workflow input exceeds cap; dropping slot"
                        );
                        break;
                    }
                }
                // A schedule policy carries its source (issue #2409).
                let effective_retry = crate::workflow_retry::schedule_retry_value(
                    schedule.retry_policy.as_ref(),
                    wf_info.and_then(|info| info.retry_policy.as_ref()),
                );
                let start_options = crate::debounce::DebounceStartOptions {
                    reuse_policy: Some("reject_duplicate".to_string()),
                    // Issue #1412: thread the DAG/workflow's declared
                    // execution_timeout into a throttled buffered-drain fire,
                    // mirroring the normal dispatch path just below.
                    execution_timeout_secs: execution_timeout.map(|d| d.as_secs()),
                    memo: None,
                    search_attrs: None,
                    sla_secs: sla.map(|d| d.as_secs()),
                    context_headers: None,
                    priority: None,
                    concurrency_key: concurrency_key.clone(),
                    concurrency_limit,
                    concurrency_on_conflict: Some(concurrency_on_conflict),
                    owner: owner.map(str::to_string),
                    runbook_url: runbook_url.map(str::to_string),
                    severity: severity.map(str::to_string),
                    // Fleet-wide execution_timeout ceiling (issue #1412): parity
                    // with the chain-cap ceiling right below.
                    max_execution_timeout_ceiling_secs: max_execution_timeout_ceiling
                        .map(|d| d.as_secs()),
                    // Chain-scoped lifetime cap (issue #617): workflow-type
                    // default + fleet-wide ceiling (via registry) so a throttled
                    // buffered-drain fire keeps the cap.
                    chain_execution_timeout_secs: registry
                        .chain_execution_timeout(wf_name)
                        .and_then(crate::time::from_std_bounded)
                        .map(|d| d.as_secs()),
                    max_workflow_chain_timeout_ceiling_secs: registry
                        .max_workflow_chain_timeout
                        .and_then(crate::time::from_std_bounded)
                        .map(|d| d.as_secs()),
                    max_workflow_input_bytes: Some(effective_cap),
                    trace_context: None,
                    workflow_retry_policy: effective_retry,
                    max_workflow_attempts_ceiling: registry.max_workflow_attempts_ceiling,
                    completion_callbacks: None,
                    schedule_id: Some(schedule.id),
                    scheduled_for: Some(scheduled_for),
                    origin: Some(crate::execution::ORIGIN_SCHEDULED.to_string()),
                    // Buffered scheduled fire throttle admission (issue #740):
                    // provenance is `schedule`, referencing the schedule id.
                    start_source: Some(crate::types::StartSource::Schedule.as_str().to_string()),
                    start_source_ref: Some(schedule.id.to_string()),
                    started_by: None,
                };
                match crate::throttle::reserve_or_defer_with_codecs(
                    conn,
                    crate::throttle::AdmitThrottleParams {
                        workflow_name: wf_name,
                        throttle_key: &resolved_throttle_key,
                        workflow_id: &workflow_id,
                        queue_name: dispatch_queue,
                        input: input.clone(),
                        start_options,
                        refill_per_sec: throttle_policy.refill_per_sec,
                        burst: throttle_policy.burst,
                        schedule_to_start: throttle_policy.schedule_to_start,
                        shard_id: current_shard.as_i32(),
                    },
                    registry.payload_codecs(),
                )
                .await
                {
                    Ok(crate::throttle::ThrottleAdmission::Deferred(_)) => {
                        metrics.record_start_throttled(wf_name);
                        dispatched += 1;
                        continue;
                    }
                    Ok(crate::throttle::ThrottleAdmission::Reserved { bucket_key }) => {
                        buffered_throttle_bucket = Some(bucket_key);
                    }
                    Ok(crate::throttle::ThrottleAdmission::Bypassed) => {
                        // Active execution already resolves this reuse policy as a
                        // no-op/immediate reject; no token reserved, fall through to
                        // the normal start below.
                    }
                    Err(e) => return Err(e),
                }
            }
        }

        // Provenance ref for a buffered scheduled fire is the schedule id (#740).
        let schedule_id_str = schedule.id.to_string();
        // A schedule policy wins and carries its source (issue #2409).
        let schedule_retry = crate::workflow_retry::schedule_retry_policy(
            schedule.retry_policy.as_ref(),
            wf_info.and_then(|info| info.retry_policy.as_ref()),
        );
        // Latest-wins supersede counters (issue #811) --
        // the buffered drain shares the tick's gap.
        let start_result =
            crate::execution::start_or_load_workflow_execution_with_metrics_and_codecs(
                conn,
                crate::execution::StartWorkflowParams {
                    // Issue #1412: thread the DAG/workflow's declared
                    // execution_timeout into a buffered-drain fire, mirroring the
                    // normal tick-direct dispatch path above and this site's
                    // throttled sibling.
                    execution_timeout,
                    reuse_policy: scheduled_workflow_reuse_policy(),
                    // Fleet-wide execution_timeout ceiling (issue #1412): parity
                    // with the throttled branch above and with the chain-cap
                    // ceiling right below.
                    max_execution_timeout_ceiling,
                    // Chain-scoped lifetime cap (issue #617): carry the
                    // workflow-type default AND the fleet-wide chain ceiling. The
                    // ceiling comes via the registry, since the core scheduler has
                    // no api_state. A BUFFERED continue-as-new chain is then capped
                    // even when the workflow under-specifies (AC4). This is
                    // IDENTICAL to the tick-direct start path above and to this
                    // site's own throttled sibling.
                    chain_execution_timeout: registry
                        .chain_execution_timeout(wf_name)
                        .and_then(crate::time::from_std_bounded),
                    max_workflow_chain_timeout_ceiling: registry
                        .max_workflow_chain_timeout
                        .and_then(crate::time::from_std_bounded),
                    concurrency_key,
                    concurrency_limit,
                    concurrency_on_conflict,
                    max_workflow_input_bytes: effective_cap,
                    owner,
                    runbook_url,
                    severity,
                    sla,
                    schedule_id: Some(schedule.id),
                    scheduled_for: Some(scheduled_for),
                    workflow_retry_policy: schedule_retry.0,
                    workflow_retry_source: schedule_retry.1,
                    max_workflow_attempts_ceiling: registry.max_workflow_attempts_ceiling,
                    // Normal scheduler-tick fire — attributed as the schedule's cadence (issue #534).
                    origin: Some(crate::execution::ORIGIN_SCHEDULED),
                    start_source: crate::types::StartSource::Schedule,
                    start_source_ref: Some(schedule_id_str.as_str()),
                    ..crate::execution::StartWorkflowParams::new(
                        wf_name,
                        &workflow_id,
                        exec_id,
                        input,
                        dispatch_queue,
                    )
                },
                Some(metrics.as_ref()),
                None,
                registry.payload_codecs(),
            )
            .await;

        match scheduled_start_outcome(start_result) {
            Ok(outcome) => {
                dispatched += 1;
                if outcome.created() {
                    metrics.record_schedule_run("workflow", wf_name);
                } else if let Some(ref bucket) = buffered_throttle_bucket {
                    // AC-a: RejectDuplicate returned an existing run — refund.
                    let _ = crate::queue::refund_rate_limit_token(conn, bucket).await;
                }
                tracing::info!(
                    workflow_name = %wf_name,
                    execution_id = %outcome.exec_id(),
                    state = %outcome.state(),
                    created = outcome.created(),
                    "harvest: buffered scheduled workflow run dispatched"
                );
                crate::schedule_decision::record_decision_graceful(
                    conn,
                    Some(&**metrics),
                    Some(schedule.id),
                    wf_name,
                    "workflow",
                    "fired",
                    "fired_ok",
                    Some(serde_json::json!({
                        "execution_id": outcome.exec_id(),
                        "state": outcome.state().to_string(),
                        "created": outcome.created(),
                        "buffered": true,
                    })),
                    now,
                    schedule.next_run_at.unwrap_or(now),
                    i16::try_from(current_shard.as_i32()).unwrap_or(0),
                )
                .await;
            }
            Err(HarvestError::QuotaExceeded {
                key,
                resource,
                limit,
                current,
                ..
            }) => {
                // issue #946 (Task #7 hardening): a declared per-tenant quota
                // is exhausted. The generic `Err(error)` arm below drops the
                // slot permanently. That is correct for a request that can
                // never succeed, e.g. a deleted workflow or a bad input. This
                // case is TEMPORARY: the tenant's usage frees up as an
                // existing execution completes or is deleted. Re-insert the
                // slot the loop already popped via `buffered.remove(0)` above.
                // The persisted `buffered_runs` then still carries it for the
                // next tick's drain attempt. A buffered fire is not silently
                // discarded forever. Refund the throttle token first, as the
                // generic arm does. Then stop draining this schedule this
                // tick. Every remaining slot for the same workflow is equally
                // likely to hit the same tenant cap, so more attempts this
                // tick only repeat the block.
                //
                // `harvest.quota.rejected` was already recorded by
                // `start_or_load_workflow_execution_with_metrics` itself
                // (it was passed `Some(metrics.as_ref())` above) --
                // mirrors the `Blocked`/`QuotaBlocked` no-double-count
                // precedent in `completion_trigger.rs`.
                if let Some(ref bucket) = buffered_throttle_bucket {
                    let _ = crate::queue::refund_rate_limit_token(conn, bucket).await;
                }
                buffered.insert(0, scheduled_for);
                tracing::debug!(
                    workflow_name = %wf_name,
                    workflow_id = %workflow_id,
                    buffered_for = %scheduled_for,
                    quota_key = %key,
                    resource = %resource,
                    limit,
                    current,
                    "harvest: buffered workflow run blocked by a per-tenant quota; \
                     re-buffered for a later tick"
                );
                break;
            }
            Err(error) => {
                // No run admitted — refund the reserved throttle token.
                if let Some(ref bucket) = buffered_throttle_bucket {
                    let _ = crate::queue::refund_rate_limit_token(conn, bucket).await;
                }
                // Drop the failing slot rather than re-inserting it. Re-queuing a
                // permanently-failing slot (e.g. deleted workflow, bad input) would
                // create an infinite retry loop on every scheduler tick. Transient
                // failures are rare for buffered slots (same path as normal dispatch);
                // if they occur the schedule's regular tick will generate fresh firings.
                tracing::warn!(
                    error = %error,
                    workflow_name = %wf_name,
                    workflow_id = %workflow_id,
                    buffered_for = %scheduled_for,
                    "harvest: failed to dispatch buffered workflow run; dropping slot"
                );
                break;
            }
        }
    }

    // Persist the updated buffer and budget accounting (issue #478).
    let dispatched_i32 = i32::try_from(dispatched).unwrap_or(i32::MAX);
    let new_runs_started = schedule.runs_started.saturating_add(dispatched_i32);
    let budget_exhausted = dispatched > 0
        && schedule
            .max_runs
            .is_some_and(|max| max > 0 && new_runs_started >= max);
    let end_at_exhausted = schedule.end_at.is_some_and(|end| {
        if all_buffered_past_end_at {
            // The entire buffer was cleared because every slot was past end_at.
            // Exhaust only when the schedule's regular next_run_at is also at/past
            // the cutoff (or absent). If next_run_at is still before end_at, the
            // regular tick fires inside the window and the drain must not exhaust.
            schedule.next_run_at.is_none_or(|next| next >= end)
        } else {
            // Only exhaust from the drain when *remaining* buffered slots are all
            // past the cutoff. An empty buffer means capacity opened and the drain
            // completed normally — the regular tick detects end_at on next_run_at.
            !buffered.is_empty() && buffered.iter().all(|&t| t >= end)
        }
    });
    let any_drain_exhausted = budget_exhausted || end_at_exhausted;
    let exhausted_reason: Option<&str> = if budget_exhausted {
        Some("max_runs_exhausted")
    } else if end_at_exhausted {
        Some("end_at_reached")
    } else {
        None
    };
    // Use two separate UPDATE paths, so the non-exhausting path never writes
    // NULL for exhausted_at/exhausted_reason. Such a write silently undoes a
    // concurrent exhaustion set by another HA replica (issue #478).
    // Both paths match only while this drain holds the claim, and both clear it
    // (issue #1820). Thus a drain whose claim expired cannot overwrite a peer.
    let written = if any_drain_exhausted {
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::buffered_runs.eq(buffered_runs_to_json(&buffered)),
            // DB-side increment, so a concurrent manual-trigger increment
            // survives. The claim does not serialize manual triggers.
            dsl::runs_started.eq(dsl::runs_started + dispatched_i32),
            dsl::exhausted_at.eq(Some(now).to_diesel()),
            dsl::exhausted_reason.eq(exhausted_reason),
            dsl::next_run_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?
    } else {
        // Guard on exhausted_at IS NULL so a concurrent exhaustion is never
        // overwritten. The row may have been exhausted by the regular tick or
        // another drain between the SELECT above and this UPDATE.
        // Use a DB-side increment so concurrent manual trigger pre-increments
        // are preserved rather than overwritten by this stale in-memory value.
        diesel::update(
            dsl::harvest_schedules
                .find(schedule.id)
                .filter(dsl::exhausted_at.is_null())
                .filter(dsl::fire_claim_token.eq(Some(claim_token))),
        )
        .set((
            dsl::buffered_runs.eq(buffered_runs_to_json(&buffered)),
            dsl::runs_started.eq(dsl::runs_started + dispatched_i32),
            dsl::fire_claim_token.eq(Option::<uuid::Uuid>::None),
            dsl::fire_claimed_until.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            dsl::updated_at.eq(now.to_diesel()),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?
    };
    if written == 0 {
        // The claim expired and a peer or a PATCH replaced it, or the row is
        // exhausted. The stored buffer still holds the slots this pass started.
        // The next drain starts them again, and `RejectDuplicate` returns the
        // existing runs.
        tracing::warn!(
            schedule_id = %schedule.id,
            workflow_name = %wf_name,
            dispatched,
            "harvest: buffered drain did not persist; it no longer holds the fire claim \
             or the schedule is exhausted"
        );
        return Ok(DrainClaim::Held);
    }

    Ok(DrainClaim::Released)
}

// ── Worker-completion helpers (issue #360) ────────────────────────────────────
//
// These functions are called from the worker completion path (`worker.rs`) after
// a schedule-triggered execution reaches a terminal state. They are best-effort.
// Errors are logged but never propagated back to the task loop. The workflow task
// result is already committed at that point.
//
// Only executions whose `workflow_id` starts with `"sched:"` are considered
// schedule-triggered.  All other executions are ignored.
