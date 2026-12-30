//! The activity task path, from the claim to the recorded outcome.

use super::activity_gates::{
    AttemptEnd, BudgetReleaseGuard, RetryBudgetGate, adaptive_limit_gates, admit_retry_budget,
    attempt_timed_out, claim_may_be_lost, defer_adaptive_limited_task, defer_open_circuit_task,
    defer_retry_for_budget, limit_sample_outcome, past_attempt_deadline, retry_budget_gates,
    timeout_check,
};
use super::activity_result::handle_activity_result;
use super::activity_run::{
    ActivityRun, AttemptMetrics, CircuitProbeGuard, RATE_LIMIT_DEFER_FALLBACK,
    RATE_LIMIT_DEFER_MAX, RATE_LIMIT_DEFER_MIN, circuit_defer_delay, claim_lost_to_timeout,
    execute_activity_future_with_cancellation, release_drained_activity, settle_attempt,
};
#[cfg(feature = "wasm-activities")]
use super::activity_start::lost_marker_committed;
use super::activity_start::{
    StartedActivity, append_start_or_reconcile, claim_of_task, log_lease_lost,
};
use super::activity_timeout::{
    observe_task_cancellation, warn_llm_calls_after_commit, warn_writes_after_commit,
};
#[cfg(feature = "wasm-activities")]
use super::attempt_support::refund_debited_token;
use super::attempt_support::{
    FINALIZE_ACQUIRE_ATTEMPTS, finalization_retry_policy, record_activity_panic_once,
    refund_after_start_error, release_probe_on_error, repeats_result_write,
    retry_policy_or_fail_task,
};
use super::capability_miss::CapabilityMissKind;
use super::claim_reset::releases_activity_claim;
use super::config::DbPool;
use super::eager::{BornStarted, HandOff};
use super::registry::HandlerRegistry;
use super::retry_timing::task_attempt;
#[cfg(feature = "wasm-activities")]
use super::retry_timing::wasm_effective_deadline;
use super::sessions::{handle_session_acquire, handle_session_release};
use super::strikes::handler_panic_activity_envelope;
use super::suspended::fail_execution_on_error;
use super::task_dispatch::DeferredActivityFailure;
use super::wake_ingest::fail_task_only;
#[cfg(feature = "db")]
use crate::context::TransactionalState;
use crate::context::{ActivityContext, ActivityIdentity};
use crate::error::{CapabilityMissPhase, HarvestError, HarvestResult};
use crate::failure::{failure_is_non_retryable, parse_error_payload};
use crate::models::TaskQueueItem;
use crate::policy::RetryPolicy;
use crate::queue;
use crate::telemetry::{
    ATTR_ACTIVITY_NAME, ATTR_ATTEMPT, ATTR_EXECUTION_ID, ATTR_QUEUE, ActivityStatus,
    TraceContextCarrier,
};
use crate::types::{ActivityExecId, ExecutionId, IdempotencyKey};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Why an attempt ends before its handler runs.
struct PreHandlerFailure {
    /// The metric label.
    error_type: &'static str,
    /// Whether the retry policy skips this failure.
    non_retryable: bool,
    /// The failure text that the result carries.
    payload: String,
}

/// Where a failed attempt reports its outcome (issue #1815).
struct ActivityOutcomeSinks<'a> {
    task_outcomes: &'a crate::worker_outlier::TaskOutcomeWindow,
    deferred_failure: &'a DeferredActivityFailure,
    outlier_clock: std::time::Instant,
}

/// End an attempt that fails before its handler runs.
///
/// The circuit breaker and a bad stored payload both use it. It records the
/// failure metrics, writes the result, and reports the outcome.
///
/// `ActivityStarted` is already committed, and a start is not idempotent.
/// So the write uses the same retries as a handler result (issue #1788). A
/// released claim would append a second start. A rejection whose claim a later
/// owner took is skipped, as for any attempt.
async fn fail_attempt_before_handler(
    pool: &DbPool,
    registry: &HandlerRegistry,
    attempt: &ActivityAttempt<'_>,
    build_id: &str,
    failure: PreHandlerFailure,
    sinks: &ActivityOutcomeSinks<'_>,
) -> HarvestResult<()> {
    let PreHandlerFailure {
        error_type,
        non_retryable,
        payload,
    } = failure;
    let ActivityAttempt {
        task,
        worker_id,
        activity_name,
        ..
    } = *attempt;
    let telemetry = registry.telemetry().clone();
    let build_label = crate::telemetry::build_id_label(build_id);
    // The label follows the retry decision, as for a handler failure. It
    // honours the typed flag and the policy's `non_retryable_errors` list. A
    // policy that does not load leaves the typed flag.
    let retry_policy =
        retry_policy_or_fail_task(pool, task, worker_id, registry.payload_codecs()).await;
    let non_retryable = non_retryable
        || failure_is_non_retryable(
            &payload,
            retry_policy.as_ref().ok().and_then(Option::as_ref),
        );
    crate::telemetry::emit_activity_attempt(
        telemetry.metrics.as_ref(),
        activity_name,
        &task.queue_name,
        build_label.as_ref(),
        0.0,
        ActivityStatus::Failed,
        Some((error_type, non_retryable)),
    );
    let finalized = match retry_policy {
        Ok(retry_policy) => {
            write_activity_result(
                pool,
                registry,
                attempt,
                retry_policy.as_ref(),
                &Err(payload),
            )
            .await
        }
        Err(error) => Err(error),
    };
    let write = finalize_write_for_outcome(&finalized);
    if let Some(failed) = activity_attempt_outcome(ActivityStatus::Failed, false, write, false) {
        record_activity_outcome(
            sinks.task_outcomes,
            sinks.deferred_failure,
            sinks.outlier_clock,
            failed,
            finalized.as_ref().err(),
        );
    }
    finalized.map(|_| ())
}

/// Runs one claimed activity task, from its gates to its recorded outcome.
///
/// The reserved session activities go to their own handlers. Every other
/// task passes the circuit breaker, the adaptive limit, the retry budget and
/// the dispatch-time rate limit, in that order. A gate that defers the task
/// returns `Ok(())` before `ActivityStarted`, so it appends no event. A
/// started attempt runs its handler, then writes its result under its claim.
/// Each attempt reports to the outlier window in `task_outcomes`, or to
/// `deferred_failure` when the dispatch loop releases its claim.
///
/// # Errors
///
/// Returns [`HarvestError::HandlerNotRegistered`] when this worker has no
/// handler for the activity, so the dispatch path releases the claim. Returns
/// a transient database error unchanged for the same reason. Returns a
/// database error when a setup write or the result write fails.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) async fn process_activity_task(
    pool: &DbPool,
    registry: &HandlerRegistry,
    task: &TaskQueueItem,
    worker_id: &str,
    build_id: &str,
    cancellation_grace_period: Duration,
    dispatched_at: std::time::Instant,
    max_concurrent_sessions: i32,
    session_slots_in_use: &crate::sessions::SessionSlotRegistry,
    task_outcomes: &crate::worker_outlier::TaskOutcomeWindow,
    deferred_failure: &DeferredActivityFailure,
    pool_labels: &Arc<[u16]>,
    shutdown: &CancellationToken,
    drain_cancel: &CancellationToken,
    // Set for a row that its decision started. The start transaction is then
    // done already.
    born_started: Option<BornStarted>,
) -> HarvestResult<()> {
    // Issue #1815: the outlier window times an attempt from dispatch, before
    // the local permit wait, as for a workflow task. A wait for a permit, a
    // slow setup write or a slow pool checkout is then part of the sample.
    let outlier_clock = dispatched_at;
    let Some(exec_uuid) = task.workflow_exec_id else {
        let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
        return fail_task_only(&mut conn, task.id, "activity task missing workflow_exec_id").await;
    };
    let Some(activity_name) = task.activity_name.as_deref() else {
        let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
        return fail_task_only(&mut conn, task.id, "activity task missing activity_name").await;
    };
    let exec_id = ExecutionId::from_uuid(exec_uuid);

    // Worker sessions (issue #606): intercept the two reserved internal
    // activity names before the normal handler-dispatch machinery runs. That
    // machinery is the circuit breaker, rate limiting and the ActivityStarted
    // append. Both names are always registered in `registry.activities` (see
    // `session_internal_activity_info`). So the enqueue-time lookup in
    // `persist_scheduled_activities` succeeds, but their `handler` fn is a stub
    // that must never actually run.
    // Issue #1815: a reserved session activity counts in the outlier window
    // when it finalizes or fails, as any activity does, with its duration.
    let session_result = if activity_name == crate::context::SESSION_ACQUIRE_ACTIVITY_NAME {
        Some(
            handle_session_acquire(
                pool,
                task,
                worker_id,
                exec_id,
                max_concurrent_sessions,
                session_slots_in_use,
                shutdown,
                registry.telemetry().metrics.as_ref(),
                registry.payload_codecs(),
            )
            .await,
        )
    } else if activity_name == crate::context::SESSION_RELEASE_ACTIVITY_NAME
        || activity_name == crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME
    {
        Some(
            handle_session_release(
                pool,
                task,
                worker_id,
                exec_id,
                session_slots_in_use,
                registry.telemetry().metrics.as_ref(),
                registry.payload_codecs(),
            )
            .await,
        )
    } else {
        None
    };
    if let Some(result) = session_result {
        if let Some(failed) = session_task_outcome(&result) {
            record_activity_outcome(
                task_outcomes,
                deferred_failure,
                outlier_clock,
                failed,
                result.as_ref().err(),
            );
        }
        return result.map(|_| ());
    }

    let Some(activity) = registry.activity(activity_name) else {
        // Issue #804 (AC2): as on the workflow path. Return the typed
        // capability-miss error un-failed, so the dispatch path can release
        // this claim for a capable peer. It does not terminally fail the owning
        // execution over a transient fleet-capability skew.
        return Err(HarvestError::HandlerNotRegistered {
            kind: CapabilityMissKind::Activity.as_str(),
            name: activity_name.to_owned(),
            // The activity body never ran. (An activity task carries no
            // workflow-timeout strike, so the phase is informational here.)
            phase: CapabilityMissPhase::BeforeHandler,
        });
    };

    // Circuit breaker (issue #369): consult the breaker before doing anything
    // durable. `on_dispatch` is a pure in-process decision (it may admit the
    // half-open probe), so it is safe to run before the ActivityStarted append.
    let circuit_breakers = registry.circuit_breakers();
    let dispatch_decision = circuit_breakers.on_dispatch(activity_name, std::time::Instant::now());
    // The dispatch token is threaded into `on_result` below so the breaker can
    // fence stale stragglers by generation and gate the half-open probe.
    let circuit_token = match dispatch_decision {
        crate::circuit_breaker::DispatchDecision::Allow { token } => Some(token),
        crate::circuit_breaker::DispatchDecision::ShortCircuit { .. } => None,
    };
    // Releases a half-open probe on every early return, `?` included (issue
    // #1809). In defer mode a leaked probe would defer this activity forever.
    let claim_key = crate::circuit_breaker::ClaimKey {
        task_id: task.id,
        attempt: task.attempt,
        started_at: task.started_at,
    };
    let mut probe_guard =
        CircuitProbeGuard::new(&circuit_breakers, activity_name, circuit_token, claim_key);

    // Defer mode (issue #1809): an open breaker puts the task back to
    // PENDING until the next probe. The deferral runs before
    // ActivityStarted, so it appends no event. A short circuit admits no
    // probe and reserves no rate-limit token, so there is nothing to undo.
    if let crate::circuit_breaker::DispatchDecision::ShortCircuit { retry_after, .. } =
        dispatch_decision
        && let Some(policy) = activity.circuit_breaker
        && policy.open_mode == crate::policy::CircuitOpenMode::Defer
    {
        let delay = circuit_defer_delay(retry_after, policy.cooldown, task);
        // Issue #1815: a deferral that failed to persist is a failed setup
        // write, as for the retry budget below.
        match count_setup_failure(
            task_outcomes,
            deferred_failure,
            outlier_clock,
            defer_open_circuit_task(pool, task, delay).await,
        )? {
            queue::ClaimWrite::Applied => registry
                .telemetry()
                .metrics
                .record_circuit_deferred(activity_name),
            queue::ClaimWrite::LeaseLost => log_lease_lost(task, "open-circuit deferral"),
        }
        return Ok(());
    }

    // Adaptive limit (issue #1836). The claim skips a type at its cap, so
    // this gate catches only a claim that raced past the cap. It runs before
    // the retry budget, so its deferral spends no budget token. Every return
    // before the handler drops the permit, which frees the slot without a
    // sample.
    let mut limit_permit = None;
    if adaptive_limit_gates(circuit_token) {
        match registry.adaptive_limits().try_acquire(activity_name) {
            crate::adaptive_limit::Acquire::Untracked => {}
            crate::adaptive_limit::Acquire::Acquired(permit) => limit_permit = Some(permit),
            crate::adaptive_limit::Acquire::Limited { retry_after } => {
                if let Some(token) = circuit_token {
                    circuit_breakers.on_cancelled(activity_name, token, std::time::Instant::now());
                }
                // Issue #1815: a failed deferral write is a failed setup step.
                if count_setup_failure(
                    task_outcomes,
                    deferred_failure,
                    outlier_clock,
                    defer_adaptive_limited_task(pool, task, activity, retry_after).await,
                )? {
                    // Count only a deferral that persisted, as the retry
                    // budget does.
                    registry
                        .telemetry()
                        .metrics
                        .record_activity_concurrency_deferred(activity_name);
                    // Wake an idle poll loop when the row is due again.
                    registry
                        .adaptive_limits()
                        .wake_when_deferral_due(retry_after);
                }
                return Ok(());
            }
        }
    }

    // Retry budget (issue #1793). See `retry_budget_gates` for which
    // attempts it gates. The gate runs before ActivityStarted, so a deferred
    // retry leaves no event.
    let mut budget_guard = BudgetReleaseGuard::new(registry, activity_name);
    if retry_budget_gates(circuit_token, task_attempt(task) > 1) {
        match admit_retry_budget(registry, activity_name, task) {
            RetryBudgetGate::Run(ticket) => budget_guard.hold(ticket),
            RetryBudgetGate::Defer(wake_at, mut reservation) => {
                if let Some(token) = circuit_token {
                    circuit_breakers.on_cancelled(activity_name, token, std::time::Instant::now());
                }
                let deferred = match crate::pool::acquire_within_pool_bound(pool).await {
                    Ok(mut conn) => {
                        defer_retry_for_budget(
                            &mut conn,
                            &registry.retry_budgets(),
                            activity_name,
                            task,
                            activity,
                            wake_at,
                            &mut reservation,
                        )
                        .await
                    }
                    Err(error) => Err(error),
                };
                if matches!(deferred, Ok(true)) {
                    // Count only a deferral that persisted, so the counter
                    // does not grow during DB errors or lease races.
                    registry
                        .telemetry()
                        .metrics
                        .record_retry_budget_exhausted(activity_name);
                } else if let Some(reservation) = reservation {
                    // No row waits on a slot that the write did not persist.
                    registry.retry_budgets().cancel_deferral(
                        activity_name,
                        reservation,
                        std::time::Instant::now(),
                    );
                }
                // Issue #1815: a deferral that failed to persist is a failed
                // setup write. A persisted or lease-lost deferral is skipped.
                return count_setup_failure(
                    task_outcomes,
                    deferred_failure,
                    outlier_clock,
                    deferred,
                )
                .map(|_| ());
            }
        }
    }

    // Dispatch-time rate limiting (issue #369): a circuit-breaker activity
    // skips the claim-time rate-limit gate/debit. So a genuine call (Allow)
    // must reserve a token here, gated on the authoritative `on_dispatch`
    // decision. This runs BEFORE the ActivityStarted append, so a deferred
    // (rate-limited) task leaves no event behind. Otherwise every defer/reclaim
    // cycle would append a *duplicate* ActivityStarted. An activity stays
    // "pending" until a terminal event, so the start event does not make
    // `append_activity_started_if_pending` idempotent. A short-circuit reserves
    // nothing; only a real call consumes a token. The `circuit_token.is_some()`
    // guard means "decision is Allow". The breaker guard restricts this to
    // activities whose claim-time rate limiting was skipped.
    //
    // The connection that took the token also appends ActivityStarted below
    // (issue #1788). A second acquire there could time out after the debit and
    // leave the token spent on a call that never ran.
    //
    // Issue #1815: a failed setup step counts as a failed attempt in the
    // outlier window.
    let (mut reserved_conn, debited_key): (Option<crate::pool::PooledConn>, Option<&str>) =
        if circuit_token.is_some()
            && activity.circuit_breaker.is_some()
            && let Some(key) = task.rate_limit_key.as_deref()
        {
            let mut conn = count_setup_failure(
                task_outcomes,
                deferred_failure,
                outlier_clock,
                crate::pool::acquire_within_pool_bound(pool).await,
            )
            .map_err(|e| {
                release_probe_on_error(&circuit_breakers, activity_name, circuit_token, e)
            })?;
            if !count_setup_failure(
                task_outcomes,
                deferred_failure,
                outlier_clock,
                queue::try_consume_rate_limit_token(&mut conn, key).await,
            )
            .map_err(|e| {
                release_probe_on_error(&circuit_breakers, activity_name, circuit_token, e)
            })? {
                // No token available (bucket empty, or fail-closed when the bucket
                // row is missing): defer this real call instead of running it.
                //
                // Releasing any half-open probe slot this dispatch just
                // admitted is essential. `on_dispatch` set `probe_in_flight =
                // true`. A return without resolving it would leave the breaker
                // HalfOpen forever, and it would short-circuit every later
                // attempt. A rate-limit defer is not a downstream health
                // signal. So `on_cancelled` re-arms the cooldown (rather than
                // tripping or closing), and a fresh probe is admitted once the
                // cooldown re-elapses.
                if let Some(token) = circuit_token {
                    circuit_breakers.on_cancelled(activity_name, token, std::time::Instant::now());
                }
                let refill_delay = activity
                    .rate_limit_rps
                    .filter(|rps| *rps > 0.0)
                    .map_or(RATE_LIMIT_DEFER_FALLBACK, |rps| {
                        Duration::from_secs_f64(1.0 / rps)
                    })
                    .clamp(RATE_LIMIT_DEFER_MIN, RATE_LIMIT_DEFER_MAX);
                // Label the throttle metric by the bounded activity name, never
                // the rate-limit bucket key. For a dynamic per-key limit (issue
                // #699), that key embeds unbounded tenant input (ADR-0001 §7).
                registry
                    .telemetry()
                    .metrics
                    .record_rate_limit_throttled(activity_name);
                // host-clock-ok: the deferral API takes an absolute time. See issue #1807 follow-ups.
                let scheduled_at = jiff::Timestamp::now()
                    + jiff::SignedDuration::try_from(refill_delay)
                        .unwrap_or_else(|_| jiff::SignedDuration::from_secs(5));
                // A lost lease is a no-op (issue #1789). A failed write is a
                // failed setup write (issue #1815).
                let deferred = count_setup_failure(
                    task_outcomes,
                    deferred_failure,
                    outlier_clock,
                    queue::defer_claimed_rate_limited_task(
                        &mut conn,
                        &claim_of_task(task)?,
                        scheduled_at,
                    )
                    .await,
                )?;
                if deferred == queue::ClaimWrite::LeaseLost {
                    log_lease_lost(task, "rate-limit deferral");
                }
                return Ok(());
            }
            (Some(conn), Some(key))
        } else {
            (None, None)
        };
    // The token this dispatch holds (issue #1809): the dispatch debit of a
    // tracked activity, or the claim debit of an untracked one. Only this
    // dispatch refunds it, and at most once, so no other path can credit
    // the same debit again.
    let own_debit: Option<&str> = debited_key.or_else(|| {
        task.rate_limit_key
            .as_deref()
            .filter(|_| activity.circuit_breaker.is_none())
    });
    let own_debit_returned = std::cell::Cell::new(false);

    // Setup phase: append ActivityStarted, then drop the connection so the pool
    // slot is free before the handler runs. That prevents a deadlock when
    // `run_transactional` needs a second slot while concurrent activity tasks
    // hold max_size connections. The append comes AFTER the rate-limit
    // reservation, so a deferred task never records a start it did not run. It
    // serves the fail-fast short-circuit path (start + CircuitOpen failure) and
    // the real-call path.
    // A WASM guest starts only after its module resolves, which can wait on
    // a pool checkout and a fetch (issue #1809). Its start marker is written
    // then, so a timeout during that local setup does not feed the breaker.
    #[cfg(feature = "wasm-activities")]
    let wasm_bound =
        registry.wasm_binding(activity_name).is_some() && registry.wasm_store().is_some();
    #[cfg(not(feature = "wasm-activities"))]
    let wasm_bound = false;
    // The wait of an eager row starts at its write, before the dispatch.
    let local_wait = born_started
        .as_ref()
        .map_or_else(|| dispatched_at.elapsed(), BornStarted::age);
    let started = if let Some(born) = born_started {
        // Without a body the attempt has no side effect, and `budget_guard`
        // undoes its deposit.
        match born.hand_off(pool, task).await {
            HandOff::Run => {}
            HandOff::Lost => {
                log_lease_lost(task, "start");
                return Ok(());
            }
            HandOff::Late => {
                super::eager::release_start(pool, task, shutdown).await;
                return Ok(());
            }
        }
        let Some(activity_id) = task.activity_id else {
            let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
            return fail_task_only(&mut conn, task.id, "activity task missing activity_id").await;
        };
        StartedActivity {
            activity_id: ActivityExecId::from_uuid(activity_id),
            workflow_id: born.workflow_id,
            workflow_name: born.workflow_name,
            earlier_starts: 0,
        }
    } else {
        let conn = match reserved_conn.take() {
            Some(conn) => conn,
            None => count_setup_failure(
                task_outcomes,
                deferred_failure,
                outlier_clock,
                crate::pool::acquire_within_pool_bound(pool).await,
            )
            .map_err(|e| {
                release_probe_on_error(&circuit_breakers, activity_name, circuit_token, e)
            })?,
        };
        let (started_result, mut conn) = append_start_or_reconcile(
            pool,
            conn,
            task,
            exec_id,
            activity_name,
            worker_id,
            registry.payload_codecs(),
            // A short circuit admitted no dispatch token and runs no handler.
            circuit_token.is_some() && !wasm_bound,
        )
        .await;
        // A transient failure (issue #1788) has not run the handler and wrote
        // nothing. It must not fail the workflow through
        // `fail_execution_on_error`. Return it instead: the dispatch error path
        // releases the claim, so the task runs again.
        let started_result = match (started_result, conn.as_mut()) {
            (Err(error), Some(conn)) if !crate::pool::is_transient_db_error(&error) => {
                fail_execution_on_error(
                    conn,
                    task,
                    worker_id,
                    Err(error),
                    registry.payload_codecs(),
                )
                .await
            }
            (other, _) => other,
        };
        // Issue #1815: a failed start write is a failed setup write.
        let started_opt = match count_setup_failure(
            task_outcomes,
            deferred_failure,
            outlier_clock,
            started_result,
        ) {
            Ok(started_opt) => started_opt,
            Err(error) => {
                // Undo the dispatch reservation: the token and the probe.
                refund_after_start_error(pool, conn, debited_key, &error).await;
                return Err(release_probe_on_error(
                    &circuit_breakers,
                    activity_name,
                    circuit_token,
                    error,
                ));
            }
        };
        let Some(started) = started_opt else {
            // The activity will not run: it already has a terminal event, or the
            // task row stopped being RUNNING (cancelled / timed out concurrently).
            // Undo the side effects of the dispatch decision for this no-op so the
            // breaker and bucket are not left skewed:
            //   - release any half-open probe `on_dispatch` admitted, or the
            //     breaker would stay HalfOpen with probe_in_flight forever and
            //     short-circuit every later attempt (no-op for non-probe tokens);
            //   - refund the token reserved above for the call that will not happen
            //     (only reached when the reservation succeeded — see the guard).
            if let Some(token) = circuit_token {
                circuit_breakers.on_cancelled(activity_name, token, std::time::Instant::now());
            }
            if let Some(key) = own_debit
                && let Some(conn) = conn.as_mut()
                && let Err(error) = queue::refund_rate_limit_token(conn, key).await
            {
                tracing::warn!(
                    rate_limit_key = %key,
                    error = %error,
                    "failed to refund rate-limit token after a no-op activity start"
                );
            }
            return Ok(());
        };
        started
        // conn is dropped here, returning the slot to the pool
    };
    let activity_id = started.activity_id;
    // The attempt runs from here, so its budget decision stands. A first
    // attempt's deposit counts from this point.
    budget_guard.commit();

    // Schedule-to-start latency (issue #501): record here, once the activity
    // has genuinely started (ActivityStarted appended). This is *past* the
    // dispatch-time no-op gates. The rate-limit defer
    // (`defer_rate_limited_task`) and the already-terminal/cancelled no-op
    // above both return before this point. So a deferred task does not
    // inflate the started-task count and depresses the p99 capacity SLI during
    // throttling. The circuit-breaker short-circuit path falls through here
    // too. It is a genuine start that fails fast with CircuitOpen, so it is
    // correctly counted. `schedule_to_start_secs` measures from task
    // eligibility. So the time the task spent waiting behind the local
    // concurrency permit in `dispatch_task` is still captured.
    registry.telemetry().metrics.record_schedule_to_start(
        &task.queue_name,
        queue::schedule_to_start_secs(
            task.scheduled_at,
            task.created_at,
            task.started_at.unwrap_or(task.scheduled_at),
        ) + local_wait.as_secs_f64(),
    );

    let attempt = ActivityAttempt {
        task,
        exec_id,
        activity_id,
        worker_id,
        activity_name,
        llm_calls: &[],
        staged_writes: None,
        // A failure written before the handler runs stores no result.
        result_writer: false,
    };
    if let crate::circuit_breaker::DispatchDecision::ShortCircuit {
        opened_at,
        retry_after,
    } = dispatch_decision
    {
        use crate::failure::IntoActivityErrorString as _;
        let payload =
            crate::failure::ActivityFailure::circuit_open(activity_name, opened_at, retry_after)
                .into_error_payload();
        // Issue #1815: a breaker is per worker, so a rejected attempt counts
        // as a failure. Otherwise the ratio would improve while the worker
        // rejects work.
        return fail_attempt_before_handler(
            pool,
            registry,
            &attempt,
            build_id,
            PreHandlerFailure {
                error_type: crate::failure::ERROR_TYPE_CIRCUIT_OPEN,
                non_retryable: true,
                payload,
            },
            &ActivityOutcomeSinks {
                task_outcomes,
                deferred_failure,
                outlier_clock,
            },
        )
        .await;
    }

    // The row stores the input and the last checkpoint as the column form
    // (issue #2043). The handler gets the plain values. A value that does not
    // decode fails the attempt. The retry policy then applies, and an
    // operator can restore the key.
    let codecs = registry.payload_codecs();
    let decoded = codecs.decode_column(&task.input).and_then(|input| {
        let checkpoint = codecs.decode_column_opt(task.heartbeat_details.as_ref())?;
        let headers = codecs.decode_headers_opt(task.context_headers.as_ref())?;
        Ok((input, checkpoint, headers))
    });
    let (handler_input, previous_checkpoint, activity_headers) = match decoded {
        Ok(decoded) => decoded,
        Err(error) => {
            use crate::failure::IntoActivityErrorString as _;
            tracing::warn!(
                task_id = %task.id,
                error_kind = crate::codec_rotation::sweep_error_kind(&error),
                "activity payload could not be decoded"
            );
            let payload = crate::failure::ActivityFailure::retryable(
                crate::failure::ERROR_TYPE_PAYLOAD_DECODE_FAILED,
                "the stored activity input, checkpoint or headers could not be decoded",
            )
            .into_error_payload();
            return fail_attempt_before_handler(
                pool,
                registry,
                &attempt,
                build_id,
                PreHandlerFailure {
                    error_type: crate::failure::ERROR_TYPE_PAYLOAD_DECODE_FAILED,
                    non_retryable: false,
                    payload,
                },
                &ActivityOutcomeSinks {
                    task_outcomes,
                    deferred_failure,
                    outlier_clock,
                },
            )
            .await;
        }
    };

    // The context token is a child of the flusher token. A lost lease
    // cancels both. A drain cancels the context alone, so a handler that
    // ignores it keeps its heartbeat and its claim (issue #1813).
    let heartbeat_stop = CancellationToken::new();
    let cancel = heartbeat_stop.child_token();
    let activity_claim = claim_of_task(task)?;
    let heartbeat_tx = crate::heartbeat::spawn_heartbeat_flusher_with_codecs(
        activity_claim.clone(),
        pool.clone(),
        heartbeat_stop.clone(),
        crate::heartbeat::HeartbeatFlushOptions {
            acquire_timeout: crate::pool::acquire_bound(pool),
            metrics: Arc::clone(&registry.telemetry().metrics),
            shards: Arc::clone(pool_labels),
        },
        codecs.clone(),
    );
    let trace_carrier = task
        .trace_context
        .as_ref()
        .and_then(TraceContextCarrier::from_json);
    // Read the writer marker from the decoded headers, once for the attempt.
    let result_writer = activity_headers
        .get(crate::fan_out::RESULT_WRITER_HEADER)
        .is_some_and(|value| value == "1");
    let activity_context_headers = std::sync::Arc::new(activity_headers);
    // Issue #783: identity is resolved from the row `append_activity_started_if_pending`
    // already locked (no extra query) plus the claimed task row.
    let activity_identity = ActivityIdentity::new(
        exec_id,
        started.workflow_id,
        started.workflow_name,
        activity_name.to_string(),
        activity_id,
    );
    let ctx = ActivityContext::new_with_cancellation_check(
        registry.shared_state(),
        Some(heartbeat_tx.into()),
        previous_checkpoint,
        cancel.clone(),
        activity_claim.clone(),
        pool.clone(),
        activity_identity,
    )
    .with_queue_name(task.queue_name.clone())
    // The attempt deadline is the earliest of this attempt's `start_to_close`
    // budget and the activity's cross-retry `schedule_to_close` deadline (issue
    // #378). The scanner kills a RUNNING row on either. So reporting only the
    // per-attempt budget would over-report the time available.
    .with_deadline(crate::context::attempt_deadline(
        task.started_at,
        task.start_to_close,
        task.schedule_to_close_at,
    ))
    .with_trace_context(trace_carrier.clone())
    .with_context_headers(activity_context_headers)
    // Issue #682: surface the activity's heartbeat timeout so a handler can
    // opt into `ctx.start_auto_heartbeat_default()`.
    .with_heartbeat_timeout_opt(
        task.heartbeat_timeout
            .and_then(|d| std::time::Duration::try_from(d).ok()),
    )
    .with_metrics(registry.telemetry().metrics.clone())
    // Issue #3073: the attempt stages write ledger entries only when the
    // deployment opted in.
    .with_write_ledger(registry.write_ledger())
    .with_idempotency_key(IdempotencyKey::from_activity_exec_id(activity_id))
    .with_attempt(task_attempt(task))
    // The getter takes the larger of this count and `attempt - 1` (issue
    // #3015). Only a redrive row brings a count, from its full-history start.
    .with_earlier_starts(started.earlier_starts)
    .with_max_attempts(u32::try_from(task.max_attempts.max(1)).unwrap_or(1))
    .with_previous_failure(if task_attempt(task) > 1 {
        // task.error carries the human-readable message from the previous
        // failed attempt, stored by requeue_for_retry at reschedule time.
        task.error.clone()
    } else {
        None
    });
    // Compute cap before the handler so run_transactional can enforce it
    // inside the transaction (before ActivityCompleted is committed).
    let effective_result_cap = activity
        .max_result_bytes
        .map_or(registry.max_activity_result_bytes, |per_activity| {
            per_activity.max(registry.max_activity_result_bytes)
        });
    #[cfg(feature = "db")]
    let ctx = ctx
        .with_payload_codecs(registry.payload_codecs().clone())
        .with_transactional_state(TransactionalState {
            pool: pool.clone(),
            exec_id,
            activity_id,
            claim: activity_claim.clone(),
            max_result_bytes: effective_result_cap,
            result_writer,
            offloader: registry.payload_offloader_arc(),
        });

    let telemetry = registry.telemetry().clone();
    // ADR-0001 §3: restore the producer's trace context so the activity span
    // becomes a child of the workflow executor span that enqueued this task.
    let _parent_guard = trace_carrier
        .as_ref()
        .map(|carrier| telemetry.install_trace_context(carrier));
    // ADR-0001 §2.2: harvest.activity.execute — INTERNAL, parent = workflow span.
    let span = tracing::info_span!(
        "harvest.activity.execute",
        "otel.kind" = "internal",
        { ATTR_ACTIVITY_NAME } = %activity_name,
        { ATTR_EXECUTION_ID } = %exec_id,
        { ATTR_ATTEMPT } = task.attempt,
        { ATTR_QUEUE } = %task.queue_name,
    );
    // Monotonic clock for this attempt's duration metric and the WASM
    // start-to-close anchor. Deliberately NOT named `started_at`. That name
    // belongs to `task.started_at`, the wall-clock `TIMESTAMPTZ` that the
    // start-to-close *scanner* compares against. `ctx.deadline()` is derived
    // from that anchor too (issue #783). Conflating the two would silently
    // disagree with the mechanism that actually kills the attempt.
    let attempt_clock_start = std::time::Instant::now();

    // Issue #782: wrap the activity handler in a panic-containing value
    // adapter. A caught panic is flattened into the existing `Result<Value,
    // String>` Err channel as a *retryable* typed HandlerPanic failure. That
    // preserves the exact Output type + cancellation/grace-window semantics of
    // `execute_activity_future_with_cancellation`. The adapter wraps the whole
    // future object, so every poll, including the grace re-poll, is contained.
    // Without this, the panic unwinds past the DB state-transition boundary and
    // leaves the task row stuck RUNNING on a live worker.
    // Issue #782 (PR #1012 review): also contain a panic during future
    // *construction*. A hand-written activity handler may do synchronous work
    // before it returns its boxed future, and that would escape the poll-time
    // `catch_unwind`. On a construction panic, resolve immediately to the same
    // retryable typed HandlerPanic envelope. It flows through the identical
    // downstream path (cancellation adapter → `handle_activity_result`). That
    // path emits `record_activity_panic` once by inspecting the envelope's
    // error type. So neither the metric nor the circuit-breaker treatment
    // differs from a poll-phase panic.
    // Issue #680: build the activity execution future through the configured
    // interceptor chain. With no interceptors registered,
    // `dispatch_with_interceptors` is a zero-allocation direct call to
    // `(activity.handler)(&ctx, input)`. It constructs a stack
    // `ActivityInvocation` + slice borrow but boxes nothing extra. The whole
    // chain, interceptors and handler alike, is constructed inside
    // `catch_construct` and polled inside `catch_unwind`. So a panic in
    // an interceptor or the handler is contained on the identical retryable
    // HandlerPanic path (issue #782). Interceptors run AFTER the
    // circuit-breaker admit gate above, so a circuit-open short-circuit never
    // reaches here.
    let activity_interceptors = registry.activity_interceptors();
    let invocation =
        crate::interceptor::ActivityInvocation::new(activity_name, false, &task.queue_name);
    let activity_handler = activity.handler;

    // Issue #965: sandboxed WASM activity dispatch seam. An activity is
    // WASM-bound when a `WasmBinding` is registered AND a shared module store
    // is configured. Then resolve its active module version and run the guest
    // like a native handler. It goes through the SAME interceptor chain,
    // `catch_construct`, `catch_unwind` and cancellation wrapper. So retry,
    // circuit-breaker, metrics, and DLQ behavior are identical. A pool-checkout
    // failure during resolution maps to a RETRYABLE typed failure, so the row
    // leaves RUNNING and can retry. A raw `?` would strand it. A non-WASM
    // activity takes the native path below.
    #[cfg(feature = "wasm-activities")]
    let wasm_dispatch: Option<crate::wasm_store::WasmDispatch> = match (
        registry.wasm_binding(activity_name),
        registry.wasm_store(),
    ) {
        (Some(binding), Some(store)) => {
            Some(match crate::pool::acquire_within_pool_bound(pool).await {
                Ok(mut conn) => {
                    let dispatch = crate::wasm_store::resolve_wasm_dispatch(
                        &mut conn,
                        store,
                        binding,
                        registry
                            .activity(activity_name)
                            .map_or(activity_name, |a| a.name),
                        wasm_effective_deadline(
                            task.start_to_close,
                            activity.default_start_to_close,
                        ),
                        // Thread the task cancellation token, so a cancelled
                        // guest is cooperatively interrupted (issue #965
                        // review) within ~1 epoch tick. It does not hold a
                        // blocking-pool thread until its wall-clock ceiling.
                        Some(cancel.clone()),
                        // Thread the start-to-close anchor so `invoke` charges
                        // the whole pre-guest interval against the guest
                        // deadline, not just compile (issue #965). That
                        // interval is resolution (this checkout + active-hash
                        // lookup + cold-cache byte fetch) plus compile.
                        // `attempt_clock_start` was captured above, just before
                        // this dispatch resolution began. So it only
                        // APPROXIMATES the start-to-close anchor. The
                        // authoritative anchor is `task.started_at`, set at
                        // claim. `ActivityStarted` is appended earlier still,
                        // so the setup between them is not charged to the
                        // guest. Under pool contention the guest's budget
                        // therefore starts slightly later than the timeout
                        // scanner's. That is safe-direction. The scanner fires
                        // first, the guest's own epoch ceiling still bounds it,
                        // and a late result lands on an already-terminal task.
                        // It also matches native activities, which are equally
                        // unaware of `started_at`.
                        attempt_clock_start,
                    )
                    .await;
                    // The guest runs next, so its handler starts now (issue
                    // #1809). The write is fenced by the claim, so it waits for
                    // a timeout in flight and then changes nothing. A failed
                    // write only keeps a timeout of this attempt out of the
                    // breaker.
                    //
                    // A lost claim means a timeout or another path already
                    // settled this attempt, and a retry may own the task. The
                    // guest then must not start. The attempt ends as a lost
                    // claim, and every write it tries is fenced.
                    //
                    // A failed write leaves the start unrecorded, so a later
                    // timeout of the guest would feed no breaker. The guest
                    // does not start then either. The attempt fails as a
                    // retry, and the cancel keeps it out of the breaker.
                    //
                    // A lost connection can hide a committed write. A new
                    // connection then reads the marker. When it committed,
                    // the guest runs, as after an applied write.
                    if matches!(dispatch, crate::wasm_store::WasmDispatch::Invoke(_)) {
                        match queue::mark_claim_handler_started(&conn, &activity_claim).await {
                            Ok(queue::ClaimWrite::Applied) => dispatch,
                            Ok(queue::ClaimWrite::LeaseLost) => {
                                use crate::failure::IntoActivityErrorString as _;
                                log_lease_lost(task, "wasm handler start marker");
                                // The guest never runs, so this dispatch's
                                // debit goes back.
                                refund_debited_token(&mut conn, own_debit).await;
                                own_debit_returned.set(true);
                                cancel.cancel();
                                crate::wasm_store::WasmDispatch::Fail(
                                    crate::failure::ActivityFailure::retryable(
                                        "ClaimLost",
                                        "the claim was lost before the wasm guest started",
                                    )
                                    .into_error_payload(),
                                )
                            }
                            Err(error) => {
                                use crate::failure::IntoActivityErrorString as _;
                                // A dead connection holds a pool slot, and the
                                // read needs one.
                                let lost = crate::pool::is_connection_lost(&error);
                                let conn = if lost {
                                    drop(conn);
                                    None
                                } else {
                                    Some(conn)
                                };
                                if lost && lost_marker_committed(pool, &activity_claim).await {
                                    dispatch
                                } else {
                                    tracing::warn!(
                                        task_id = %task.id,
                                        error = %error,
                                        "could not record the wasm handler start; the guest does not start"
                                    );
                                    refund_after_start_error(pool, conn, own_debit, &error).await;
                                    own_debit_returned.set(true);
                                    cancel.cancel();
                                    crate::wasm_store::WasmDispatch::Fail(
                                        crate::failure::ActivityFailure::retryable(
                                            "ActivityStartNotRecorded",
                                            format!(
                                                "could not record the wasm handler start: {error}"
                                            ),
                                        )
                                        .into_error_payload(),
                                    )
                                }
                            }
                        }
                    } else {
                        dispatch
                    }
                    // `conn` is dropped at the end of this arm, before the guest runs.
                }
                Err(e) => {
                    use crate::failure::IntoActivityErrorString as _;
                    crate::wasm_store::WasmDispatch::Fail(
                        crate::failure::ActivityFailure::wasm_module_lookup_failed(format!(
                            "failed to acquire a database connection to resolve the wasm module \
                             for activity '{activity_name}': {e}"
                        ))
                        .into_error_payload(),
                    )
                }
            })
        }
        _ => None,
    };

    // A `map_or_else` here would nest the ~50-line WASM-invoke terminal closure
    // inside a closure argument, which is markedly harder to read than the match.
    #[cfg(feature = "wasm-activities")]
    #[allow(clippy::option_if_let_else)]
    let construct = || match wasm_dispatch {
        Some(dispatch) => crate::error::catch_construct(|| {
            crate::interceptor::dispatch_with_interceptors(
                activity_interceptors,
                &invocation,
                &ctx,
                handler_input,
                // `move` captures the resolved dispatch; it does NOT borrow
                // `&ctx`, so it composes with the chain's own `&ctx` borrow. The
                // explicit return type unifies the two `Box::pin` arms.
                move |input| -> crate::interceptor::ActivityInterceptorFuture<'_> {
                    match dispatch {
                        crate::wasm_store::WasmDispatch::Invoke(prepared) => {
                            Box::pin(async move {
                                // `invoke` is CPU-bound + blocking, so drive it on
                                // the blocking pool.
                                match tokio::task::spawn_blocking(move || prepared.invoke(&input))
                                    .await
                                {
                                    Ok(Ok(value)) => Ok(value),
                                    Ok(Err(failure)) => {
                                        use crate::failure::IntoActivityErrorString as _;
                                        Err(failure.into_error_payload())
                                    }
                                    Err(join_err) => {
                                        use crate::failure::IntoActivityErrorString as _;
                                        Err(crate::failure::ActivityFailure::wasm_trap(format!(
                                            "wasm blocking task failed to join: {join_err}"
                                        ))
                                        .into_error_payload())
                                    }
                                }
                            })
                        }
                        crate::wasm_store::WasmDispatch::Fail(payload) => {
                            Box::pin(futures::future::ready(Err(payload)))
                        }
                    }
                },
            )
        }),
        None => crate::error::catch_construct(|| {
            crate::interceptor::dispatch_with_interceptors(
                activity_interceptors,
                &invocation,
                &ctx,
                handler_input,
                |input| (activity_handler)(&ctx, input),
            )
        }),
    };

    #[cfg(not(feature = "wasm-activities"))]
    let construct = || {
        crate::error::catch_construct(|| {
            crate::interceptor::dispatch_with_interceptors(
                activity_interceptors,
                &invocation,
                &ctx,
                handler_input,
                |input| (activity_handler)(&ctx, input),
            )
        })
    };

    // The handler is built at the first poll, after the drain check in
    // `execute_activity_future_with_cancellation` (issue #1813). A
    // hand-written handler can do synchronous work while it builds its
    // future. That work must not run after the drain cancel either.
    let mut activity_future = Box::pin(async {
        use futures::FutureExt as _;
        match construct() {
            Ok(fut) => std::panic::AssertUnwindSafe(fut)
                .catch_unwind()
                .await
                .unwrap_or_else(|panic_payload| {
                    Err(handler_panic_activity_envelope(
                        crate::error::panic_message(panic_payload),
                    ))
                }),
            Err(message) => Err(handler_panic_activity_envelope(message)),
        }
    });
    let cancellation_observer = observe_task_cancellation(pool, &activity_claim);
    tokio::pin!(cancellation_observer);

    let ActivityRun {
        result: activity_result,
        drained,
        started,
    } = execute_activity_future_with_cancellation(
        activity_name,
        task.id,
        cancellation_grace_period,
        &mut activity_future,
        cancellation_observer,
        cancel.clone(),
        drain_cancel,
        ctx.keep_alive_after_drain(),
        span,
    )
    .await;
    // Whether this attempt was driven by cancellation: the observer cancels the
    // token when the workflow/task is cancelled mid-flight. A cancellation is
    // not evidence the downstream is unhealthy, so it must not count toward the
    // circuit breaker (issue #369 review). Captured before the unconditional
    // `heartbeat_stop.cancel()` below.
    let was_cancelled = cancel.is_cancelled();

    // A result nested past the depth cap becomes a non-retryable failure (issue
    // #2225). `serde_json` cannot read it back from the history, the offloader
    // blob or the result writer. So the check runs before the byte cap and
    // before any upload. It also runs when the byte cap is off.
    let activity_result = crate::payload_depth::refuse_deep_result(activity_name, activity_result);

    // Pre-normalize oversized results to non-retryable failures BEFORE emitting
    // metrics so that an Ok result above the cap is counted as Failed, not Completed.
    // Issue #524: skip the cap when the offloader will handle the large
    // payload. finalize_activity_completion routes through
    // append_events_offloaded, so the result is stored as a tiny reference
    // envelope in harvest_events.
    let activity_result = match activity_result {
        Ok(output) if effective_result_cap > 0 => {
            let observed = serde_json::to_string(&output).map_or(0, |s| s.len() as u64);
            // Issue #1986: the result writer moves every result to the store.
            let offload_applies = registry
                .payload_offloader()
                .is_some_and(|o| observed > o.threshold() || result_writer);
            if observed > effective_result_cap && !offload_applies {
                use crate::failure::IntoActivityErrorString as _;
                let error = crate::failure::ActivityFailure::non_retryable(
                    "PayloadTooLarge",
                    format!(
                        "activity '{activity_name}' result exceeds cap: \
                         {observed} bytes (cap {effective_result_cap} bytes)"
                    ),
                )
                .into_error_payload();
                Err(error)
            } else {
                Ok(output)
            }
        }
        other => other,
    };

    // Issue #680: a transactional activity that called `ctx.run_transactional`
    // and committed has already sealed its `ActivityCompleted` event and
    // task-COMPLETED transition. It did so atomically inside the user's
    // transaction, before an outer interceptor regained control from
    // `next.run`. Any result/error transform the interceptor then applied is
    // discarded from history (the seal is immutable). After a self-commit, the
    // authoritative outcome is that committed success. So metrics and the
    // circuit breaker must reflect it, not the (possibly transformed)
    // post-interceptor `activity_result`. Reading here (before
    // `activity_future` is dropped) is a shared borrow of `ctx` alongside the
    // future's own shared borrow; the future has already resolved. On non-`db`
    // builds `run_transactional` does not exist, so the flag is always false.
    let committed_transactionally = ctx.transactional_commit_occurred();
    // Issue #1996: a completion writes the recorded LLM calls with its event.
    // A failure drops them. A transactional commit already wrote its calls,
    // so a call left in the slot came after the commit.
    let llm_calls = ctx.take_llm_calls();
    let llm_calls = if committed_transactionally {
        warn_llm_calls_after_commit(activity_name, llm_calls.len());
        Vec::new()
    } else if activity_result.is_ok() {
        llm_calls
    } else {
        Vec::new()
    };
    // Issue #3073: the staged write ledger entries follow the same rule. A
    // transactional commit already stored its entries, and a failure drops
    // them.
    let staged_writes = ctx.take_staged_writes();
    let staged_writes = if committed_transactionally {
        if let Some(late) = &staged_writes {
            warn_writes_after_commit(activity_name, late.len());
        }
        None
    } else if activity_result.is_err() {
        None
    } else {
        staged_writes
    };
    // The adaptive limit reads a timeout as overload (issue #1836).
    let attempt_deadline = ctx.deadline();

    let attempt_latency = attempt_clock_start.elapsed();
    let duration_secs = attempt_latency.as_secs_f64();
    let status = if committed_transactionally || activity_result.is_ok() {
        ActivityStatus::Completed
    } else {
        ActivityStatus::Failed
    };
    // Issue #1815: the attempt feeds this worker's outlier window after
    // finalization. A failed finalization counts as a failure, so a worker
    // that loses its writes cannot report a clean ratio. A cancelled attempt
    // is skipped, as in the circuit breaker.
    // Takes the whole result, so a transient error always reaches the
    // deferral rule.
    let record_outcome = |finalized: &HarvestResult<queue::ClaimWrite>, lost_to_timeout: bool| {
        // Through finalization: a slow persist path is part of the attempt.
        record_attempt_outcome(
            task_outcomes,
            deferred_failure,
            outlier_clock,
            FinishedAttempt {
                status,
                was_cancelled,
                finalized,
                lost_to_timeout,
            },
        );
    };
    // Parse the structured payload once and reuse for both the histogram
    // and the per-failure counter (so the `error.type` attribute is
    // consistent across `harvest.activity.duration` and
    // `harvest.activity.failed`). Suppressed for a self-committed activity: its
    // recorded outcome is a success, so it emits no failure attribute/counter.
    let failure_info = if committed_transactionally {
        None
    } else {
        activity_result
            .as_ref()
            .err()
            .map(|payload| parse_error_payload(payload))
    };
    // The attempt metrics record when this guard drops, after the outcome is
    // known (issue #1809). A claim lost to a timeout skips them: the timeout
    // enforcer counted that attempt as failed.
    // Issue #1814: label the outcome and latency with this worker's build.
    let build_label = crate::telemetry::build_id_label(build_id);
    let mut attempt_metrics = AttemptMetrics {
        metrics: telemetry.metrics.as_ref(),
        activity_name,
        queue: &task.queue_name,
        build: build_label.as_ref(),
        duration_secs,
        status,
        failure: failure_info
            .as_ref()
            .map(|(error_type, non_retryable, _)| (error_type.clone(), *non_retryable)),
        counted_by_enforcer: false,
    };
    heartbeat_stop.cancel();
    drop(activity_future);

    // Finalization phase. The handler already ran, so a short pool incident
    // must not drop its result: each acquire is bounded and retried (issue
    // #1788). Acquire only when a write is needed. An activity that committed
    // through `run_transactional` needs none, so it must not wait on the pool.
    // Its outcome is sealed, so it needs no retry policy, and an invalid
    // policy must not fail it.
    let retry_policy = if committed_transactionally {
        None
    } else {
        match finalization_retry_policy(
            pool,
            task,
            worker_id,
            registry.payload_codecs(),
            &circuit_breakers,
            activity_name,
            circuit_token,
        )
        .await
        {
            Ok(policy) => policy,
            Err(error) => {
                let failed = Err(error);
                record_outcome(&failed, false);
                return failed.map(|_| ());
            }
        }
    };

    // Circuit breaker (issue #369): record this attempt's outcome. A close →
    // open trip (or half-open re-open) and a recovery to closed are surfaced as
    // the `harvest.activity.circuit.{tripped,closed}` counters for existing
    // alerting. Only retryable (downstream-style) failures trip the breaker. A
    // non-retryable permanent error (bad input) proves the downstream answered,
    // and must not open the circuit for healthy callers. Classification mirrors
    // the retry decision (`failure_is_non_retryable`). So it honours both the
    // typed `non_retryable` flag and the retry policy's `non_retryable_errors`
    // list, including legacy `Err(String)` failures. A cancellation-driven
    // result is not evidence that the downstream is unhealthy: the
    // workflow/task was cancelled out from under the attempt. So it is excluded
    // from breaker accounting entirely, neither a trip nor a probe resolution.
    // But if the cancelled attempt held the single half-open probe,
    // `on_cancelled` must still release its slot. Otherwise the breaker would
    // stay HalfOpen with `probe_in_flight = true` forever and short-circuit
    // every later dispatch. Only genuine handler outcomes feed the breaker as
    // outcomes.
    probe_guard.disarm();
    let circuit_outcome = if was_cancelled {
        // A drained run still holds its claim here. It settles after its own
        // write instead, because a timeout can take the claim before it.
        if let Some(token) = circuit_token
            && !drained
        {
            // The claim watcher cancels on any lost claim (issue #1809). Only a
            // timeout counts against the downstream. `on_claim_lost` counts
            // one that another process enforced, and releases the slot of any
            // other loss.
            attempt_metrics.counted_by_enforcer = claim_lost_to_timeout(pool, task).await;
            let lost_to_timeout =
                attempt_metrics.counted_by_enforcer && circuit_breakers.has_policy(activity_name);
            if circuit_breakers.on_claim_lost(
                activity_name,
                token,
                claim_key,
                lost_to_timeout,
                std::time::Instant::now(),
            ) == Some(crate::circuit_breaker::CircuitTransition::Tripped)
            {
                telemetry.metrics.record_circuit_tripped(activity_name);
            }
        }
        None
    } else if committed_transactionally {
        // Issue #680: the committed transactional outcome is a success. So feed
        // the breaker `Success` regardless of any interceptor error transform;
        // a self-committed activity must never trip the circuit.
        Some(crate::circuit_breaker::AttemptOutcome::Success)
    } else {
        Some(match activity_result.as_ref() {
            Ok(_) => crate::circuit_breaker::AttemptOutcome::Success,
            Err(payload) if failure_is_non_retryable(payload, retry_policy.as_ref()) => {
                crate::circuit_breaker::AttemptOutcome::NonRetryableFailure
            }
            Err(_) => crate::circuit_breaker::AttemptOutcome::RetryableFailure,
        })
    };
    // Adaptive limit (issue #1836): report the handler latency and outcome,
    // and free the slot. See `limit_sample_outcome` for which attempts give
    // no sample.
    if let Some(permit) = limit_permit.take() {
        let elapsed = dispatched_at.elapsed();
        let check = timeout_check(
            committed_transactionally,
            AttemptEnd::new(
                past_attempt_deadline(attempt_deadline, task.started_at, elapsed),
                task.schedule_to_close_at.is_some(),
            ),
            claim_may_be_lost(was_cancelled, task.heartbeat_timeout.is_some()),
        );
        let past_deadline = |schedule_to_close_at| {
            past_attempt_deadline(
                crate::context::attempt_deadline(
                    task.started_at,
                    task.start_to_close,
                    schedule_to_close_at,
                ),
                task.started_at,
                elapsed,
            )
        };
        let error_type = failure_info.as_ref().map(|(et, _, _)| et.as_str());
        // An unknown timeout answer gives no sample.
        let outcome = attempt_timed_out(pool, &activity_claim, activity_name, check, past_deadline)
            .await
            .and_then(|timed_out| limit_sample_outcome(circuit_outcome, error_type, timed_out));
        match outcome {
            Some(outcome) => permit.complete(attempt_latency, outcome),
            None => drop(permit),
        }
    }
    // `circuit_token` is always `Some` here: the short-circuit path returned
    // early above, so reaching this point means the attempt was dispatched.
    //
    // A timeout can requeue the attempt before its handler returns (issue
    // #1809). The enforcer then marks the claim and counts the timeout. A
    // late result of that claim must not count again, and a late success must
    // not clear the failure window. `on_claim_result` checks the mark under
    // the breaker lock, so the check cannot race the enforcer.
    //
    // The report runs after the claim-fenced finalization, and counts only
    // when this claim wrote the outcome. A timeout enforced first, in this
    // process or another one, leaves this claim nothing to write. The outcome
    // is then dropped and only a probe slot is released. Breaker state is per
    // process, so this write is the one signal every process shares. A
    // finalization that wins leaves the enforcer nothing to do, so the
    // attempt counts once.
    //
    // `applied` is `Some(true)` when this claim wrote the outcome, and
    // `Some(false)` when another path settled the attempt first. `None` means
    // the write failed before ownership was known: a probe slot is released,
    // and nothing counts as an outcome or a trip.
    let report_outcome = |applied: Option<bool>, lost_to_timeout: bool| {
        let now = std::time::Instant::now();
        if let Some(transition) = circuit_token
            .zip(circuit_outcome)
            .and_then(|(token, outcome)| match applied {
                Some(true) => {
                    circuit_breakers.on_claim_result(activity_name, outcome, token, claim_key, now)
                }
                Some(false) => circuit_breakers.on_claim_lost(
                    activity_name,
                    token,
                    claim_key,
                    lost_to_timeout,
                    now,
                ),
                None => {
                    circuit_breakers.on_cancelled(activity_name, token, now);
                    None
                }
            })
        {
            crate::telemetry::emit_circuit_transition(
                telemetry.metrics.as_ref(),
                activity_name,
                Some(transition),
            );
        }
    };

    // Issue #680: a self-committed transactional activity has already sealed its
    // `ActivityCompleted` + task-COMPLETED atomically, so there is nothing left
    // to persist. Skip the finalize/retry path entirely. At best,
    // `handle_activity_result` would no-op, because the task is not RUNNING.
    // On a retryable post-interceptor `Err` with retry budget, it would attempt
    // a needless retry requeue against the COMPLETED task. An outer interceptor
    // cannot un-commit the sealed outcome. So any result/error transform it
    // applied after `next.run` is ignored. When that transform turned the
    // committed success into an `Err`, surface the misuse with a single clear
    // warning.
    if committed_transactionally {
        if activity_result.is_err() {
            tracing::warn!(
                task_id = %task.id,
                activity_name = %activity_name,
                "an interceptor (or post-commit handler code) transformed the outcome of a \
                 transactional activity to an error; the transform is ignored — the handler \
                 sealed ActivityCompleted atomically via run_transactional, so the workflow \
                 observes the committed success"
            );
        }
        record_outcome(&Ok(queue::ClaimWrite::Applied), false);
        report_outcome(Some(true), false);
        return Ok(());
    }

    record_activity_panic_once(
        telemetry.metrics.as_ref(),
        activity_name,
        &task.queue_name,
        &activity_result,
    );
    // The drain cancelled the handler, and it returned a retryable error.
    // The handler is gone, so no peer can run beside it. Give the claim back
    // for an immediate retry (issue #1813). A non-retryable error takes the
    // normal path below. A handler that never started always goes back: a
    // retry policy must not fail an activity that never ran.
    //
    // A drained run settles its breaker entry after its own write (issue
    // #1809). Only that write tells whether a timeout took the claim first.
    let settle_drained = |applied: Option<bool>| {
        let breakers = &circuit_breakers;
        let telemetry = &telemetry;
        async move {
            let settled = settle_attempt(pool, task, applied).await;
            if let Some(token) = circuit_token
                && breakers.on_claim_lost(
                    activity_name,
                    token,
                    claim_key,
                    settled.lost_to_timeout && breakers.has_policy(activity_name),
                    std::time::Instant::now(),
                ) == Some(crate::circuit_breaker::CircuitTransition::Tripped)
            {
                telemetry.metrics.record_circuit_tripped(activity_name);
            }
            settled.enforcer_counts
        }
    };
    if drained
        && let Err(payload) = &activity_result
        && (!started || !failure_is_non_retryable(payload, retry_policy.as_ref()))
    {
        let released =
            match crate::pool::acquire_with_retries(pool, FINALIZE_ACQUIRE_ATTEMPTS).await {
                Ok(mut conn) => {
                    release_drained_activity(
                        &mut conn,
                        task,
                        payload,
                        activity_name,
                        registry.telemetry().metrics.as_ref(),
                        !started && !own_debit_returned.get(),
                    )
                    .await
                }
                Err(error) => Err(error),
            };
        attempt_metrics.counted_by_enforcer = settle_drained(released.as_ref().ok().copied()).await;
        return released.map(|_| ());
    }
    let attempt = ActivityAttempt {
        task,
        exec_id,
        activity_id,
        worker_id,
        activity_name,
        llm_calls: &llm_calls,
        staged_writes: staged_writes.as_ref(),
        result_writer,
    };
    let finalized = write_activity_result(
        pool,
        registry,
        &attempt,
        retry_policy.as_ref(),
        &activity_result,
    )
    .await;
    // A failed write still releases an admitted probe, without a trip. A
    // lost claim counts only when a timeout took it (see `on_claim_lost`).
    let mut applied = finalized
        .as_ref()
        .ok()
        .map(|write| *write == queue::ClaimWrite::Applied);
    // A cancelled attempt took its record above, and reports no outcome. A
    // drained one takes it now, after its write.
    if drained && circuit_outcome.is_none() {
        attempt_metrics.counted_by_enforcer = settle_drained(applied).await;
    }
    let mut lost_to_timeout = false;
    if circuit_outcome.is_some() {
        let settled = settle_attempt(pool, task, applied).await;
        applied = settled.applied;
        lost_to_timeout = settled.lost_to_timeout;
        attempt_metrics.counted_by_enforcer = settled.enforcer_counts;
    } else if !drained
        && activity_attempt_outcome(
            status,
            was_cancelled,
            finalize_write_for_outcome(&finalized),
            false,
        )
        .is_none()
    {
        // Issue #1815: the scanner cancels a hung attempt and takes its
        // claim, so the worker sees a cancellation and a lost lease. The
        // timeout record tells the two apart. Only the claim owner reads it,
        // and only once. A cancelled attempt with a breaker token read it
        // above, into `counted_by_enforcer`.
        lost_to_timeout = if was_cancelled && circuit_token.is_some() {
            attempt_metrics.counted_by_enforcer
        } else {
            claim_lost_to_timeout(pool, task).await
        };
    }
    // Issue #1815: a timed-out attempt is a failure in the outlier window.
    record_outcome(&finalized, lost_to_timeout && !drained);
    let lost_to_timeout =
        applied == Some(false) && lost_to_timeout && circuit_breakers.has_policy(activity_name);
    report_outcome(applied, lost_to_timeout);
    finalized.map(|_| ())
}

/// Count a failed activity setup step in the outlier window (issue #1815).
///
/// A setup step that loses its database write is a failed attempt, as a lost
/// finalization is. A capability miss is a release, so it is not counted. An
/// ambiguous terminal-write claim is not counted either, because the dispatch
/// path releases it.
/// The sample keeps the time since `started`, so a slow failing setup shows
/// in the p99.
pub(super) fn count_setup_failure<T>(
    window: &crate::worker_outlier::TaskOutcomeWindow,
    deferred: &DeferredActivityFailure,
    started: std::time::Instant,
    result: HarvestResult<T>,
) -> HarvestResult<T> {
    if let Err(error) = &result
        && error.handler_not_registered().is_none()
        && error.terminal_write_claim_ambiguous().is_none()
    {
        record_activity_outcome(window, deferred, started, true, Some(error));
    }
    result
}

/// Count one activity attempt in the outlier window (issue #1815).
///
/// A failure with a transient database error goes to `deferred` instead. The
/// dispatch loop releases that claim, and counts the attempt after it.
pub(super) fn record_activity_outcome(
    window: &crate::worker_outlier::TaskOutcomeWindow,
    deferred: &DeferredActivityFailure,
    started: std::time::Instant,
    failed: bool,
    error: Option<&HarvestError>,
) {
    if failed && error.is_some_and(releases_activity_claim) {
        deferred.defer();
    } else {
        window.record(failed, started.elapsed());
    }
}

/// How one activity attempt ended, for [`record_attempt_outcome`].
#[derive(Clone, Copy)]
pub(super) struct FinishedAttempt<'a> {
    pub(super) status: ActivityStatus,
    pub(super) was_cancelled: bool,
    /// The result of the result write.
    pub(super) finalized: &'a HarvestResult<queue::ClaimWrite>,
    /// A timeout took the claim of the attempt.
    pub(super) lost_to_timeout: bool,
}

/// Record one finished activity attempt in the outlier window (issue #1815).
/// See [`activity_attempt_outcome`] for which attempts count.
pub(super) fn record_attempt_outcome(
    window: &crate::worker_outlier::TaskOutcomeWindow,
    deferred: &DeferredActivityFailure,
    started: std::time::Instant,
    end: FinishedAttempt<'_>,
) {
    let write = finalize_write_for_outcome(end.finalized);
    if let Some(failed) =
        activity_attempt_outcome(end.status, end.was_cancelled, write, end.lost_to_timeout)
    {
        // A timeout took the claim, so the release after a failed finalize
        // reports a lost claim and would drop a deferred sample. A confirmed
        // timeout is therefore recorded now, whatever error came with it.
        let error = if end.lost_to_timeout {
            None
        } else {
            end.finalized.as_ref().err()
        };
        record_activity_outcome(window, deferred, started, failed, error);
    }
}

/// The claim write a finalize result stands for, for the outlier window
/// (issue #1815). `None` means the finalize failed.
///
/// A finalize that cannot confirm its claim returns
/// [`HarvestError::TerminalWriteClaimAmbiguous`]. The dispatch path then
/// releases the task, so no owner decided the outcome. It counts as a lost
/// claim.
pub(super) const fn finalize_write_for_outcome(
    result: &HarvestResult<queue::ClaimWrite>,
) -> Option<queue::ClaimWrite> {
    match result {
        Ok(write) => Some(*write),
        Err(error) if error.terminal_write_claim_ambiguous().is_some() => {
            Some(queue::ClaimWrite::LeaseLost)
        }
        Err(_) => None,
    }
}

/// How a reserved session activity enters the outlier window (issue #1815).
///
/// `result` is `Ok(None)` when the task left without a finalize of its own.
/// Examples are a capacity deferral, a schedule-to-start timeout, a session
/// broken elsewhere and a malformed task. Those say nothing about the worker,
/// so they are skipped, and so is a lost claim. An applied finalize is a
/// success, and an error is a failure.
pub(super) const fn session_task_outcome(
    result: &HarvestResult<Option<queue::ClaimWrite>>,
) -> Option<bool> {
    match result {
        Ok(Some(queue::ClaimWrite::Applied)) => Some(false),
        Ok(Some(queue::ClaimWrite::LeaseLost) | None) => None,
        // The dispatch path releases an ambiguous claim, as for any task.
        Err(error) if error.terminal_write_claim_ambiguous().is_some() => None,
        Err(_) => Some(true),
    }
}

/// How an activity attempt enters the outlier window (issue #1815).
///
/// `Some(true)` is a failure, `Some(false)` is a success, and `None` skips the
/// attempt. `finalized` is `None` when the finalization failed.
///
/// A failed handler counts as a failure. A handler success that does not
/// finalize also counts, because the work is lost. A finalization that lost
/// its claim is skipped, because a later owner decides the outcome. A
/// cancelled attempt is skipped, because a cancellation says nothing about
/// the worker. An attempt that a timeout took is a failure, although the
/// scanner both cancels it and takes its claim: the handler hung.
pub(super) fn activity_attempt_outcome(
    status: ActivityStatus,
    was_cancelled: bool,
    finalized: Option<queue::ClaimWrite>,
    lost_to_timeout: bool,
) -> Option<bool> {
    if lost_to_timeout {
        return Some(true);
    }
    if was_cancelled || finalized == Some(queue::ClaimWrite::LeaseLost) {
        return None;
    }
    Some(status == ActivityStatus::Failed || finalized.is_none())
}

/// The activity attempt whose result [`write_activity_result`] writes.
#[derive(Clone, Copy)]
struct ActivityAttempt<'a> {
    task: &'a TaskQueueItem,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    worker_id: &'a str,
    activity_name: &'a str,
    /// The LLM calls the attempt recorded (issue #1996). A completion
    /// writes them with its event. A failure drops them.
    llm_calls: &'a [crate::llm_ledger::LlmCall],
    /// The staged write ledger entries of the attempt (issue #3073). A
    /// completion stores them with its event. A failure drops them.
    staged_writes: Option<&'a crate::write_ledger::StagedWrites>,
    /// Whether the row asks the worker to write the result (issue #1986).
    /// The attempt decodes the headers once and carries the answer here. A
    /// later decode that fails cannot turn a writer row into a plain one
    /// (issue #2043).
    result_writer: bool,
}

/// Write the result of an activity attempt that has started (issue #1788).
///
/// Each acquire is bounded and retried, so a short pool incident does not
/// drop the result. A session `statement_timeout` or `lock_timeout` rolls the
/// write back, so the write runs again. A lost connection, for example after a
/// `transaction_timeout`, gets a new connection first. Each finalization
/// re-checks `RUNNING` under a row lock, so a repeat is safe. A write that
/// uploads a blob turns the repeats off; see `repeats_result_write`. The
/// write counts its own uploads, so the decision uses the bytes it sent.
///
/// `activity_result` is already cap-normalized: an oversized `Ok` is a
/// non-retryable `Err`. So the cap passed to `handle_activity_result` is 0,
/// which skips a second check.
///
/// Returns [`queue::ClaimWrite::Applied`] when this claim wrote the result, as
/// `handle_activity_result` does (issue #1809). A repeat that finds an earlier
/// try already committed returns [`queue::ClaimWrite::LeaseLost`]. The breaker
/// then sees a lost claim and only releases a probe slot. So a repeat can drop
/// one breaker count, but it never adds one.
///
/// # Errors
///
/// Returns an error when every pool acquire fails, or when the upload of a
/// writer result fails. Returns the error of a write that it does not repeat.
async fn write_activity_result(
    pool: &DbPool,
    registry: &HandlerRegistry,
    attempt_of: &ActivityAttempt<'_>,
    retry_policy: Option<&RetryPolicy>,
    activity_result: &Result<serde_json::Value, String>,
) -> HarvestResult<queue::ClaimWrite> {
    let ActivityAttempt {
        task,
        exec_id,
        activity_id,
        worker_id,
        activity_name,
        llm_calls,
        staged_writes,
        result_writer,
    } = *attempt_of;
    let mut conn = crate::pool::acquire_with_retries(pool, FINALIZE_ACQUIRE_ATTEMPTS).await?;
    // A handler failure and an inline output upload nothing. The count
    // follows the codec key that each try encodes with.
    let counted = registry
        .payload_offloader()
        .map(crate::payload_store::PayloadOffloader::counting_uploads);
    let offloader = counted.as_ref().map(|(offloader, _)| offloader);
    let uploaded = || counted.as_ref().is_some_and(|(_, uploads)| uploads.any());
    // Issue #1986: write the result once, before any lock is taken. Each try
    // then records the same reference and uploads nothing, so the repeats stay
    // safe. A lost claim leaves one blob without a reference row, as a
    // rolled-back offload does.
    let stored = match (activity_result, registry.payload_offloader()) {
        (Ok(output), Some(offloader)) if result_writer => Some(
            crate::fan_out::StoredResult::write(
                offloader.store().as_ref(),
                registry.payload_codecs(),
                activity_id,
                output,
            )
            .await?,
        ),
        _ => None,
    };
    let mut attempt = 1;
    loop {
        let outcome = handle_activity_result(
            &mut conn,
            task,
            exec_id,
            activity_id,
            worker_id,
            retry_policy,
            activity_result.clone(),
            0,
            activity_name,
            offloader,
            registry.telemetry().metrics.as_ref(),
            registry.retry_after_ceiling,
            registry.payload_codecs(),
            result_writer,
            stored.as_ref(),
            llm_calls,
            staged_writes,
        )
        .await;
        match outcome {
            Err(error)
                if repeats_result_write(attempt, uploaded())
                    && crate::pool::is_session_timeout(&error) =>
            {
                tracing::warn!(
                    task_id = %task.id,
                    attempt,
                    error = %error,
                    "session timeout while writing the activity result; trying again"
                );
                attempt += 1;
            }
            Err(error)
                if repeats_result_write(attempt, uploaded())
                    && crate::pool::is_connection_lost(&error) =>
            {
                tracing::warn!(
                    task_id = %task.id,
                    attempt,
                    error = %error,
                    "lost the connection while writing the activity result; \
                     trying again on a new connection"
                );
                // Return the dead connection first. It holds a pool slot, and on a
                // full pool the new acquire would wait for that slot.
                drop(conn);
                conn = crate::pool::acquire_with_retries(pool, FINALIZE_ACQUIRE_ATTEMPTS).await?;
                attempt += 1;
            }
            outcome => return outcome,
        }
    }
}
