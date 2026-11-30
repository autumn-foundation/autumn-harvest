//! Shared helpers of a task attempt: rate-limit buckets, refunds, retry policies and dispatch guards.

use super::config::DbPool;
use super::registry::HandlerRegistry;
use super::retry_timing::configured_retry_policy;
use super::shard_metrics::acquire_shard_conn;
use super::suspended::fail_execution_on_error;
use crate::error::{HarvestError, HarvestResult};
use crate::models::TaskQueueItem;
use crate::policy::RetryPolicy;
use crate::queue;
use diesel_async::AsyncPgConnection;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Register the static rate-limit buckets of `registry`'s activities.
///
/// See `Worker::register_rate_limit_buckets`, which this backs.
pub(super) async fn register_static_rate_limit_buckets(
    pool: &DbPool,
    acquire_bound: Option<Duration>,
    registry: &HandlerRegistry,
    worker_id: &str,
) -> bool {
    match acquire_shard_conn(pool, acquire_bound).await {
        Ok(mut conn) => {
            let mut complete = true;
            for activity in registry.activities.values() {
                // A dynamic rate_limit(key = ...) with no rps is an invalid
                // declaration that `HarvestBuilder::try_build` rejects. A
                // worker built via a direct `HandlerRegistry` bypasses that
                // validation. Surface it loudly at startup rather than run the
                // activity unrated (issue #699). The enqueue path also fails the
                // schedule transaction (see `persist_scheduled_activities`).
                if activity.rate_limit_key_expr.is_some() && activity.rate_limit_rps.is_none() {
                    tracing::error!(
                        worker_id = %worker_id,
                        activity = %activity.name,
                        "activity declares a dynamic rate_limit(key = ...) without \
                         rate_limit_rps; it will fail at schedule time -- add an rps \
                         or remove the key"
                    );
                    continue;
                }
                let Some(refill_rate) = activity.rate_limit_rps else {
                    continue;
                };
                // Dynamic per-key limits (issue #699) register their buckets
                // lazily at enqueue time, one per resolved tenant key. No
                // single static bucket exists to pre-register here.
                if activity.rate_limit_key_expr.is_some() {
                    continue;
                }
                // A static `rate_limit_key` can begin with a reserved
                // caller-keyed prefix (`dyn-rate:`, #699; `start-throttle:`,
                // #607). Through a direct `HandlerRegistry`, it skips the macro
                // reject and `HarvestBuilder::try_build`, and collides with the
                // generated buckets. Both this registration and the lazy
                // enqueue registration use `ON CONFLICT DO NOTHING`. So the
                // bucket's rate/burst would depend on insertion order. Since
                // issue #1127 it is worse. The idle-bucket GC collects those
                // namespaces on the guarantee that everything in them
                // re-registers with the work that needs it. A static key does
                // not. Skip it loudly here, as the dynamic-no-rps guard above
                // does (issue #699). The enqueue path also fails the schedule
                // transaction (see `persist_scheduled_activities`).
                // The EFFECTIVE key, since `rate_limit_key` falls back to
                // the activity name below and that is what gets registered
                // (issue #1127).
                let static_key = activity.rate_limit_key.unwrap_or(activity.name);
                if let Some(prefix) = crate::builder::RESERVED_RATE_LIMIT_KEY_PREFIXES
                    .into_iter()
                    .find(|prefix| static_key.starts_with(prefix))
                {
                    tracing::error!(
                        worker_id = %worker_id,
                        activity = %activity.name,
                        key = %static_key,
                        prefix = %prefix,
                        "activity resolves to a static rate-limit bucket key beginning with \
                         a reserved caller-keyed prefix; not registering this colliding \
                         bucket -- rename the activity or its key, or use \
                         rate_limit(key = ...) for dynamic per-key buckets"
                    );
                    continue;
                }
                let burst = activity.rate_limit_burst.unwrap_or(refill_rate);
                let key = activity.rate_limit_key.unwrap_or(activity.name);

                // Insert the bucket only when it is absent, which preserves
                // operator overrides.
                if let Err(error) =
                    queue::ensure_rate_limit_bucket(&mut conn, key, refill_rate, burst).await
                {
                    tracing::warn!(
                        worker_id = %worker_id,
                        key = %key,
                        error = %error,
                        "failed to auto-register rate limit bucket; continuing, and \
                         the registration will run again"
                    );
                    complete = false;
                }
            }
            complete
        }
        Err(error) => {
            tracing::warn!(
                worker_id = %worker_id,
                error = %error,
                "failed to acquire connection for rate limit bucket registration; \
                 the registration will run again"
            );
            false
        }
    }
}

/// Run `attempt` every `interval` until it returns `true` or `cancel` fires.
///
/// The first run comes one `interval` after the call. A cancel also stops a
/// run that is in progress.
pub(super) async fn retry_until_done<F, Fut>(
    interval: Duration,
    cancel: CancellationToken,
    mut attempt: F,
) where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(interval) => {}
        }
        let done = tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            done = attempt() => done,
        };
        if done {
            return;
        }
    }
}

/// Hand an execution's timeout strikes to a quarantine (issue #1788).
///
/// The count becomes 0, so a concurrent reclaim does not quarantine twice.
/// The 0 also marks the entry as untouched. Every dispatch that clears the
/// strikes removes the entry, and a newer timeout increments it.
pub(super) fn begin_quarantine_strikes(
    strikes: &mut std::collections::HashMap<uuid::Uuid, i32>,
    exec_id: uuid::Uuid,
) {
    strikes.insert(exec_id, 0);
}

/// Settle an execution's strikes after its quarantine (issue #1788).
///
/// A committed quarantine ends the streak. A quarantine that did not commit
/// gets its strikes back, so the next timeout quarantines at once. It does so
/// only while the entry is still the untouched mark. A newer dispatch that
/// cleared the strikes, or a newer timeout, keeps its own state. That can
/// count too few strikes, which only delays a quarantine.
pub(super) fn settle_quarantine_strikes(
    strikes: &mut std::collections::HashMap<uuid::Uuid, i32>,
    exec_id: uuid::Uuid,
    quarantined: bool,
    new_strikes: i32,
) {
    if quarantined {
        strikes.remove(&exec_id);
    } else if let Some(count) = strikes.get_mut(&exec_id)
        && *count == 0
    {
        *count = new_strikes;
    }
}

/// Tries for an executed activity's result write: pool acquires, and repeats
/// after a session timeout.
///
/// Each acquire waits up to the pool bound. Ten tries ride out a short pool
/// incident. A pool that stays full longer leaves the task to its heartbeat
/// or `start_to_close` timeout, as before.
pub(super) const FINALIZE_ACQUIRE_ATTEMPTS: u32 = 10;

/// Emit `harvest.activity.panic` once if `result` is a contained handler panic
/// (issue #782).
///
/// A contained panic carries the typed `HandlerPanic` error type in its
/// envelope. Call it once per attempt, before any result write, because that
/// write can repeat (issue #1788).
pub(super) fn record_activity_panic_once(
    metrics: &dyn crate::telemetry::MetricsRecorder,
    activity_name: &str,
    queue_name: &str,
    result: &Result<serde_json::Value, String>,
) {
    if let Err(error) = result
        && crate::failure::parse_error_payload_full(error).error_type
            == crate::failure::ERROR_TYPE_HANDLER_PANIC
    {
        metrics.record_activity_panic(activity_name, queue_name);
    }
}

/// Refund the rate-limit token this dispatch debited, if any (issue #1788).
///
/// Use it when setup fails after the debit and before the handler runs. A
/// refund that fails is logged; the bucket refills on its own.
pub(super) async fn refund_debited_token(conn: &mut AsyncPgConnection, debited_key: Option<&str>) {
    if let Some(key) = debited_key
        && let Err(error) = queue::refund_rate_limit_token(conn, key).await
    {
        tracing::warn!(
            rate_limit_key = %key,
            error = %error,
            "failed to refund rate-limit token after a failed activity start"
        );
    }
}

/// Refund the token that a failed activity start debited.
///
/// The handler did not run, so the token goes back. A lost connection cannot
/// run the refund (issue #1788). The refund then uses a new connection.
#[doc(hidden)]
pub async fn refund_after_start_error(
    pool: &DbPool,
    conn: Option<crate::pool::PooledConn>,
    debited_key: Option<&str>,
    error: &HarvestError,
) {
    if debited_key.is_none() {
        return;
    }
    // `filter` drops a dead connection here, so its pool slot is free before
    // the new acquire.
    let usable = conn.filter(|_| !crate::pool::is_connection_lost(error));
    let mut conn = match usable {
        Some(conn) => conn,
        None => match crate::pool::acquire_within_pool_bound(pool).await {
            Ok(conn) => conn,
            Err(acquire_error) => {
                tracing::warn!(
                    rate_limit_key = debited_key.unwrap_or_default(),
                    error = %acquire_error,
                    "no connection to refund the rate-limit token after a failed activity start"
                );
                return;
            }
        },
    };
    refund_debited_token(&mut conn, debited_key).await;
}

/// Release the dispatch `token`, then return `error` unchanged.
///
/// Use it on each setup error after `on_dispatch` admitted the attempt and
/// before the handler runs. A half-open probe that is not released keeps
/// `probe_in_flight` set, so every later dispatch short-circuits. A token in
/// the closed state makes this a no-op.
pub(super) fn release_probe_on_error(
    circuit_breakers: &crate::circuit_breaker::CircuitBreakerRegistry,
    activity_name: &str,
    token: Option<crate::circuit_breaker::DispatchToken>,
    error: HarvestError,
) -> HarvestError {
    if let Some(token) = token {
        circuit_breakers.on_cancelled(activity_name, token, std::time::Instant::now());
    }
    error
}

/// [`retry_policy_or_fail_task`] for the finalization of an attempt that ran
/// (issue #1788).
///
/// The attempt's outcome reaches the circuit breaker only after this read.
/// An error here skips that step, so it releases the dispatch `token` first.
/// A half-open probe that is not released short-circuits every later
/// dispatch, even after the database recovers.
pub(super) async fn finalization_retry_policy(
    pool: &DbPool,
    task: &TaskQueueItem,
    worker_id: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
    circuit_breakers: &crate::circuit_breaker::CircuitBreakerRegistry,
    activity_name: &str,
    token: Option<crate::circuit_breaker::DispatchToken>,
) -> HarvestResult<Option<RetryPolicy>> {
    retry_policy_or_fail_task(pool, task, worker_id, codecs)
        .await
        .map_err(|error| release_probe_on_error(circuit_breakers, activity_name, token, error))
}

/// Parse the task's retry policy. A policy that does not parse fails the task.
///
/// The handler can already have run, so the failure write must not be lost
/// (issue #1788). A session timeout rolls the write back, so the write runs
/// again, up to `FINALIZE_ACQUIRE_ATTEMPTS` times. A lost connection gets a new
/// one first. The write re-checks the claim under a row lock, so a repeat is
/// safe.
///
/// # Errors
///
/// Returns the parse error after the task fails, or the write error when the
/// write does not commit.
#[doc(hidden)]
pub async fn retry_policy_or_fail_task(
    pool: &DbPool,
    task: &TaskQueueItem,
    worker_id: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<RetryPolicy>> {
    if let Ok(policy) = configured_retry_policy(task) {
        return Ok(policy);
    }
    let mut conn = crate::pool::acquire_with_retries(pool, FINALIZE_ACQUIRE_ATTEMPTS).await?;
    let mut attempt = 1;
    loop {
        // Parse again on each try. The parse error is not `Clone`.
        let outcome = fail_execution_on_error(
            &mut conn,
            task,
            worker_id,
            configured_retry_policy(task),
            codecs,
        )
        .await;
        match outcome {
            Err(error)
                if attempt < FINALIZE_ACQUIRE_ATTEMPTS
                    && crate::pool::is_session_timeout(&error) =>
            {
                tracing::warn!(
                    task_id = %task.id,
                    attempt,
                    error = %error,
                    "session timeout while failing a task with an invalid retry policy; trying again"
                );
                attempt += 1;
            }
            Err(error)
                if attempt < FINALIZE_ACQUIRE_ATTEMPTS
                    && crate::pool::is_connection_lost(&error) =>
            {
                tracing::warn!(
                    task_id = %task.id,
                    attempt,
                    error = %error,
                    "lost the connection while failing a task with an invalid retry policy; \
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

/// Whether to run an activity result write again after try `attempt`
/// (issue #1788).
///
/// An offloaded output uploads its blob before the insert. A rollback drops
/// the reference row but not the blob. So a write that uploaded a blob does
/// not run again, and a session timeout releases the claim. A write that
/// uploaded nothing runs again, up to `FINALIZE_ACQUIRE_ATTEMPTS` tries.
pub(super) const fn repeats_result_write(attempt: u32, uploaded: bool) -> bool {
    attempt < FINALIZE_ACQUIRE_ATTEMPTS && !uploaded
}

/// The `site` label for a claim acquire timeout.
pub(super) const SITE_CLAIM: &str = "claim";

/// Whether the single-pool `run_with_listener` entrypoint must refuse to start
/// (issue #961).
///
/// `run_with_listener` registers, heartbeats and polls exactly the one `pool`
/// it is handed. It attributes every dispatch to `shard_assignments[0]`. That
/// was consistent while the default assignment was a literal
/// `[ShardId::new(0)]`. Auto-resolution (this issue) widens an
/// otherwise-unconfigured worker to **every pool shard**. A direct embedder can
/// call this public entrypoint with a multi-shard pool. It would then register
/// a fleet row that advertises N shards while it drains exactly one.
///
/// That is worse than lost throughput. A worker that falsely advertises
/// coverage suppresses the stranded-shard signals this issue shipped
/// (`harvest.shard.stranded_pending`, shard health's `no_live_worker`
/// readiness gate). So the undrained shards would be invisible as well as idle.
///
/// Refusing to start mirrors the fail-closed posture `run()` already takes for
/// `missing_assigned_shard_pools`: better a loud non-start than silent partial
/// coverage. Callers that genuinely want multi-shard use `Worker::run`, which
/// routes to `run_multi_shard` with a per-shard listener each.
///
/// # Why a sharded pool is required for the rejection
///
/// The loss of coverage is real only when the assignments resolve to *different*
/// databases, and that can only happen when a `ShardedDbPool` is configured.
/// With **no** sharded pool, the shard-target resolution in `run` maps every
/// assignment onto the caller's one `pool` (`pool.clone()` per assignment). So
/// a single poll loop over that pool drains every assigned logical shard. That
/// is the "several logical shards colocated on one physical database" shape, a
/// legitimate deployment. The cross-shard outbox tests use it, where the
/// outbox's `execs.shard_id = ANY(..)` filter is the only thing that needs both
/// ids. Rejecting there would refuse to start a worker whose coverage is
/// complete.
///
/// The residual cost in that shape is fidelity, not stranding: every dispatch is
/// attributed to `shard_assignments[0]`, so `harvest.shard.dispatched{shard}`
/// under-reports the other logical shards. `harvest.shard.stranded_pending` is
/// unaffected. The worker's fleet row advertises both shards, and the worker
/// polls the database that holds them. So no coverage alarm is suppressed. This
/// matches the pre-#961 behaviour for the same configuration.
#[must_use]
pub const fn single_pool_entrypoint_rejects(
    resolved_assignments: usize,
    has_sharded_pool: bool,
) -> bool {
    resolved_assignments > 1 && has_sharded_pool
}

/// Whether this worker may consume dispatch references (issue #1312).
///
/// A reference carries a task id and no connection. A worker that drains
/// several shards cannot tell which pool holds the named row. A reference read
/// on one shard would be claimed against another shard's database and always
/// miss. Dispatch therefore needs a span of exactly one shard.
///
/// `Worker::new` applies the same rule. A core caller can still install the
/// channel after construction. The run boundary then applies the rule to that
/// late install before the worker binds it (issue #1431). `shard` on
/// [`crate::dispatch::DispatchHint`] carries the follow-up that lifts the
/// limit.
#[must_use]
pub const fn dispatch_allowed_for_span(shard_assignments: usize, pool_shards: usize) -> bool {
    shard_assignments <= 1 && pool_shards <= 1
}

/// The global channel a worker adopts from a late install (issue #1431).
///
/// A core caller can call `dispatch::install` after `Worker::new`. The
/// constructor saw no channel, so it checked neither the span nor the queue
/// names. The run boundary applies both checks here, to `live`.
///
/// # Errors
///
/// Returns the operator-facing reason when the worker cannot use `live`.
pub(super) fn late_install_binding(
    live: Option<crate::dispatch::InstalledDispatch>,
    span_allowed: bool,
    queues: &[String],
) -> Result<Option<crate::dispatch::InstalledDispatch>, String> {
    let Some(live) = live else {
        return Ok(None);
    };
    if !span_allowed {
        return Err(
            "this worker spans more than one shard, and a single-shard channel \
             cannot route a reference to the right pool (issue #1312)"
                .to_string(),
        );
    }
    for queue in queues {
        crate::dispatch::validate_queue_name(queue)?;
    }
    Ok(Some(live))
}

/// Captures each of `assignments`' own per-shard dispatch channel, for
/// [`Worker::new`] to hold for the rest of the worker's life. Reports in
/// the same pass whether every assigned shard was covered (issue #1429).
///
/// `Worker::run` used to decide this multi-shard span's channels itself, by
/// re-reading `dispatch::installed_for_shard` right before spawning the
/// poll loop. That read ran inside a `tokio::spawn`ed task, scheduled
/// after `Worker::new`'s own coverage validation, not synchronously with
/// it. A second `HarvestRunner::start` for an overlapping shard set could
/// install its own topology in that gap. This worker's poll loop would
/// then hold the *other* runner's channels, for shards it was never
/// validated against. That pairs the other runner's Redis endpoints with
/// this runner's own database pools, for the rest of this worker's life.
/// Calling this here instead, synchronously with construction's own
/// coverage check, closed *that* gap.
///
/// It reopened a narrower one one level up. `HarvestRunner::start` installs
/// this runtime's own topology, then does further fallible work — at
/// least one `.await` — before it ever reaches `Worker::new`. A second,
/// overlapping `start` call can still install its own topology in *that*
/// gap, ahead of this call.
///
/// `expected_generations` closes it. Pass the generations
/// `dispatch::install_shards` returned to that install call. Each shard's
/// capture here is only accepted while its live channel still carries
/// exactly that generation. A later, unrelated install mints a new
/// generation from the shared counter. So a mismatch can only mean a
/// stranger's install landed in the gap. That shard is left out of the
/// map, same as if nothing were installed for it, rather than silently
/// captured from the stranger.
///
/// `expected_generations = None` is the direct-embedder path. There is no
/// separate install call's return value to compare against. So this
/// simply captures whatever is live right now, as it always did before
/// the race above was found.
///
/// Coverage and capture read the same value for each shard, in one pass,
/// via [`crate::dispatch::installed_for_shards`]. So there is no
/// separate window between "checked covered" and "captured" for a
/// racing install to land in either. The capture itself has no such
/// gap between one shard's own read and the next either (issue #1429).
/// Every shard's entry here comes from one `INSTALLED_BY_SHARD` snapshot, not a fresh
/// read per shard that a concurrent [`crate::dispatch::install_shards`]
/// call could interleave with. An empty `assignments` (the
/// unsharded/default span) is never covered here. It has no shard
/// identity to look up, so it needs the
/// single-shard channel (`dispatch::install`), not this path.
#[must_use]
pub(super) fn capture_shard_dispatch(
    assignments: &[crate::types::ShardId],
    expected_generations: Option<&[(crate::types::ShardId, u64)]>,
) -> (
    std::collections::HashMap<crate::types::ShardId, crate::dispatch::InstalledDispatch>,
    bool,
) {
    let map = crate::dispatch::installed_for_shards(assignments, expected_generations);
    let covered = !assignments.is_empty() && map.len() == assignments.len();
    (map, covered)
}

/// Whether a shard's poll loop may claim tasks, given that shard's pending
/// fleet-registration state (issue #804).
///
/// A worker whose atomic register+invalidate pair has not committed is **not a
/// fleet member**, and claiming while unregistered is actively harmful in two
/// compounding ways:
///
/// 1. **It is invisible to peers' capability evidence.** `live_workers_on_queue`
///    reads `harvest_workers`, so a worker with no row is absent from the live
///    fleet. An incapable peer can then see only itself, derive
///    `AllLiveWorkersMissed`, and terminally fail a task *this* worker could
///    have run. The lookup does not read an unverified row as affirmative
///    *false* evidence. That rule cannot make an absent row count as a live
///    claimant, because nothing records that the worker exists.
///
/// 2. **Its claims cannot be durably held.** It has no `harvest_workers` row.
///    So every task it claims matches
///    [`crate::poison_pill::orphaned_running_tasks_query`]: `RUNNING` with a
///    `worker_id` that has no fresh heartbeat. The reclaimer takes it back
///    *and increments `crash_strikes`*. After `poison_pill_threshold` strikes
///    (default 3) the task is quarantined to the dead-letter queue and its
///    workflow failed terminally. So an unregistered worker does not merely
///    fail to help. Each repeated claim of work it cannot hold manufactures
///    the very terminal failures issue #804 exists to prevent.
///
/// Together those refute the argument for letting it keep polling ("it might
/// be capable and rescue the task"). It cannot reliably rescue anything, and
/// each attempt burns a strike toward a terminal quarantine.
///
/// Only the **claim** is gated, never the worker. The heartbeat task keeps
/// running, and it retries the registration. So the gate lifts by itself on
/// the first tick that commits the pair, with no restart and no operator
/// action. A worker that registered cleanly never observes the gate.
#[must_use]
pub const fn may_claim_tasks(registration_pending: bool) -> bool {
    !registration_pending
}
