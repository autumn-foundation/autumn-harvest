//! One timeout enforcement pass over a shard.

use super::activity_timeout::enforce_activity_timeout;
use super::awaits_outbox::enforce_external_awaits_outbox;
use super::cancels_outbox::enforce_external_cancels_outbox;
use super::execution_timeout::enforce_workflow_execution_timeouts;
use super::external_task::enforce_external_task_timeouts;
use super::history_ceiling::enforce_workflow_history_ceiling_with_codecs;
use super::locks::TaskScan;
use super::locks::timeout_error;
use super::scan::find_timed_out_tasks;
use super::scan::find_timed_out_tasks_batch;
use super::signals_outbox::enforce_external_signals_outbox;
use super::sla::enforce_workflow_sla_breaches;
use super::workflow_timeout::enforce_workflow_timeout;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::queue;
use crate::telemetry::MetricsRecorder;
use crate::types::ExecutionId;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use std::time::Duration;

/// Sweep every timeout-related enforcement pass in one connection.
///
/// `session_worker_stale_secs` bounds the worker-session broken-session scan
/// (issue #606): a session's host is considered dead once its
/// `harvest_workers` heartbeat is older than this many seconds. Mirrors the
/// poison-pill reclaimer's `worker_stale_secs` convention (`2 ×
/// worker_heartbeat_interval`, computed once by the caller).
///
/// `payload_codecs` / `codec_rotation_batch_size` drive the lazy payload-codec
/// re-encryption sweep (issue #948). The sweep is a no-op, with not one
/// statement issued, unless the registry holds a keyed codec. So it costs
/// nothing on a deployment that has not adopted key rotation. A batch size of
/// `0` disables it outright.
///
/// # Errors
///
/// Returns the first database or persistence error encountered.
#[allow(clippy::too_many_arguments)]
pub async fn enforce_timeouts_once(
    conn: &mut AsyncPgConnection,
    metrics: &(dyn MetricsRecorder + Send + Sync),
    unknown_target_grace_window: Duration,
    sharded_pool: &Option<crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
    circuit_breakers: Option<&crate::circuit_breaker::CircuitBreakerRegistry>,
    max_workflow_history_events: Option<u64>,
    session_worker_stale_secs: i64,
    payload_codecs: &crate::payload_codec::PayloadCodecs,
    codec_rotation_batch_size: i64,
) -> HarvestResult<usize> {
    // Issue #1815: `conn` names no shard, so the scan carries each assigned
    // shard, as the background checker on the single pool does.
    enforce_timeouts_once_on_conn_shard(
        conn,
        None,
        &scan_metric_shards(None, None, shard_assignments),
        TaskScan::All,
        metrics,
        unknown_target_grace_window,
        sharded_pool,
        shard_assignments,
        circuit_breakers,
        max_workflow_history_events,
        session_worker_stale_secs,
        payload_codecs,
        codec_rotation_batch_size,
    )
    .await
}

/// [`enforce_timeouts_once`] for a caller that knows `conn`'s shard.
///
/// `conn_shard` must name the shard whose own pool `conn` came from. The
/// per-shard scanners in this pass then reuse `conn` for that shard instead
/// of checking out a second connection. See
/// [`crate::shard::connect_or_reuse`].
///
/// `metric_shards` are the `shard` labels of the pass's `scan` sample (issue
/// #1815). They stay separate from `conn_shard`, because a checker without a
/// pool shard still labels its samples with its assigned shards. See
/// [`scan_metric_shards`].
// `&Option` because the body forwards `sharded_pool` to many public
// scanners that take `&Option<ShardedDbPool>`.
#[allow(clippy::too_many_arguments, clippy::ref_option)]
pub async fn enforce_timeouts_once_on_conn_shard(
    conn: &mut AsyncPgConnection,
    conn_shard: Option<crate::types::ShardId>,
    metric_shards: &[u16],
    task_scan: TaskScan<'_>,
    metrics: &(dyn MetricsRecorder + Send + Sync),
    unknown_target_grace_window: Duration,
    sharded_pool: &Option<crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
    circuit_breakers: Option<&crate::circuit_breaker::CircuitBreakerRegistry>,
    max_workflow_history_events: Option<u64>,
    session_worker_stale_secs: i64,
    payload_codecs: &crate::payload_codec::PayloadCodecs,
    codec_rotation_batch_size: i64,
) -> HarvestResult<usize> {
    // Issue #1815: one pass is one `scan` op, whether it succeeds or fails.
    let started = std::time::Instant::now();
    let result = Box::pin(enforce_timeouts_pass(
        conn,
        conn_shard,
        task_scan,
        metrics,
        unknown_target_grace_window,
        sharded_pool,
        shard_assignments,
        circuit_breakers,
        max_workflow_history_events,
        session_worker_stale_secs,
        payload_codecs,
        codec_rotation_batch_size,
    ))
    .await;
    let elapsed = started.elapsed().as_secs_f64();
    for label in metric_shards {
        metrics.record_db_query_duration(crate::telemetry::DbOp::Scan, *label, elapsed);
    }
    result
}

/// The `shard` labels of a timeout checker's pool waits and scans (issue
/// #1815).
///
/// A checker on a shard pool uses that shard. A checker on the single pool
/// scans the database that serves every assigned shard. It then uses each
/// assigned shard, as the claim path and the pool gauges do. A worker with
/// no assignment uses shard 0.
pub(super) fn scan_metric_shards(
    pool_shard: Option<crate::types::ShardId>,
    shard: Option<crate::types::ShardId>,
    assignments: &[crate::types::ShardId],
) -> Vec<u16> {
    pool_shard.or(shard).map_or_else(
        || crate::worker::single_pool_shard_labels(assignments),
        |shard| vec![crate::worker::shard_metric_label(shard)],
    )
}

/// The body of one [`enforce_timeouts_once_on_conn_shard`] pass.
///
/// It enforces all currently expired task timeouts against the database state.
/// This mutates queue rows and workflow history so timed-out tasks are not
/// retried indefinitely in the logs while the rest of the runtime remains
/// oblivious.
#[allow(clippy::too_many_arguments, clippy::too_many_lines, clippy::ref_option)]
async fn enforce_timeouts_pass(
    conn: &mut AsyncPgConnection,
    conn_shard: Option<crate::types::ShardId>,
    task_scan: TaskScan<'_>,
    metrics: &(dyn MetricsRecorder + Send + Sync),
    unknown_target_grace_window: Duration,
    sharded_pool: &Option<crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
    circuit_breakers: Option<&crate::circuit_breaker::CircuitBreakerRegistry>,
    max_workflow_history_events: Option<u64>,
    session_worker_stale_secs: i64,
    payload_codecs: &crate::payload_codec::PayloadCodecs,
    codec_rotation_batch_size: i64,
) -> HarvestResult<usize> {
    // Off-box audit-record export (issue #953) used to run here, sharing
    // this loop's connection and cadence. Issue #1269 moved it to its own
    // task, `crate::audit_export::spawn_audit_export_checker_for_shard`. A
    // slow sink no longer delays timeout enforcement, SLA checks, session
    // cleanup, or codec rotation. A `max_size(1)` shard pool no longer
    // needs a second connection while this loop still holds the first.
    let mut count = 0usize;
    // Refresh this process's active codec key from the durable, fleet-wide
    // `harvest_codec_key_state` table (issue #1244). Placed here, before the
    // first `?`-propagating resident, deliberately.
    //
    // Every resident below this point can end the tick early with `?`.
    // `codec_rotation::FleetWriteFence`'s retirement gate treats elapsed
    // wall-clock time as proof that every live process has refreshed within
    // one scanner-tick interval. A refresh reachable only after fallible
    // residents would break that proof. A process stuck failing earlier in
    // the tick would never refresh, yet retirement would still count its
    // staleness window as satisfied.
    //
    // Shard-local, on this connection, and never allowed to break the rest
    // of the tick. Same posture as the re-encryption sweep below.
    match crate::codec_rotation::refresh_active_codec_key(conn, payload_codecs).await {
        Ok(_flipped) => {}
        Err(e) => tracing::warn!(
            error = %e,
            "codec key state refresh failed; continuing with the remaining timeout-pass \
             residents"
        ),
    }

    let (timed_out, mut retry_cursor) = match task_scan {
        TaskScan::All => (find_timed_out_tasks(conn).await?, None),
        TaskScan::Batch { cursor, limit } => (
            find_timed_out_tasks_batch(conn, cursor, limit).await?,
            Some(cursor),
        ),
    };
    count += timed_out.len();
    // Issue #1795: in a batched pass, a row that fails is tried again on the
    // next pass, and the rest of the pass goes on. The pass still reports the
    // first error, so a leader that keeps failing gives up its lease.
    let mut first_error = None;

    for (task, reason) in timed_out {
        let result = match (task.task_type.as_str(), task.workflow_exec_id) {
            ("activity", Some(exec_uuid)) => {
                enforce_activity_timeout(
                    conn,
                    &task,
                    ExecutionId::from_uuid(exec_uuid),
                    &reason,
                    circuit_breakers,
                    metrics,
                    payload_codecs,
                )
                .await
            }
            ("workflow", Some(exec_uuid)) => {
                enforce_workflow_timeout(
                    conn,
                    &task,
                    ExecutionId::from_uuid(exec_uuid),
                    &reason,
                    metrics,
                    payload_codecs,
                )
                .await
            }
            _ => queue::fail_task(conn, task.id, &timeout_error(&task.task_type, &reason)).await,
        };

        if let Err(error) = result {
            tracing::error!(
                task_id = %task.id,
                queue = %task.queue_name,
                reason = %reason,
                error = %error,
                "failed to enforce timed-out task"
            );
            match retry_cursor.as_deref_mut() {
                Some(cursor) => {
                    cursor.retry(&reason, task.id);
                    first_error.get_or_insert(error);
                }
                None => return Err(error),
            }
        }
    }

    count += enforce_external_task_timeouts(conn).await?;
    // Run the soft-SLA scan *before* the hard execution-timeout pass. A run can
    // cross both its SLA and hard deadline within one tick. The breach must be
    // recorded while the row is still RUNNING. The hard-timeout pass then moves
    // it to TIMED_OUT, and the SLA scan would otherwise skip it.
    count += enforce_workflow_sla_breaches(conn, metrics).await?;
    count += enforce_workflow_execution_timeouts(conn, metrics).await?;
    count += enforce_external_signals_outbox(
        conn,
        metrics,
        unknown_target_grace_window,
        sharded_pool,
        shard_assignments,
        payload_codecs,
    )
    .await?;
    count += enforce_external_cancels_outbox(
        conn,
        metrics,
        unknown_target_grace_window,
        sharded_pool,
        shard_assignments,
        payload_codecs,
    )
    .await?;
    count += enforce_external_awaits_outbox(
        conn,
        unknown_target_grace_window,
        sharded_pool,
        shard_assignments,
        payload_codecs,
    )
    .await?;
    count += crate::completion_trigger::enforce_completion_triggers_outbox_with_codecs(
        conn,
        metrics,
        sharded_pool,
        shard_assignments,
        payload_codecs,
    )
    .await?;
    // Cross-shard child workflows (issue #956). Runs on this shard's own
    // `harvest_cross_shard_children` rows. It creates opt-in
    // cross-shard children on their target shard. It delivers their terminals
    // back to the parent parked here and relays parent-side cancels. It applies
    // the `ParentClosePolicy` cascade across the shard boundary. A no-op (one
    // indexed, empty-relation scan) in every deployment that never opts in.
    //
    // Placed after the #492 outbox scanners on purpose. Those deliver signals
    // and cancels that a workflow is parked on. A parent woken by this scanner
    // re-enters its decision cycle on the next claim either way. So the order
    // costs nothing, and the cheap always-empty scan stays last among the
    // delivery family.
    count += crate::cross_shard_child::enforce_cross_shard_children(
        conn,
        sharded_pool,
        payload_codecs,
        metrics,
    )
    .await?;
    count += crate::debounce::fire_due_debounced_starts_on_conn_shard(
        conn,
        conn_shard,
        sharded_pool.as_ref(),
        shard_assignments,
        metrics,
        payload_codecs,
    )
    .await?;
    count += crate::throttle::fire_due_throttled_starts_on_conn_shard(
        conn,
        conn_shard,
        sharded_pool.as_ref(),
        shard_assignments,
        metrics,
        payload_codecs,
    )
    .await?;
    count += crate::event_batch::fire_due_event_batches_on_conn_shard(
        conn,
        conn_shard,
        sharded_pool.as_ref(),
        shard_assignments,
        metrics,
        payload_codecs,
    )
    .await?;
    count += crate::completion_callback::fire_due_completion_deliveries_on_conn_shard(
        conn,
        conn_shard,
        sharded_pool.as_ref(),
        shard_assignments,
        payload_codecs,
    )
    .await?;
    if let Some(ceiling) = max_workflow_history_events {
        count +=
            enforce_workflow_history_ceiling_with_codecs(conn, ceiling, metrics, payload_codecs)
                .await?;
    }
    count +=
        crate::sessions::enforce_broken_sessions(conn, session_worker_stale_secs, payload_codecs)
            .await?;
    // Sweep expired request-scoped start-idempotency claims (issue #808). Best
    // effort table growth control; the reserve upsert overwrites an expired row
    // in place regardless, so correctness does not depend on this running.
    count += crate::start_idempotency::sweep_expired_start_idempotency_on_conn_shard(
        conn,
        conn_shard,
        sharded_pool.as_ref(),
        shard_assignments,
    )
    .await?;
    // Fold the delta rows of the DLQ depth counter on this shard. A writer
    // never folds, because a fold scans the whole counter. A failure is
    // logged and skipped: it leaves more rows to read, and the count stays
    // exact. It is not counted, because `count` is the timeout total.
    if let Err(error) = crate::dlq::fold_dead_letter_counts(conn).await {
        tracing::warn!(error = %error, "dlq depth fold failed; continuing the timeout pass");
    }
    // Lazy payload-codec re-encryption (issue #948): convert a bounded batch of
    // stored rows per shard from a retired key id onto the active one.
    //
    // ⚠️ This is the ONLY resident of this pass that mutates
    // `harvest_events.event_data` in place — sanctioned exception #3, see
    // `crate::codec_rotation` and CLAUDE.md. Only the ciphertext bytes inside
    // payload fields change; decoded plaintext, event `type`, ids, ordering and
    // timestamps are untouched, so replay is unaffected by construction.
    //
    // Returns without issuing a statement unless a keyed codec is registered,
    // so a deployment that has never rotated pays nothing for it.
    // Shard-local by design: it sweeps the shard of THIS connection through
    // THIS connection. A second connection from the same shard pool would park
    // forever on a single-connection pool. Deadpool is configured with no
    // acquisition timeout. That would wedge every later resident of this tick,
    // and rotation itself.
    //
    // Isolated from the rest of the pass on purpose: a rotation failure is
    // logged and skipped, never propagated. Rotation is new and optional. The
    // durable-mutex lease reclamation below is neither. A workflow that waits
    // on a lease this pass would have freed stays stuck while the sweep keeps
    // failing. Missing grants on `harvest_codec_rotation_cursor` or on
    // `UPDATE harvest_events` are a persistent, deployment-shaped failure. It
    // repeats identically every tick. So a propagated error would not be a
    // transient blip. It would take mutex reclamation down on that shard
    // indefinitely. A new feature must not be able to break an old one by
    // failing.
    match crate::codec_rotation::sweep_codec_reencryption(
        conn,
        shard_assignments,
        payload_codecs,
        codec_rotation_batch_size,
        metrics,
    )
    .await
    {
        // Deliberately NOT folded into `count`. That value is the
        // timeout-enforcement total: the caller logs `warn!("enforced timed-out
        // tasks")` whenever it is non-zero, and embedders read it as "this many
        // tasks timed out". Adding rotation rewrites to it makes every
        // productive sweep tick claim a timeout that never happened. Rotation
        // reports itself through `harvest.codec.reencrypted` instead.
        Ok(_swept) => {}
        Err(e) => tracing::warn!(
            error = %e,
            "codec re-encryption sweep failed; continuing with the remaining \
             timeout-pass residents"
        ),
    }
    // Reclaim expired durable-mutex leases (crash recovery, issue #691) and wake
    // each freed key's new head of line. Shard-local: it runs against this
    // connection's own database (like `enforce_broken_sessions`), and is a no-op
    // when the mutex tables are absent (guarded internally).
    //
    // MUST run inside an explicit transaction. The reclaim takes a per-key
    // `pg_advisory_xact_lock` before it re-checks the lease and fences the
    // delete/wake. The mutex-vs-acquire race guard needs that advisory lock
    // HELD across the whole per-key section. `enforce_timeouts_once` runs in
    // autocommit; its body is not wrapped in a `conn.transaction`. A direct
    // call would drop each `pg_advisory_xact_lock` as soon as its statement
    // returns, and defeat the guard. The `conn.transaction(...)` wrapper keeps
    // every advisory-xact lock alive until the transaction commits.
    count += conn
        .transaction::<usize, HarvestError, _>(async |conn| {
            crate::mutex::reclaim_expired_leases_and_wake(conn).await
        })
        .await?;
    first_error.map_or(Ok(count), Err)
}
