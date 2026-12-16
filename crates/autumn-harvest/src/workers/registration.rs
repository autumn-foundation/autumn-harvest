//! Worker registration, liveness touches and the status heartbeat writes.

use super::status::WorkerStatus;
use crate::error::{HarvestError, HarvestResult};
use crate::models::NewHarvestWorker;
use crate::schema::harvest_workers;
use diesel::prelude::*;
use diesel_async::{AsyncPgConnection, RunQueryDsl};

/// Static fields that identify a worker process, used for initial registration
/// and heartbeat self-healing.
///
/// **Why does this exist?**
/// Provides all the essential static identity and capability information required
/// to register a worker against the central scheduler database.
#[derive(Debug, Clone)]
pub struct WorkerRegistration {
    /// A unique identifier for this specific worker instance (e.g., UUID or hostname + PID).
    pub worker_id: String,
    /// The list of task queues this worker is polling.
    pub queues: Vec<String>,
    /// Optional assigned shards if using sticky or deterministic routing.
    pub shard_assignments: Vec<i32>,
    /// The maximum number of concurrent tasks this worker will execute.
    pub max_concurrency: i32,
    /// The host name or IP address of the machine running the worker.
    pub host: String,
    /// The version of the `autumn-harvest` crate or worker software.
    pub version: Option<String>,
    /// Immutable build identifier for this worker binary (issue #171).
    ///
    /// Empty string = no build identity. Such a worker cannot claim a task
    /// with a `required_build_id` (issue #1805). Operators should set this to a stable per-build
    /// token (Git SHA, semver, CI job ID, etc.) to enable build-aware routing.
    pub build_id: String,
    /// Optional human-readable deployment name, e.g. `"prod-blue"` (issue #171).
    pub deployment_name: Option<String>,
    /// Capability labels for hardware-aware and regional routing (issue #382).
    pub labels: std::collections::HashMap<String, String>,
    /// Advertised worker-session capacity (issue #606). `0` (the default)
    /// means sessions are disabled on this worker -- zero behavior change
    /// for existing deployments.
    pub max_concurrent_sessions: i32,
}

/// Register a worker in the fleet table on startup.
///
/// Uses `INSERT ... ON CONFLICT DO UPDATE` so a crashed-and-restarted worker
/// with the same `worker_id` overwrites the stale row.
///
/// # Errors
///
/// Returns [`HarvestError`] on serialization or database failure.
#[allow(clippy::too_many_arguments)]
pub async fn register_worker<S: std::hash::BuildHasher + Send + Sync>(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    queues: &[String],
    shard_assignments: &[i32],
    max_concurrency: i32,
    host: &str,
    version: Option<&str>,
    build_id: &str,
    deployment_name: Option<&str>,
    labels: &std::collections::HashMap<String, String, S>,
    max_concurrent_sessions: i32,
    registered_codec_key_ids: &[String],
) -> HarvestResult<()> {
    use diesel::pg::upsert::excluded;

    let queues_json = serde_json::to_value(queues).map_err(HarvestError::Serialization)?;
    let shards_json =
        serde_json::to_value(shard_assignments).map_err(HarvestError::Serialization)?;
    let labels_json = serde_json::to_value(labels).map_err(HarvestError::Serialization)?;
    // Issue #1244: every registration advertises this binary's highest
    // readable codec envelope version, and its registered codec key ids.
    // `codec_rotation::activate_codec_key` can then refuse while any live
    // worker cannot read a keyed envelope, or lacks the target key.
    let labels_json =
        crate::payload_codec::advertise_codec_capability(&labels_json, registered_codec_key_ids);
    // Issue #2252: the enable step of owner mode reads this label.
    let labels_json = crate::decision_owner::advertise_owner_capability(&labels_json);

    let row = NewHarvestWorker {
        worker_id,
        queues: queues_json,
        shard_assignments: shards_json,
        max_concurrency,
        host,
        version,
        build_id,
        deployment_name,
        labels: labels_json,
        max_concurrent_sessions,
    };

    diesel::insert_into(harvest_workers::table)
        .values(&row)
        .on_conflict(harvest_workers::worker_id)
        .do_update()
        .set((
            harvest_workers::started_at.eq(excluded(harvest_workers::started_at)),
            // The shard database's own clock, never this host's `Timestamp::now()`
            // -- see the matching rationale on `heartbeat_worker` below.
            harvest_workers::last_heartbeat_at.eq(diesel::dsl::now),
            harvest_workers::queues.eq(excluded(harvest_workers::queues)),
            harvest_workers::shard_assignments.eq(excluded(harvest_workers::shard_assignments)),
            harvest_workers::max_concurrency.eq(excluded(harvest_workers::max_concurrency)),
            harvest_workers::in_flight_count.eq(0_i32),
            harvest_workers::host.eq(excluded(harvest_workers::host)),
            harvest_workers::version.eq(excluded(harvest_workers::version)),
            harvest_workers::build_id.eq(excluded(harvest_workers::build_id)),
            harvest_workers::deployment_name.eq(excluded(harvest_workers::deployment_name)),
            harvest_workers::labels.eq(excluded(harvest_workers::labels)),
            harvest_workers::status.eq(WorkerStatus::Active.as_str()),
            // Clear any stale drain deadline so a re-registering worker does not
            // inherit the deadline left behind by a prior Draining/Stopped cycle.
            harvest_workers::drain_deadline_at.eq(Option::<crate::time::sql::SqlTimestamp>::None),
            harvest_workers::max_concurrent_sessions
                .eq(excluded(harvest_workers::max_concurrent_sessions)),
            // A re-registering worker starts with zero in-use sessions -- any
            // sessions it previously hosted are reconciled by the
            // broken-session scanner against its new (post-restart) identity.
            harvest_workers::in_use_sessions.eq(0_i32),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

    Ok(())
}

/// Register a worker **and** clear the stale capability-miss evidence its id
/// may still carry, atomically (issue #804).
///
/// The two writes must land together or not at all, for two independent
/// reasons.
///
/// **A published-but-uncleaned worker is affirmative fleet evidence against
/// itself.** `register_worker` upserts on `worker_id`. A pod can restart under
/// the same configured id onto a build that *does* register the missing
/// handler. It then republishes itself as live. Capability-miss evidence
/// stores bare ids. Until the invalidation lands, every task that id missed on
/// its previous build still names it. Another claimant that reads the registry
/// then sees the whole live fleet as already covered. It derives
/// [`crate::worker::FleetCapabilityEvidence::AllLiveWorkersMissed`] and
/// terminally fails a run at exactly the moment the fix arrived. So a
/// registration committed while the invalidation fails is strictly worse than
/// no registration. "Log and continue" leaves precisely that state. Rolling
/// back keeps the worker unpublished until the pair succeeds. The heartbeat's
/// missing-row self-heal retries it within one interval.
///
/// **Atomicity is also what makes a claimant's reads coherent.** A decision
/// brackets its fleet read between two miss-state reads and requires them to
/// agree (see `worker::miss_evidence_confidence`). That check is only sound if
/// registration and invalidation are a single commit. Split them, and a
/// claimant can see the peer in the fleet with its evidence not yet cleared.
/// That reads as covered, agrees across both miss reads, and escalates.
///
/// The same transaction drops the worker's task-stats row (issue #1815). A
/// restarted process starts with an empty outcome window. Without the
/// delete, the previous process's row stays fresh until the first heartbeat.
/// Its failures then reach peers and `GET /admin/status` under a live worker.
///
/// Returns the number of task rows whose evidence was cleared.
///
/// # Errors
///
/// Returns [`HarvestError`] on serialization or database failure. Any write
/// failing rolls back all of them.
pub async fn register_worker_and_clear_stale_miss_evidence(
    conn: &mut AsyncPgConnection,
    registration: &WorkerRegistration,
    registered_codec_key_ids: &[String],
) -> HarvestResult<usize> {
    use diesel_async::AsyncConnection;

    Box::pin(conn.transaction(async |tx| {
        register_worker(
            tx,
            &registration.worker_id,
            &registration.queues,
            &registration.shard_assignments,
            registration.max_concurrency,
            &registration.host,
            registration.version.as_deref(),
            &registration.build_id,
            registration.deployment_name.as_deref(),
            &registration.labels,
            registration.max_concurrent_sessions,
            registered_codec_key_ids,
        )
        .await?;
        delete_worker_task_stats(tx, &registration.worker_id).await?;
        crate::queue::invalidate_capability_miss_evidence_for_worker(
            tx,
            &registration.worker_id,
            &registration.queues,
        )
        .await
    }))
    .await
}

/// Delete the task-stats row of `worker_id` (issue #1815).
async fn delete_worker_task_stats(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
) -> HarvestResult<usize> {
    diesel::sql_query("DELETE FROM harvest_worker_task_stats WHERE worker_id = $1")
        .bind::<diesel::sql_types::Text, _>(worker_id)
        .execute(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Refresh `last_heartbeat_at` for a drained worker and clear its queues
/// (issue #1813).
///
/// A drained worker calls this while a handler that ignored the cancel still
/// runs. Orphan reclaim then keeps the claim with that handler. The stamp uses
/// the database clock, as [`heartbeat_worker`] does.
///
/// The worker no longer polls, so the row advertises no queue. Otherwise
/// [`live_workers_on_queue_query`](crate::workers::live_workers_on_queue_query) would count it as a
/// capable peer, and a capability miss would keep releasing a task instead of escalating it.
///
/// The queues are cleared only while the row is not `Active`. A replacement
/// worker with the same id registers as `Active` with its own queues, and
/// this write must not remove them.
///
/// # Errors
///
/// Returns [`HarvestError`] on database failure.
pub async fn touch_worker_liveness(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
) -> HarvestResult<usize> {
    diesel::update(harvest_workers::table.find(worker_id))
        .set((
            harvest_workers::last_heartbeat_at.eq(diesel::dsl::now),
            harvest_workers::queues.eq(diesel::dsl::sql::<diesel::sql_types::Jsonb>(
                "CASE WHEN status = 'Active' THEN queues ELSE '[]'::jsonb END",
            )),
        ))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Restore the row of a worker that has stopped but still runs a drained
/// handler (issue #1813).
///
/// Orphan reclaim treats a worker with no row as dead. A shutdown heartbeat
/// does not re-register a missing row, so the lease keeper calls this
/// instead. The row has status `Stopped` and lists no queue and no shard, so
/// it never claims coverage. A row that exists already only gets a fresh
/// `last_heartbeat_at`.
///
/// # Errors
///
/// Returns [`HarvestError`] on database failure.
pub async fn restore_stopped_worker_row(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    host: &str,
) -> HarvestResult<()> {
    let row = NewHarvestWorker {
        worker_id,
        queues: serde_json::json!([]),
        shard_assignments: serde_json::json!([]),
        max_concurrency: 0,
        host,
        version: Some(env!("CARGO_PKG_VERSION")),
        build_id: "",
        deployment_name: None,
        labels: serde_json::json!({}),
        max_concurrent_sessions: 0,
    };
    diesel::insert_into(harvest_workers::table)
        .values((
            &row,
            harvest_workers::status.eq(WorkerStatus::Stopped.as_str()),
        ))
        .on_conflict(harvest_workers::worker_id)
        .do_update()
        .set(harvest_workers::last_heartbeat_at.eq(diesel::dsl::now))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(())
}

/// Upsert `last_heartbeat_at` and `in_flight_count` for a worker.
///
/// Returns the number of rows updated (1 if the worker row exists, 0 if it is
/// missing). Callers that receive 0 should re-register the worker to self-heal
/// after a failed startup registration.
///
/// # Errors
///
/// Returns [`HarvestError`] on database failure.
pub async fn heartbeat_worker(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    in_flight_count: i32,
    labels: &serde_json::Value,
    in_use_sessions: i32,
    registered_codec_key_ids: &[String],
) -> HarvestResult<usize> {
    heartbeat_worker_status(
        conn,
        worker_id,
        in_flight_count,
        labels,
        in_use_sessions,
        registered_codec_key_ids,
    )
    .await
    .map(|status| usize::from(status.is_some()))
}

/// [`heartbeat_worker`], returning the status of the row it wrote.
///
/// Returns `None` when the worker row is missing. The status comes back in
/// the same round trip as the write (issue #1879). A separate status read
/// made each tick slower, and a slow tick makes a live worker look dead.
///
/// # Errors
///
/// Returns [`HarvestError`] on database failure.
pub async fn heartbeat_worker_status(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    in_flight_count: i32,
    labels: &serde_json::Value,
    in_use_sessions: i32,
    registered_codec_key_ids: &[String],
) -> HarvestResult<Option<String>> {
    let labels = crate::payload_codec::advertise_codec_capability(labels, registered_codec_key_ids);
    let labels = crate::decision_owner::advertise_owner_capability(&labels);
    diesel::update(harvest_workers::table.find(worker_id))
        .set((
            // The shard database's own clock, never this host's
            // `Timestamp::now()`. `codec_rotation::blocking_workers` computes
            // liveness as `NOW() - last_heartbeat_at`, entirely on the
            // database side.
            //
            // A `last_heartbeat_at` stamped by a skewed worker host would
            // compare unevenly against that `NOW()`. A continuously live
            // worker could misclassify as stale and be silently excluded
            // from the codec-capability gate.
            harvest_workers::last_heartbeat_at.eq(diesel::dsl::now),
            harvest_workers::in_flight_count.eq(in_flight_count),
            harvest_workers::labels.eq(&labels),
            harvest_workers::in_use_sessions.eq(in_use_sessions),
        ))
        .returning(harvest_workers::status)
        .get_result::<String>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)
}
