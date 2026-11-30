//! Gauge samplers for queue depth, concurrency, rate limits, history size and active workflows.

use super::config::{DbPool, WorkerRuntimeConfig};
use super::samplers::{
    spawn_concurrency_sampler, spawn_dlq_depth_sampler, spawn_queue_depth_sampler,
    spawn_rate_limit_sampler,
};
#[cfg(feature = "db")]
use super::samplers::{spawn_queue_pause_sampler, spawn_stranded_work_sampler};
use crate::queue;
use diesel_async::RunQueryDsl;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// One shard that a gauge sampler reads.
#[derive(Clone)]
pub(super) struct GaugeShard {
    /// The shard of the lease row and of the shared sample.
    pub(super) shard: crate::types::ShardId,
    /// The shard of the DR write fence. `None` names the worker database.
    pub(super) fence: Option<crate::types::ShardId>,
    /// The pool of this shard.
    pub(super) pool: DbPool,
}

/// The per-shard read of the queue-depth sampler.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct QueueDepthRead {
    /// Bounded pending depth per queue.
    pub(super) depths: Vec<(String, i64)>,
    /// Oldest claimable pending age per queue, in seconds.
    pub(super) ages: Vec<(String, f64)>,
}

/// The fields of one concurrency group that the concurrency sampler uses.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct ConcurrencyRead {
    pub(super) key: String,
    pub(super) task_type: String,
    pub(super) max_concurrent: i32,
    pub(super) in_flight: i64,
    pub(super) pending: i64,
}

impl From<queue::ConcurrencyKeyStats> for ConcurrencyRead {
    fn from(stat: queue::ConcurrencyKeyStats) -> Self {
        Self {
            key: stat.key,
            task_type: stat.task_type,
            max_concurrent: stat.max_concurrent,
            in_flight: stat.in_flight,
            pending: stat.pending,
        }
    }
}

/// One rate-limit bucket that the rate-limit sampler uses.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct RateLimitRead {
    pub(super) key: String,
    pub(super) refill_rate: f64,
    pub(super) estimated_tokens: f64,
}

impl From<queue::RateLimitBucketSample> for RateLimitRead {
    fn from(bucket: queue::RateLimitBucketSample) -> Self {
        Self {
            key: bucket.key,
            refill_rate: bucket.refill_rate,
            estimated_tokens: bucket.estimated_tokens,
        }
    }
}

/// `items`, sorted and without duplicates, for a lease key.
///
/// A set of queues or activities has no order. One set must give one key.
pub(super) fn sorted_set(items: &[String]) -> Vec<&str> {
    let mut sorted: Vec<&str> = items.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    sorted.dedup();
    sorted
}

/// One election slot per shard for `sampler`, keyed by its `inputs`.
pub(super) fn gauge_slots(
    election: &crate::gauge_election::GaugeElection,
    sampler: crate::gauge_election::GaugeSampler,
    inputs: &serde_json::Value,
    shards: &[GaugeShard],
) -> Vec<crate::gauge_election::GaugeSlot> {
    let key = crate::gauge_election::gauge_lease_key(sampler, inputs);
    shards
        .iter()
        .map(|shard| {
            crate::gauge_election::GaugeSlot::new(
                election,
                sampler,
                key.clone(),
                shard.shard,
                shard.fence,
            )
        })
        .collect()
}

/// Expire each lease that a stopping sampler led.
///
/// A standby then leads on its next tick, not after the TTL. Best effort,
/// and bounded like the timeout checker release. A failure leaves the lease
/// to expire. The shards release together, each within its own bound. So a
/// slow shard cannot use up the time of the others.
pub(super) async fn release_gauge_slots(
    slots: &mut [crate::gauge_election::GaugeSlot],
    shards: &[GaugeShard],
) {
    let releases = slots
        .iter_mut()
        .zip(shards)
        .filter(|(slot, _)| slot.has_led())
        .map(|(slot, shard)| async move {
            let release = async {
                let mut conn = shard.pool.get().await.map_err(|e| e.to_string())?;
                slot.release(&mut conn).await.map_err(|e| e.to_string())
            };
            let outcome =
                tokio::time::timeout(crate::scanner_lease::LEASE_RELEASE_BOUND, release).await;
            let error = match outcome {
                Ok(Ok(())) => return,
                Ok(Err(error)) => error,
                Err(_elapsed) => "timed out".to_string(),
            };
            tracing::debug!(
                sampler = slot.sampler().as_str(),
                shard = slot.shard().as_i32(),
                error = %error,
                "gauge sampler lease release failed"
            );
        });
    futures::future::join_all(releases).await;
}

/// What the database gauge samplers read (issue #2668).
pub(super) struct GaugeSamplerInputs {
    /// One pool for each shard. The fleet-wide gauges sum over them.
    pub(super) pools: Vec<GaugeShard>,
    /// The shard and pool of each DLQ sampler.
    pub(super) dlq_pools: Vec<GaugeShard>,
    /// The pools of the stranded-work sampler. `None` without a sharded pool.
    pub(super) stranded: Option<crate::shard::ShardedDbPool>,
    /// The queues that this worker polls.
    pub(super) queues: Vec<String>,
    /// The activities with a circuit breaker. They skip the rate-limit gate.
    pub(super) circuit_breaker_activities: Vec<String>,
    /// The required capabilities of each activity that declares them.
    pub(super) activity_requirements: std::collections::HashMap<String, serde_json::Value>,
    /// The soft `continue_as_new` threshold of the history-oversized gauge.
    pub(super) soft_threshold: u64,
    /// How recent a heartbeat must be for a worker to cover a shard.
    pub(super) stranded_freshness: Duration,
    /// How workers share the reads. One elected worker reads each shard.
    pub(super) election: crate::gauge_election::GaugeElection,
}

/// The tasks that [`spawn_gauge_samplers`] starts.
pub(super) struct GaugeSamplerHandles {
    pub(super) queue_depth: tokio::task::JoinHandle<()>,
    pub(super) concurrency: tokio::task::JoinHandle<()>,
    pub(super) rate_limit: tokio::task::JoinHandle<()>,
    pub(super) dlq_depth: Vec<tokio::task::JoinHandle<()>>,
    pub(super) queue_pause: tokio::task::JoinHandle<()>,
    pub(super) history_oversized: tokio::task::JoinHandle<()>,
    pub(super) workflow_active: tokio::task::JoinHandle<()>,
    pub(super) stranded_work: Option<tokio::task::JoinHandle<()>>,
}

#[cfg(test)]
impl GaugeSamplerHandles {
    /// Every handle, for a test that joins them all.
    pub(super) fn into_vec(self) -> Vec<tokio::task::JoinHandle<()>> {
        let mut handles = vec![
            self.queue_depth,
            self.concurrency,
            self.rate_limit,
            self.queue_pause,
            self.history_oversized,
            self.workflow_active,
        ];
        handles.extend(self.dlq_depth);
        handles.extend(self.stranded_work);
        handles
    }
}

/// Spawn every sampler that reads the database for a gauge, on
/// `gauge_sample_interval` (issue #2668).
///
/// Each one reads the database on every worker. The fleet-wide samplers read
/// every shard. At `poll_interval`, these samplers use most of the buffers of
/// a large deployment. Prometheus scrapes a gauge each 15 to 60 s, so a slower
/// sample loses no reading.
///
/// The schedule-overdue sampler keeps its adaptive cadence, so it detects a
/// late schedule within its grace. The replication sampler keeps its own
/// knob. Samplers that read no table keep `poll_interval`.
///
/// The stranded-work sampler starts only with a sharded pool and a metrics
/// recorder. Each other sampler returns at once when no recorder is set. The
/// concurrency sampler also stays on for a DEBUG subscriber.
///
/// With election on, one worker reads each shard for each sampler. The
/// others use its read. Every worker still emits each gauge. See
/// [`crate::gauge_election`].
pub(super) fn spawn_gauge_samplers(
    config: &WorkerRuntimeConfig,
    inputs: GaugeSamplerInputs,
    cancel: &CancellationToken,
    telemetry: &Arc<crate::telemetry::TelemetryConfig>,
) -> GaugeSamplerHandles {
    let interval = config.gauge_sample_interval;
    let GaugeSamplerInputs {
        pools,
        dlq_pools,
        stranded,
        queues,
        circuit_breaker_activities,
        activity_requirements,
        soft_threshold,
        stranded_freshness,
        election,
    } = inputs;
    let stranded_work = stranded
        .filter(|_| telemetry.metrics.is_enabled())
        .map(|sharded| {
            spawn_stranded_work_sampler(
                sharded,
                stranded_freshness,
                cancel.clone(),
                telemetry.clone(),
                interval,
                circuit_breaker_activities.clone(),
                activity_requirements,
                election.clone(),
            )
        });
    GaugeSamplerHandles {
        queue_depth: spawn_queue_depth_sampler(
            pools.clone(),
            cancel.clone(),
            telemetry.clone(),
            queues.clone(),
            interval,
            circuit_breaker_activities,
            election.clone(),
        ),
        concurrency: spawn_concurrency_sampler(
            pools.clone(),
            cancel.clone(),
            telemetry.clone(),
            queues,
            interval,
            election.clone(),
        ),
        rate_limit: spawn_rate_limit_sampler(
            pools.clone(),
            cancel.clone(),
            telemetry.clone(),
            interval,
            election.clone(),
        ),
        dlq_depth: dlq_pools
            .into_iter()
            .map(|shard| {
                spawn_dlq_depth_sampler(
                    shard,
                    cancel.clone(),
                    telemetry.clone(),
                    interval,
                    election.clone(),
                )
            })
            .collect(),
        queue_pause: spawn_queue_pause_sampler(
            pools.clone(),
            cancel.clone(),
            telemetry.clone(),
            interval,
            election.clone(),
        ),
        history_oversized: spawn_history_oversized_sampler(
            pools.clone(),
            cancel.clone(),
            telemetry.clone(),
            soft_threshold,
            interval,
            election.clone(),
        ),
        workflow_active: spawn_workflow_active_sampler(
            pools,
            cancel.clone(),
            telemetry.clone(),
            interval,
            election,
        ),
        stranded_work,
    }
}

/// Periodically sample RUNNING executions over the soft `continue_as_new`
/// history threshold and emit the count per workflow type as a gauge (issue
/// #493, AC2).
///
/// A non-zero value signals runaway executions that grow toward the hard
/// ceiling. The author fixes them with `ctx.should_continue_as_new()`. The
/// operator uses the hard ceiling or a manual continue-as-new.
pub(super) fn spawn_history_oversized_sampler(
    // One pool per shard to aggregate over (see `spawn_queue_depth_sampler`).
    pools: Vec<GaugeShard>,
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    soft_threshold: u64,
    interval: Duration,
    election: crate::gauge_election::GaugeElection,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // No recorder configured: never issue the sampler SQL (issue #1428).
        // `spawn_queue_depth_sampler` has the same guard.
        if !telemetry.metrics.is_enabled() {
            return;
        }
        let mut slots = gauge_slots(
            &election,
            crate::gauge_election::GaugeSampler::HistoryOversized,
            &serde_json::json!({ "soft_threshold": soft_threshold }),
            &pools,
        );
        let mut reported_workflows = std::collections::HashSet::new();
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }

            // Oversized RUNNING executions live on the shard that owns them, so
            // sum the per-workflow counts across every shard for a fleet-wide
            // gauge.
            let mut count_by_workflow: std::collections::HashMap<String, u64> =
                std::collections::HashMap::new();
            // Skip the whole tick on any shard read failure. A partial aggregate
            // (or the zero-fill below) must not clear the gauge during an outage
            // (#522).
            let mut read_failed = false;
            for (shard, slot) in pools.iter().zip(slots.iter_mut()) {
                // Selected against `cancel` (issue #1426), mirroring
                // `spawn_schedule_overdue_sampler`. A cancelled acquisition
                // abandons the rest of this tick's shards, same as any
                // other read failure. The tail check below then exits the
                // loop.
                let get_result = tokio::select! {
                    () = cancel.cancelled() => None,
                    result = shard.pool.get() => Some(result),
                };
                let Some(get_result) = get_result else {
                    read_failed = true;
                    break;
                };
                let mut conn = match get_result {
                    Ok(conn) => conn,
                    Err(error) => {
                        tracing::debug!(
                            error = %error,
                            "history oversized sampler could not acquire DB connection"
                        );
                        read_failed = true;
                        continue;
                    }
                };

                let sampled = slot
                    .sample(&mut conn, &*telemetry.metrics, async |conn| {
                        sample_history_oversized_counts(conn, soft_threshold).await
                    })
                    .await;
                match sampled {
                    Ok((counts, _role)) => {
                        for (workflow_name, count) in counts {
                            *count_by_workflow.entry(workflow_name).or_insert(0) += count;
                        }
                    }
                    Err(error) => {
                        tracing::debug!(error = %error, "history oversized sample failed");
                        read_failed = true;
                    }
                }
            }

            if read_failed {
                if cancel.is_cancelled() {
                    break;
                }
                continue;
            }

            let active_workflows: std::collections::HashSet<String> =
                count_by_workflow.keys().cloned().collect();
            for (workflow_name, count) in &count_by_workflow {
                telemetry
                    .metrics
                    .record_workflow_history_oversized(workflow_name, *count);
            }
            // Zero-fill workflows that were oversized last tick but no longer are
            // so stale gauge values do not linger.
            for workflow_name in reported_workflows.difference(&active_workflows) {
                telemetry
                    .metrics
                    .record_workflow_history_oversized(workflow_name, 0);
            }
            reported_workflows = active_workflows;

            if cancel.is_cancelled() {
                break;
            }
        }
        release_gauge_slots(&mut slots, &pools).await;
    })
}

/// Query the count of RUNNING executions per workflow type that have
/// accumulated more than `soft_threshold` events.
///
/// `SUSPENDED` is not a stored state (see `replay_sample.rs`), so the
/// predicate names `RUNNING` only (issue #2668).
///
/// Returns `(workflow_name, count)` pairs; omits workflow types with zero
/// oversized executions.
async fn sample_history_oversized_counts(
    conn: &mut diesel_async::AsyncPgConnection,
    soft_threshold: u64,
) -> crate::error::HarvestResult<Vec<(String, u64)>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        workflow_name: String,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        oversized_count: i64,
    }

    let rows: Vec<Row> = diesel::sql_query(
        "SELECT wf.workflow_name, COUNT(*)::bigint AS oversized_count \
         FROM harvest_workflow_executions wf \
         WHERE wf.state = 'RUNNING' \
         AND (SELECT COUNT(*) FROM harvest_events he WHERE he.workflow_exec_id = wf.id) > $1 \
         GROUP BY wf.workflow_name",
    )
    .bind::<diesel::sql_types::BigInt, _>(i64::try_from(soft_threshold).unwrap_or(i64::MAX))
    .load(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(rows
        .into_iter()
        .map(|r| {
            (
                r.workflow_name,
                u64::try_from(r.oversized_count.max(0)).unwrap_or(0),
            )
        })
        .collect())
}

/// The two active (non-terminal) lifecycle states the active-workflow
/// population gauge (issue #770) buckets executions into.
///
/// Bounded by construction so the `state` metric label can only ever be one
/// of two values — the cardinality-safety guarantee is the enum itself.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum ActiveWorkflowState {
    /// A `RUNNING` execution (issue #603 nd-blocked runs stay `RUNNING`).
    Running,
    /// A `PAUSED` execution (issue #383 operator pause).
    Paused,
}

impl ActiveWorkflowState {
    /// Maps a raw `harvest_workflow_executions.state` string to the bounded
    /// active state, or `None` for any non-active state (COMPLETED, FAILED,
    /// CANCELLED, `TIMED_OUT`, TERMINATED, `CONTINUED_AS_NEW`).
    #[must_use]
    pub fn from_db_str(state: &str) -> Option<Self> {
        match state {
            "RUNNING" => Some(Self::Running),
            "PAUSED" => Some(Self::Paused),
            _ => None,
        }
    }

    /// The lowercase metric-label value for this state.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Paused => "paused",
        }
    }
}

/// Decide what the `harvest.queue.paused` gauge emits for one sampler cycle
/// (issue #619), and what the next cycle should treat as previously paused.
///
/// Returns `(emissions, next_previously_paused)` where each emission is
/// `(queue_name, paused)`.
///
/// # Why an incomplete scan still emits the holds it saw
///
/// A pause is **boolean per queue**. So a hold seen on a readable shard is
/// correct, whatever an unreadable shard would say: the queue is held
/// somewhere. Do not skip the cycle on a read failure. A queue paused on a
/// healthy shard would then never set the gauge to `1`. The dashboard would
/// show nothing, and `harvest_queue_paused_too_long` could not fire for the
/// whole outage of an unrelated shard. That breaks AC8 of issue #619 in the
/// compound incident where an operator needs it most.
///
/// This is the opposite call from [`compute_active_gauge_emissions`], on
/// purpose. That gauge reports a *count*, and a partial fan-out gives a wrong
/// number. So skipping the tick is the only honest option there.
///
/// # What an incomplete scan must still suppress
///
/// The **zero-fill**. A queue absent from a partial scan can live on the shard
/// that could not be read. Emitting `false` would then claim a release during
/// a database blip, the inverse lie. So the queue is *retained* in the returned
/// set (union, not replace). It is neither forgotten nor falsely cleared. A
/// later **complete** scan that finds it resumed zero-fills it exactly once,
/// so it does not stay at `1` forever.
pub fn compute_queue_pause_emissions(
    previously_paused: &std::collections::BTreeSet<String>,
    currently_paused: &std::collections::BTreeSet<String>,
    read_failed: bool,
) -> (Vec<(String, bool)>, std::collections::BTreeSet<String>) {
    // Always report each hold that this scan saw.
    let mut emissions: Vec<(String, bool)> = currently_paused
        .iter()
        .map(|queue| (queue.clone(), true))
        .collect();

    if read_failed {
        // Union: keep each hold that this cycle could not observe again. It
        // stays zero-fillable, and the gauge does not claim a release.
        let mut retained = previously_paused.clone();
        retained.extend(currently_paused.iter().cloned());
        return (emissions, retained);
    }

    for queue in previously_paused.difference(currently_paused) {
        emissions.push((queue.clone(), false));
    }
    (emissions, currently_paused.clone())
}

/// Decide the gauge emissions for one active-workflow sampler tick (issue
/// #770).
///
/// Returns `None` when the tick must be skipped. A shard read failed, so a
/// partial aggregate or a zero-fill would false-clear the gauge during an
/// outage. The history-oversized sampler skips on `read_failed` the same way.
/// Otherwise it returns every current `(workflow, state)` count. It also
/// zero-fills each pair present last tick but absent this tick. So a drained
/// pair falls to `0` and does not linger at a stale value.
///
/// The result is content-deterministic: the same inputs give the same set of
/// `(workflow, state, count)` tuples. The `Vec` order follows `HashMap`
/// iteration and is not stable. The consumer calls `.set()` once per series,
/// so the order does not matter.
pub fn compute_active_gauge_emissions(
    last_keys: &std::collections::HashSet<(String, ActiveWorkflowState)>,
    this_counts: &std::collections::HashMap<(String, ActiveWorkflowState), u64>,
    read_failed: bool,
) -> Option<Vec<(String, ActiveWorkflowState, u64)>> {
    if read_failed {
        return None;
    }
    let mut out: Vec<(String, ActiveWorkflowState, u64)> = this_counts
        .iter()
        .map(|((workflow, state), count)| (workflow.clone(), *state, *count))
        .collect();
    let this_keys: std::collections::HashSet<(String, ActiveWorkflowState)> =
        this_counts.keys().cloned().collect();
    for (workflow, state) in last_keys.difference(&this_keys) {
        out.push((workflow.clone(), *state, 0));
    }
    Some(out)
}

/// Fold each shard's per-`(workflow, state)` counts into one fleet-wide map,
/// summing the same key across shards (issue #770).
///
/// A `(workflow, state)` pair present on more than one shard has its counts
/// **added, never overwritten**, so the gauge shows the fleet-wide total.
/// The caller merges only the shards it read. A shard read failure skips the
/// whole tick before this call, so a partial set is never folded. This mirrors
/// the `read_failed` skip in `compute_active_gauge_emissions`.
pub fn merge_active_shard_counts(
    per_shard: Vec<Vec<(String, ActiveWorkflowState, u64)>>,
) -> std::collections::HashMap<(String, ActiveWorkflowState), u64> {
    let mut counts: std::collections::HashMap<(String, ActiveWorkflowState), u64> =
        std::collections::HashMap::new();
    for shard in per_shard {
        for (workflow_name, state, count) in shard {
            *counts.entry((workflow_name, state)).or_insert(0) += count;
        }
    }
    counts
}

/// Periodically sample the count of currently-active (RUNNING/PAUSED)
/// executions per workflow type and lifecycle state and emit it as the
/// `harvest.workflow.active` gauge (issue #770).
///
/// The live in-progress population, split by `(workflow, state)`. A steady
/// rise while `harvest.workflow.terminal` stays flat signals a leak or
/// backlog. Gated on `metrics.is_enabled()` — it issues sampler SQL, which is
/// wasted work when no recorder is installed (mirrors
/// `spawn_queue_depth_sampler`).
fn spawn_workflow_active_sampler(
    // One pool per shard to aggregate over (see `spawn_queue_depth_sampler`).
    pools: Vec<GaugeShard>,
    cancel: CancellationToken,
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    interval: Duration,
    election: crate::gauge_election::GaugeElection,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // No recorder configured: never issue the sampler SQL.
        if !telemetry.metrics.is_enabled() {
            return;
        }
        let mut slots = gauge_slots(
            &election,
            crate::gauge_election::GaugeSampler::WorkflowActive,
            &serde_json::Value::Null,
            &pools,
        );
        let mut reported: std::collections::HashSet<(String, ActiveWorkflowState)> =
            std::collections::HashSet::new();
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(interval) => {}
            }

            // Active executions live on their owning shard. So sum each
            // shard's per-(workflow, state) counts for a fleet-wide gauge.
            let mut per_shard: Vec<Vec<(String, ActiveWorkflowState, u64)>> = Vec::new();
            let mut read_failed = false;
            for (shard, slot) in pools.iter().zip(slots.iter_mut()) {
                // Selected against `cancel` (issue #1426), mirroring
                // `spawn_schedule_overdue_sampler`. A cancelled acquisition
                // abandons the rest of this tick's shards, same as any
                // other read failure. The tail check below then exits the
                // loop.
                let get_result = tokio::select! {
                    () = cancel.cancelled() => None,
                    result = shard.pool.get() => Some(result),
                };
                let Some(get_result) = get_result else {
                    read_failed = true;
                    break;
                };
                let mut conn = match get_result {
                    Ok(conn) => conn,
                    Err(error) => {
                        tracing::debug!(
                            error = %error,
                            "active workflow sampler could not acquire DB connection"
                        );
                        read_failed = true;
                        continue;
                    }
                };

                let sampled = slot
                    .sample(&mut conn, &*telemetry.metrics, async |conn| {
                        sample_active_workflow_counts(conn).await
                    })
                    .await;
                match sampled {
                    Ok((rows, _role)) => per_shard.push(rows),
                    Err(error) => {
                        tracing::debug!(error = %error, "active workflow sample failed");
                        read_failed = true;
                    }
                }
            }

            // Never fold a partial set. On a shard read failure,
            // `compute_active_gauge_emissions` returns `None` and skips the
            // tick. So the merged map is built only when every read succeeds.
            let counts = if read_failed {
                std::collections::HashMap::new()
            } else {
                merge_active_shard_counts(per_shard)
            };

            if let Some(emissions) = compute_active_gauge_emissions(&reported, &counts, read_failed)
            {
                for (workflow_name, state, count) in &emissions {
                    telemetry
                        .metrics
                        .record_workflow_active(workflow_name, state.as_str(), *count);
                }
                reported = counts.keys().cloned().collect();
            }

            if cancel.is_cancelled() {
                break;
            }
        }
        release_gauge_slots(&mut slots, &pools).await;
    })
}

/// Query the count of active (RUNNING/PAUSED) executions per workflow type and
/// lifecycle state (issue #770).
///
/// Returns `(workflow_name, state, count)` rows. The `WHERE state IN
/// ('RUNNING','PAUSED')` clause only bounds the scan. The authoritative filter
/// is the [`ActiveWorkflowState::from_db_str`] guard. As defense-in-depth, it
/// drops any row with a state outside that set, with a debug log. So the
/// bounded `state` label never carries a third value. The tests exercise the
/// Rust guard. No test isolates the SQL predicate.
///
/// # Errors
///
/// Returns a database error when the query fails.
pub async fn sample_active_workflow_counts(
    conn: &mut diesel_async::AsyncPgConnection,
) -> crate::error::HarvestResult<Vec<(String, ActiveWorkflowState, u64)>> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        workflow_name: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        active_count: i64,
    }

    let rows: Vec<Row> = diesel::sql_query(
        "SELECT workflow_name, state, COUNT(*)::bigint AS active_count \
         FROM harvest_workflow_executions \
         WHERE state IN ('RUNNING', 'PAUSED') \
         GROUP BY workflow_name, state",
    )
    .load(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(rows
        .into_iter()
        .filter_map(|r| {
            ActiveWorkflowState::from_db_str(&r.state).map_or_else(
                || {
                    tracing::debug!(
                        state = %r.state,
                        "active workflow sampler dropping unexpected non-active state"
                    );
                    None
                },
                |state| {
                    Some((
                        r.workflow_name,
                        state,
                        u64::try_from(r.active_count.max(0)).unwrap_or(0),
                    ))
                },
            )
        })
        .collect())
}
