//! Fleet-wide task-queue coverage read model (issue #774).
//!
//! Answers one safe-deploy question: which task queues have pending work
//! but zero live workers polling them? A workflow that schedules an activity
//! onto a typo'd or undeployed queue produces a `harvest_task_queue` row that
//! no live worker ever claims. Without this surface the operator's only
//! signal is a `schedule_to_start` timeout (if configured) or silence forever.
//!
//! ## "Coverage" vs. "capacity"
//!
//! Coverage means *a poller exists*, not *capacity is available*. A queue
//! whose assigned workers are all saturated at `max_concurrency` is still
//! covered. Saturation is a capacity concern (issues #531/#742), deliberately
//! out of scope here. Only **zero** live workers polling a
//! queue makes it "uncovered".
//!
//! A worker is "live" for coverage when its heartbeat is fresh
//! (`WorkerHealth::Healthy`) and its lifecycle status is `Active` **or**
//! `Draining`. A draining worker still finishes in-flight work, so it still
//! covers its assigned queue. Only `Stopped` workers (and stale or absent
//! heartbeats) fail to cover.
//!
//! A worker registered with an **empty** `shard_assignments` array covers
//! *whichever shard is being inspected*. That is the `Worker::run` legacy
//! single-shard path, which polls the default pool with no explicit
//! assignment. The rule matches what it polls, not what its registration
//! lists. It is safe because this module asks only about a worker row read
//! from that exact shard's own database.
//!
//! ## Distinct from build-id reachability (#171) and shard health (#522)
//!
//! This surface answers *"does any live worker poll this queue at all"*. It
//! does not answer *"do its pollers run a build compatible with this task's
//! `required_build_id`"*: that is the `build_reachability` of #171. It is
//! also not the shard-scoped promotion-safety check of [`crate::shard_health`]
//! for rollout gating. Both of those surfaces stay unchanged. This module is
//! a dedicated all-shards, all-queues read for the deploy smoke check of #774.
//!
//! ## Partial availability
//!
//! An unreachable shard is named in `shards`, never silently dropped. The
//! report `status` degrades to `partial`/`unavailable`. This mirrors the
//! DLQ-aggregate / shard-health / workflow-reachability fan-out contract.
//!
//! ## Excluded: paused queues
//!
//! A queue currently paused via [`autumn_harvest::queue_pause`] is excluded
//! from the uncovered list. Its idle state is deliberate operator intent,
//! already surfaced by the separate `harvest_queue_paused_too_long` alert.
//! Reporting it here too would duplicate that signal under a different name.
//!
//! That alert fires on pause *duration* alone, whatever the backlog. A queue
//! can be paused, have zero live pollers, and have real pending work. That
//! alert can then miss it for its full grace window. To close that gap, the
//! exclusion itself is surfaced in
//! [`QueueCoverageReport::excluded_paused_queues`]. It lists the queues that
//! would be reported uncovered the moment they were unpaused without a live
//! poller. A paused queue with live pollers is not listed there: it would
//! not have been uncovered anyway.

use jiff_diesel::ToDiesel;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

use autumn_harvest::error::HarvestResult;
use autumn_harvest::queue::{self, PendingQueueDemand};
use autumn_harvest::queue_pause;
use autumn_harvest::worker::DbPool;
use autumn_harvest::workers::{WorkerHealth, WorkerRow, WorkerStatus};
use diesel_async::AsyncPgConnection;
use futures::future::join_all;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::api::HarvestApiState;
use crate::shard_fanout::{self, FanoutStatus, ShardObservation};
// Strict raw-query percent-decoding moved to `crate::strict_query` (issue
// #1151). Every management API route with the same
// `Query<Vec<(String, String)>>` gap shares it. The `queue_coverage` handler
// calls `crate::strict_query::decode_or_queue_coverage_bad_request` directly.
// Nothing in THIS crate needs the re-export below any more.
//
// It stays `pub` anyway (PR #1334). `autumn-harvest-plugin` is a published
// library crate. `parse_raw_query_pairs_strict` and `InvalidQueryEncoding`
// were public at this path when issue #774 shipped. Dropping them would
// break the source of any external crate that imports
// `autumn_harvest_plugin::queue_coverage::parse_raw_query_pairs_strict`.
pub use crate::strict_query::{InvalidQueryEncoding, parse_raw_query_pairs_strict};

/// Query string accepted by `GET /admin/queue-coverage`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct QueueCoverageQuery {
    /// Narrow the report to a single queue name. Any *decoded* string is a
    /// valid value — an unknown/never-scheduled queue simply yields
    /// `uncovered: false` (there is nothing pending on it), never an error.
    /// A malformed *encoding* (invalid percent-decoded UTF-8) is rejected
    /// earlier, by [`crate::strict_query::parse_raw_query_pairs_strict`], before it ever reaches
    /// this type — see that function's doc comment.
    pub queue_name: Option<String>,
}

impl QueueCoverageQuery {
    /// Parse raw `(key, value)` query-string pairs into a
    /// [`QueueCoverageQuery`].
    ///
    /// Infallible by construction **once the pairs are valid decoded
    /// strings** (issue #774 AC8). This matches the convention of
    /// `dlq::DlqAggregateParams`, `workflow_count::WorkflowCountParams` and
    /// `usage::UsageParams`. The upstream check that can reject a request is
    /// [`crate::strict_query::parse_raw_query_pairs_strict`]. `queue_name` is a
    /// free-text filter with no invalid *decoded value*. Any string is a
    /// legitimate, possibly never-scheduled, queue name. So unlike a
    /// `group_by`/`state`/date param, there is no value to reject here. A
    /// repeated `queue_name` key resolves last-value-wins (never an error).
    /// An unrecognized key is ignored for forward-compatibility.
    ///
    /// The value is preserved **verbatim**, never trimmed. Only the literal
    /// empty string `""` normalizes to "no filter". This deliberately diverges
    /// from the trim-and-treat-blank-as-absent convention of
    /// `WorkerFilters::queue`. `WorkerConfig::with_queues` rejects only an
    /// *exactly-empty* queue name (`assert!(!q.is_empty())`). It does **not**
    /// reject leading or trailing whitespace or an all-whitespace name. So a
    /// queue registered as `" priority "` or `" "` is unusual but valid.
    ///
    /// Trimming the filter here would silently retarget such a query onto a
    /// *different* (trimmed) queue name. This endpoint exists to confirm
    /// coverage for one exact, operator-supplied name. An all-whitespace
    /// value would also collapse to "unfiltered", matching *every* queue.
    /// That is the opposite of what the caller intended. An exact match that
    /// legitimately finds nothing is safer than either.
    ///
    /// This hand-parsed, always-succeeding path intentionally sidesteps a
    /// pre-#774-hardening bug. The duplicate-key rejection of the derive-based
    /// `Query<QueueCoverageQuery>` extractor returned a `400` with a
    /// `text/plain` body. AC8 requires a JSON `400`. This path removes that
    /// failure mode instead of recoloring its response body.
    #[must_use]
    pub fn from_query_pairs(pairs: &[(String, String)]) -> Self {
        let mut params = Self::default();
        for (key, value) in pairs {
            if key == "queue_name" {
                params.queue_name = (!value.is_empty()).then(|| value.clone());
            }
            // Unknown keys are ignored for forward-compatibility.
        }
        params
    }
}

/// Overall cross-shard completeness of the report.
///
/// A type alias onto the shared [`FanoutStatus`] so the
/// complete/partial/unavailable derivation rule lives in exactly one place,
/// alongside `workflow_reachability`'s and `workflow_count`'s reports.
pub type QueueCoverageReportStatus = FanoutStatus;

/// Per-shard inspection outcome.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum QueueCoverageShardStatus {
    /// The shard was queried successfully.
    Inspected,
    /// The shard could not be queried; its queues are not in this report.
    Unavailable,
}

/// Read-only fleet-wide queue-coverage report.
#[derive(Debug, Clone, Serialize)]
pub struct QueueCoverageReport {
    /// Cross-shard completeness. An `uncovered: false` verdict is
    /// authoritative only when this is `complete` — an unreachable shard
    /// could host an uncovered queue this report never saw.
    pub status: QueueCoverageReportStatus,
    /// When the report was assembled.
    pub observed_at: Timestamp,
    /// Echo of the `queue_name` filter, if any.
    pub filter: Option<String>,
    /// Top-level summary (AC4): `true` when at least one queue has pending
    /// work and zero live pollers. A CI/CD gate asserts "fully covered" with
    /// this one field instead of walking `items`. Reflects only the inspected
    /// shards.
    pub uncovered: bool,
    /// Count of distinct uncovered queue names — the single number a
    /// "fully covered" gate compares against.
    pub total_uncovered_queues: usize,
    /// One entry per uncovered queue, sorted by `queue_name`.
    pub items: Vec<QueueCoverageEntry>,
    /// Per-shard inspection outcomes, including any unavailable shard.
    pub shards: Vec<QueueCoverageShardInspection>,
    /// Queue names with pending work and zero live pollers, EXCLUDED from
    /// `items`/`uncovered` only because the queue is paused. See the
    /// module-level "Excluded: paused queues" doc. Sorted, deduped across
    /// shards. A queue in this list would be reported uncovered the moment it
    /// is unpaused without gaining a live poller. Empty when nothing pending
    /// is both paused and pollerless.
    pub excluded_paused_queues: Vec<String>,
    /// Declared queues that no live worker polls on a writable shard
    /// (issue #2479). Sorted and deduped across shards.
    ///
    /// The declared list is the code list of the process that serves this
    /// request. Config or the role pin can narrow each worker to a subset. A
    /// name here has no worker tier, so a new run on it waits. Unlike
    /// `items`, this needs no pending task. It does not change `uncovered`.
    ///
    /// Only writable shards count, because a drained shard takes no new run.
    /// `items` still reports pending work on a drained shard. `None` means
    /// "unknown": no runtime is installed, or a writable shard gave no
    /// answer. An empty list means that each declared queue has a poller.
    pub unpolled_declared_queues: Option<Vec<String>>,
}

/// One queue with pending work and zero live pollers, aggregated across
/// inspected shards.
#[derive(Debug, Clone, Serialize)]
pub struct QueueCoverageEntry {
    /// Name of the uncovered queue.
    pub queue_name: String,
    /// Total `PENDING` tasks on this queue across inspected shards.
    pub pending_count: i64,
    /// A bounded (`QUEUE_COVERAGE_SAMPLE_CAP`) set of representative task
    /// ids (AC3), for chaining into the per-task eligibility explainer.
    pub sample_task_ids: Vec<Uuid>,
    /// A bounded set of representative execution ids (AC3), for chaining
    /// directly into `GET /workflows/{id}`.
    pub sample_execution_ids: Vec<Uuid>,
    /// Per-shard pending counts (only shards where this queue is
    /// uncovered appear). Sorted by `shard_id`.
    pub shard_breakdown: Vec<QueueCoverageShardCount>,
}

/// One shard's contribution to an uncovered queue's pending count.
#[derive(Debug, Clone, Serialize)]
pub struct QueueCoverageShardCount {
    pub shard_id: i32,
    pub pending_count: i64,
}

/// Per-shard inspection record surfaced in the report.
#[derive(Debug, Clone, Serialize)]
pub struct QueueCoverageShardInspection {
    pub shard_id: i32,
    pub status: QueueCoverageShardStatus,
    pub error: Option<String>,
}

/// One shard's raw observation: a queue with pending work that has zero
/// live pollers *on this shard*, before cross-shard aggregation.
///
/// `pub` (and its fields `pub`) solely so `queue_coverage_profile` can build
/// fixtures and call [`partition_uncovered_and_paused`] directly.
/// `queue_coverage_profile` is a separate-crate bench binary; see
/// `benches/queue_coverage_profile.rs` and
/// `docs/performance-queue-coverage.md`.
/// `dlq::group_dead_letter_rows`/`DlqRawGroup` are `pub` for the same reason.
#[derive(Debug, Clone)]
pub struct UncoveredQueueDemand {
    pub queue_name: String,
    pub pending_count: i64,
    pub sample_task_ids: Vec<Uuid>,
    pub sample_execution_ids: Vec<Uuid>,
}

/// Per-queue accumulator: aggregates uncovered demand across shards.
///
/// Mirrors `workflow_reachability::ReachabilityAccumulator`'s shape:
/// `per_shard` drives the total and breakdown; `samples_task`/`samples_exec`
/// are flat, shard-ordered concatenations of each shard's already-bounded
/// sample ids, capped again on read.
#[derive(Debug)]
struct QueueCoverageAccumulator {
    per_shard: BTreeMap<i32, i64>,
    samples_task: Vec<Uuid>,
    samples_exec: Vec<Uuid>,
}

impl QueueCoverageAccumulator {
    const fn empty() -> Self {
        Self {
            per_shard: BTreeMap::new(),
            samples_task: Vec::new(),
            samples_exec: Vec::new(),
        }
    }

    fn add(&mut self, shard_id: i32, row: &UncoveredQueueDemand) {
        self.per_shard
            .entry(shard_id)
            .and_modify(|count| *count += row.pending_count)
            .or_insert(row.pending_count);
        self.samples_task
            .extend(row.sample_task_ids.iter().copied());
        self.samples_exec
            .extend(row.sample_execution_ids.iter().copied());
    }

    fn pending_count(&self) -> i64 {
        self.per_shard.values().sum()
    }

    /// The cross-shard task-id sample union, truncated to `cap`.
    fn samples_task(&self, cap: usize) -> Vec<Uuid> {
        self.samples_task.iter().take(cap).copied().collect()
    }

    /// The cross-shard execution-id sample union, truncated to `cap`.
    fn samples_exec(&self, cap: usize) -> Vec<Uuid> {
        self.samples_exec.iter().take(cap).copied().collect()
    }
}

/// Build the queue-coverage report without mutating any state.
///
/// Infallible by construction, like the report handler of `shard_health`. A
/// per-shard DB or query failure folds into that shard's [`ShardObservation`]
/// error, not an `Err`. So a partial fleet outage degrades the report's
/// `status` instead of failing the whole request.
pub async fn build_queue_coverage_report(
    api_state: &HarvestApiState,
    query: QueueCoverageQuery,
) -> QueueCoverageReport {
    let observed_at = Timestamp::now();
    let worker_stale_threshold = api_state.worker_stale_threshold();

    let pools = shard_fanout::pools_by_shard(api_state);
    let expected_shards = shard_fanout::expected_shards(api_state, &pools);

    let filter = query.queue_name.clone();
    let runtime = api_state.runtime().ok();
    let declared = runtime
        .as_ref()
        .map(|runtime| declared_queues(runtime.queues(), filter.as_deref()));
    let writable: BTreeSet<i32> = runtime
        .as_ref()
        .map_or_else(BTreeSet::new, |runtime| placement_shards(runtime.router()));

    let futures = expected_shards
        .iter()
        .map(|shard_id| {
            let pool = pools.get(shard_id).cloned();
            let checked = declared_for_shard(declared.as_deref(), &writable, *shard_id);
            observe_shard(
                *shard_id,
                pool,
                filter.clone(),
                worker_stale_threshold,
                checked,
            )
        })
        .collect::<Vec<_>>();
    let results = join_all(futures).await;
    report_of_shards(observed_at, filter, results, &writable, declared.is_some())
}

/// The report of the read of each shard.
///
/// `writable` names the shards that take new runs. Only those report
/// unpolled declared queues. `declared` is false without a runtime, so the
/// report then names no unpolled queue. The SQLite backend reads its files
/// and calls this too, so both backends build one report.
pub(crate) fn report_of_shards(
    observed_at: Timestamp,
    filter: Option<String>,
    results: Vec<ShardCoverage>,
    writable: &BTreeSet<i32>,
    declared: bool,
) -> QueueCoverageReport {
    let mut observations = Vec::with_capacity(results.len());
    let mut paused_uncovered_sets = Vec::with_capacity(results.len());
    let mut unpolled_sets = Vec::with_capacity(results.len());
    for shard in results {
        if writable.contains(&shard.observation.shard_id) {
            unpolled_sets.push(shard.unpolled_declared);
        }
        observations.push(shard.observation);
        paused_uncovered_sets.push(shard.paused_uncovered);
    }

    let mut report = build_report_from_observations(observed_at, filter, observations);
    report.excluded_paused_queues = merge_queue_name_sets(paused_uncovered_sets);
    report.unpolled_declared_queues = declared
        .then(|| unpolled_sets.into_iter().collect::<Option<Vec<_>>>())
        .flatten()
        .map(merge_queue_name_sets);
    report
}

/// The shards that take new runs (issue #2479).
///
/// These are the writable shards. With none, `ShardRouter` places each new
/// run on the default shard, so that shard counts.
pub(crate) fn placement_shards(router: &autumn_harvest::shard::ShardRouter) -> BTreeSet<i32> {
    let writable = router.writable_shards();
    if writable.is_empty() {
        return BTreeSet::from([router.default_shard().as_i32()]);
    }
    writable.iter().map(|shard| shard.as_i32()).collect()
}

/// The declared queues that `shard_id` must poll (issue #2479).
///
/// A shard that is not writable takes no new run, so it needs no poller.
/// `items` still reports pending work on it.
fn declared_for_shard<'a>(
    declared: Option<&'a [String]>,
    writable: &BTreeSet<i32>,
    shard_id: i32,
) -> &'a [String] {
    match declared {
        Some(declared) if writable.contains(&shard_id) => declared,
        _ => &[],
    }
}

/// The declared queues that the report checks (issue #2479).
///
/// The list is the code list of the installed runtime. A `queue_name`
/// filter narrows it to that one queue.
pub(crate) fn declared_queues(declared: &[String], filter: Option<&str>) -> Vec<String> {
    declared
        .iter()
        .filter(|queue| filter.is_none_or(|name| *queue == name))
        .cloned()
        .collect()
}

/// The declared queues that no live worker in `workers` polls on
/// `shard_id` (issue #2479).
fn unpolled_declared(
    declared: &[String],
    workers: &[WorkerRow],
    shard_id: i32,
) -> BTreeSet<String> {
    unpolled_by_cover(declared, |queue| {
        workers
            .iter()
            .any(|worker| worker_covers_queue(worker, queue, shard_id))
    })
}

/// The declared queues that the cover rule `covers` finds no poller for.
/// The SQLite backend calls this with the rule of its worker registry.
pub(crate) fn unpolled_by_cover(
    declared: &[String],
    covers: impl Fn(&str) -> bool,
) -> BTreeSet<String> {
    declared
        .iter()
        .filter(|queue| !covers(queue))
        .cloned()
        .collect()
}

/// What one shard reports.
///
/// On an error path, `rows` and the paused set are empty and the unpolled
/// set is `None`. Coverage cannot be determined without a read, so nothing
/// is asserted either way.
pub(crate) struct ShardCoverage {
    pub(crate) observation: ShardObservation<UncoveredQueueDemand>,
    /// Queue names excluded only because they are paused. See
    /// [`merge_queue_name_sets`].
    pub(crate) paused_uncovered: BTreeSet<String>,
    /// Declared queues that no live worker polls on this shard. `None` when
    /// the worker read failed.
    pub(crate) unpolled_declared: Option<BTreeSet<String>>,
}

impl ShardCoverage {
    pub(crate) const fn failed(shard_id: i32, error: String) -> Self {
        Self {
            observation: ShardObservation {
                shard_id,
                rows: Vec::new(),
                error: Some(error),
            },
            paused_uncovered: BTreeSet::new(),
            unpolled_declared: None,
        }
    }

    /// An inspected shard with no uncovered demand.
    pub(crate) const fn idle(shard_id: i32, unpolled_declared: Option<BTreeSet<String>>) -> Self {
        Self {
            observation: ShardObservation {
                shard_id,
                rows: Vec::new(),
                error: None,
            },
            paused_uncovered: BTreeSet::new(),
            unpolled_declared,
        }
    }
}

/// Merge per-shard queue-name sets into one sorted, deduped list.
///
/// [`QueueCoverageReport::excluded_paused_queues`] and
/// [`QueueCoverageReport::unpolled_declared_queues`] use it.
fn merge_queue_name_sets(sets: Vec<BTreeSet<String>>) -> Vec<String> {
    sets.into_iter()
        .flatten()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Whether `worker` is live (fresh heartbeat, `Active`/`Draining`, not
/// `Stopped`) **and** assigned to `shard_id`.
///
/// These two parts of coverage depend only on the worker and the shard, never
/// on the queue. They are factored out of [`worker_covers_queue`], so
/// [`partition_uncovered_and_paused`] computes them once per worker, not once
/// per (worker, pending-queue) pair.
///
/// Shard membership, with the empty-`shard_assignments` legacy-worker case,
/// is delegated to the shared [`shard_fanout::worker_covers_shard`]
/// predicate. Its doc comment gives the full rationale. That helper also
/// backs `shard_health.rs::worker_assigned_to_shard`/`worker_can_cover`.
/// Those had the identical gap (issue #1150), found as a duplicate of this
/// function's bug during #774. With one shared predicate, the two consumers
/// cannot drift apart again.
fn worker_is_live_and_assigned(worker: &WorkerRow, shard_id: i32) -> bool {
    worker_is_live(worker) && shard_fanout::worker_covers_shard(worker, shard_id)
}

/// Whether `worker` has a fresh heartbeat and is `Active` or `Draining`.
/// The SQLite backend reads its registry rows with this rule too.
pub(crate) fn worker_is_live(worker: &WorkerRow) -> bool {
    worker.health == WorkerHealth::Healthy
        && (worker.worker.status == WorkerStatus::Active.as_str()
            || worker.worker.status == WorkerStatus::Draining.as_str())
}

/// Whether `worker` lists `queue_name` in its polled queues.
pub(crate) fn worker_lists_queue(worker: &WorkerRow, queue_name: &str) -> bool {
    worker.worker.queues.as_array().is_some_and(|queues| {
        queues
            .iter()
            .any(|value| value.as_str() == Some(queue_name))
    })
}

/// Whether `worker` is a live poller of `queue_name` on `shard_id`.
///
/// A live poller is assigned to the shard, has a fresh heartbeat, is
/// `Active` or `Draining` (not `Stopped`), and lists the queue.
pub(crate) fn worker_covers_queue(worker: &WorkerRow, queue_name: &str, shard_id: i32) -> bool {
    worker_is_live_and_assigned(worker, shard_id) && worker_lists_queue(worker, queue_name)
}

/// Load only the workers that can count as coverage, on this shard's own
/// connection. One query applies `status IN (Active, Draining)` **and** a
/// fresh heartbeat server-side.
///
/// `worker_covers_queue` treats only an `Active`/`Draining` worker with a
/// fresh heartbeat as live. A `Stopped` row never contributes coverage. A
/// crashed row that is still `Active` never does either. Nothing calls
/// `transition_status` on a dead process; only its heartbeat goes stale.
///
/// A prior revision reused the general-purpose `list_workers`/`WorkerFilters`
/// surface. It applies only `status` in SQL. It filters heartbeat freshness
/// (`health`) client-side, *after* it loads every status-matching row
/// (`autumn_harvest::workers::apply_worker_filters`). That bug forced an
/// artificial `WorkerFilters::MAX_LIMIT` cap. Once the cap was removed, the
/// call had **no** bound on the crashed `Active`/`Draining` rows it
/// deserialized. Each coverage check that found one pending task paid that
/// cost. The cost grows on a long-lived deployment that never cleanly stops
/// its workers (issue #774).
///
/// So this bypasses `list_workers` and issues a purpose-built query. Rust
/// computes the heartbeat cutoff (`Timestamp::now() - worker_stale_threshold`)
/// once. The query binds it as a timestamp comparison beside the
/// `status IN (...)` filter. Postgres then excludes every crashed or stale
/// row before a byte crosses the wire. No row-count limit is needed, so none
/// can re-truncate the result.
///
/// `.ge(cutoff)` matches the boundary of `WorkerHealth::classify` exactly:
/// `elapsed <= stale_threshold` is Healthy, so
/// `last_heartbeat_at >= now - stale_threshold`. A row that passes this
/// filter is *guaranteed* to classify as `Healthy` a moment later. The
/// trailing `WorkerHealth::classify` call is a cheap defense-in-depth check
/// of an already-filtered set, not a second unbounded pass.
pub(crate) async fn fetch_potentially_live_workers(
    conn: &mut AsyncPgConnection,
    worker_stale_threshold: Duration,
) -> HarvestResult<Vec<WorkerRow>> {
    use autumn_harvest::models::HarvestWorker;
    use autumn_harvest::schema::harvest_workers;
    use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
    use diesel_async::RunQueryDsl;

    let stale_secs = i64::try_from(worker_stale_threshold.as_secs()).unwrap_or(i64::MAX);
    // A threshold past the jiff range gives the earliest cutoff, not a panic.
    let cutoff = Timestamp::now()
        .checked_sub(jiff::SignedDuration::from_secs(stale_secs))
        .unwrap_or(Timestamp::MIN);

    let rows: Vec<HarvestWorker> = harvest_workers::table
        .select(HarvestWorker::as_select())
        .filter(harvest_workers::status.eq_any([
            WorkerStatus::Active.as_str(),
            WorkerStatus::Draining.as_str(),
        ]))
        .filter(harvest_workers::last_heartbeat_at.ge(cutoff.to_diesel()))
        .load(conn)
        .await
        .map_err(autumn_harvest::error::database_error)?;

    Ok(rows
        .into_iter()
        .map(|w| {
            let health = WorkerHealth::classify(w.last_heartbeat_at, worker_stale_threshold);
            WorkerRow {
                worker: w,
                health,
                active_task_ids: Vec::new(),
            }
        })
        .filter(|w| w.health == WorkerHealth::Healthy)
        .collect())
}

/// Inspect one shard.
///
/// The result holds the uncovered-demand rows and the paused queue names
/// that they exclude. It also holds the declared queues with no live
/// poller (issue #2479).
async fn observe_shard(
    shard_id: i32,
    pool: Option<DbPool>,
    filter: Option<String>,
    worker_stale_threshold: Duration,
    declared: &[String],
) -> ShardCoverage {
    let mut conn = match shard_fanout::acquire_shard_conn(shard_id, pool).await {
        Ok(conn) => conn,
        Err(observation) => {
            return ShardCoverage {
                observation,
                paused_uncovered: BTreeSet::new(),
                unpolled_declared: None,
            };
        }
    };

    let pending: Vec<PendingQueueDemand> =
        match queue::pending_queue_demand_by_queue_name(&mut conn, filter.as_deref()).await {
            Ok(rows) => rows,
            Err(error) => return ShardCoverage::failed(shard_id, error.to_string()),
        };
    // Nothing pending and no declared queue to check: skip the worker and
    // pause reads entirely. There is nothing to report.
    if pending.is_empty() && declared.is_empty() {
        return ShardCoverage::idle(shard_id, Some(BTreeSet::new()));
    }

    let workers = match fetch_potentially_live_workers(&mut conn, worker_stale_threshold).await {
        Ok(workers) => workers,
        // With nothing pending, the read only served the unpolled check. The
        // shard stays inspected, as before issue #2479. The check is unknown.
        Err(_) if pending.is_empty() => return ShardCoverage::idle(shard_id, None),
        Err(error) => return ShardCoverage::failed(shard_id, error.to_string()),
    };
    let unpolled_declared = Some(unpolled_declared(declared, &workers, shard_id));
    if pending.is_empty() {
        return ShardCoverage::idle(shard_id, unpolled_declared);
    }

    let paused: BTreeSet<String> = match queue_pause::paused_queue_names(&mut conn).await {
        Ok(names) => names.into_iter().collect(),
        Err(error) => return ShardCoverage::failed(shard_id, error.to_string()),
    };

    let (rows, paused_uncovered) =
        partition_uncovered_and_paused(pending, &workers, &paused, shard_id);

    ShardCoverage {
        observation: ShardObservation {
            shard_id,
            rows,
            error: None,
        },
        paused_uncovered,
        unpolled_declared,
    }
}

/// Partitions this shard's pending demand into uncovered rows and paused
/// queue names.
///
/// The first element is the genuinely-uncovered rows; the second is the set
/// of queue names excluded solely because they are currently paused (see
/// [`merge_queue_name_sets`]).
///
/// `pub` solely for `queue_coverage_profile` (see [`UncoveredQueueDemand`]'s
/// doc comment) — not part of the crate's HTTP-facing API surface.
#[must_use]
pub fn partition_uncovered_and_paused(
    pending: Vec<PendingQueueDemand>,
    workers: &[WorkerRow],
    paused: &BTreeSet<String>,
    shard_id: i32,
) -> (Vec<UncoveredQueueDemand>, BTreeSet<String>) {
    // Building the coverage index below costs O(workers x
    // queues-per-worker), no matter how many pending queues it then serves.
    // That cost is worth paying only when the index answers more than one
    // question. A `?queue_name=` filtered request narrows `pending` to at
    // most one row (issue #774 review). There, the pre-fix direct scan can
    // short-circuit on the first covering worker. So indexing the entire
    // fleet up front would make a cheap targeted check slower on a large
    // fleet. Fall back to the direct per-demand scan for that case.
    if pending.len() <= 1 {
        return partition_uncovered_and_paused_direct(pending, workers, paused, shard_id);
    }

    // `shard_id` is fixed for the whole call. Which workers are live and
    // assigned to it does not depend on `demand`. Precompute the union of
    // their queue names once instead: O(workers x queues-per-worker). This
    // replaces a re-scan of every worker, and every worker's own queues,
    // for every pending queue. That scan was O(pending x workers x
    // queues-per-worker). See `docs/performance-queue-coverage.md`.
    let covered_queues: HashSet<&str> = workers
        .iter()
        .filter(|worker| worker_is_live_and_assigned(worker, shard_id))
        .filter_map(|worker| worker.worker.queues.as_array())
        .flat_map(|queues| queues.iter().filter_map(serde_json::Value::as_str))
        .collect();

    let mut paused_uncovered = BTreeSet::new();
    let rows = pending
        .into_iter()
        .filter_map(|demand| {
            let has_coverage = covered_queues.contains(demand.queue_name.as_str());
            classify_pending_demand(demand, has_coverage, paused, &mut paused_uncovered)
        })
        .collect();
    (rows, paused_uncovered)
}

/// The pre-fix per-demand scan, kept for the small-`pending` case. See the
/// body comment of [`partition_uncovered_and_paused`]. There is no upfront
/// index here, so a single filtered demand costs at most one pass over
/// `workers`, short-circuiting on the first covering one.
fn partition_uncovered_and_paused_direct(
    pending: Vec<PendingQueueDemand>,
    workers: &[WorkerRow],
    paused: &BTreeSet<String>,
    shard_id: i32,
) -> (Vec<UncoveredQueueDemand>, BTreeSet<String>) {
    partition_by_cover(pending, paused, |queue_name| {
        workers
            .iter()
            .any(|worker| worker_covers_queue(worker, queue_name, shard_id))
    })
}

/// Partition the pending demand of one shard with the cover rule `covers`.
///
/// `covers` says whether a live poller of the shard polls a queue. The
/// SQLite backend calls this with the rule of its worker registry.
pub(crate) fn partition_by_cover(
    pending: Vec<PendingQueueDemand>,
    paused: &BTreeSet<String>,
    covers: impl Fn(&str) -> bool,
) -> (Vec<UncoveredQueueDemand>, BTreeSet<String>) {
    let mut paused_uncovered = BTreeSet::new();
    let rows = pending
        .into_iter()
        .filter_map(|demand| {
            let has_coverage = covers(&demand.queue_name);
            classify_pending_demand(demand, has_coverage, paused, &mut paused_uncovered)
        })
        .collect();
    (rows, paused_uncovered)
}

/// Shared classification step for one pending demand, given its already-
/// computed coverage. Paused-and-uncovered goes into `paused_uncovered`.
/// Paused-and-covered or unpaused-and-covered is reported nowhere.
/// Unpaused-and-uncovered becomes a row. Factored out so the indexed and
/// direct scans above ([`partition_uncovered_and_paused`] /
/// [`partition_uncovered_and_paused_direct`]) cannot drift on this logic.
fn classify_pending_demand(
    demand: PendingQueueDemand,
    has_coverage: bool,
    paused: &BTreeSet<String>,
    paused_uncovered: &mut BTreeSet<String>,
) -> Option<UncoveredQueueDemand> {
    if paused.contains(&demand.queue_name) {
        if !has_coverage {
            paused_uncovered.insert(demand.queue_name);
        }
        return None;
    }
    if has_coverage {
        return None;
    }
    Some(UncoveredQueueDemand {
        queue_name: demand.queue_name,
        pending_count: demand.pending_count,
        sample_task_ids: demand.sample_task_ids,
        sample_execution_ids: demand.sample_execution_ids,
    })
}

fn build_report_from_observations(
    observed_at: Timestamp,
    filter: Option<String>,
    observations: Vec<ShardObservation<UncoveredQueueDemand>>,
) -> QueueCoverageReport {
    let inspected_shards = observations
        .iter()
        .filter(|observation| observation.error.is_none())
        .count();
    let unavailable_shards = observations
        .iter()
        .filter(|observation| observation.error.is_some())
        .count();

    let mut accumulators = BTreeMap::<String, QueueCoverageAccumulator>::new();
    for observation in &observations {
        for row in &observation.rows {
            accumulators
                .entry(row.queue_name.clone())
                .or_insert_with(QueueCoverageAccumulator::empty)
                .add(observation.shard_id, row);
        }
    }

    let mut items = accumulators
        .into_iter()
        .map(|(queue_name, acc)| {
            let shard_breakdown = acc
                .per_shard
                .iter()
                .map(|(shard_id, count)| QueueCoverageShardCount {
                    shard_id: *shard_id,
                    pending_count: *count,
                })
                .collect();
            QueueCoverageEntry {
                pending_count: acc.pending_count(),
                sample_task_ids: acc.samples_task(queue::QUEUE_COVERAGE_SAMPLE_CAP),
                sample_execution_ids: acc.samples_exec(queue::QUEUE_COVERAGE_SAMPLE_CAP),
                shard_breakdown,
                queue_name,
            }
        })
        .collect::<Vec<_>>();
    items.sort_by(|a, b| a.queue_name.cmp(&b.queue_name));

    let uncovered = !items.is_empty();
    let total_uncovered_queues = items.len();

    let mut shards = observations
        .into_iter()
        .map(|observation| QueueCoverageShardInspection {
            shard_id: observation.shard_id,
            status: if observation.error.is_some() {
                QueueCoverageShardStatus::Unavailable
            } else {
                QueueCoverageShardStatus::Inspected
            },
            error: observation.error,
        })
        .collect::<Vec<_>>();
    shards.sort_by_key(|shard| shard.shard_id);

    QueueCoverageReport {
        status: FanoutStatus::from_counts(inspected_shards, unavailable_shards),
        observed_at,
        filter,
        uncovered,
        total_uncovered_queues,
        items,
        shards,
        excluded_paused_queues: Vec::new(),
        unpolled_declared_queues: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;

    fn at(seconds: i64) -> Timestamp {
        Timestamp::new(seconds, 0).unwrap()
    }

    fn demand(queue_name: &str, pending_count: i64) -> UncoveredQueueDemand {
        UncoveredQueueDemand {
            queue_name: queue_name.to_string(),
            pending_count,
            sample_task_ids: Vec::new(),
            sample_execution_ids: Vec::new(),
        }
    }

    fn demand_with_samples(
        queue_name: &str,
        pending_count: i64,
        task_samples: &[Uuid],
        exec_samples: &[Uuid],
    ) -> UncoveredQueueDemand {
        UncoveredQueueDemand {
            queue_name: queue_name.to_string(),
            pending_count,
            sample_task_ids: task_samples.to_vec(),
            sample_execution_ids: exec_samples.to_vec(),
        }
    }

    fn obs(
        shard_id: i32,
        rows: Vec<UncoveredQueueDemand>,
        error: Option<&str>,
    ) -> ShardObservation<UncoveredQueueDemand> {
        ShardObservation {
            shard_id,
            rows,
            error: error.map(ToOwned::to_owned),
        }
    }

    fn item<'a>(report: &'a QueueCoverageReport, queue_name: &str) -> &'a QueueCoverageEntry {
        report
            .items
            .iter()
            .find(|item| item.queue_name == queue_name)
            .unwrap_or_else(|| panic!("expected item for {queue_name}"))
    }

    #[test]
    fn no_uncovered_queues_is_fully_covered() {
        let report = build_report_from_observations(at(1000), None, vec![obs(0, Vec::new(), None)]);

        assert_eq!(report.status, QueueCoverageReportStatus::Complete);
        assert!(!report.uncovered);
        assert_eq!(report.total_uncovered_queues, 0);
        assert!(report.items.is_empty());
    }

    #[test]
    fn single_uncovered_queue_is_reported() {
        let report = build_report_from_observations(
            at(1000),
            None,
            vec![obs(0, vec![demand("typo_queue", 42)], None)],
        );

        assert!(report.uncovered);
        assert_eq!(report.total_uncovered_queues, 1);
        let entry = item(&report, "typo_queue");
        assert_eq!(entry.pending_count, 42);
        assert_eq!(entry.shard_breakdown.len(), 1);
        assert_eq!(entry.shard_breakdown[0].shard_id, 0);
        assert_eq!(entry.shard_breakdown[0].pending_count, 42);
    }

    #[test]
    fn pending_counts_aggregate_across_shards_with_breakdown() {
        let report = build_report_from_observations(
            at(1000),
            None,
            vec![
                obs(0, vec![demand("orphan_queue", 10)], None),
                obs(1, vec![demand("orphan_queue", 5)], None),
            ],
        );

        let entry = item(&report, "orphan_queue");
        assert_eq!(entry.pending_count, 15);
        assert_eq!(entry.shard_breakdown.len(), 2);
        assert_eq!(entry.shard_breakdown[0].shard_id, 0);
        assert_eq!(entry.shard_breakdown[0].pending_count, 10);
        assert_eq!(entry.shard_breakdown[1].shard_id, 1);
        assert_eq!(entry.shard_breakdown[1].pending_count, 5);
    }

    #[test]
    fn unavailable_shard_makes_report_partial_and_is_named() {
        let report = build_report_from_observations(
            at(1000),
            None,
            vec![
                obs(0, vec![demand("orphan_queue", 1)], None),
                obs(1, Vec::new(), Some("connection refused")),
            ],
        );

        assert_eq!(report.status, QueueCoverageReportStatus::Partial);
        let shard1 = report
            .shards
            .iter()
            .find(|shard| shard.shard_id == 1)
            .expect("shard 1 must be reported");
        assert_eq!(shard1.status, QueueCoverageShardStatus::Unavailable);
        assert_eq!(shard1.error.as_deref(), Some("connection refused"));
    }

    #[test]
    fn all_shards_unavailable_makes_report_unavailable() {
        let report = build_report_from_observations(
            at(1000),
            None,
            vec![obs(0, Vec::new(), Some("pool missing"))],
        );

        assert_eq!(report.status, QueueCoverageReportStatus::Unavailable);
        // An unavailable report must never assert clean coverage.
        assert!(!report.uncovered);
        assert_ne!(report.status, QueueCoverageReportStatus::Complete);
    }

    #[test]
    fn shard_status_serializes_lowercase() {
        assert_eq!(
            serde_json::to_value(QueueCoverageShardStatus::Inspected).unwrap(),
            serde_json::json!("inspected")
        );
        assert_eq!(
            serde_json::to_value(QueueCoverageShardStatus::Unavailable).unwrap(),
            serde_json::json!("unavailable")
        );
    }

    #[test]
    fn items_are_sorted_by_queue_name() {
        let report = build_report_from_observations(
            at(1000),
            None,
            vec![obs(
                0,
                vec![demand("zeta_queue", 1), demand("alpha_queue", 1)],
                None,
            )],
        );

        let names: Vec<&str> = report.items.iter().map(|i| i.queue_name.as_str()).collect();
        assert_eq!(names, vec!["alpha_queue", "zeta_queue"]);
    }

    // ── AC3: bounded representative sample ids ───────────────────────────

    #[test]
    fn samples_are_capped_and_bounded_per_queue() {
        let shard0_task: Vec<Uuid> = (0..5).map(|_| Uuid::new_v4()).collect();
        let shard1_task: Vec<Uuid> = (0..5).map(|_| Uuid::new_v4()).collect();
        let shard0_exec: Vec<Uuid> = (0..5).map(|_| Uuid::new_v4()).collect();
        let shard1_exec: Vec<Uuid> = (0..5).map(|_| Uuid::new_v4()).collect();
        let all_task: BTreeSet<Uuid> = shard0_task
            .iter()
            .chain(shard1_task.iter())
            .copied()
            .collect();
        let all_exec: BTreeSet<Uuid> = shard0_exec
            .iter()
            .chain(shard1_exec.iter())
            .copied()
            .collect();

        let report = build_report_from_observations(
            at(1000),
            None,
            vec![
                obs(
                    0,
                    vec![demand_with_samples(
                        "wide_queue",
                        40,
                        &shard0_task,
                        &shard0_exec,
                    )],
                    None,
                ),
                obs(
                    1,
                    vec![demand_with_samples(
                        "wide_queue",
                        30,
                        &shard1_task,
                        &shard1_exec,
                    )],
                    None,
                ),
            ],
        );

        let entry = item(&report, "wide_queue");
        assert_eq!(entry.pending_count, 70);
        assert_eq!(
            entry.sample_task_ids.len(),
            queue::QUEUE_COVERAGE_SAMPLE_CAP,
            "the cross-shard task-id sample union must be capped"
        );
        assert_eq!(
            entry.sample_execution_ids.len(),
            queue::QUEUE_COVERAGE_SAMPLE_CAP,
            "the cross-shard execution-id sample union must be capped"
        );
        for id in &entry.sample_task_ids {
            assert!(all_task.contains(id), "every task sample must be seeded");
        }
        for id in &entry.sample_execution_ids {
            assert!(
                all_exec.contains(id),
                "every execution sample must be seeded"
            );
        }
    }

    #[test]
    fn samples_merge_across_shards_when_under_cap() {
        let a: Vec<Uuid> = (0..2).map(|_| Uuid::new_v4()).collect();
        let b: Vec<Uuid> = (0..2).map(|_| Uuid::new_v4()).collect();
        let report = build_report_from_observations(
            at(1000),
            None,
            vec![
                obs(0, vec![demand_with_samples("q", 2, &a, &[])], None),
                obs(1, vec![demand_with_samples("q", 2, &b, &[])], None),
            ],
        );
        let entry = item(&report, "q");
        let got: BTreeSet<Uuid> = entry.sample_task_ids.iter().copied().collect();
        for id in a.iter().chain(b.iter()) {
            assert!(got.contains(id), "merged samples must include both shards");
        }
        assert_eq!(entry.sample_task_ids.len(), 4);
    }

    // ── worker_covers_queue coverage matrix (AC1/AC2) ────────────────────

    fn worker_row(
        status: WorkerStatus,
        health: WorkerHealth,
        shard_assignments: &[i64],
        queues: &[&str],
    ) -> WorkerRow {
        use autumn_harvest::models::HarvestWorker;

        WorkerRow {
            worker: HarvestWorker {
                worker_id: "worker-1".to_string(),
                started_at: at(0),
                last_heartbeat_at: at(0),
                queues: serde_json::json!(queues),
                shard_assignments: serde_json::json!(shard_assignments),
                max_concurrency: 10,
                in_flight_count: 0,
                host: "host".to_string(),
                version: None,
                status: status.as_str().to_string(),
                drain_deadline_at: None,
                build_id: String::new(),
                deployment_name: None,
                labels: serde_json::json!({}),
                max_concurrent_sessions: 0,
                in_use_sessions: 0,
            },
            health,
            active_task_ids: Vec::new(),
        }
    }

    /// Issue #2479: a declared queue that no live worker polls on the shard
    /// is unpolled. A stopped worker, a stale one or one on another shard
    /// does not poll it.
    #[test]
    fn unpolled_declared_names_each_queue_with_no_live_poller() {
        let declared: Vec<String> = ["bulk", "default", "priority"]
            .into_iter()
            .map(String::from)
            .collect();
        let workers = [
            worker_row(
                WorkerStatus::Active,
                WorkerHealth::Healthy,
                &[0],
                &["priority"],
            ),
            worker_row(
                WorkerStatus::Stopped,
                WorkerHealth::Healthy,
                &[0],
                &["default"],
            ),
            worker_row(
                WorkerStatus::Active,
                WorkerHealth::Stale,
                &[0],
                &["default"],
            ),
            worker_row(WorkerStatus::Active, WorkerHealth::Healthy, &[1], &["bulk"]),
        ];
        let unpolled = unpolled_declared(&declared, &workers, 0);
        assert_eq!(
            unpolled.into_iter().collect::<Vec<_>>(),
            vec!["bulk".to_owned(), "default".to_owned()]
        );
        let unpolled = unpolled_declared(&declared, &workers, 1);
        assert_eq!(
            unpolled.into_iter().collect::<Vec<_>>(),
            vec!["default".to_owned(), "priority".to_owned()]
        );
        assert_eq!(unpolled_declared(&[], &workers, 0), BTreeSet::new());
    }

    /// Issue #2479: only a writable shard must poll the declared queues.
    #[test]
    fn only_a_writable_shard_checks_the_declared_queues() {
        let declared = vec!["default".to_owned()];
        let writable = BTreeSet::from([0]);
        assert_eq!(
            declared_for_shard(Some(&declared), &writable, 0),
            declared.as_slice()
        );
        assert_eq!(
            declared_for_shard(Some(&declared), &writable, 1),
            [] as [String; 0]
        );
        assert_eq!(declared_for_shard(None, &writable, 0), [] as [String; 0]);
        assert_eq!(
            declared_queues(&["a".to_owned(), "b".to_owned()], Some("b")),
            vec!["b".to_owned()]
        );
    }

    /// Issue #2479: the shards that take new runs. With no writable shard,
    /// the router places new runs on the default shard.
    #[test]
    fn placement_falls_back_to_the_default_shard() {
        use autumn_harvest::shard::ShardRouter;
        use autumn_harvest::types::ShardId;

        let router = ShardRouter::new(
            vec![ShardId::new(0), ShardId::new(1)],
            vec![ShardId::new(1)],
            ShardId::new(0),
        );
        assert_eq!(placement_shards(&router), BTreeSet::from([1]));
        let drained = ShardRouter::new(
            vec![ShardId::new(0), ShardId::new(1)],
            Vec::new(),
            ShardId::new(1),
        );
        assert_eq!(placement_shards(&drained), BTreeSet::from([1]));
    }

    /// Issue #2479: with no runtime, the list is unknown, not empty. An
    /// empty list would read as "each queue has a poller".
    #[tokio::test]
    async fn no_runtime_reports_unpolled_as_unknown() {
        let report =
            build_queue_coverage_report(&HarvestApiState::new(), QueueCoverageQuery::default())
                .await;
        assert_eq!(report.unpolled_declared_queues, None);
    }

    #[test]
    fn active_worker_with_matching_queue_and_shard_covers() {
        let worker = worker_row(
            WorkerStatus::Active,
            WorkerHealth::Healthy,
            &[0],
            &["orphan_queue"],
        );
        assert!(worker_covers_queue(&worker, "orphan_queue", 0));
    }

    #[test]
    fn draining_worker_still_covers_ac1() {
        // AC1: Draining counts as covering, only Stopped fails to cover.
        let worker = worker_row(
            WorkerStatus::Draining,
            WorkerHealth::Healthy,
            &[0],
            &["orphan_queue"],
        );
        assert!(worker_covers_queue(&worker, "orphan_queue", 0));
    }

    #[test]
    fn stopped_worker_does_not_cover() {
        let worker = worker_row(
            WorkerStatus::Stopped,
            WorkerHealth::Healthy,
            &[0],
            &["orphan_queue"],
        );
        assert!(!worker_covers_queue(&worker, "orphan_queue", 0));
    }

    #[test]
    fn stale_worker_does_not_cover() {
        let worker = worker_row(
            WorkerStatus::Active,
            WorkerHealth::Stale,
            &[0],
            &["orphan_queue"],
        );
        assert!(!worker_covers_queue(&worker, "orphan_queue", 0));
    }

    #[test]
    fn worker_on_different_shard_does_not_cover() {
        let worker = worker_row(
            WorkerStatus::Active,
            WorkerHealth::Healthy,
            &[1],
            &["orphan_queue"],
        );
        assert!(!worker_covers_queue(&worker, "orphan_queue", 0));
    }

    #[test]
    fn legacy_worker_with_empty_shard_assignments_covers_shard_zero() {
        // A `Worker::run` legacy single-shard worker (no explicit
        // `shard_assignments`) registers with a literal `[]`. Its poll loop
        // falls back to the default pool and claims work from whatever
        // database that pool points at. This check must do the same.
        // Otherwise every queue a healthy legacy worker polls is falsely
        // reported uncovered.
        let worker = worker_row(
            WorkerStatus::Active,
            WorkerHealth::Healthy,
            &[],
            &["orphan_queue"],
        );
        assert!(worker_covers_queue(&worker, "orphan_queue", 0));
    }

    #[test]
    fn legacy_worker_with_empty_shard_assignments_covers_a_nonzero_shard_too() {
        // The empty-array normalization must NOT be hardcoded to shard 0.
        // Only `observe_shard` calls `worker_covers_queue`, with a
        // worker/shard_id pair scoped to that shard's own connection. So an
        // empty-array worker found there covers whatever `shard_id` is
        // evaluated. That includes a single or default shard numbered other
        // than 0 (issue #774). A worker row is the same from any shard. Only
        // the `shard_id` argument changes here. It stands in for the shard
        // connection that produced the row.
        let worker = worker_row(
            WorkerStatus::Active,
            WorkerHealth::Healthy,
            &[],
            &["orphan_queue"],
        );
        assert!(worker_covers_queue(&worker, "orphan_queue", 1));
    }

    #[test]
    fn worker_without_the_queue_does_not_cover() {
        let worker = worker_row(
            WorkerStatus::Active,
            WorkerHealth::Healthy,
            &[0],
            &["other_queue"],
        );
        assert!(!worker_covers_queue(&worker, "orphan_queue", 0));
    }

    // ── AC2: coverage means a poller exists, not that capacity is free ──

    fn worker_row_saturated(
        status: WorkerStatus,
        health: WorkerHealth,
        shard_assignments: &[i64],
        queues: &[&str],
    ) -> WorkerRow {
        let mut worker = worker_row(status, health, shard_assignments, queues);
        worker.worker.max_concurrency = 3;
        worker.worker.in_flight_count = 3;
        worker
    }

    #[test]
    fn saturated_worker_still_covers_ac2() {
        // AC2: "coverage means a poller exists, not capacity is available".
        // A worker fully saturated at max_concurrency must still count as
        // a live poller — utilization is #531/#742's job, not this check's.
        let worker = worker_row_saturated(
            WorkerStatus::Active,
            WorkerHealth::Healthy,
            &[0],
            &["orphan_queue"],
        );
        assert_eq!(worker.worker.in_flight_count, worker.worker.max_concurrency);
        assert!(worker_covers_queue(&worker, "orphan_queue", 0));
    }

    // ── AC5: coverage is orthogonal to build-id compatibility (#171) ────

    fn worker_row_with_build(
        status: WorkerStatus,
        health: WorkerHealth,
        shard_assignments: &[i64],
        queues: &[&str],
        build_id: &str,
    ) -> WorkerRow {
        let mut worker = worker_row(status, health, shard_assignments, queues);
        worker.worker.build_id = build_id.to_string();
        worker
    }

    #[test]
    fn build_incompatible_worker_still_covers_ac5() {
        // AC5: this check answers "does any live worker poll this queue at
        // all". Build compatibility with the pending task's
        // `required_build_id` belongs to `build_reachability` (#171).
        // `worker_covers_queue` must never consult `build_id`, so an
        // incompatible build still covers.
        let worker = worker_row_with_build(
            WorkerStatus::Active,
            WorkerHealth::Healthy,
            &[0],
            &["orphan_queue"],
            "some-incompatible-build-sha",
        );
        assert!(worker_covers_queue(&worker, "orphan_queue", 0));
    }

    // ── excluded_paused_queues: partition_uncovered_and_paused + merge ──

    fn pending_demand(queue_name: &str, pending_count: i64) -> PendingQueueDemand {
        PendingQueueDemand {
            queue_name: queue_name.to_string(),
            pending_count,
            sample_task_ids: Vec::new(),
            sample_execution_ids: Vec::new(),
        }
    }

    #[test]
    fn partition_excludes_paused_queues_from_uncovered_rows() {
        let pending = vec![
            pending_demand("paused_q", 5),
            pending_demand("uncovered_q", 3),
        ];
        let (rows, paused_uncovered) =
            partition_uncovered_and_paused(pending, &[], &["paused_q".to_string()].into(), 0);

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].queue_name, "uncovered_q");
        assert_eq!(
            paused_uncovered,
            BTreeSet::from(["paused_q".to_string()]),
            "a paused, pollerless queue must be recorded in the side-channel"
        );
    }

    #[test]
    fn partition_paused_and_covered_queue_is_reported_nowhere() {
        // A paused queue with a live poller has nothing to report. It would
        // not be uncovered even if it were unpaused now.
        let pending = vec![pending_demand("paused_covered_q", 5)];
        let worker = worker_row(
            WorkerStatus::Active,
            WorkerHealth::Healthy,
            &[0],
            &["paused_covered_q"],
        );
        let (rows, paused_uncovered) = partition_uncovered_and_paused(
            pending,
            &[worker],
            &["paused_covered_q".to_string()].into(),
            0,
        );

        assert!(rows.is_empty());
        assert!(
            paused_uncovered.is_empty(),
            "a paused-but-covered queue must not appear in excluded_paused_queues"
        );
    }

    #[test]
    fn partition_unpaused_and_covered_queue_is_reported_nowhere() {
        let pending = vec![pending_demand("covered_q", 5)];
        let worker = worker_row(
            WorkerStatus::Active,
            WorkerHealth::Healthy,
            &[0],
            &["covered_q"],
        );
        let (rows, paused_uncovered) =
            partition_uncovered_and_paused(pending, &[worker], &BTreeSet::new(), 0);

        assert!(rows.is_empty());
        assert!(paused_uncovered.is_empty());
    }

    #[test]
    fn partition_single_pending_demand_uses_the_direct_scan_and_still_reports_uncovered() {
        // `pending.len() == 1` (a `?queue_name=` filtered request) takes
        // the direct-scan path, not the indexed one. Exercise it with a
        // genuinely-uncovered result, not just the covered cases above.
        let pending = vec![pending_demand("typo_queue", 7)];
        let worker = worker_row(
            WorkerStatus::Active,
            WorkerHealth::Healthy,
            &[0],
            &["other_queue"],
        );
        let (rows, paused_uncovered) =
            partition_uncovered_and_paused(pending, &[worker], &BTreeSet::new(), 0);

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].queue_name, "typo_queue");
        assert!(paused_uncovered.is_empty());
    }

    #[test]
    fn partition_empty_pending_is_empty_on_either_path() {
        let (rows, paused_uncovered) =
            partition_uncovered_and_paused(Vec::new(), &[], &BTreeSet::new(), 0);
        assert!(rows.is_empty());
        assert!(paused_uncovered.is_empty());
    }

    #[test]
    fn merge_queue_name_sets_dedups_and_sorts_across_shards() {
        let shard0: BTreeSet<String> = ["zeta_paused", "alpha_paused"]
            .into_iter()
            .map(String::from)
            .collect();
        let shard1: BTreeSet<String> = ["alpha_paused", "beta_paused"]
            .into_iter()
            .map(String::from)
            .collect();

        let merged = merge_queue_name_sets(vec![shard0, shard1]);

        assert_eq!(merged, vec!["alpha_paused", "beta_paused", "zeta_paused"]);
    }

    #[test]
    fn merge_queue_name_sets_empty_input_is_empty() {
        assert_eq!(
            merge_queue_name_sets(Vec::new()),
            [] as [std::string::String; 0]
        );
        assert_eq!(
            merge_queue_name_sets(vec![BTreeSet::new()]),
            [] as [std::string::String; 0]
        );
    }

    // ── QueueCoverageQuery::from_query_pairs (AC8) ──────────────────────

    #[test]
    fn from_query_pairs_empty_input_is_default() {
        let query = QueueCoverageQuery::from_query_pairs(&[]);
        assert_eq!(query.queue_name, None);
    }

    #[test]
    fn from_query_pairs_ignores_unknown_keys() {
        // Unknown keys are ignored rather than rejected, matching every
        // other `from_query_pairs` implementation in this codebase — never
        // the derive-extractor's blanket "unknown field" 400.
        let pairs = vec![("bogus_param".to_string(), "value".to_string())];
        let query = QueueCoverageQuery::from_query_pairs(&pairs);
        assert_eq!(query.queue_name, None);
    }

    #[test]
    fn from_query_pairs_duplicate_key_last_value_wins() {
        // A repeated `queue_name` resolves last-value-wins, never a 400. This
        // fixes the pre-hardening AC8 regression. The derive-based extractor
        // rejected a duplicate key with a `text/plain` body, not the required
        // JSON error shape.
        let pairs = vec![
            ("queue_name".to_string(), "first".to_string()),
            ("queue_name".to_string(), "second".to_string()),
        ];
        let query = QueueCoverageQuery::from_query_pairs(&pairs);
        assert_eq!(query.queue_name.as_deref(), Some("second"));
    }

    #[test]
    fn from_query_pairs_empty_string_value_normalizes_to_no_filter() {
        // Only the literal empty string means "no filter" -- see the
        // exact-match rationale on `from_query_pairs` itself.
        let pairs = vec![("queue_name".to_string(), String::new())];
        let query = QueueCoverageQuery::from_query_pairs(&pairs);
        assert_eq!(query.queue_name, None);
    }

    #[test]
    fn from_query_pairs_whitespace_only_value_is_preserved_as_exact_filter() {
        // A whitespace-only value is NOT normalized away. `with_queues`
        // permits an all-whitespace queue name; it rejects only the
        // exactly-empty string. Dropping this filter would make such a queue
        // impossible to query. It would also silently widen the filter to
        // "match every queue".
        let pairs = vec![("queue_name".to_string(), "   ".to_string())];
        let query = QueueCoverageQuery::from_query_pairs(&pairs);
        assert_eq!(query.queue_name.as_deref(), Some("   "));
    }

    #[test]
    fn from_query_pairs_preserves_surrounding_whitespace() {
        // Surrounding whitespace is preserved verbatim, not trimmed. A queue
        // registered as " email-workers " is unusual but valid under
        // `with_queues`. It must be filterable by its exact name.
        let pairs = vec![("queue_name".to_string(), "  email-workers  ".to_string())];
        let query = QueueCoverageQuery::from_query_pairs(&pairs);
        assert_eq!(query.queue_name.as_deref(), Some("  email-workers  "));
    }

    // ── parse_raw_query_pairs_strict (issue #774 review) ────────────────
    //
    // The generic decoding tests moved to `crate::strict_query`'s own test
    // module (issue #1151, extraction). Only the test below stays here: it
    // exercises the queue_coverage-specific integration between the shared
    // strict decoder and `QueueCoverageQuery::from_query_pairs`.

    #[test]
    fn parse_raw_query_pairs_strict_duplicate_and_unknown_keys_survive_to_from_query_pairs() {
        // The strict decoder itself must not reject a duplicate/unknown
        // key -- that is `QueueCoverageQuery::from_query_pairs`'s job (last-
        // value-wins / ignore), matching `duplicate_and_unknown_query_params_do_not_400`.
        let pairs = parse_raw_query_pairs_strict(
            "queue_name=typo_queue_a&queue_name=typo_queue_b&unknown_param=1",
        )
        .expect("well-formed UTF-8 pairs must parse");
        let query = QueueCoverageQuery::from_query_pairs(&pairs);
        assert_eq!(query.queue_name.as_deref(), Some("typo_queue_b"));
    }
}
