//! Outlier detection state: peer views, flags, the probe and the outlier tick.

use super::task_stats::{
    SnapshotWrite, capture_task_stats, load_live_worker_task_stats, prune_worker_task_stats,
    write_task_stats_snapshot,
};
use crate::error::HarvestResult;
use crate::telemetry::MetricsRecorder;
use crate::worker_outlier::{
    OutlierConfig, OutlierDimension, TaskOutcomeWindow, WorkerTaskStats, outlier_dimensions,
};
use diesel_async::AsyncPgConnection;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// How long a task-stats row outlives its last write (issue #1815).
///
/// A worker with a random id leaves an orphan row each time it restarts, and
/// nothing deletes its `harvest_workers` row. The outlier tick prunes rows
/// older than this, so the table stays bounded by the live fleet. A fleet with
/// a slower heartbeat keeps rows for its freshness window instead.
pub const WORKER_TASK_STATS_RETENTION: Duration = Duration::from_secs(3600);

/// The live peer rows that each shard heartbeat of one worker read last
/// (issue #1815).
///
/// Each shard heartbeat of a worker compares the worker over the rows that
/// every shard heartbeat stored here. So a peer that lives on another of the
/// worker's shards still counts, and all heartbeats see the same peer set. A
/// slot expires when its shard heartbeat stops reading, so a lost shard cannot
/// keep stale peers alive.
#[derive(Debug, Default)]
pub struct ShardPeerViews(
    pub(super) Mutex<BTreeMap<usize, (std::time::Instant, Vec<LiveWorkerTaskStats>)>>,
);

impl ShardPeerViews {
    fn slots(
        &self,
    ) -> std::sync::MutexGuard<
        '_,
        std::collections::BTreeMap<usize, (std::time::Instant, Vec<LiveWorkerTaskStats>)>,
    > {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Replace the rows that shard heartbeat `slot` read now.
    pub fn store(&self, slot: usize, rows: Vec<LiveWorkerTaskStats>) {
        self.store_at(slot, std::time::Instant::now(), rows);
    }

    /// Replace the rows that shard heartbeat `slot` read at `at`.
    pub fn store_at(&self, slot: usize, at: std::time::Instant, rows: Vec<LiveWorkerTaskStats>) {
        self.slots().insert(slot, (at, rows));
    }

    /// Drop the rows of `slot`, for example after its shard heartbeat fails.
    pub fn clear(&self, slot: usize) {
        self.slots().remove(&slot);
    }

    /// Drop the rows of `slot`. When no other slot holds rows stored within
    /// `max_age`, run `on_idle`.
    ///
    /// `on_idle` runs under the slot lock. So when the last two slots release
    /// at once, at least one of them sees no fresh slot left. A tick that
    /// stores a view also publishes under this lock, so a clear cannot
    /// overwrite a verdict from a newer view.
    #[allow(clippy::significant_drop_tightening)]
    pub fn release(&self, slot: usize, max_age: Duration, on_idle: impl FnOnce()) {
        let now = std::time::Instant::now();
        let mut slots = self.slots();
        slots.remove(&slot);
        let idle = !slots
            .values()
            .any(|(at, _)| now.saturating_duration_since(*at) <= max_age);
        if idle {
            on_idle();
        }
    }

    /// Replace the rows of `slot`, then pass the merged rows to `then` and
    /// return its result.
    ///
    /// `then` runs under the slot lock. The heartbeats of one worker then
    /// publish in the order in which they store, so the last verdict comes
    /// from the newest view.
    #[allow(clippy::significant_drop_tightening)]
    pub fn store_then<R>(
        &self,
        slot: usize,
        rows: Vec<LiveWorkerTaskStats>,
        max_age: Duration,
        then: impl FnOnce(&[LiveWorkerTaskStats]) -> R,
    ) -> R {
        let now = std::time::Instant::now();
        let mut slots = self.slots();
        slots.insert(slot, (now, rows));
        let merged = Self::merge(&slots, now, max_age);
        then(&merged)
    }

    /// The rows of every slot stored within `max_age`, one per worker. When
    /// two shards hold a row for the same worker, the newest row wins.
    #[must_use]
    pub fn merged(&self, max_age: Duration) -> Vec<LiveWorkerTaskStats> {
        Self::merge(&self.slots(), std::time::Instant::now(), max_age)
    }

    fn merge(
        slots: &std::collections::BTreeMap<usize, (std::time::Instant, Vec<LiveWorkerTaskStats>)>,
        now: std::time::Instant,
        max_age: Duration,
    ) -> Vec<LiveWorkerTaskStats> {
        let mut by_worker: std::collections::BTreeMap<String, LiveWorkerTaskStats> =
            std::collections::BTreeMap::new();
        let fresh = slots
            .values()
            .filter(|(at, _)| now.saturating_duration_since(*at) <= max_age)
            .flat_map(|(_, rows)| rows.iter());
        for row in fresh {
            match by_worker.get(&row.worker_id) {
                Some(kept) if !row.is_fresher_than(kept) => {}
                _ => {
                    by_worker.insert(row.worker_id.clone(), row.clone());
                }
            }
        }
        by_worker.into_values().collect()
    }
}

/// The outlier verdicts of the local workers that share one recorder (issue
/// #1815).
///
/// The gauge has no worker label, and two `Worker`s in one process can share
/// one recorder. The gauge therefore reports the OR of their verdicts. A
/// healthy worker's tick then cannot clear a sick worker's flag.
#[derive(Debug, Default)]
pub struct ProcessOutlierFlags(Mutex<std::collections::HashMap<String, Vec<OutlierDimension>>>);

impl ProcessOutlierFlags {
    /// The instance that every worker using `metrics` shares.
    ///
    /// Workers that share a recorder share one gauge, so they share one set of
    /// verdicts. A runtime with its own recorder gets its own set, so one
    /// runtime's sick worker cannot raise another runtime's gauge.
    ///
    /// The registry holds each set weakly. A set lives while a probe holds it,
    /// and each probe also holds its recorder. So a live set's key cannot be
    /// reused, and a stopped runtime's set leaves the registry.
    #[must_use]
    pub fn for_recorder(metrics: &Arc<dyn MetricsRecorder>) -> Arc<Self> {
        static BY_RECORDER: std::sync::LazyLock<
            Mutex<std::collections::HashMap<usize, std::sync::Weak<ProcessOutlierFlags>>>,
        > = std::sync::LazyLock::new(Mutex::default);
        let mut by_recorder = BY_RECORDER
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        by_recorder.retain(|_, flags| flags.strong_count() > 0);
        let key = crate::telemetry::recorder_key(metrics);
        if let Some(flags) = by_recorder.get(&key).and_then(std::sync::Weak::upgrade) {
            return flags;
        }
        let flags = Arc::new(Self::default());
        by_recorder.insert(key, Arc::downgrade(&flags));
        drop(by_recorder);
        flags
    }

    /// Record `worker_id`'s verdict and return the dimensions on which any
    /// local worker is an outlier.
    #[must_use]
    pub fn set(&self, worker_id: &str, flagged: &[OutlierDimension]) -> Vec<OutlierDimension> {
        self.update(worker_id, Some(flagged), |_| {})
    }

    /// Forget `worker_id`, for example when its heartbeat stops, and return
    /// the dimensions on which any remaining local worker is an outlier.
    #[must_use]
    pub fn remove(&self, worker_id: &str) -> Vec<OutlierDimension> {
        self.update(worker_id, None, |_| {})
    }

    /// Set (`Some`) or forget (`None`) `worker_id`'s verdict, then pass the OR
    /// of all verdicts to `emit` and return it.
    ///
    /// `emit` runs while the lock is held. Two workers that update at once
    /// then emit in the order of their updates, so a stale 0 cannot overwrite
    /// a newer 1.
    #[allow(clippy::significant_drop_tightening)]
    pub fn update(
        &self,
        worker_id: &str,
        flagged: Option<&[OutlierDimension]>,
        emit: impl FnOnce(&[OutlierDimension]),
    ) -> Vec<OutlierDimension> {
        let mut verdicts = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match flagged {
            Some(flagged) => {
                verdicts.insert(worker_id.to_owned(), flagged.to_vec());
            }
            None => {
                verdicts.remove(worker_id);
            }
        }
        let any: Vec<OutlierDimension> = OutlierDimension::ALL
            .into_iter()
            .filter(|d| verdicts.values().any(|v| v.contains(d)))
            .collect();
        emit(&any);
        any
    }
}

/// What the liveness heartbeat needs to publish task stats and to flag this
/// worker as an outlier (issue #1815).
#[derive(Clone)]
pub struct OutlierProbe {
    /// This worker's rolling task window.
    pub window: Arc<TaskOutcomeWindow>,
    /// Receives the outlier gauge.
    pub metrics: Arc<dyn MetricsRecorder>,
    /// The detection thresholds.
    pub config: OutlierConfig,
    /// A peer whose heartbeat or stats are older than this is not compared.
    pub fleet_stale_secs: i64,
    /// This worker's cohort key, from [`worker_cohort`](crate::workers::worker_cohort). The
    /// heartbeat reads only the peers in this cohort. See [`OutlierProbe::cohort_key`].
    pub cohort: String,
    /// The worker's payload codecs. [`OutlierProbe::cohort_key`] adds their
    /// registered key ids on every tick, because a reload can change them.
    pub codecs: Option<crate::payload_codec::PayloadCodecs>,
    /// Whether this heartbeat compares the worker and sets the gauge.
    ///
    /// A multi-shard worker runs one heartbeat per shard, and each one
    /// compares. They all merge the same peer set from `shard_peers`, so the
    /// unlabelled gauge does not flap between peer sets. When one shard fails,
    /// a healthy shard keeps the verdict live.
    pub compare: bool,
    /// This heartbeat's slot in `shard_peers`, one slot per shard.
    pub slot: usize,
    /// The peer rows of all this worker's shard heartbeats.
    pub shard_peers: Arc<ShardPeerViews>,
    /// The verdicts of every local worker that shares `metrics`. Use
    /// [`ProcessOutlierFlags::for_recorder`] outside tests.
    pub process_flags: Arc<ProcessOutlierFlags>,
}

impl std::fmt::Debug for OutlierProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutlierProbe")
            .field("config", &self.config)
            .field("fleet_stale_secs", &self.fleet_stale_secs)
            .field("cohort", &self.cohort)
            .field("codecs", &self.codecs.is_some())
            .field("compare", &self.compare)
            .field("slot", &self.slot)
            .finish_non_exhaustive()
    }
}

impl OutlierProbe {
    /// Enter the window into this probe's cohort, before any task runs
    /// (issue #1815).
    ///
    /// A codec reload before the first heartbeat then changes the cohort, and
    /// the window drops the samples taken before it.
    #[must_use]
    pub fn seeded(self) -> Self {
        let (cohort, epoch) = self.cohort_and_epoch();
        self.window.enter_cohort_at(&cohort, epoch);
        self
    }

    /// The cohort key this tick writes and reads (issue #1815).
    ///
    /// It is [`OutlierProbe::cohort`] with the codecs' registered key ids
    /// and active key id added. A worker cannot decode a payload under a key
    /// id it lacks, so the ids are part of the cohort. The active key encodes
    /// new payloads. A reload can register, retire or activate a key while the
    /// worker runs, so they are read now, not at startup.
    #[must_use]
    pub fn cohort_key(&self) -> String {
        self.cohort_and_epoch().0
    }

    /// [`Self::cohort_key`] and the epoch of the last codec key change, from
    /// one read (issue #1815).
    ///
    /// The codec registry stamps each key change when it happens. The window
    /// then keeps a task dispatched after the change, even when this tick
    /// notices the change later. A change back to an earlier key still moves
    /// the epoch.
    #[must_use]
    pub fn cohort_and_epoch(&self) -> (String, crate::worker_outlier::CohortEpoch) {
        let Some(codecs) = &self.codecs else {
            return (
                self.cohort.clone(),
                crate::worker_outlier::CohortEpoch::default(),
            );
        };
        let state = codecs.key_state();
        let epoch = crate::worker_outlier::CohortEpoch {
            generation: state.epoch.generation,
            changed_at: state.epoch.changed_at,
        };
        (self.key_with_codecs(codecs, &state), epoch)
    }

    /// [`OutlierProbe::cohort`] with the codec ids and `state` added.
    fn key_with_codecs(
        &self,
        codecs: &crate::payload_codec::PayloadCodecs,
        state: &crate::payload_codec::KeyState,
    ) -> String {
        match serde_json::from_str::<serde_json::Value>(&self.cohort) {
            Ok(serde_json::Value::Object(mut key)) => {
                // A worker decodes only the codecs it has registered. One
                // without a peer's codec fails that peer's history.
                key.insert(
                    "codec_ids".to_owned(),
                    serde_json::json!(codecs.codec_ids()),
                );
                key.insert(
                    "default_codec_id".to_owned(),
                    serde_json::json!(codecs.default_codec_id()),
                );
                // The active key encodes new payloads, so an activation
                // changes how this worker runs a task. One read gives a pair
                // that the registry held at one time.
                key.insert(
                    "codec_key_ids".to_owned(),
                    serde_json::json!(state.registered),
                );
                key.insert(
                    "active_codec_key_id".to_owned(),
                    serde_json::json!(state.active),
                );
                serde_json::Value::Object(key).to_string()
            }
            _ => self.cohort.clone(),
        }
    }

    /// Record `flagged` as this worker's verdict and set the gauge to the OR
    /// of every local worker's verdict.
    fn publish(&self, worker_id: &str, flagged: &[OutlierDimension]) {
        let _ = self
            .process_flags
            .update(worker_id, Some(flagged), |any| self.emit(any));
    }

    /// A slot older than this belongs to a shard heartbeat that stopped
    /// reading, so the comparison leaves its rows out.
    fn view_max_age(&self) -> Duration {
        Duration::from_secs(u64::try_from(self.fleet_stale_secs).unwrap_or(0))
    }

    fn emit(&self, any: &[OutlierDimension]) {
        for dimension in OutlierDimension::ALL {
            self.metrics
                .record_worker_outlier(dimension, any.contains(&dimension));
        }
    }

    /// Drop this heartbeat's peer rows. When no shard heartbeat of this
    /// worker holds fresh rows, also clear the verdict and refresh the gauge.
    ///
    /// A tick that cannot compare calls this. A healthy shard heartbeat keeps
    /// the verdict live. With none left, an unknown state reads as "not an
    /// outlier", so a stale 1 cannot keep an alert firing.
    pub fn clear_gauge(&self, worker_id: &str) {
        self.shard_peers
            .release(self.slot, self.view_max_age(), || {
                if self.compare {
                    self.publish(worker_id, &[]);
                }
            });
    }

    /// Drop this heartbeat's peer rows when it stops. The last heartbeat of
    /// this worker to stop also forgets its verdict and refreshes the gauge.
    ///
    /// A stopped worker then cannot keep the process-wide OR at 1.
    pub fn retire(&self, worker_id: &str) {
        self.shard_peers
            .release(self.slot, self.view_max_age(), || {
                if self.compare {
                    let _ = self
                        .process_flags
                        .update(worker_id, None, |any| self.emit(any));
                }
            });
    }
}

/// Retires a worker's outlier verdict when the heartbeat future drops
/// (issue #1815).
///
/// An owner can abort the heartbeat task, so its loop does not always reach
/// its end. The drop still runs, so the verdict is always retired.
pub(super) struct RetireOnDrop {
    probe: OutlierProbe,
    worker_id: String,
}

impl RetireOnDrop {
    pub(super) const fn new(probe: OutlierProbe, worker_id: String) -> Self {
        Self { probe, worker_id }
    }
}

impl Drop for RetireOnDrop {
    fn drop(&mut self) {
        self.probe.retire(&self.worker_id);
    }
}

/// One live worker's published task stats (issue #1815).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveWorkerTaskStats {
    /// The worker id.
    pub worker_id: String,
    /// The worker's cohort key, from [`worker_cohort`](crate::workers::worker_cohort).
    ///
    /// Workers in one cohort poll the same queues with the same weights. They
    /// also share a build, labels and slots per task kind, so they do the same
    /// work. A
    /// worker is compared only with peers in its own cohort.
    pub cohort: String,
    /// The published snapshot.
    pub stats: WorkerTaskStats,
    /// The worker's own snapshot sequence, from [`next_snapshot_seq`].
    ///
    /// Only the worker writes it. So two rows of one worker on two shards
    /// compare correctly, even when the shard database clocks differ.
    pub snapshot_seq: i64,
}

impl LiveWorkerTaskStats {
    /// Whether `self` should replace `kept` as a worker's snapshot: the newer
    /// one wins. A window shrinks as old samples expire, so the newer snapshot
    /// can hold fewer tasks and still be the correct one.
    #[must_use]
    pub const fn is_fresher_than(&self, kept: &Self) -> bool {
        self.snapshot_seq > kept.snapshot_seq
    }
}

/// The next task-stats snapshot sequence of this process (issue #1815).
///
/// The sequence starts at the host clock in microseconds and then counts up
/// by one. So it rises within a process, even if the host clock steps back.
/// Only one worker's rows are compared with each other, so hosts need not
/// agree.
///
/// A restarted worker can keep its id and start below the rows of its
/// previous process. [`upsert_worker_task_stats`](crate::workers::upsert_worker_task_stats)
/// therefore stores a value above the old row, and [`observe_snapshot_seq`] moves the counter above
/// it.
pub fn next_snapshot_seq() -> i64 {
    SNAPSHOT_SEQ.fetch_add(1, Ordering::Relaxed)
}

/// Move the snapshot sequence above `stored`, a value already in a stats row
/// (issue #1815).
///
/// Every later snapshot of this process then outranks that row on every shard.
pub fn observe_snapshot_seq(stored: i64) {
    SNAPSHOT_SEQ.fetch_max(stored.saturating_add(1), Ordering::Relaxed);
}

pub(super) static SNAPSHOT_SEQ: std::sync::LazyLock<std::sync::atomic::AtomicI64> =
    std::sync::LazyLock::new(|| {
        let micros = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_micros());
        std::sync::atomic::AtomicI64::new(i64::try_from(micros).unwrap_or(0))
    });

/// Publish this worker's task stats and run one outlier tick (issue #1815).
///
/// The tick prunes old rows and reads the live peers into
/// `probe.shard_peers`. When `probe.compare` holds, it then compares the
/// worker with the peers of all its shards and sets the outlier gauge.
///
/// The comparison merges the peer rows of all this worker's shards. It uses
/// only peers in the worker's own queue cohort. A draining worker, or a worker
/// missing from the live set, is not an outlier. The gauge reports the OR of
/// every local worker's verdict, on every dimension. With metrics off, the
/// tick publishes and prunes, and skips the peer read.
///
/// Returns the dimensions on which this worker is an outlier.
///
/// # Errors
///
/// Returns [`HarvestError`](crate::error::HarvestError) on database failure. The caller then clears
/// the verdict with [`OutlierProbe::clear_gauge`].
pub async fn run_outlier_tick(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    probe: &OutlierProbe,
    draining: bool,
) -> HarvestResult<Vec<OutlierDimension>> {
    // A row of the worker's previous process can hold a higher sequence. The
    // first write then moves the counter above it, and a fresh capture follows.
    let mut cohort = None;
    for _ in 0..2 {
        let Some((key, own, seq)) = capture_task_stats(&probe.window, || probe.cohort_and_epoch())
        else {
            cohort = None;
            break;
        };
        let write = write_task_stats_snapshot(conn, worker_id, &key, &own, seq).await?;
        cohort = Some(key);
        if write != SnapshotWrite::Foreign {
            break;
        }
    }
    // Every shard heartbeat prunes its own database, whether it compares or not.
    prune_worker_task_stats(conn, probe.fleet_stale_secs).await?;
    // The codec keys did not hold during the capture, so this tick has no
    // cohort to compare in. It clears its view like a failed tick. The next
    // tick captures again.
    let Some(cohort) = cohort else {
        probe.clear_gauge(worker_id);
        return Ok(Vec::new());
    };
    if !probe.metrics.is_enabled() {
        return Ok(Vec::new());
    }
    let live = load_live_worker_task_stats(conn, probe.fleet_stale_secs, Some(&cohort)).await?;
    if !probe.compare {
        probe.shard_peers.store(probe.slot, live);
        return Ok(Vec::new());
    }
    let flagged = probe
        .shard_peers
        .store_then(probe.slot, live, probe.view_max_age(), |live| {
            let flagged = if draining {
                Vec::new()
            } else {
                live.iter()
                    .find(|row| row.worker_id == worker_id)
                    .map(|me| {
                        let peers: Vec<WorkerTaskStats> = live
                            .iter()
                            .filter(|row| row.worker_id != worker_id && row.cohort == me.cohort)
                            .map(|row| row.stats)
                            .collect();
                        // The newest self row, which a sibling shard
                        // heartbeat can hold, not this tick's own capture.
                        outlier_dimensions(&me.stats, &peers, &probe.config)
                    })
                    .unwrap_or_default()
            };
            probe.publish(worker_id, &flagged);
            flagged
        });
    Ok(flagged)
}
