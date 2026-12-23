//! Worker fleet registry — liveness tracking, heartbeat, and fleet queries.
//!
//! Each `Worker` registers a row in `harvest_workers` on startup, upserts
//! `last_heartbeat_at` and `in_flight_count` on a regular interval, and
//! transitions through `Active → Draining → Stopped` on graceful shutdown.
//!
//! The API layer queries this table (per-shard) to surface fleet status to
//! operators via the management HTTP routes.

mod cohort;
mod drain;
mod filters;
mod fleet;
mod heartbeat;
mod outlier;
mod registration;
mod status;
mod task_stats;
#[cfg(test)]
mod tests;

pub(crate) use cohort::duration_key;
pub use cohort::{CohortPolicy, ExecutionPolicy, PayloadPolicy, SlotPolicy, worker_cohort};
pub use drain::{
    DrainOutcome, DrainPreviewItem, DrainResponse, PinnedExecutionRow, drain_outcome_for,
    drain_preview, list_pinned_executions, preview_item_from_row, read_draining_worker_deadline,
    read_worker_drain_deadline, read_worker_status, request_drain,
};
pub use filters::{
    WorkerFilters, apply_worker_filters, parse_worker_filters, shard_assignments_cover,
    shard_assignments_cover_from_source,
};
pub use fleet::{
    FleetHealth, LiveWorker, WorkerRow, fleet_health, get_worker, list_workers,
    live_workers_on_queue, live_workers_on_queue_query,
};
pub use heartbeat::{compute_in_flight, do_heartbeat_tick, local_hostname, spawn_worker_heartbeat};
pub use outlier::{
    LiveWorkerTaskStats, OutlierProbe, ProcessOutlierFlags, ShardPeerViews,
    WORKER_TASK_STATS_RETENTION, next_snapshot_seq, observe_snapshot_seq, run_outlier_tick,
};
pub use registration::{
    WorkerRegistration, heartbeat_worker, heartbeat_worker_status, register_worker,
    register_worker_and_clear_stale_miss_evidence, restore_stopped_worker_row,
    touch_worker_liveness,
};
pub use status::{WorkerHealth, WorkerStatus, transition_status};
pub use task_stats::{
    SnapshotWrite, capture_task_stats, load_live_worker_task_stats,
    load_live_worker_task_stats_per_cohort, prune_worker_task_stats, upsert_worker_task_stats,
    write_task_stats_snapshot,
};
