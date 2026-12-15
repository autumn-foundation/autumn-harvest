//! DAG scheduler and runtime execution.

mod backfill;
mod buffered_drain;
mod cadence;
mod dag_schedule;
mod failure_counter;
mod fire;
mod fire_id;
mod name_holder;
mod overdue;
mod registration;
mod registration_backoff;
mod routing;
mod runtime;
mod schedule_rows;
mod stale_dag;
#[cfg(test)]
mod tests;
mod tick;
mod tick_one;
mod update;

// The pure plans live in `schedule_plan`, so the `SQLite` backend shares them.
use crate::schedule_plan::catchup;
use crate::schedule_plan::overlap;

/// Validate a [`Schedule`](crate::policy::Schedule) at creation time.
///
/// Returns `Err` if the schedule is a `Cron` variant whose expression cannot be
/// parsed by `croner`. `Interval` and `Manual` schedules are always valid.
// Re-exported so callers can reach it via the `scheduler` module path, which
// is where it lived before being moved to `policy` for feature-gate reasons.
pub use crate::policy::validate_schedule;
pub use crate::schedule_patch::WorkflowSchedulePatch;
pub use backfill::BackfillPlanError;
pub use backfill::DEFAULT_BACKFILL_MAX_COUNT;
pub use backfill::plan_backfill_timestamps;
pub use dag_schedule::ensure_dag_schedule;
pub use dag_schedule::trigger_unified_dag;
pub(crate) use failure_counter::maybe_increment_schedule_failure_counter;
pub(crate) use failure_counter::maybe_reset_schedule_failure_counter;
pub use fire::claim_and_fire_workflow_schedule;
pub use fire::due_workflow_schedules;
pub use fire_id::legacy_scheduled_workflow_id;
pub use fire_id::next_run_after_pub;
pub use fire_id::parse_schedule_from_expr_pub;
pub use fire_id::scheduled_workflow_id_pub;
pub use name_holder::release_squatted_workflow_name;
pub use overdue::OverdueInputs;
pub use overdue::OverdueSample;
pub use overdue::OverdueSamplePass;
pub use overdue::OverdueVerdict;
pub use overdue::overdue_schedule_pass;
pub use overdue::overdue_schedule_samples;
pub use overdue::resolve_effective_fire_at;
pub use overdue::resolve_effective_fire_at_pure;
pub use overdue::sample_overdue_schedules;
pub use overdue::schedule_overdue;
pub use overdue::schedule_running_basis;
pub use overdue::schedule_running_basis_batch;
pub use overlap::ALLOW_ALL_MAX_STARTS_PER_TICK;
pub use overlap::parse_buffered_runs_pub;
pub use registration::ShardFiringDecision;
pub use registration::register_schedules;
pub use registration::register_workflow_schedules;
pub use registration::register_workflow_schedules_for_shard;
pub use registration::register_workflow_schedules_for_shard_with_codecs;
pub use registration::register_workflow_schedules_with_codecs;
pub use registration::registration_backoff_key;
pub(crate) use registration::wait_for_registration_lock;
pub use registration_backoff::REGISTRATION_LOCK_KEY;
pub use registration_backoff::ScheduleRegistrationBackoff;
pub use registration_backoff::registration_lock_stmt;
pub use runtime::DagCatalog;
pub use runtime::PreparedScheduler;
pub use runtime::RegisteredDag;
pub use runtime::SCHEDULER_TICK_INTERVAL;
pub use runtime::SchedulerMonitor;
pub use runtime::SchedulerRuntime;
pub use runtime::SchedulerSnapshot;
pub use runtime::compile_dag_catalog;
pub use stale_dag::collect_stale_dag_workflow_schedule;
pub use tick::tick_once;
pub use tick::tick_once_sharded;
pub use tick::tick_once_sharded_with_backoff;
pub use update::ScheduleUpdateOutcome;
pub use update::WorkflowOverrideRequest;
pub use update::WorkflowOverrideUpdate;
pub use update::update_code_declared_workflow_schedule;
pub use update::update_workflow_schedule;
pub use update::update_workflow_schedule_with_codecs;
