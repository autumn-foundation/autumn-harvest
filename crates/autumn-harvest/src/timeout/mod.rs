//! Timeout enforcement for tasks in the work queue.
//!
//! This module provides a background scanner that periodically checks for tasks
//! that have exceeded their timeout limits:
//!
//! - **Heartbeat timeout**: RUNNING tasks whose `last_heartbeat_at` is older than
//!   their `heartbeat_timeout` interval.
//! - **Start-to-close timeout**: RUNNING tasks whose `started_at` plus
//!   `start_to_close` interval has elapsed.
//! - **Schedule-to-start timeout**: PENDING tasks whose `scheduled_at` plus
//!   `schedule_to_start` interval has elapsed.

mod activity_timeout;
mod awaits_outbox;
mod cancels_outbox;
mod checker;
mod classify;
mod delivery;
mod execution_timeout;
mod external_task;
mod force_fail;
mod history_ceiling;
mod locks;
mod pass;
mod queries;
mod scan;
mod signals_outbox;
mod sla;
#[cfg(test)]
mod tests;
mod workflow_timeout;

pub use crate::scanner_lease::DEFAULT_TIMEOUT_SCAN_BATCH_SIZE;
pub use activity_timeout::enforce_activity_timeout_for_test;
pub use awaits_outbox::enforce_external_awaits_outbox;
pub use cancels_outbox::enforce_external_cancels_outbox;
pub use checker::spawn_coordinated_timeout_checker_for_shard;
pub use checker::spawn_timeout_checker;
pub use checker::spawn_timeout_checker_for_shard;
pub(crate) use checker::spawn_timeout_checker_on_shard_pool;
pub use classify::TimeoutKind;
pub use classify::TimeoutReason;
pub use classify::classify_workflow_timeout;
pub use classify::effective_chain_timeout;
pub use execution_timeout::enforce_workflow_execution_timeouts;
pub use external_task::enforce_external_task_timeouts;
pub use force_fail::ForceFailActivityOutcome;
pub use force_fail::force_fail_activity;
pub use history_ceiling::enforce_workflow_history_ceiling;
pub use history_ceiling::enforce_workflow_history_ceiling_with_codecs;
pub(crate) use locks::lock_workflow_execution_and_load_history;
pub(crate) use locks::pending_activity_id_for_task;
pub(crate) use locks::task_state_for_update;
pub use pass::enforce_timeouts_once;
pub use queries::external_await_outbox_claim_query;
pub use queries::external_cancel_outbox_claim_query;
pub use queries::external_signal_outbox_claim_query;
pub use queries::heartbeat_timeout_query;
pub use queries::schedule_to_close_timeout_query;
pub use queries::schedule_to_start_timeout_query;
pub use queries::start_to_close_timeout_query;
pub use queries::workflow_execution_timeout_query;
pub use queries::workflow_history_ceiling_query;
pub use scan::TimeoutScanCursor;
pub use scan::find_timed_out_tasks;
pub use scan::find_timed_out_tasks_batch;
pub(crate) use scan::timeout_batch_statements;
pub use signals_outbox::enforce_external_signals_outbox;
pub use sla::enforce_workflow_sla_breaches;
