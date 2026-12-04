//! Deterministic workflow ids and start outcomes of scheduled fires.

use std::time::Duration;

use jiff::Timestamp;

use crate::error::{HarvestError, HarvestResult};
use crate::execution::StartedWorkflowExecution;
use crate::policy::Schedule;
use crate::types::{ExecutionId, WorkflowIdReusePolicy};

use super::cadence::next_run_after;

/// Derive a deterministic, idempotent `workflow_id` for a scheduled run.
///
/// The id is stable across retries. The scheduler can tick twice before it
/// updates `last_run_at`. `RejectDuplicate` then reports the already-created
/// execution, and the scheduler treats that slot as dispatched.
pub(super) fn scheduled_workflow_id(
    schedule_id: uuid::Uuid,
    workflow_name: &str,
    scheduled_for: Timestamp,
) -> String {
    // The id keeps the `chrono` split: floored seconds and a fraction that is
    // never negative. jiff truncates both parts toward zero before 1970.
    let (seconds, nanos) = crate::time::chrono_split(scheduled_for);
    let micros = nanos / 1_000;
    if micros == 0 {
        format!("sched:{schedule_id}:{workflow_name}:{seconds}")
    } else {
        format!("sched:{schedule_id}:{workflow_name}:{seconds}.{micros:06}")
    }
}

/// Returns the legacy scheduled workflow id, which has no schedule id.
///
/// A backfill precheck uses it to match a run that older code stored. The
/// id keeps the `chrono` split, so it matches those stored ids byte for byte.
#[must_use]
pub fn legacy_scheduled_workflow_id(name: &str, scheduled_for: Timestamp) -> String {
    let (seconds, nanos) = crate::time::chrono_split(scheduled_for);
    let micros = nanos / 1_000;
    if micros == 0 {
        format!("sched:{name}:{seconds}")
    } else {
        format!("sched:{name}:{seconds}.{micros:06}")
    }
}

/// Public re-export of `scheduled_workflow_id` for use in the backfill handler.
#[must_use]
pub fn scheduled_workflow_id_pub(
    schedule_id: uuid::Uuid,
    workflow_name: &str,
    scheduled_for: Timestamp,
) -> String {
    scheduled_workflow_id(schedule_id, workflow_name, scheduled_for)
}

/// Public re-export of `next_run_after` for use in [`crate::calendar`] preview helpers.
#[must_use]
pub fn next_run_after_pub(schedule: Option<&Schedule>, reference: Timestamp) -> Option<Timestamp> {
    next_run_after(schedule, reference)
}

pub(super) const fn scheduled_workflow_reuse_policy() -> WorkflowIdReusePolicy {
    WorkflowIdReusePolicy::RejectDuplicate
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ScheduledStartOutcome {
    Created { exec_id: ExecutionId, state: String },
    Duplicate { exec_id: ExecutionId, state: String },
}

impl ScheduledStartOutcome {
    pub(super) const fn created(&self) -> bool {
        matches!(self, Self::Created { .. })
    }

    pub(super) const fn exec_id(&self) -> ExecutionId {
        match self {
            Self::Created { exec_id, .. } | Self::Duplicate { exec_id, .. } => *exec_id,
        }
    }

    pub(super) fn state(&self) -> &str {
        match self {
            Self::Created { state, .. } | Self::Duplicate { state, .. } => state,
        }
    }
}

pub(super) fn scheduled_start_outcome(
    result: HarvestResult<StartedWorkflowExecution>,
) -> HarvestResult<ScheduledStartOutcome> {
    match result {
        Ok(started) if started.created => Ok(ScheduledStartOutcome::Created {
            exec_id: started.exec_id,
            state: started.state,
        }),
        Ok(started) => Ok(ScheduledStartOutcome::Duplicate {
            exec_id: started.exec_id,
            state: started.state,
        }),
        Err(HarvestError::AlreadyExists {
            existing_exec_id,
            existing_state,
        }) => Ok(ScheduledStartOutcome::Duplicate {
            exec_id: existing_exec_id,
            state: existing_state,
        }),
        Err(error) => Err(error),
    }
}

/// Process due workflow-schedule rows and dispatch workflow starts.
/// Parse a stored `schedule_expr` string back into a [`Schedule`] variant.
///
/// The format written by `schedule_expr` is `"cron:<expr>"`, `"interval:<secs>"`,
/// or `"manual"`. Unrecognised strings return `None` and the row is treated as
/// `Schedule::Manual` (no automatic `next_run_at`).
#[must_use]
pub fn parse_schedule_from_expr_pub(expr: &str) -> Option<Schedule> {
    parse_schedule_from_expr(expr)
}

pub(super) fn parse_schedule_from_expr(expr: &str) -> Option<Schedule> {
    if let Some(rest) = expr.strip_prefix("cron_tz:") {
        // Format: "cron_tz:<tz>:<expr>" where <tz> is an IANA name that may
        // contain one colon (e.g. nothing — IANA names use '/'). We split on
        // the first colon after the prefix to separate tz from the cron expr.
        let (tz, cron_expr) = rest.split_once(':')?;
        return Some(Schedule::CronInTimezone {
            expr: cron_expr.to_string(),
            tz: tz.to_string(),
        });
    }
    expr.strip_prefix("cron:").map_or_else(
        || {
            expr.strip_prefix("interval:")
                .and_then(|s| s.parse::<u64>().ok())
                .map(|secs| Schedule::Interval(Duration::from_secs(secs)))
        },
        |cron| Some(Schedule::Cron(cron.to_string())),
    )
}
