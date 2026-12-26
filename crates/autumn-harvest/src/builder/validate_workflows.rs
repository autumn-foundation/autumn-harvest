//! Build-time checks of workflow retention, schedules, limits and durations.

use std::time::Duration;

use crate::policy::WorkflowSchedule;

use super::error::HarvestBuilderError;

/// Validates that every per-workflow-type retention override (issue #737)
/// names a registered workflow type — either an explicitly registered
/// `#[workflow]` or an auto-registered DAG workflow. Catches typos at build
/// time rather than silently ignoring the override. Mirrors
/// [`validate_completion_triggers`].
pub(super) fn validate_retention_overrides(
    retention: &crate::retention::RetentionConfig,
    workflows: &[crate::info::WorkflowInfo],
    auto_registered_dag_workflows: &[String],
) -> Result<(), HarvestBuilderError> {
    if retention.workflow_overrides().is_empty() {
        return Ok(());
    }
    let registered: Vec<String> = workflows
        .iter()
        .map(|w| w.name.to_string())
        .chain(auto_registered_dag_workflows.iter().cloned())
        .collect();
    for name in retention.workflow_overrides().keys() {
        if !registered.contains(name) {
            return Err(HarvestBuilderError::UnknownRetentionOverrideWorkflow {
                workflow_name: name.clone(),
                registered,
            });
        }
    }
    Ok(())
}

/// Refuse a plain workflow schedule that sets `all_writable_shards`.
///
/// `all_writable_shards` is only honoured on the fire path for DAG
/// schedules and the built-in liveness canary (issue #796). A plain
/// workflow opting in would register on every writable shard yet mint
/// executions on the default shard (see the field docs). Reject fast so
/// the footgun surfaces as a clear build error instead of silent
/// duplicate/cross-shard-inconsistent runs at fire time.
pub(super) fn validate_all_writable_shards(
    schedule: &WorkflowSchedule,
) -> Result<(), HarvestBuilderError> {
    if schedule.all_writable_shards
        && schedule.dag_name.is_none()
        && !crate::canary::is_canary_workflow(&schedule.workflow_name)
    {
        return Err(HarvestBuilderError::AllWritableShardsUnsupported {
            workflow_name: schedule.workflow_name.clone(),
        });
    }
    Ok(())
}

pub(super) fn validate_workflow_schedules(
    schedules: &[WorkflowSchedule],
    workflows: &[crate::info::WorkflowInfo],
    auto_registered_dag_workflows: &[String],
) -> Result<(), HarvestBuilderError> {
    if schedules.is_empty() {
        return Ok(());
    }
    let registered: Vec<String> = workflows.iter().map(|w| w.name.to_string()).collect();
    for schedule in schedules {
        if !registered.contains(&schedule.workflow_name) {
            return Err(HarvestBuilderError::UnknownWorkflowSchedule {
                workflow_name: schedule.workflow_name.clone(),
                registered,
            });
        }
        if schedule.dag_name.is_none()
            && auto_registered_dag_workflows
                .iter()
                .any(|dag_name| dag_name == &schedule.workflow_name)
        {
            return Err(HarvestBuilderError::InvalidWorkflowSchedule {
                workflow_name: schedule.workflow_name.clone(),
                reason: "workflow schedule targets an auto-registered DAG workflow; use the DAG schedule registration instead".to_string(),
            });
        }
        validate_all_writable_shards(schedule)?;
        // Validate timezone names early so operators get a typed error rather
        // than a silent bad-timezone panic at first scheduler tick.
        if let crate::policy::Schedule::CronInTimezone { tz, .. } = &schedule.schedule
            && crate::time::zone(tz).is_none()
        {
            return Err(HarvestBuilderError::UnknownTimezone { name: tz.clone() });
        }
        // Reject a bad cron expression, a zero interval, a fractional interval
        // (issue #1967) and an interval over `MAX_INTERVAL_PERIOD` (issue #2048).
        if let Err(reason) = crate::policy::validate_schedule(&schedule.schedule) {
            return Err(HarvestBuilderError::InvalidWorkflowSchedule {
                workflow_name: schedule.workflow_name.clone(),
                reason,
            });
        }
        if let Err(reason) = crate::policy::validate_jitter(&schedule.schedule, schedule.jitter) {
            return Err(HarvestBuilderError::InvalidWorkflowSchedule {
                workflow_name: schedule.workflow_name.clone(),
                reason,
            });
        }
    }
    Ok(())
}

/// Reject workflows whose `ConcurrencyPolicy` declares `limit = 0`. A zero
/// limit makes the claim predicate `running < 0` always false, permanently
/// deferring every workflow start for that key. Catch it at build time.
pub(super) fn validate_workflow_concurrency_limits(
    workflows: &[crate::info::WorkflowInfo],
) -> Result<(), HarvestBuilderError> {
    for wf in workflows {
        if wf.concurrency.is_some_and(|p| p.limit == 0) {
            return Err(HarvestBuilderError::ZeroWorkflowConcurrencyLimit {
                workflow: wf.name.to_string(),
            });
        }
    }
    Ok(())
}

/// Reject workflows whose `ThrottlePolicy` (issue #607) has a `burst` or
/// `refill_per_sec` that could never actually pace admissions.
///
/// `ThrottlePolicy::from_rate_str`, the only path `#[workflow(throttle(...))]`
/// uses, enforces the same rules at parse time. But the struct's fields are
/// `pub`. A struct literal or `WorkflowInfo::with_throttle` bypasses that
/// check. So the build validates every policy once, however it was built.
/// `validate_workflow_concurrency_limits` catches a similar silently broken
/// policy shape the same way.
pub(super) fn validate_workflow_throttle_policies(
    workflows: &[crate::info::WorkflowInfo],
) -> Result<(), HarvestBuilderError> {
    for wf in workflows {
        let Some(policy) = wf.throttle else {
            continue;
        };
        if !policy.burst.is_finite() {
            return Err(HarvestBuilderError::InvalidWorkflowThrottlePolicy {
                workflow: wf.name.to_string(),
                reason: format!("burst must be a finite number, got {}", policy.burst),
            });
        }
        if policy.burst < 1.0 {
            return Err(HarvestBuilderError::InvalidWorkflowThrottlePolicy {
                workflow: wf.name.to_string(),
                reason: format!(
                    "burst must be >= 1.0 (a bucket capacity below one token \
                     can never successfully debit), got {}",
                    policy.burst
                ),
            });
        }
        if !policy.refill_per_sec.is_finite() || policy.refill_per_sec <= 0.0 {
            return Err(HarvestBuilderError::InvalidWorkflowThrottlePolicy {
                workflow: wf.name.to_string(),
                reason: format!(
                    "refill_per_sec must be a finite number > 0, got {}",
                    policy.refill_per_sec
                ),
            });
        }
    }
    Ok(())
}

/// The longest `execution_timeout`, `chain_execution_timeout` or `sla` that
/// the build accepts: `i64::MAX` milliseconds.
///
/// This is the range of `chrono::Duration`, which Harvest used before jiff.
/// A jiff duration holds more. The bound stays, so the build accepts exactly
/// the declarations that it accepted before.
pub const MAX_WORKFLOW_DURATION: Duration = Duration::new(9_223_372_036_854_775, 807_000_000);

/// Reject a workflow whose `execution_timeout`, `chain_execution_timeout`,
/// or `sla` is past [`MAX_WORKFLOW_DURATION`] (issue #1163).
///
/// The start paths once resolved these fields with
/// `chrono::Duration::from_std(d).ok()`. That silently mapped an out-of-range
/// `Duration` to `None`, the same as "no timeout declared". `task_duration`
/// accepts up to 20 digits with checked `u64` arithmetic. So
/// `#[workflow(execution_timeout = "999999999999d")]` parses, but it is past
/// the ceiling and silently dropped the hard runaway cap. The build checks
/// every registered [`WorkflowInfo`] once. That includes the #743 DAG shadow
/// `WorkflowInfo` from `DagInfo::as_workflow_info`, which
/// [`HarvestBuilder::dags`] pushes into `self.workflows` before `try_build`.
/// So no start path accepts a declaration that it can never honor.
pub(super) fn validate_workflow_duration_fields(
    workflows: &[crate::info::WorkflowInfo],
) -> Result<(), HarvestBuilderError> {
    let ceiling = MAX_WORKFLOW_DURATION;
    for wf in workflows {
        let fields: [(&'static str, Option<Duration>); 3] = [
            ("execution_timeout", wf.execution_timeout),
            ("chain_execution_timeout", wf.chain_execution_timeout),
            ("sla", wf.sla),
        ];
        for (field, value) in fields {
            if let Some(actual) = value
                && actual > ceiling
            {
                return Err(HarvestBuilderError::UnrepresentableWorkflowDuration {
                    workflow: wf.name.to_string(),
                    field,
                    actual,
                    ceiling,
                });
            }
        }
    }
    Ok(())
}
