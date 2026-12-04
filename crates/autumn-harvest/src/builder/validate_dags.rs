//! Build-time checks of DAGs, DAG schedules and completion triggers.

use crate::info::{ActivityInfo, DagInfo};

use super::error::HarvestBuilderError;

/// Reject a registered DAG whose definition does not compile.
///
/// The DAG validators below skip a definition that fails to build. This check
/// runs first, so no invalid definition passes `try_build` unreported.
pub(super) fn validate_dag_definitions_compile(
    dags: &[DagInfo],
) -> Result<(), HarvestBuilderError> {
    for dag in dags {
        if let Err(error) = dag.build_definition() {
            return Err(HarvestBuilderError::InvalidDagDefinition {
                dag: dag.name.to_string(),
                error: error.to_string(),
            });
        }
    }
    Ok(())
}

pub(super) fn validate_dags_do_not_use_local_activities(
    dags: &[DagInfo],
    activities: &[ActivityInfo],
) -> Result<(), HarvestBuilderError> {
    use std::collections::HashSet;

    let local_activities = activities
        .iter()
        .filter(|activity| activity.is_local)
        .map(|activity| activity.name)
        .collect::<HashSet<_>>();
    if local_activities.is_empty() || dags.is_empty() {
        return Ok(());
    }

    for dag in dags {
        let Ok(definition) = dag.build_definition() else {
            continue;
        };
        for task in definition.tasks() {
            // A signal/timer gate (issue #746) stores its *signal* name in
            // `activity_name` but never dispatches an activity. So its name is
            // not checked against local activities. Otherwise a gate and a
            // local activity that share a name, such as `approval`, would
            // reject the build falsely.
            if task.signal.is_some() {
                continue;
            }
            if local_activities.contains(task.activity_name.as_str()) {
                return Err(HarvestBuilderError::LocalActivityInDag {
                    dag: dag.name.to_string(),
                    activity: task.activity_name.clone(),
                });
            }
            // A compensator (issue #780) is dispatched through the same DAG
            // activity-queue lowering as a forward node, so a local activity is
            // just as invalid there. The error names the COMPENSATOR, not the
            // forward node that declares it.
            if let Some(compensate) = &task.compensate
                && local_activities.contains(compensate.as_str())
            {
                return Err(HarvestBuilderError::LocalActivityInDag {
                    dag: dag.name.to_string(),
                    activity: compensate.clone(),
                });
            }
        }
    }

    Ok(())
}

/// Reject a signal/timer gate node on a **classic** (non-unified) DAG
/// (`workflow_handler.is_none()`) — issue #746.
///
/// Gate nodes lower onto the unified workflow-handler path
/// (`ctx.wait_for_signal`); the classic DAG executor cannot suspend on a
/// signal, so the gate would silently never fire. A gate on a unified DAG
/// (`workflow_handler.is_some()`, the default `#[dag]` output) is allowed.
pub(super) fn validate_classic_dags_have_no_signal_gates(
    dags: &[DagInfo],
) -> Result<(), HarvestBuilderError> {
    for dag in dags {
        if dag.workflow_handler.is_some() {
            continue;
        }
        let Ok(definition) = dag.build_definition() else {
            continue;
        };
        for task in definition.tasks() {
            if let Some(gate) = &task.signal {
                return Err(HarvestBuilderError::DagSignalGateRequiresUnifiedExecution {
                    dag: dag.name.to_string(),
                    signal: gate.signal_name.clone(),
                });
            }
        }
    }
    Ok(())
}

/// Reject a node compensator on a **classic** (non-unified) DAG
/// (`workflow_handler.is_none()`) — issue #780.
///
/// Compensation lowers onto the unified workflow-handler path
/// (`run_unified_dag`'s terminal-failure `Saga` unwind). The classic DAG
/// executor has no unwind step, so the compensator would silently never run.
/// That is the worst failure mode for an undo. A compensator on a unified DAG
/// (`workflow_handler.is_some()`, the default `#[dag]` output) is allowed.
pub(super) fn validate_classic_dags_have_no_compensators(
    dags: &[DagInfo],
) -> Result<(), HarvestBuilderError> {
    for dag in dags {
        if dag.workflow_handler.is_some() {
            continue;
        }
        let Ok(definition) = dag.build_definition() else {
            continue;
        };
        for task in definition.tasks() {
            if let Some(compensate) = &task.compensate {
                return Err(
                    HarvestBuilderError::DagCompensationRequiresUnifiedExecution {
                        dag: dag.name.to_string(),
                        task: task.activity_name.clone(),
                        compensate: compensate.clone(),
                    },
                );
            }
        }
    }
    Ok(())
}

/// Verify that unified DAG auto-registration does not overwrite or get
/// overwritten by a normal workflow with the same name.
pub(super) fn validate_dag_workflow_name_collisions(
    workflows: &[crate::info::WorkflowInfo],
    auto_registered_dag_workflows: &[String],
) -> Result<(), HarvestBuilderError> {
    use std::collections::HashMap;

    if auto_registered_dag_workflows.is_empty() {
        return Ok(());
    }

    let mut auto_counts: HashMap<&str, usize> = HashMap::new();
    for name in auto_registered_dag_workflows {
        *auto_counts.entry(name.as_str()).or_default() += 1;
    }

    let mut workflow_counts: HashMap<&str, usize> = HashMap::new();
    for workflow in workflows {
        *workflow_counts.entry(workflow.name).or_default() += 1;
    }

    for (name, auto_count) in auto_counts {
        if workflow_counts.get(name).copied().unwrap_or_default() > auto_count {
            return Err(HarvestBuilderError::DagWorkflowNameCollision {
                name: name.to_string(),
            });
        }
    }

    Ok(())
}

/// Verify that every [`WorkflowSchedule`] references a workflow name that is
/// actually registered on the builder. Fails fast with
/// [`HarvestBuilderError::UnknownWorkflowSchedule`] on the first mismatch.
pub(super) fn validate_completion_triggers(
    triggers: &[crate::completion_trigger::CompletionTrigger],
    workflows: &[crate::info::WorkflowInfo],
    auto_registered_dag_workflows: &[String],
) -> Result<(), HarvestBuilderError> {
    if triggers.is_empty() {
        return Ok(());
    }
    let registered: Vec<String> = workflows
        .iter()
        .map(|w| w.name.to_string())
        .chain(auto_registered_dag_workflows.iter().cloned())
        .collect();
    for trigger in triggers {
        if !registered.contains(&trigger.source_workflow_name) {
            return Err(HarvestBuilderError::UnknownCompletionTriggerWorkflow {
                workflow_name: trigger.source_workflow_name.clone(),
                role: "source",
                registered,
            });
        }
        if !registered.contains(&trigger.target_workflow_name) {
            return Err(HarvestBuilderError::UnknownCompletionTriggerWorkflow {
                workflow_name: trigger.target_workflow_name.clone(),
                role: "target",
                registered,
            });
        }
        // Output-guard boundedness validation (issue #810): reject an
        // over-cap or malformed-path condition at build time so it can never
        // reach the terminal-commit path.
        if let Some(ref condition) = trigger.condition
            && let Err(message) = condition.validate()
        {
            return Err(HarvestBuilderError::InvalidCompletionTriggerCondition {
                trigger_id: trigger.id,
                message,
            });
        }
    }
    Ok(())
}

pub(super) fn validate_dag_schedules(
    dags: &[crate::info::DagInfo],
) -> Result<(), HarvestBuilderError> {
    for dag in dags {
        let Some(schedule) = &dag.schedule else {
            continue;
        };
        if let crate::policy::Schedule::CronInTimezone { tz, .. } = schedule
            && crate::time::zone(tz).is_none()
        {
            return Err(HarvestBuilderError::UnknownTimezone { name: tz.clone() });
        }
        if let Err(reason) = crate::policy::validate_schedule(schedule) {
            return Err(HarvestBuilderError::InvalidWorkflowSchedule {
                workflow_name: dag.name.to_string(),
                reason,
            });
        }
    }
    Ok(())
}
