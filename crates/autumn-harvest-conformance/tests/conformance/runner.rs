//! Runs one scenario on both backends and checks the conformance rules.

use std::collections::BTreeSet;

use autumn_harvest::debugger::ReplayDebugger;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};

use crate::commands::NOT_SEEN_IN_REPLAY;
use crate::compare::{Execution, Outcome, Run, differences, event_type};
use crate::scenario::{Expect, Scenario};
use crate::{pg, sqlite};

/// Check `scenario`. Panic with every broken rule.
pub async fn check(scenario: Scenario) {
    match scenario.expect {
        Expect::Same => check_same(&scenario).await,
        Expect::Rejected { feature } => check_rejected(&scenario, feature).await,
    }
}

async fn check_same(scenario: &Scenario) {
    let pg = pg::run(scenario).await;
    let sqlite = sqlite::run(scenario).await;

    let mut problems = differences(&pg, &sqlite);
    if let Some(expected) = &scenario.output {
        for (backend, run) in [("postgres", &pg), ("sqlite", &sqlite)] {
            if !matches!(&run.outcome, Outcome::Completed(v) if v == expected) {
                problems.push(format!(
                    "{backend} must complete with {expected}, not {:?}",
                    run.outcome
                ));
            }
        }
    }
    problems.extend(replay_problems(scenario, &pg, &sqlite).await);
    for (backend, run) in [("postgres", &pg), ("sqlite", &sqlite)] {
        problems.extend(coverage_problems(scenario, backend, run).await);
    }
    assert!(
        problems.is_empty(),
        "scenario `{}` does not conform:\n- {}",
        scenario.name,
        problems.join("\n- ")
    );
}

/// The replay verdict of one history on the core `WorkflowReplayer`.
///
/// The verdict leaves out the execution id, so two backends can compare it.
async fn verdict(scenario: &Scenario, execution: &Execution) -> String {
    let infos = (scenario.workflows)()
        .into_iter()
        .filter(|i| i.name == execution.workflow)
        .collect();
    let report = WorkflowReplayer::new()
        .register(infos)
        .updates((scenario.updates)())
        .replay_from_events(execution.events.clone())
        .await;
    match report.status {
        ReplayStatus::ReplaySucceeded => "ReplaySucceeded".to_owned(),
        ReplayStatus::NonDeterminismDetected {
            kind,
            expected,
            actual,
            event_index,
        } => format!(
            "NonDeterminismDetected kind={kind} index={event_index} \
             expected={expected} actual={actual}"
        ),
        ReplayStatus::WorkflowFailed { error, event_index } => {
            format!("WorkflowFailed index={event_index} error={error}")
        }
    }
}

/// Rule R1: each history replays with `ReplaySucceeded`. A history that an
/// operator cancelled or terminated replays up to its seal, so R1 covers it.
async fn replay_problems(scenario: &Scenario, pg: &Run, sqlite: &Run) -> Vec<String> {
    let mut out = Vec::new();
    for (p, s) in pg.executions.iter().zip(&sqlite.executions) {
        let (pv, sv) = (verdict(scenario, p).await, verdict(scenario, s).await);
        for (backend, v) in [("postgres", &pv), ("sqlite", &sv)] {
            if v != "ReplaySucceeded" {
                out.push(format!("{backend} {} history does not replay: {v}", p.role));
            }
        }
    }
    out
}

/// The command kinds that the code emits while it replays `execution`.
///
/// The debugger replays each prefix of the history and records the pending
/// commands at each step. The kind names match [`crate::commands::CommandKind`].
pub async fn observed_commands(scenario: &Scenario, execution: &Execution) -> BTreeSet<String> {
    let Some(info) = (scenario.workflows)()
        .into_iter()
        .find(|i| i.name == execution.workflow)
    else {
        return BTreeSet::new();
    };
    let snapshot = serde_json::json!({
        "workflow_name": execution.workflow,
        "execution_id": uuid::Uuid::nil(),
        "events": execution.events,
    });
    let trace = ReplayDebugger::new()
        .register_fn(info.name, info.handler)
        .updates((scenario.updates)())
        .trace_json(&snapshot.to_string())
        .await;
    trace
        .map(|t| {
            t.steps
                .iter()
                .flat_map(|s| s.commands.iter().map(|c| c.kind.to_owned()))
                .collect()
        })
        .unwrap_or_default()
}

/// Rule C1: the code emits each covered command on this backend.
///
/// The check replays every execution of the run with the debugger. A
/// scenario cannot claim a command that its workflow never emits. A kind in
/// [`NOT_SEEN_IN_REPLAY`] needs its event instead, if it has one.
async fn coverage_problems(scenario: &Scenario, backend: &str, run: &Run) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut events = BTreeSet::new();
    for execution in &run.executions {
        seen.extend(observed_commands(scenario, execution).await);
        events.extend(execution.events.iter().map(event_type));
    }
    let mut out = Vec::new();
    for kind in scenario.covers {
        let problem = match NOT_SEEN_IN_REPLAY.iter().find(|(k, _, _)| k == kind) {
            Some((_, Some(event), _)) if !events.contains(*event) => Some(format!(
                "{backend}: the scenario covers {kind:?}, but no {event} event is in its history"
            )),
            None if !seen.contains(&format!("{kind:?}")) => Some(format!(
                "{backend}: the scenario covers {kind:?}, but the code never emits it: {seen:?}"
            )),
            _ => None,
        };
        out.extend(problem);
    }
    out
}

async fn check_rejected(scenario: &Scenario, feature: &str) {
    let run = sqlite::run(scenario).await;
    let root = &run.executions[0].events;
    let failure = root.iter().rev().find_map(|e| match e {
        WorkflowEvent::WorkflowFailed {
            error_type,
            error,
            details,
            ..
        } => Some((error_type.clone(), error.clone(), details.clone())),
        _ => None,
    });
    let Some((error_type, error, details)) = failure else {
        panic!(
            "scenario `{}`: sqlite must reject `{feature}` loudly, but the run has no \
             WorkflowFailed event. Outcome: {:?}",
            scenario.name, run.outcome
        );
    };
    assert_eq!(
        error_type.as_deref(),
        Some("UnsupportedFeature"),
        "scenario `{}`: the failure must be typed UnsupportedFeature: {error}",
        scenario.name
    );
    let named = details
        .as_ref()
        .and_then(|d| d.get("feature"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    assert!(
        named == feature,
        "scenario `{}`: the failure must name `{feature}`, but it names `{named}`: {error}",
        scenario.name
    );
    assert!(
        matches!(run.outcome, Outcome::Failed(_)),
        "scenario `{}`: a rejected run must end FAILED, not {:?}",
        scenario.name,
        run.outcome
    );
    if !scenario.postgres_refusal.is_empty() {
        check_postgres_refusal(scenario).await;
    }
}

/// Postgres refuses the scenario too. The run ends `FAILED`, and the error
/// holds each text of [`Scenario::postgres_refusal`].
async fn check_postgres_refusal(scenario: &Scenario) {
    let run = pg::run(scenario).await;
    let Outcome::Failed(error) = &run.outcome else {
        panic!(
            "scenario `{}`: postgres must refuse the run, but it ended {:?}",
            scenario.name, run.outcome
        );
    };
    for text in scenario.postgres_refusal {
        assert!(
            error.contains(text),
            "scenario `{}`: the postgres failure must name `{text}`: {error}",
            scenario.name
        );
    }
}
