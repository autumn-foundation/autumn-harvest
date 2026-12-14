//! The target of a continue-as-new.
//!
//! A same-type successor keeps the settings and the admission keys of its
//! predecessor. A cross-type successor is a new run of its target type. So
//! it takes the defaults and the admission keys of that type, as on
//! Postgres.

use autumn_harvest::ExecutionId;
use serde_json::Value;

use crate::error::SqliteResult;
use crate::store;

use super::SqliteRuntime;
use super::admission::RunKeys;
use super::checks::check_input_cap;

/// The run that a continue-as-new starts.
#[derive(Debug)]
pub(super) struct Successor {
    /// The workflow type of the successor.
    pub(super) workflow_name: String,
    /// The admission keys of the target type. `None` for a same-type
    /// successor, which copies the keys of its predecessor.
    pub(super) keys: Option<RunKeys>,
    /// The type that the `WorkflowContinuedAsNew` event names. `None` for a
    /// same-type successor.
    pub(super) named_type: Option<String>,
}

/// Who holds the key of the target type, as the slot probe reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Occupant<'a> {
    /// No open run holds the key.
    Free,
    /// The predecessor holds the key. Its seal frees the key.
    Predecessor,
    /// Another run holds the key, in this state.
    Other(ExecutionId, &'a str),
}

/// The failure message for a target key that another run holds, or `None`.
///
/// The rule is the Postgres one. A terminal run occupies the key too, so a
/// continue-as-new never rewrites the outcome of an unrelated run.
pub(super) fn occupied_key_error(
    target: &str,
    workflow_id: &str,
    occupant: Occupant<'_>,
) -> Option<String> {
    let Occupant::Other(id, state) = occupant else {
        return None;
    };
    if autumn_harvest::erase::is_terminal_state(state) {
        return Some(format!(
            "continue_as_new target workflow type '{target}' already has a terminal execution \
             ({id}, state {state}) for workflow_id '{workflow_id}'. That run occupies the key, \
             so this run failed. Reset or erase execution {id}, or continue under a different \
             workflow_id"
        ));
    }
    Some(format!(
        "continue_as_new target workflow type '{target}' already has a live execution ({id}, \
         state {state}) for workflow_id '{workflow_id}'. One run holds a key at a time, so this \
         run failed. Resolve execution {id}, then restart this entity"
    ))
}

impl SqliteRuntime {
    /// The successor of `exec`, or the message that fails `exec`.
    ///
    /// `new_workflow_type` is the type that the command names. The checks
    /// are the Postgres ones, in the same order. They refuse a blank name, a
    /// DAG and an unregistered type. Then they check the key of the target
    /// type, its input cap and its quota key.
    pub(super) fn successor_verdict(
        &self,
        exec: ExecutionId,
        workflow_name: &str,
        workflow_id: &str,
        new_workflow_type: Option<&str>,
        input: &Value,
    ) -> SqliteResult<Result<Successor, String>> {
        let Some(target) = new_workflow_type else {
            return Ok(Ok(Successor {
                workflow_name: workflow_name.to_owned(),
                keys: None,
                named_type: None,
            }));
        };
        if target.trim().is_empty() {
            return Ok(Err(
                "continue_as_new target workflow type must not be blank".to_owned(),
            ));
        }
        if self.dags.contains_key(target) {
            return Ok(Err(format!(
                "continue_as_new target '{target}' is a registered DAG, not a plain workflow \
                 type. A DAG run needs its admission gates, so trigger the DAG instead"
            )));
        }
        if !self.workflows.contains_key(target) {
            return Ok(Err(format!(
                "continue_as_new target workflow type '{target}' is not registered on this \
                 worker. Register the handler before a run continues into it"
            )));
        }
        let held = store::find_active_execution_by_key(&self.conn, target, workflow_id)?;
        let occupant = match &held {
            None => Occupant::Free,
            Some((id, _)) if *id == exec => Occupant::Predecessor,
            Some((id, state)) => Occupant::Other(*id, state),
        };
        if let Some(error) = occupied_key_error(target, workflow_id, occupant) {
            return Ok(Err(error));
        }
        if let Err(error) = check_input_cap(input, self.input_cap(target)) {
            return Ok(Err(error.to_string()));
        }
        let keys = match self.workflow_policies.get(target) {
            Some(policy) => match policy.admission.run_keys(input) {
                Ok(keys) => keys,
                Err(error) => return Ok(Err(error.to_string())),
            },
            None => RunKeys::default(),
        };
        Ok(Ok(Successor {
            workflow_name: target.to_owned(),
            keys: Some(keys),
            named_type: Some(target.to_owned()),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_free_key_and_the_predecessor_key_do_not_fail() {
        assert_eq!(occupied_key_error("t", "w", Occupant::Free), None);
        assert_eq!(occupied_key_error("t", "w", Occupant::Predecessor), None);
    }

    #[test]
    fn a_live_occupant_fails_and_names_itself() {
        let id = ExecutionId::new();
        let error = occupied_key_error("t", "w", Occupant::Other(id, "RUNNING")).unwrap();
        assert!(error.contains("live execution"), "{error}");
        assert!(error.contains(&id.to_string()), "{error}");
    }

    #[test]
    fn a_terminal_occupant_fails_too() {
        let id = ExecutionId::new();
        let error = occupied_key_error("t", "w", Occupant::Other(id, "COMPLETED")).unwrap();
        assert!(error.contains("terminal execution"), "{error}");
    }
}
