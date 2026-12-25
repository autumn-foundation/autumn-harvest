//! The target of a continue-as-new.
//!
//! A same-type successor keeps the settings and the admission keys of its
//! predecessor. A cross-type successor is a new run of its target type. So
//! it takes the defaults and the admission keys of that type, as on
//! Postgres.

use autumn_harvest::ExecutionId;
use autumn_harvest::shard_rules::{
    CrossShardContinueAsNewFastPath, CrossShardOccupancy, classify_cross_shard_continue_as_new,
    render_cross_shard_continue_as_new_result,
};
use autumn_harvest::types::ShardId;
use serde_json::Value;

use crate::error::SqliteResult;
use crate::fleet_occupancy::{FleetOccupancy, ProbeScope};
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
    /// The target type that a remote verdict froze. The successor starts
    /// with it, see `frozen_or`. `None` for a type of this process.
    pub(super) frozen: Option<crate::remote_decision::FrozenRun>,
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
                frozen: None,
            }));
        };
        if target.trim().is_empty() {
            return Ok(Err(
                "continue_as_new target workflow type must not be blank".to_owned(),
            ));
        }
        // The type that a remote verdict froze wins, see `frozen_or`. The
        // decider freezes a plain workflow type only, never a DAG.
        let frozen = self
            .remote_decisions
            .frozen
            .as_ref()
            .and_then(|runs| runs.successor(exec, target))
            .cloned();
        if frozen.is_none() && self.dags.contains_key(target) {
            return Ok(Err(format!(
                "continue_as_new target '{target}' is a registered DAG, not a plain workflow \
                 type. A DAG run needs its admission gates, so trigger the DAG instead"
            )));
        }
        if frozen.is_none() && !self.workflows.contains_key(target) {
            return Ok(Err(format!(
                "continue_as_new target workflow type '{target}' is not registered on this \
                 worker. Register the handler before a run continues into it"
            )));
        }
        // Routing first, as on Postgres. The own file check below sees this
        // file only. So it is sound only once no other slot file holds the key.
        if let Some(error) = self.cross_slot_refusal(target, workflow_name, workflow_id)? {
            return Ok(Err(error));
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
        // An input over the offload threshold goes to the store, so the cap
        // counts its reference, as on Postgres.
        let cap = frozen.as_ref().map_or_else(
            || self.input_cap(target),
            |run| super::WorkflowPolicy::thawed(run).admission().input_cap(),
        );
        if let Err(error) = check_input_cap(input, cap)
            && !self.offloads(input)
        {
            return Ok(Err(error.to_string()));
        }
        // A frozen refusal of the quota key fails the run here, with the
        // error of an inline refusal. The text is the Postgres one, which
        // names the target type.
        let keys = match (&frozen, self.workflow_policies.get(target)) {
            (Some(run), _) => RunKeys::frozen(&run.admission()),
            (None, Some(policy)) => policy.admission().run_keys(input),
            (None, None) => Ok(RunKeys::default()),
        };
        let keys = match keys {
            Ok(keys) => keys,
            Err(error) => {
                return Ok(Err(
                    super::admission::named_refusal(error, target).to_string()
                ));
            }
        };
        Ok(Ok(Successor {
            workflow_name: target.to_owned(),
            keys: Some(keys),
            named_type: Some(target.to_owned()),
            frozen,
        }))
    }

    /// The failure message for a target key that another file of a slot
    /// fleet may hold, or `None`.
    ///
    /// Rendezvous routing hashes the pair `(workflow_name, workflow_id)`. So
    /// the key of another type can route to another slot. The successor
    /// still lands in this file, so a run of the key there would share it.
    /// The rules and the text are the Postgres ones.
    ///
    /// For a key that routes to another slot, the check reads this file
    /// first, then each other file of the fleet. Postgres reads its own shard
    /// in the same fan-out, so a holder in this file gets the same text.
    /// Without a probe, the check cannot read the other files, so it fails
    /// closed.
    ///
    /// For a key that routes to this slot, the own file check covers the
    /// slot. The control file is not a slot, so the probe reads it then.
    /// The control file itself has no slot, so each of its keys routes
    /// elsewhere.
    ///
    /// A file with no router and no probe is a tenant file or a single file.
    /// Its target shard is unknown, so it never asks, as on Postgres.
    fn cross_slot_refusal(
        &self,
        target: &str,
        workflow_name: &str,
        workflow_id: &str,
    ) -> SqliteResult<Option<String>> {
        let probe = self.fleet_occupancy.as_deref();
        let own = match (&self.shard_identity, probe) {
            (Some(identity), _) => identity.slot,
            (None, Some(_)) => ShardId::UNENCODED,
            (None, None) => return Ok(None),
        };
        let routed = probe
            .map(FleetOccupancy::router)
            .or(self.shard_router.as_ref())
            .map(|router| router.pick_for_new_workflow(target, workflow_id));
        let (scope, target_shard) =
            match classify_cross_shard_continue_as_new(target, workflow_name, own.as_i32(), routed)
            {
                CrossShardContinueAsNewFastPath::NeedsOccupancyCheck { target_shard } => {
                    (ProbeScope::AllBut(own), target_shard)
                }
                CrossShardContinueAsNewFastPath::Allow => match routed {
                    Some(routed) if target != workflow_name && !own.is_unencoded() => {
                        (ProbeScope::ControlOnly, routed)
                    }
                    _ => return Ok(None),
                },
            };
        let occupancy = match (scope, probe) {
            (ProbeScope::AllBut(_), _)
                if store::find_active_execution_by_key(&self.conn, target, workflow_id)?
                    .is_some() =>
            {
                CrossShardOccupancy::Occupied { shard: own }
            }
            (_, Some(probe)) => probe.occupancy(scope, target, workflow_id),
            (ProbeScope::AllBut(_), None) => CrossShardOccupancy::Indeterminate {
                uninspected: Vec::new(),
            },
            (ProbeScope::ControlOnly, None) => CrossShardOccupancy::Free,
        };
        let Err(text) = render_cross_shard_continue_as_new_result(
            target,
            workflow_id,
            own.as_i32(),
            target_shard,
            &occupancy,
        ) else {
            return Ok(None);
        };
        Ok(Some(name_the_control_file(text, own, &occupancy)))
    }
}

/// The shared failure text, with a note when it names the control file.
///
/// The text names a shard by its number, and the control file has the
/// shard `UNENCODED`. An operator cannot match that shard to a file, so the
/// note names the file.
fn name_the_control_file(text: String, own: ShardId, occupancy: &CrossShardOccupancy) -> String {
    let named = own.is_unencoded()
        || match occupancy {
            CrossShardOccupancy::Occupied { shard } => shard.is_unencoded(),
            CrossShardOccupancy::Indeterminate { uninspected } => {
                uninspected.iter().any(|u| u.shard.is_unencoded())
            }
            _ => false,
        };
    if named {
        format!(
            "{text}. Shard {} ({}) is the control Harvest file of the slot fleet",
            ShardId::UNENCODED,
            ShardId::UNENCODED.as_i32()
        )
    } else {
        text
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
