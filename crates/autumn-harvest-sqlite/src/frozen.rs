//! The rule that picks a value of a remote verdict or of a frozen row.
//!
//! A decider resolves the defaults of a remote cycle from its own registry.
//! The verdict carries them, and the schedule freezes them onto the task
//! row. The driver and the serving process may run an older build, or no
//! build of the type at all. So each step of a remote settle and of a
//! remote task reads the frozen value first.
//!
//! Only a value that the frozen data lacks falls back to the registry of
//! this process. A verdict of an older decider lacks the fields of a later
//! build. A value that neither source holds fails closed where Postgres
//! fails closed. So an unknown type refuses its start, and a rate limit
//! key with no bucket takes no start.
//!
//! An inline claim runs the body with the registration of this process.
//! So it keeps the Postgres rule: the registry of the worker that runs the
//! body applies. A remote result keeps that rule too. The serving process
//! ran the body, so the cap that its result carries wins over the row.
//!
//! An operator route reads the registry of this process only, as on
//! Postgres. A fork override and a pacing override are such routes.

use std::collections::{HashMap, HashSet};

use autumn_harvest::ExecutionId;
use autumn_harvest::completion_trigger::TerminalState;
use uuid::Uuid;

use crate::remote_decision::{FrozenRun, FrozenTarget, FrozenTargetType};

/// The frozen value, or the value of the local registry when the frozen
/// data lacks it.
///
/// `local` runs only for a missing frozen value. So a local registration
/// never replaces a value that the decider froze.
pub fn frozen_or<T>(frozen: Option<T>, local: impl FnOnce() -> Option<T>) -> Option<T> {
    frozen.or_else(local)
}

/// The frozen types of the runs that the settle in progress starts.
///
/// A settle installs them before its batch applies, and takes them away
/// after. The child starts and the cross-type continue-as-new of the batch
/// read them, see [`frozen_or`]. So do the completion triggers that the
/// close of the run fires.
#[derive(Debug, Default)]
pub struct FrozenRuns {
    /// The run of the settle. Only its successor reads `successor`.
    exec: Option<ExecutionId>,
    /// The frozen type of each child, by the child id.
    children: HashMap<ExecutionId, FrozenRun>,
    /// The frozen type of the successor of a cross-type continue-as-new.
    successor: Option<FrozenRun>,
    /// The frozen targets of each completion trigger of the run, by the
    /// trigger id. A trigger can hold one target for each close that the
    /// settle can seal, such as a completion and a timeout.
    targets: HashMap<Uuid, Vec<FrozenTarget>>,
    /// Each pair of a trigger id and a target type that the decision held.
    /// The decider froze a target only for such a pair.
    held: HashSet<(Uuid, String)>,
    /// The frozen policy of each target type that the decider registers,
    /// by the type name. It holds for each close and each state.
    types: HashMap<String, FrozenTargetType>,
}

impl FrozenRuns {
    /// The frozen runs and the frozen trigger targets of a verdict of the
    /// run `exec`. `held` gives each pair of a trigger id and a target type
    /// that the decision held.
    #[must_use]
    pub fn of(
        exec: ExecutionId,
        (runs, targets): (Vec<FrozenRun>, Vec<FrozenTarget>),
        held: impl IntoIterator<Item = (Uuid, String)>,
    ) -> Self {
        let mut frozen = Self {
            exec: Some(exec),
            held: held.into_iter().collect(),
            ..Self::default()
        };
        for target in targets {
            frozen
                .targets
                .entry(target.trigger_id)
                .or_default()
                .push(target);
        }
        for run in runs {
            match run.child_id {
                Some(child) => {
                    frozen.children.insert(child, run);
                }
                None => frozen.successor = Some(run),
            }
        }
        frozen
    }

    /// These frozen runs with the frozen policy of each target type of the
    /// verdict, see [`FrozenTargetType`].
    #[must_use]
    pub fn with_types(mut self, types: Vec<FrozenTargetType>) -> Self {
        self.types = types
            .into_iter()
            .map(|ty| (ty.policy.workflow_name.clone(), ty))
            .collect();
        self
    }

    /// The frozen type of the child `child` of the type `workflow_name`.
    /// `None` when the verdict froze no such child.
    #[must_use]
    pub fn child(&self, child: ExecutionId, workflow_name: &str) -> Option<&FrozenRun> {
        self.children
            .get(&child)
            .filter(|run| run.workflow_name == workflow_name)
    }

    /// The frozen type of the successor of `exec` of the type `target`.
    /// `None` when the verdict froze no such successor.
    #[must_use]
    pub fn successor(&self, exec: ExecutionId, target: &str) -> Option<&FrozenRun> {
        self.successor
            .as_ref()
            .filter(|run| self.exec == Some(exec) && run.workflow_name == target)
    }

    /// The frozen target of the trigger `trigger` that the close of `exec`
    /// in `state` with `error` fires. `None` when the verdict froze no such
    /// target.
    ///
    /// A cascade close of another run reads none. So does a close that the
    /// decider did not plan: another state, or another error. The decider
    /// plans each close that the settle can seal before it reads the store,
    /// see `sealed_close`. A history cap failure is no such close, whether
    /// the cycle completed or failed. The frozen keys come from the planned
    /// input, so they never apply to the input of another error. A frozen
    /// target of another type reads none too. Such a fire reads the frozen
    /// policy of its type, see [`Self::target_type`].
    ///
    /// The target type keeps the schema of the decider for the plan of the
    /// driver. The frozen keys apply only to the input that the decider
    /// planned, see [`FrozenRun::planned_for`]. A trigger whose mapping
    /// changed before the settle plans another input. Its start keeps the
    /// other frozen values, and resolves its keys with the key expressions
    /// of the registry of this process.
    #[must_use]
    pub fn target(
        &self,
        exec: ExecutionId,
        trigger: Uuid,
        target_name: &str,
        (state, error): (TerminalState, Option<&str>),
    ) -> Option<&FrozenTarget> {
        if self.exec != Some(exec) {
            return None;
        }
        self.targets.get(&trigger)?.iter().find(|target| {
            target.state == state
                && target.error.as_deref() == error
                && target.workflow_name == target_name
        })
    }

    /// The frozen policy of the target type `target_name` for a close of
    /// `exec`. `None` when the decider does not register the type, or for a
    /// cascade close of another run.
    ///
    /// The policy holds no state and no input. So it applies to a close
    /// that the decider did not plan, and to a trigger whose state no
    /// planned close reaches. The fire resolves the keys of its own input
    /// with the key expressions of the policy.
    #[must_use]
    pub fn target_type(&self, exec: ExecutionId, target_name: &str) -> Option<&FrozenTargetType> {
        if self.exec != Some(exec) {
            return None;
        }
        self.types.get(target_name)
    }

    /// Whether the start of `target_name` by the trigger `trigger` of the
    /// run `exec` waits for a registration of its type.
    ///
    /// The caller asks only for a start with no frozen type, on a process
    /// that does not register the type. The start then has no quota key, no
    /// concurrency limit and no run timeout. It waits when the decider could
    /// have frozen them. That is so in two cases:
    ///
    /// - The decision did not hold the pair. An operator added the trigger
    ///   or changed its target type after the publish, so the decider never
    ///   saw it.
    /// - The decider froze a target of the type for another close or
    ///   another trigger, and no policy of the type. So it registers the
    ///   type, and this close is one that it did not plan. Only a decider
    ///   of an older build sends no policy of a type.
    ///
    /// A decider of this build also freezes the policy of each registered
    /// target type of the held pairs, see [`Self::target_type`]. Each of
    /// its verdicts carries it, a cut and a failed task too. A start
    /// of such a type has a frozen type, so it never asks here. A held pair
    /// with no frozen policy of its type then has a target type that the
    /// decider does not register. It starts at once with the registry of
    /// this process, as on Postgres. So does a held pair of a verdict of an
    /// older decider with no frozen target of its type. The relay ends each
    /// wait after a grace. A cascade close of another run never waits here.
    #[must_use]
    pub fn awaits_type(&self, exec: ExecutionId, trigger: Uuid, target_name: &str) -> bool {
        if self.exec != Some(exec) {
            return false;
        }
        let held = self.held.contains(&(trigger, target_name.to_owned()));
        let registered = self
            .targets
            .values()
            .flatten()
            .any(|target| target.workflow_name == target_name);
        !held || registered
    }
}

#[cfg(test)]
mod tests {
    use super::frozen_or;

    #[test]
    fn a_frozen_value_wins_and_only_a_missing_one_falls_back() {
        assert_eq!(frozen_or(Some(8), || Some(2)), Some(8));
        assert_eq!(frozen_or(None, || Some(2)), Some(2));
        assert_eq!(frozen_or::<u64>(None, || None), None);
        let mut asked = false;
        assert_eq!(
            frozen_or(Some(1), || {
                asked = true;
                Some(2)
            }),
            Some(1)
        );
        assert!(!asked, "a frozen value never reads the local registry");
    }
}
