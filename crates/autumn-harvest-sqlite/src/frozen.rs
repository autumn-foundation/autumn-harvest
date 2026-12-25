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

use std::collections::HashMap;

use autumn_harvest::ExecutionId;

use crate::remote_decision::FrozenRun;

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
/// read them, see [`frozen_or`].
#[derive(Debug, Default)]
pub struct FrozenRuns {
    /// The run of the settle. Only its successor reads `successor`.
    exec: Option<ExecutionId>,
    /// The frozen type of each child, by the child id.
    children: HashMap<ExecutionId, FrozenRun>,
    /// The frozen type of the successor of a cross-type continue-as-new.
    successor: Option<FrozenRun>,
}

impl FrozenRuns {
    /// The frozen runs of a verdict of the run `exec`.
    #[must_use]
    pub fn of(exec: ExecutionId, runs: Vec<FrozenRun>) -> Self {
        let mut frozen = Self {
            exec: Some(exec),
            ..Self::default()
        };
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
