//! The pure shard checks of a cross-type continue-as-new.

/// State of the `(workflow_name, workflow_id)` uniqueness slot the successor
/// is about to take (issue #803).
///
/// For a **same-type** continuation the predecessor *is* the occupant.
/// Sealing it `CONTINUED_AS_NEW` inside the transaction frees the slot, which
/// is why the legacy insert needed no check at all. A **cross-type**
/// continuation takes a different slot that sealing the predecessor does not
/// free, so it must be resolved explicitly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SuccessorSlot {
    /// Nothing to do: nobody occupies the slot, or (the same-type case) the
    /// predecessor's own seal frees it.
    Free,
}

/// Outcome of `worker::reject_cross_shard_continue_as_new`'s cheap, I/O-free checks
/// (issue #803, extended issue #1308).
///
/// Split out so the inert / co-located / divergent matrix stays unit-testable
/// without installing a process-global router. Installing one would race
/// sibling tests in the same binary. This matches how
/// [`classify_successor_slot`] and `worker::classify_continue_as_new_target` are
/// tested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrossShardContinueAsNewFastPath {
    /// The transition needs no occupancy check: allow it.
    Allow,
    /// The target key routes to a different shard than the predecessor's.
    /// An occupancy check on `target_shard` decides the outcome.
    NeedsOccupancyCheck {
        /// The shard the target key's rendezvous hash names.
        target_shard: crate::types::ShardId,
    },
}

/// Pure decision behind `worker::reject_cross_shard_continue_as_new`'s fast path.
///
/// `target_shard == None` means no global router is installed.
#[must_use]
pub fn classify_cross_shard_continue_as_new(
    target: &str,
    predecessor_type: &str,
    predecessor_shard: i32,
    target_shard: Option<crate::types::ShardId>,
) -> CrossShardContinueAsNewFastPath {
    if target == predecessor_type {
        // Naming the OWN type of the run is a supported request: it re-resolves
        // the declared defaults of that type. It leaves `(workflow_name,
        // workflow_id)` untouched, so the misrouting rationale below does not
        // apply. The successor stays on the shard of the predecessor, exactly as
        // a legacy same-type continuation does.
        //
        // Load-bearing, not theoretical: with explicit shard placement (issue
        // #697), a run is deliberately pinned OFF its hash-derived shard. Without
        // this arm, every such entity would be failed terminally the moment it
        // named its own type.
        return CrossShardContinueAsNewFastPath::Allow;
    }
    let Some(target_shard) = target_shard else {
        // No global router installed: the target shard is unknowable here, and
        // a deployment without a router is single-shard by construction.
        return CrossShardContinueAsNewFastPath::Allow;
    };
    if target_shard.as_i32() == predecessor_shard {
        return CrossShardContinueAsNewFastPath::Allow;
    }
    CrossShardContinueAsNewFastPath::NeedsOccupancyCheck { target_shard }
}

/// Pure decision behind `worker::resolve_successor_slot` (issue #803).
///
/// Split out so the free / self / terminal-occupant / live-occupant matrix is
/// unit-testable without a database.
///
/// # Errors
///
/// Returns the failure reason of the run when another run of `target`
/// holds the key. That run is live, or terminal.
pub fn classify_successor_slot(
    target: &str,
    workflow_id: &str,
    predecessor: uuid::Uuid,
    occupant: Option<(uuid::Uuid, &str)>,
) -> Result<SuccessorSlot, String> {
    let Some((id, state)) = occupant else {
        return Ok(SuccessorSlot::Free);
    };
    if id == predecessor {
        // The caller named its OWN type — a supported request (it re-resolves
        // that type's declared defaults, which the legacy `continue_as_new`
        // deliberately does not). The predecessor is its own occupant, and its
        // seal inside this same transaction frees the slot, exactly as it does
        // for a same-type continuation. Without this arm the natural typed
        // form `continue_as_new_as(&own_info(), input)` would report the run as
        // blocking itself and fail it terminally.
        return Ok(SuccessorSlot::Free);
    }
    if crate::erase::is_terminal_state(state) {
        // A prior run of this phase finished. It can come from a win-back loop
        // such as `churned -> trial -> churned`. It can also be the separate run
        // that an external caller started by naming the old type.
        //
        // Do not RELEASE the slot by rewriting the state of that run to
        // `CONTINUED_AS_NEW`. The seal of the predecessor looks like the same
        // move, but it is not. The predecessor did continue into the successor,
        // and it records a `WorkflowContinuedAsNew` event that says so. This
        // occupant is an UNRELATED completed run. PR #1159 rejects a release
        // for two reasons:
        //
        // 1. `CONTINUED_AS_NEW` is read as a LINK, not a terminal.
        //    `execution::read_external_await_terminal` walks history for the
        //    successor id. It returns `NotYetTerminal` when none is recorded.
        //    So an `await_external_workflow` (#757) on that old id would park
        //    FOREVER, and `/result` (#527) likewise stops reporting its outcome.
        //    Appending a link event instead would be worse, not better. The old
        //    run never continued into the successor. So `/result` and awaits on
        //    it would start reporting the outcome of the SUCCESSOR as its own.
        // 2. For a schedule-attributed run it corrupts #488 carryover.
        //    The output query of `resolve_carryover` selects
        //    `state = 'COMPLETED'`. So re-stating the most recent slot drops it,
        //    and the next fire reads an older or empty `last_completion_result`.
        //    That is an incremental cursor rolling BACKWARD. `execution.rs`'s
        //    re-run path already forbids sealing a schedule-attributed source in
        //    as many words.
        //
        // No seal state is safe: `TERMINATED` avoids the infinite park but
        // still rewrites a COMPLETED run's reported outcome and still drops it
        // from carryover. A terminal run is a durable historical record that
        // callers may hold an id for. So it is not for this path to rewrite.
        // Reject, and let the operator decide.
        return Err(format!(
            "continue_as_new target workflow type '{target}' already has a terminal execution \
             ({id}, state {state}) for workflow_id '{workflow_id}', and harvest's \
             (workflow_name, workflow_id) uniqueness counts a terminal run as occupying the key. \
             Releasing it would rewrite that run's recorded outcome — breaking await/result for \
             anyone holding its id, and rolling a scheduled carryover cursor backward — so this \
             run was failed instead. Reset (issue #148) or erase execution {id} to free the key, \
             or continue under a different workflow_id"
        ));
    }
    Err(format!(
        "continue_as_new target workflow type '{target}' already has a live execution ({id}, \
         state {state}) for workflow_id '{workflow_id}'; harvest admits one active run per \
         (workflow_name, workflow_id), so this run was failed rather than displacing it — \
         resolve execution {id}, then restart or reset (issue #148) this entity to reach that phase"
    ))
}

/// The verdict of a cross-shard continue-as-new from its occupancy check.
///
/// `Ok` lets the transition through. `Err` holds the terminal failure text.
/// An indeterminate check fails closed, as a confirmed occupant does. Both
/// backends render the verdict here, so the text cannot drift.
///
/// # Errors
///
/// Returns the failure text when another shard holds the key, or when the
/// check could not read every expected shard.
pub fn render_cross_shard_continue_as_new_result(
    target: &str,
    workflow_id: &str,
    predecessor_shard: i32,
    target_shard: crate::types::ShardId,
    occupancy: &super::location::CrossShardOccupancy,
) -> Result<(), String> {
    use super::location::CrossShardOccupancy;
    match occupancy {
        CrossShardOccupancy::Free => Ok(()),
        CrossShardOccupancy::Occupied { shard } => Err(format!(
            "continue_as_new into '{target}' would place the successor on shard \
             {predecessor_shard} (the predecessor's shard, since the seal and the successor \
             insert are one transaction), but a live run already holds the key ('{target}', \
             '{workflow_id}') on shard {shard}. Two live runs would share one business key. Keep \
             this entity on one type and branch internally, or run a single-shard deployment"
        )),
        CrossShardOccupancy::Indeterminate { uninspected } => Err(format!(
            "continue_as_new into '{target}' would place the successor on shard \
             {predecessor_shard}. The key ('{target}', '{workflow_id}') routes to shard \
             {} but the fan-out could not check every expected shard for a live run: {}. \
             Refusing to risk two live runs sharing one business key. Retry the continuation",
            target_shard.as_i32(),
            uninspected
                .iter()
                .map(|u| format!("shard {} ({})", u.shard, u.reason))
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}
