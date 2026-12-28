//! The stored DAG store keeps every version and moves its pointer by a
//! compare-and-swap (issue #3202).
//!
//! The copy of `decide_activate` below is the kernel of the stored DAG
//! stores. The Postgres and `SQLite` stores call it under the lock of the
//! name. The engine compares content hashes as text. A hash here is a
//! `u64`, because Verus cannot check text. The body of the copy is the
//! same code, because it only compares two hashes with `==`.
//!
//! The spec `Name` models one DAG name: the set of stored hashes, the
//! active pointer, the epoch and the log of moves. The model makes two
//! assumptions:
//!
//! - The model has no delete. A trigger refuses each `UPDATE` of a
//!   version, and the stores have no delete call.
//! - The calls of one name run one after another. The lock of the name
//!   gives that order in each store.

use vstd::prelude::*;

verus! {

/// What an activation expects the pointer to be.
pub enum Expected {
    Any,
    Empty,
    Hash(u64),
}

/// The four outcomes of an activation.
pub enum ActivateDecision {
    UnknownVersion,
    Conflict,
    Unchanged,
    Activate,
}

/// Whether the pointer `actual` meets `expected`.
pub open spec fn spec_holds(actual: Option<u64>, expected: Expected) -> bool {
    match expected {
        Expected::Any => true,
        Expected::Empty => actual.is_none(),
        Expected::Hash(want) => actual == Some(want),
    }
}

/// `decide_activate` as a spec.
pub open spec fn spec_decide_activate(
    known: bool,
    actual: Option<u64>,
    expected: Expected,
    target: u64,
) -> ActivateDecision {
    if !known {
        ActivateDecision::UnknownVersion
    } else if !spec_holds(actual, expected) {
        ActivateDecision::Conflict
    } else if actual == Some(target) {
        ActivateDecision::Unchanged
    } else {
        ActivateDecision::Activate
    }
}

// mirror: crates/autumn-harvest/src/stored_dag/store.rs decide_activate
pub fn decide_activate(known: bool, actual: Option<u64>, expected: Expected, target: u64) -> (r:
    ActivateDecision)
    ensures
        r == spec_decide_activate(known, actual, expected, target),
        !known <==> r == ActivateDecision::UnknownVersion,
        r == ActivateDecision::Activate ==> known && actual != Some(target),
        r == ActivateDecision::Unchanged ==> actual == Some(target),
{
    if !known {
        return ActivateDecision::UnknownVersion;
    }
    let holds = match expected {
        Expected::Any => true,
        Expected::Empty => actual.is_none(),
        Expected::Hash(want) => match actual {
            Some(have) => have == want,
            None => false,
        },
    };
    if !holds {
        return ActivateDecision::Conflict;
    }
    let unchanged = match actual {
        Some(have) => have == target,
        None => false,
    };
    if unchanged {
        return ActivateDecision::Unchanged;
    }
    ActivateDecision::Activate
}

/// One row of the activation log.
pub struct Move {
    pub from: Option<u64>,
    pub to: u64,
}

/// The state of one DAG name.
pub struct Name {
    pub stored: Set<u64>,
    pub active: Option<u64>,
    pub epoch: nat,
    pub moves: Seq<Move>,
}

/// The pointer before the first move, or after the last move.
pub open spec fn last_to(moves: Seq<Move>) -> Option<u64> {
    if moves.len() == 0 {
        None
    } else {
        Some(moves.last().to)
    }
}

/// Each move starts where the move before it ends.
pub open spec fn chained(moves: Seq<Move>) -> bool {
    forall|i: int|
        0 <= i < moves.len() ==> #[trigger] moves[i].from == (if i == 0 {
            None
        } else {
            Some(moves[i - 1].to)
        })
}

/// The pointer is unset or names a stored hash. The epoch counts the log.
/// Each logged target is stored, and the log is a chain that ends at the
/// pointer.
pub open spec fn inv(n: Name) -> bool {
    &&& match n.active {
        None => true,
        Some(h) => n.stored.contains(h),
    }
    &&& n.epoch == n.moves.len()
    &&& forall|i: int| 0 <= i < n.moves.len() ==> n.stored.contains(#[trigger] n.moves[i].to)
    &&& chained(n.moves)
    &&& n.active == last_to(n.moves)
}

/// A publish of `hash`. A stored hash changes nothing.
pub open spec fn publish(n: Name, hash: u64) -> Name {
    Name { stored: n.stored.insert(hash), ..n }
}

/// An activation of `target`. Only `Activate` moves the pointer and logs.
pub open spec fn activate(n: Name, target: u64, expected: Expected) -> Name {
    if spec_decide_activate(n.stored.contains(target), n.active, expected, target)
        == ActivateDecision::Activate {
        Name {
            stored: n.stored,
            active: Some(target),
            epoch: n.epoch + 1,
            moves: n.moves.push(Move { from: n.active, to: target }),
        }
    } else {
        n
    }
}

pub enum Op {
    Publish(u64),
    Activate(u64, Expected),
}

pub open spec fn step(n: Name, op: Op) -> Name {
    match op {
        Op::Publish(hash) => publish(n, hash),
        Op::Activate(target, expected) => activate(n, target, expected),
    }
}

pub open spec fn run(n: Name, ops: Seq<Op>) -> Name
    decreases ops.len(),
{
    if ops.len() == 0 {
        n
    } else {
        run(step(n, ops[0]), ops.drop_first())
    }
}

/// The empty name.
pub open spec fn empty() -> Name {
    Name { stored: Set::empty(), active: None, epoch: 0, moves: Seq::empty() }
}

pub proof fn theorem_the_empty_name_holds_the_invariant()
    ensures
        inv(empty()),
{
}

/// A refused activation and an `Unchanged` one change nothing, so they
/// log nothing.
pub proof fn theorem_only_activate_changes_the_name(n: Name, target: u64, expected: Expected)
    ensures
        spec_decide_activate(n.stored.contains(target), n.active, expected, target)
            != ActivateDecision::Activate ==> activate(n, target, expected) == n,
        activate(n, target, expected).stored == n.stored,
{
}

/// A publish never moves the pointer and never drops a version.
pub proof fn theorem_a_publish_keeps_the_pointer(n: Name, hash: u64)
    ensures
        publish(n, hash).active == n.active,
        publish(n, hash).moves == n.moves,
        publish(n, hash).stored.contains(hash),
        n.stored.subset_of(publish(n, hash).stored),
{
}

pub proof fn theorem_a_step_keeps_the_invariant(n: Name, op: Op)
    requires
        inv(n),
    ensures
        inv(step(n, op)),
{
    match op {
        Op::Publish(hash) => {
            let m = publish(n, hash);
            assert forall|i: int| 0 <= i < m.moves.len() implies m.stored.contains(
                #[trigger] m.moves[i].to,
            ) by {
                assert(n.stored.contains(n.moves[i].to));
            }
        },
        Op::Activate(target, expected) => {
            let m = activate(n, target, expected);
            if m != n {
                assert(m.moves.last().to == target);
                assert forall|i: int| 0 <= i < m.moves.len() implies m.stored.contains(
                    #[trigger] m.moves[i].to,
                ) by {
                    if i < n.moves.len() {
                        assert(m.moves[i] == n.moves[i]);
                    }
                }
                assert forall|i: int| 0 <= i < m.moves.len() implies #[trigger] m.moves[i].from
                    == (if i == 0 {
                    None
                } else {
                    Some(m.moves[i - 1].to)
                }) by {
                    if i < n.moves.len() {
                        assert(m.moves[i] == n.moves[i]);
                        if i > 0 {
                            assert(m.moves[i - 1] == n.moves[i - 1]);
                        }
                    } else {
                        assert(m.moves[i].from == n.active);
                        if i > 0 {
                            assert(m.moves[i - 1] == n.moves[i - 1]);
                        }
                    }
                }
            }
        },
    }
}

/// No sequence of calls drops a version, shortens the log or breaks the
/// invariant.
pub proof fn theorem_no_call_drops_a_version(n: Name, ops: Seq<Op>)
    requires
        inv(n),
    ensures
        inv(run(n, ops)),
        n.stored.subset_of(run(n, ops).stored),
        n.moves.len() <= run(n, ops).moves.len(),
        run(n, ops).moves.subrange(0, n.moves.len() as int) == n.moves,
    decreases ops.len(),
{
    if ops.len() > 0 {
        let next = step(n, ops[0]);
        theorem_a_step_keeps_the_invariant(n, ops[0]);
        theorem_no_call_drops_a_version(next, ops.drop_first());
        assert(next.moves.subrange(0, n.moves.len() as int) == n.moves);
        let end = run(n, ops);
        assert(end.moves.subrange(0, n.moves.len() as int) == next.moves.subrange(
            0,
            next.moves.len() as int,
        ).subrange(0, n.moves.len() as int));
    } else {
        assert(n.moves.subrange(0, n.moves.len() as int) == n.moves);
    }
}

/// Two activations read the same pointer and expect it. The first one
/// moves the pointer. The second one then conflicts, or finds its target
/// already active. So it never moves the pointer again.
pub proof fn theorem_one_of_two_compare_and_swaps_wins(n: Name, first: u64, second: u64)
    requires
        inv(n),
        n.stored.contains(first),
        n.stored.contains(second),
        n.active != Some(first),
    ensures
        ({
            let expected = match n.active {
                None => Expected::Empty,
                Some(h) => Expected::Hash(h),
            };
            let after = activate(n, first, expected);
            &&& after.active == Some(first)
            &&& after.epoch == n.epoch + 1
            &&& activate(after, second, expected) == after
        }),
{
}

/// A rollback is one more activation. It moves the pointer back and logs
/// the move, so the log keeps each earlier move.
pub proof fn theorem_a_rollback_is_logged(n: Name, previous: u64)
    requires
        inv(n),
        n.stored.contains(previous),
        n.active.is_some(),
        n.active != Some(previous),
    ensures
        activate(n, previous, Expected::Hash(n.active.unwrap())).active == Some(previous),
        activate(n, previous, Expected::Hash(n.active.unwrap())).moves.last() == (Move {
            from: n.active,
            to: previous,
        }),
        activate(n, previous, Expected::Hash(n.active.unwrap())).moves.drop_last() == n.moves,
{
    assert(activate(n, previous, Expected::Hash(n.active.unwrap())).moves.drop_last() == n.moves);
}

} // verus!
