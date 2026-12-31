//! The permits of an eager activity start.
//!
//! An eager start takes an activity slot without a claim. The queued rows
//! must not wait behind it. `permits_to_keep` gives the permits that stay
//! free, and `permits_to_grant` gives the rows that can start. The theorems
//! show that any run of decisions leaves the reserve free.
//!
//! One lock makes the read of the free permits and the grant one step among
//! decisions. See `EagerStarts::take_permits` in
//! `crates/autumn-harvest/src/worker/eager.rs`. A claim loop does not take
//! that lock. The model has no step of a claim loop between the read and the
//! grant. There one grant can use a permit of the reserve.

use vstd::prelude::*;

verus! {

pub const MAX_EAGER_ROWS: usize = 8;

pub const BACKLOG_SHARE: usize = 4;

// mirror: crates/autumn-harvest/src/eager_start.rs permits_to_keep
pub const fn permits_to_keep(claim_targets: usize, total: usize, backlog: bool) -> (r: usize)
    ensures
        r >= 1,
        r >= claim_targets,
        backlog ==> r >= total / 4,
        r > 1 && r > claim_targets ==> backlog && r == total / 4,
{
    let base = if claim_targets > 1 { claim_targets } else { 1 };
    let share = total / BACKLOG_SHARE;
    if backlog && share > base { share } else { base }
}

/// The rows that can start.
pub open spec fn spec_grant(free: int, keep: int, wanted: int) -> int {
    let spare = if free > keep { free - keep } else { 0 };
    let capped = if wanted < 8 { wanted } else { 8 };
    if spare < capped { spare } else { capped }
}

// mirror: crates/autumn-harvest/src/eager_start.rs permits_to_grant
pub const fn permits_to_grant(free: usize, keep: usize, wanted: usize) -> (r: usize)
    ensures
        r == spec_grant(free as int, keep as int, wanted as int),
        r <= wanted,
        r <= MAX_EAGER_ROWS,
        r <= free,
{
    let spare = if free > keep { free - keep } else { 0 };
    let capped = if wanted < MAX_EAGER_ROWS {
        wanted
    } else {
        MAX_EAGER_ROWS
    };
    if spare < capped { spare } else { capped }
}

// mirror: crates/autumn-harvest/src/eager_start.rs backlog_after
pub const fn backlog_after(was: bool, asked: usize, claimed: usize, activities: usize) -> (r: bool)
    ensures
        claimed < asked ==> !r,
        claimed >= asked && activities > 0 ==> r,
        claimed >= asked && activities == 0 ==> r == was,
{
    if claimed < asked {
        false
    } else {
        was || activities > 0
    }
}

/// The free permits after a run of decisions, one after the other.
pub open spec fn free_after(free: int, keep: int, wanted: Seq<int>) -> int
    decreases wanted.len(),
{
    if wanted.len() == 0 {
        free
    } else {
        let before = free_after(free, keep, wanted.drop_last());
        before - spec_grant(before, keep, wanted.last())
    }
}

/// No run of decisions takes a permit of the reserve.
pub proof fn theorem_decisions_never_take_the_reserve(free: int, keep: int, wanted: Seq<int>)
    requires
        free >= 0,
        keep >= 0,
        forall|i: int| 0 <= i < wanted.len() ==> #[trigger] wanted[i] >= 0,
    ensures
        free >= keep ==> free_after(free, keep, wanted) >= keep,
        free < keep ==> free_after(free, keep, wanted) == free,
    decreases wanted.len(),
{
    if wanted.len() > 0 {
        assert(wanted.last() == wanted[wanted.len() - 1]);
        theorem_decisions_never_take_the_reserve(free, keep, wanted.drop_last());
    }
}

/// With a free permit, a claim loop finds one after any run of decisions.
pub proof fn theorem_a_claim_loop_finds_a_permit(free: int, keep: int, wanted: Seq<int>)
    requires
        free >= 1,
        keep >= 1,
        forall|i: int| 0 <= i < wanted.len() ==> #[trigger] wanted[i] >= 0,
    ensures
        free_after(free, keep, wanted) >= 1,
{
    theorem_decisions_never_take_the_reserve(free, keep, wanted);
}

} // verus!
