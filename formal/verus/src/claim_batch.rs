//! The size of one batch claim, the rows that a batch keeps, and the wake
//! of a second claim loop.
//!
//! A claim loop holds a permit of each allowed kind for each row that it asks
//! for. A batch keeps its rows in claim order up to the second row with a
//! key. So a concurrency key or a rate-limit bucket meets at most one row of
//! a batch. A second claim loop wakes only when it can claim a useful batch.

use vstd::prelude::*;

verus! {

pub open spec fn spec_claim_batch_size(workflow: int, activity: int, max: int) -> int {
    let rows = if workflow == 0 {
        activity
    } else if activity == 0 {
        workflow
    } else if workflow < activity {
        workflow
    } else {
        activity
    };
    if rows == 0 || max == 0 {
        1
    } else if rows <= max {
        rows
    } else {
        max
    }
}

// mirror: crates/autumn-harvest/src/worker/activity_gates.rs claim_batch_size
pub fn claim_batch_size(workflow: usize, activity: usize, max: usize) -> (r: usize)
    ensures
        r as int == spec_claim_batch_size(workflow as int, activity as int, max as int),
{
    let rows = if workflow == 0 || (activity != 0 && activity < workflow) {
        activity
    } else {
        workflow
    };
    if rows == 0 || max == 0 {
        1
    } else if rows <= max {
        rows
    } else {
        max
    }
}

/// A batch is never empty and never over its cap. Each allowed kind has a
/// permit for every row.
pub proof fn theorem_a_batch_fits_each_allowed_kind(workflow: int, activity: int, max: int)
    requires
        workflow >= 0,
        activity >= 0,
        max >= 0,
    ensures
        ({
            let r = spec_claim_batch_size(workflow, activity, max);
            &&& r >= 1
            &&& max >= 1 ==> r <= max
            &&& workflow > 0 ==> r <= workflow
            &&& activity > 0 ==> r <= activity
        }),
{
}

pub open spec fn spec_claim_wakes_peer(claimed: int, free: int, cap: int) -> bool {
    if claimed == 0 {
        false
    } else if cap <= 1 {
        true
    } else {
        free >= cap - cap / 2
    }
}

// mirror: crates/autumn-harvest/src/worker/activity_gates.rs claim_wakes_peer
pub fn claim_wakes_peer(claimed: usize, free: usize, cap: usize) -> (r: bool)
    ensures
        r == spec_claim_wakes_peer(claimed as int, free as int, cap as int),
{
    if claimed == 0 {
        false
    } else if cap <= 1 {
        true
    } else {
        free >= cap - cap / 2
    }
}

/// An empty claim wakes no loop, so an idle worker polls at the rate of one
/// loop. A claim of one row per statement wakes a loop on each success. A
/// batch claim that found rows wakes one exactly when half a batch of permits
/// is free, so the woken loop has a permit.
pub proof fn theorem_a_woken_peer_can_claim(claimed: int, free: int, cap: int)
    requires
        claimed >= 0,
        free >= 0,
        cap >= 0,
    ensures
        claimed == 0 ==> !spec_claim_wakes_peer(claimed, free, cap),
        claimed > 0 && cap <= 1 ==> spec_claim_wakes_peer(claimed, free, cap),
        claimed > 0 && cap > 1 ==> (spec_claim_wakes_peer(claimed, free, cap) <==> 2 * free >= cap),
        cap > 1 && spec_claim_wakes_peer(claimed, free, cap) ==> free >= 1,
{
}

/// The rows from `i` on that come before the next keyed row.
pub open spec fn first_keyed_from(keyed: Seq<bool>, i: int) -> int
    decreases keyed.len() - i,
{
    if i >= keyed.len() {
        keyed.len() as int
    } else if keyed[i] {
        i
    } else {
        first_keyed_from(keyed, i + 1)
    }
}

/// The rows that `candidate` keeps of the ranked rows. `keyed[i]` holds when
/// row `i` carries a concurrency key or a rate-limit key.
pub open spec fn kept(keyed: Seq<bool>) -> int {
    if keyed.len() == 0 {
        0
    } else {
        first_keyed_from(keyed, 1)
    }
}

proof fn lemma_the_scan_stops_at_the_first_key(keyed: Seq<bool>, i: int)
    requires
        0 <= i <= keyed.len(),
    ensures
        i <= first_keyed_from(keyed, i) <= keyed.len(),
        forall|j: int| i <= j < first_keyed_from(keyed, i) ==> !keyed[j],
        first_keyed_from(keyed, i) < keyed.len() ==> keyed[first_keyed_from(keyed, i)],
    decreases keyed.len() - i,
{
    if i < keyed.len() && !keyed[i] {
        lemma_the_scan_stops_at_the_first_key(keyed, i + 1);
    }
}

/// A batch keeps its first row and the longest run after it with no key.
/// So only the first kept row may carry a key.
pub proof fn theorem_only_the_first_kept_row_carries_a_key(keyed: Seq<bool>)
    ensures
        0 <= kept(keyed) <= keyed.len(),
        keyed.len() > 0 ==> kept(keyed) >= 1,
        forall|j: int| 1 <= j < kept(keyed) ==> !keyed[j],
        kept(keyed) < keyed.len() ==> keyed[kept(keyed)],
{
    if keyed.len() > 0 {
        lemma_the_scan_stops_at_the_first_key(keyed, 1);
    }
}

} // verus!
