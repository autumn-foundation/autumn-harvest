//! The held-out check of a refine run (issue #3099).
//!
//! `holdout_keeps` decides if a run keeps the overlay that its loop chose.
//! It reads the order keys of two mean scores and the bytes of two prompts.
//! The theorems show that a kept overlay never lowers the score. They also
//! show that a chain of kept overlays never comes back to an earlier one, so
//! repeated refines cannot cycle or grow a prompt for no gain.
//!
//! `agent_select.rs` proves the order of the keys.

use vstd::prelude::*;

verus! {

/// One overlay is better: a higher score, or an equal score with a shorter
/// prompt.
pub open spec fn better(base: (i64, u64), candidate: (i64, u64)) -> bool {
    candidate.0 > base.0 || (candidate.0 == base.0 && candidate.1 < base.1)
}

// mirror: crates/autumn-harvest-agent/src/refine/holdout.rs holdout_keeps
pub const fn holdout_keeps(base: i64, candidate: i64, base_len: u64, candidate_len: u64) -> (r: bool)
    ensures
        r == better((base, base_len), (candidate, candidate_len)),
{
    if candidate == base {
        candidate_len < base_len
    } else {
        candidate > base
    }
}

/// A kept overlay never lowers the score. It grows the prompt only for a
/// higher score.
pub proof fn theorem_a_kept_overlay_never_loses(base: (i64, u64), candidate: (i64, u64))
    ensures
        better(base, candidate) ==> candidate.0 >= base.0,
        better(base, candidate) && candidate.1 >= base.1 ==> candidate.0 > base.0,
        candidate.0 < base.0 ==> !better(base, candidate),
{
}

/// A run never keeps an overlay that equals its base in score and size.
pub proof fn theorem_no_change_is_held_back(base: (i64, u64))
    ensures
        !better(base, base),
{
}

/// Of two overlays that differ in score or size, exactly one is better.
pub proof fn theorem_the_rule_is_a_strict_order(a: (i64, u64), b: (i64, u64), c: (i64, u64))
    ensures
        better(a, b) ==> !better(b, a),
        better(a, b) && better(b, c) ==> better(a, c),
        a != b ==> better(a, b) || better(b, a),
{
}

/// A chain of kept overlays: each one is better than the one before it.
pub open spec fn chain(s: Seq<(i64, u64)>) -> bool {
    forall|i: int| 0 <= i && i + 1 < s.len() ==> better(#[trigger] s[i], s[i + 1])
}

/// Each later overlay of a chain is better than each earlier one. So no
/// chain comes back to an earlier score and size.
pub proof fn theorem_a_chain_never_cycles(s: Seq<(i64, u64)>, i: int, j: int)
    requires
        chain(s),
        0 <= i < j < s.len(),
    ensures
        better(s[i], s[j]),
        s[i] != s[j],
    decreases j - i,
{
    if i + 1 < j {
        theorem_a_chain_never_cycles(s, i, j - 1);
        assert(better(s[j - 1], s[j - 1 + 1]));
    } else {
        assert(better(s[i], s[i + 1]));
    }
}

} // verus!
