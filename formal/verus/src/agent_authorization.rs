//! The connect wait of one tool call (issue #2954).
//!
//! A tool can ask for an authorization: the end user must connect an
//! account first. `ask_step` decides whether the call parks or is refused.
//! `resume_step` decides whether a wait that ended runs the call again.
//! The copies below equal their specs.
//!
//! The spec `runs` folds the two steps over any sequence of wait ends. It
//! models the worst tool: one that asks on each run. The theorems show
//! that a call runs at most `MAX_AUTHORIZATION_WAITS` + 1 times. Each run
//! after the first follows a `Connected` end. A run that cannot wait runs
//! the call once and never parks it.

use vstd::prelude::*;

verus! {

/// The most connect waits of one tool call.
pub const MAX_AUTHORIZATION_WAITS: u32 = 3;

/// `crate::authorization::AskStep`.
pub enum AskStep {
    Wait,
    Refuse,
}

/// `crate::authorization::WaitEnd`.
pub enum WaitEnd {
    Connected,
    Declined,
    Unreadable,
    TimedOut,
    Interrupted,
}

/// `crate::authorization::ResumeStep`.
pub enum ResumeStep {
    Retry,
    Refuse,
}

/// `ask_step` as a spec.
pub open spec fn spec_ask_step(waits: int, can_wait: bool) -> AskStep {
    if can_wait && waits < MAX_AUTHORIZATION_WAITS as int {
        AskStep::Wait
    } else {
        AskStep::Refuse
    }
}

/// `resume_step` as a spec.
pub open spec fn spec_resume_step(end: WaitEnd) -> ResumeStep {
    match end {
        WaitEnd::Connected => ResumeStep::Retry,
        _ => ResumeStep::Refuse,
    }
}

// mirror: crates/autumn-harvest-agent/src/authorization.rs ask_step
pub fn ask_step(waits: u32, can_wait: bool) -> (r: AskStep)
    ensures
        r == spec_ask_step(waits as int, can_wait),
{
    if can_wait && waits < MAX_AUTHORIZATION_WAITS {
        AskStep::Wait
    } else {
        AskStep::Refuse
    }
}

// mirror: crates/autumn-harvest-agent/src/authorization.rs resume_step
pub fn resume_step(end: WaitEnd) -> (r: ResumeStep)
    ensures
        r == spec_resume_step(end),
{
    match end {
        WaitEnd::Connected => ResumeStep::Retry,
        WaitEnd::Declined | WaitEnd::Unreadable | WaitEnd::TimedOut | WaitEnd::Interrupted => {
            ResumeStep::Refuse
        }
    }
}

/// The runs of one call from the run after `waits` waits, when the tool
/// asks on each run and the waits end as `ends`.
///
/// The current run counts as one. A refusal ends the call. A wait with no
/// end in `ends` still waits, so it adds no run.
pub open spec fn runs(waits: int, can_wait: bool, ends: Seq<WaitEnd>) -> int
    decreases ends.len(),
{
    match spec_ask_step(waits, can_wait) {
        AskStep::Refuse => 1,
        AskStep::Wait => if ends.len() == 0 {
            1
        } else {
            match spec_resume_step(ends[0]) {
                ResumeStep::Retry => 1 + runs(waits + 1, can_wait, ends.drop_first()),
                ResumeStep::Refuse => 1,
            }
        },
    }
}

/// From `waits` waits, at most `MAX_AUTHORIZATION_WAITS` - `waits` more
/// runs follow the current one.
proof fn lemma_runs_bound(waits: int, can_wait: bool, ends: Seq<WaitEnd>)
    requires
        0 <= waits <= MAX_AUTHORIZATION_WAITS as int,
    ensures
        1 <= runs(waits, can_wait, ends) <= MAX_AUTHORIZATION_WAITS as int + 1 - waits,
    decreases ends.len(),
{
    if ends.len() > 0 && waits < MAX_AUTHORIZATION_WAITS as int && can_wait {
        lemma_runs_bound(waits + 1, can_wait, ends.drop_first());
    }
}

/// A call runs at least once and at most `MAX_AUTHORIZATION_WAITS` + 1
/// times. So a tool that keeps asking cannot hold a run for ever.
pub proof fn theorem_a_call_runs_a_bounded_number_of_times(can_wait: bool, ends: Seq<WaitEnd>)
    ensures
        1 <= runs(0, can_wait, ends) <= MAX_AUTHORIZATION_WAITS as int + 1,
{
    lemma_runs_bound(0, can_wait, ends);
}

/// A run that cannot wait never parks a call, and runs it once.
pub proof fn theorem_a_run_that_cannot_wait_never_parks(waits: int, ends: Seq<WaitEnd>)
    ensures
        spec_ask_step(waits, false) == AskStep::Refuse,
        runs(waits, false, ends) == 1,
{
}

/// Only a `Connected` end runs a call again.
pub proof fn theorem_only_connected_retries(end: WaitEnd)
    ensures
        (spec_resume_step(end) == ResumeStep::Retry) <==> (end == WaitEnd::Connected),
{
}

/// Each run after the first follows a `Connected` end. With `k` + 1 runs,
/// the first `k` ends are each `Connected`.
proof fn lemma_each_retry_follows_connected(
    waits: int,
    can_wait: bool,
    ends: Seq<WaitEnd>,
    k: int,
)
    requires
        0 <= k,
        k + 1 <= runs(waits, can_wait, ends),
    ensures
        k <= ends.len(),
        forall|i: int| 0 <= i < k ==> ends[i] == WaitEnd::Connected,
    decreases ends.len(),
{
    if k > 0 {
        let rest = ends.drop_first();
        lemma_each_retry_follows_connected(waits + 1, can_wait, rest, k - 1);
        assert forall|i: int| 0 <= i < k implies ends[i] == WaitEnd::Connected by {
            if i > 0 {
                assert(ends[i] == rest[i - 1]);
            }
        }
    }
}

/// A call never runs again without a `Connected` end before each new run.
pub proof fn theorem_a_retry_needs_a_connected_answer(
    can_wait: bool,
    ends: Seq<WaitEnd>,
    k: int,
)
    requires
        0 <= k,
        k + 1 <= runs(0, can_wait, ends),
    ensures
        forall|i: int| 0 <= i < k ==> ends[i] == WaitEnd::Connected,
{
    lemma_each_retry_follows_connected(0, can_wait, ends, k);
}

} // verus!
