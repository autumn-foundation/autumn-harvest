//! A strategy run never passes the draw caps of its policy (issue #2439).
//!
//! `draw_plan` admits the draw count and the concurrency of one run.
//! `wave_end` splits the draws into waves. `next_policy_revision` counts
//! the changes of a policy row. `answer_retry_cap` and
//! `retry_after_reject` bound the answer check of a run (issue #2442). The
//! copies below are the kernels in `sampling/admit.rs` of the agent crate
//! and in `agent_policy_log.rs`.
//!
//! The proofs show:
//!
//! - An admitted run has from 1 to `max_draws` draws.
//! - Its concurrency is from 1 to the cap of the policy, to
//!   `MAX_PARALLEL_CHILDREN` and to the draw count.
//! - Each wave holds from 1 to `concurrency` draws, and the waves cover
//!   each draw once. So no more than `concurrency` draws run at one time.
//! - A revision moves up by one and never wraps.
//! - An answer check never has more retries than the policy cap or
//!   `MAX_ANSWER_RETRIES`.
//! - In `spec_answers`, a spec model of the loop, a run with the cap `c`
//!   asks for exactly `c + 1` answers when each answer is rejected. The
//!   proptest `the_answers_of_a_run_never_pass_the_cap` links the model to
//!   the engine kernels.
//!
//! `sample_step` gives the next wave of an `agent_sample` run (issue
//! #2443). A wave holds from 1 to `concurrency` draws, and never passes
//! the planned draws. It never holds more draws than tokens are left. So
//! each draw of a wave gets at least one token, and the shares sum to the
//! tokens left.
//!
//! `cascade_step` gives the next tier of a cascade run. It skips each tier
//! that the mandate forbids, and it never returns a tier before `next`.
//! `spec_ran` is a spec model of the run. In it, each tier runs at most
//! once and in order. Each tier that runs is one that the mandate allows.
//! `cascade_order` is the loop of the engine over `cascade_step`. The
//! proof shows that it asks exactly the tiers of `spec_ran`.
//!
//! `beam_draws` and `beam_slots` bound a beam run of `agent_sample`. The
//! draws are the product `width × expansion × max_rounds`, saturated. A
//! round keeps at most `width` less the complete beams. So a round has at
//! most `width` live beams, and the steps of each schedule never pass the
//! admitted draws.

use vstd::arithmetic::div_mod::*;
use vstd::prelude::*;

verus! {

/// The bound on concurrent children in the agent crate.
pub const MAX_PARALLEL_CHILDREN: u32 = 16;

/// The bound on the answer retries of a policy in the agent crate.
pub const MAX_ANSWER_RETRIES: u32 = 16;

/// The integer part of an admission.
pub enum DrawPlan {
    Run { draws: u32, concurrency: u32 },
    NoDraws,
    TooManyDraws,
    TooManyConcurrent,
}

/// The cap on the concurrency: the policy cap, at most
/// `MAX_PARALLEL_CHILDREN` and at least 1.
pub open spec fn spec_cap(max_concurrent: u32) -> int {
    if max_concurrent > MAX_PARALLEL_CHILDREN {
        MAX_PARALLEL_CHILDREN as int
    } else if max_concurrent == 0 {
        1
    } else {
        max_concurrent as int
    }
}

// mirror: crates/autumn-harvest-agent/src/sampling/admit.rs draw_plan
pub fn draw_plan(max_draws: u32, max_concurrent: u32, draws: u32, asked: u32) -> (r: DrawPlan)
    ensures
        draws == 0 <==> r is NoDraws,
        r is TooManyDraws <==> (draws > 0 && draws > max_draws),
        r is TooManyConcurrent <==> (draws > 0 && draws <= max_draws && asked > spec_cap(
            max_concurrent,
        )),
        r is Run ==> r->Run_draws == draws,
        r is Run ==> 1 <= r->Run_draws <= max_draws,
        r is Run ==> 1 <= r->Run_concurrency,
        r is Run ==> r->Run_concurrency <= r->Run_draws,
        r is Run ==> r->Run_concurrency <= MAX_PARALLEL_CHILDREN,
        r is Run ==> r->Run_concurrency <= spec_cap(max_concurrent),
        r is Run && asked > 0 && asked <= draws ==> r->Run_concurrency == asked,
{
    if draws == 0 {
        return DrawPlan::NoDraws;
    }
    if draws > max_draws {
        return DrawPlan::TooManyDraws;
    }
    let mut cap = max_concurrent;
    if cap > MAX_PARALLEL_CHILDREN {
        cap = MAX_PARALLEL_CHILDREN;
    }
    if cap == 0 {
        cap = 1;
    }
    if asked > cap {
        return DrawPlan::TooManyConcurrent;
    }
    let mut concurrency = if asked == 0 { cap } else { asked };
    if concurrency > draws {
        concurrency = draws;
    }
    DrawPlan::Run { draws, concurrency }
}

/// `wave_end` as a spec.
pub open spec fn spec_wave_end(draws: int, concurrency: int, start: int) -> int {
    let width = if concurrency == 0 { 1 } else { concurrency };
    if start >= draws {
        draws
    } else if draws - start < width {
        draws
    } else {
        start + width
    }
}

// mirror: crates/autumn-harvest-agent/src/sampling/admit.rs wave_end
pub fn wave_end(draws: u32, concurrency: u32, start: u32) -> (r: u32)
    ensures
        r == spec_wave_end(draws as int, concurrency as int, start as int),
        start < draws ==> start < r <= draws,
        start < draws && concurrency > 0 ==> r - start <= concurrency,
        start < draws && concurrency == 0 ==> r == start + 1,
        start >= draws ==> r == draws,
{
    if start >= draws {
        return draws;
    }
    let width = if concurrency == 0 { 1 } else { concurrency };
    let left = draws - start;
    if left < width {
        draws
    } else {
        start + width
    }
}

/// The number of waves from `start`, and the draws that they cover.
pub open spec fn covered(draws: int, concurrency: int, start: int) -> int
    decreases draws - start,
{
    if start >= draws || start < 0 {
        0
    } else {
        let end = spec_wave_end(draws, concurrency, start);
        if end <= start {
            0
        } else {
            (end - start) + covered(draws, concurrency, end)
        }
    }
}

/// The waves from `start` cover each draw after it exactly once.
pub proof fn theorem_the_waves_cover_each_draw_once(draws: int, concurrency: int, start: int)
    requires
        0 <= start <= draws,
        concurrency >= 0,
    ensures
        covered(draws, concurrency, start) == draws - start,
    decreases draws - start,
{
    if start < draws {
        let end = spec_wave_end(draws, concurrency, start);
        assert(start < end <= draws);
        theorem_the_waves_cover_each_draw_once(draws, concurrency, end);
    }
}

/// The next step of a sample run.
pub enum SampleStep {
    Wave { width: u32 },
    Done,
    BudgetExceeded,
}

// mirror: crates/autumn-harvest-agent/src/sampling/admit.rs sample_step
pub fn sample_step(draws: u32, started: u32, concurrency: u32, budgeted: bool, tokens_left: u32) -> (r: SampleStep)
    ensures
        r is Done <==> started >= draws,
        r is BudgetExceeded <==> (started < draws && budgeted && tokens_left == 0),
        r is Wave ==> 1 <= r->Wave_width,
        r is Wave ==> started + r->Wave_width <= draws,
        r is Wave && concurrency > 0 ==> r->Wave_width <= concurrency,
        r is Wave && concurrency == 0 ==> r->Wave_width == 1,
        r is Wave && budgeted ==> r->Wave_width <= tokens_left,
{
    if started >= draws {
        return SampleStep::Done;
    }
    if budgeted && tokens_left == 0 {
        return SampleStep::BudgetExceeded;
    }
    let mut width = wave_end(draws, concurrency, started) - started;
    if budgeted && width > tokens_left {
        width = tokens_left;
    }
    SampleStep::Wave { width }
}

/// Each draw of a wave gets at least one token. A wave never holds more
/// draws than tokens are left, so the base share is at least 1.
pub proof fn theorem_each_draw_of_a_wave_gets_a_token(left: int, width: int, index: int)
    requires
        1 <= width <= left,
    ensures
        crate::agent_siblings::share(left, width, index) >= 1,
        crate::agent_siblings::total(left, width, width) == left,
{
    lemma_fundamental_div_mod(left, width);
    lemma_mod_pos_bound(left, width);
    let q = left / width;
    assert(q >= 1) by (nonlinear_arith)
        requires
            left == width * q + left % width,
            0 <= left % width < width,
            width <= left,
    ;
    crate::agent_siblings::theorem_the_shares_sum_to_the_remainder(left, width);
}

/// The next step of a cascade run.
pub enum CascadeStep {
    Run { tier: usize },
    Done,
    BudgetExceeded,
}

/// The first tier at or after `next` that the mandate allows, or the tier
/// count when no such tier is left.
pub open spec fn spec_first_allowed(allowed: Seq<bool>, next: int) -> int
    decreases allowed.len() - next,
{
    if next >= allowed.len() {
        allowed.len() as int
    } else if allowed[next] {
        next
    } else {
        spec_first_allowed(allowed, next + 1)
    }
}

// mirror: crates/autumn-harvest-agent/src/sampling/admit.rs cascade_step
pub fn cascade_step(allowed: &[bool], next: usize, budgeted: bool, tokens_left: u32) -> (r: CascadeStep)
    ensures
        r is Done <==> spec_first_allowed(allowed@, next as int) >= allowed@.len(),
        r is BudgetExceeded <==> (spec_first_allowed(allowed@, next as int) < allowed@.len()
            && budgeted && tokens_left == 0),
        r is Run ==> r->Run_tier == spec_first_allowed(allowed@, next as int),
        r is Run ==> next <= r->Run_tier < allowed@.len(),
        r is Run ==> allowed@[r->Run_tier as int],
        r is Run ==> forall|i: int| next <= i < r->Run_tier ==> !allowed@[i],
        r is Run ==> !(budgeted && tokens_left == 0),
        r is Done ==> forall|i: int| next <= i < allowed@.len() ==> !allowed@[i],
{
    let mut tier = next;
    while tier < allowed.len() && !allowed[tier]
        invariant
            next <= tier,
            spec_first_allowed(allowed@, next as int) == spec_first_allowed(allowed@, tier as int),
            forall|i: int| next <= i < tier ==> !allowed@[i],
        decreases allowed.len() - tier,
    {
        tier += 1;
    }
    if tier >= allowed.len() {
        return CascadeStep::Done;
    }
    if budgeted && tokens_left == 0 {
        return CascadeStep::BudgetExceeded;
    }
    CascadeStep::Run { tier }
}

/// The tiers that a cascade runs from `next` when no tier accepts and the
/// budget holds: each tier that the mandate allows, in order.
pub open spec fn spec_ran(allowed: Seq<bool>, next: int) -> Seq<int>
    decreases allowed.len() - next,
{
    if next < 0 || next >= allowed.len() {
        Seq::empty()
    } else if allowed[next] {
        seq![next] + spec_ran(allowed, next + 1)
    } else {
        spec_ran(allowed, next + 1)
    }
}

/// Each tier of `spec_ran` is at or after `next`, is a real tier, and is a
/// tier that the mandate allows.
pub proof fn lemma_each_ran_tier_is_allowed(allowed: Seq<bool>, next: int)
    requires
        0 <= next,
    ensures
        forall|k: int|
            0 <= k < spec_ran(allowed, next).len() ==> next <= #[trigger] spec_ran(allowed, next)[k]
                < allowed.len() && allowed[spec_ran(allowed, next)[k]],
    decreases allowed.len() - next,
{
    if next < allowed.len() {
        lemma_each_ran_tier_is_allowed(allowed, next + 1);
        if allowed[next] {
            let rest = spec_ran(allowed, next + 1);
            assert forall|k: int| 0 < k < 1 + rest.len() implies (seq![next] + rest)[k] == rest[k
                - 1] by {}
        }
    }
}

/// A cascade runs each tier at most once, and in tier order.
pub proof fn theorem_a_cascade_runs_each_tier_at_most_once(allowed: Seq<bool>, next: int)
    requires
        0 <= next,
    ensures
        forall|i: int, j: int|
            0 <= i < j < spec_ran(allowed, next).len() ==> #[trigger] spec_ran(allowed, next)[i]
                < #[trigger] spec_ran(allowed, next)[j],
    decreases allowed.len() - next,
{
    if next < allowed.len() {
        theorem_a_cascade_runs_each_tier_at_most_once(allowed, next + 1);
        lemma_each_ran_tier_is_allowed(allowed, next + 1);
        if allowed[next] {
            let rest = spec_ran(allowed, next + 1);
            assert forall|k: int| 0 < k < 1 + rest.len() implies (seq![next] + rest)[k] == rest[k
                - 1] by {}
        }
    }
}

/// The tier of a `Run` step heads the rest of the run. So a loop that
/// calls `cascade_step` and then moves `next` past the tier runs exactly
/// `spec_ran(allowed, 0)`.
pub proof fn theorem_the_step_tier_heads_the_run(allowed: Seq<bool>, next: int)
    requires
        0 <= next,
    ensures
        spec_first_allowed(allowed, next) >= allowed.len() ==> spec_ran(allowed, next).len() == 0,
        spec_first_allowed(allowed, next) < allowed.len() ==> spec_ran(allowed, next) == seq![
            spec_first_allowed(allowed, next),
        ] + spec_ran(allowed, spec_first_allowed(allowed, next) + 1),
    decreases allowed.len() - next,
{
    if next < allowed.len() && !allowed[next] {
        theorem_the_step_tier_heads_the_run(allowed, next + 1);
    }
}

/// The loop of `run_tiers` with no budget and no tier that accepts. It
/// calls `cascade_step`, asks the tier, and moves `next` past it. The
/// proof shows that it asks exactly the tiers of `spec_ran`, in order.
pub fn cascade_order(allowed: &[bool]) -> (r: Vec<usize>)
    ensures
        r@.map_values(|t: usize| t as int) == spec_ran(allowed@, 0),
{
    let len = allowed.len();
    let mut ran: Vec<usize> = Vec::new();
    let mut next: usize = 0;
    loop
        invariant
            len == allowed@.len(),
            next <= len,
            ran@.map_values(|t: usize| t as int) + spec_ran(allowed@, next as int) == spec_ran(
                allowed@,
                0,
            ),
        ensures
            ran@.map_values(|t: usize| t as int) == spec_ran(allowed@, 0),
        decreases len - next,
    {
        proof {
            theorem_the_step_tier_heads_the_run(allowed@, next as int);
        }
        let step = cascade_step(allowed, next, false, 0);
        match step {
            CascadeStep::Run { tier } => {
                proof {
                    assert(tier < len);
                    assert(tier as int == spec_first_allowed(allowed@, next as int));
                    let before = ran@.map_values(|t: usize| t as int);
                    let rest = spec_ran(allowed@, tier as int + 1);
                    assert(ran@.push(tier).map_values(|t: usize| t as int) =~= before.push(
                        tier as int,
                    ));
                    assert(before.push(tier as int) + rest =~= before + (seq![tier as int]
                        + rest));
                }
                ran.push(tier);
                next = tier + 1;
            },
            _ => {
                proof {
                    assert(spec_first_allowed(allowed@, next as int) >= allowed@.len());
                    assert(spec_ran(allowed@, next as int).len() == 0);
                    let before = ran@.map_values(|t: usize| t as int);
                    assert(before + spec_ran(allowed@, next as int) =~= before);
                }
                break ;
            },
        }
    }
    ran
}

/// `next_policy_revision` as a spec.
pub open spec fn spec_next_policy_revision(current: u64) -> Option<u64> {
    if current < u64::MAX {
        Some((current + 1) as u64)
    } else {
        None
    }
}

// mirror: crates/autumn-harvest/src/agent_policy_log.rs next_policy_revision
pub fn next_policy_revision(current: u64) -> (r: Option<u64>)
    ensures
        r == spec_next_policy_revision(current),
        r.is_some() ==> r.unwrap() == current + 1,
        r.is_some() ==> r.unwrap() >= 1,
        r.is_none() ==> current == u64::MAX,
{
    if current < u64::MAX {
        Some(current + 1)
    } else {
        None
    }
}

// mirror: crates/autumn-harvest-agent/src/sampling/admit.rs answer_retry_cap
pub fn answer_retry_cap(policy_max: u32, asked: u32) -> (r: Option<u32>)
    ensures
        r.is_some() ==> r.unwrap() == asked,
        r.is_some() ==> asked <= policy_max && asked <= MAX_ANSWER_RETRIES,
        r.is_none() ==> asked > policy_max || asked > MAX_ANSWER_RETRIES,
{
    let mut cap = policy_max;
    if cap > MAX_ANSWER_RETRIES {
        cap = MAX_ANSWER_RETRIES;
    }
    if asked > cap {
        return None;
    }
    Some(asked)
}

// mirror: crates/autumn-harvest-agent/src/sampling/admit.rs retry_after_reject
pub fn retry_after_reject(rejections: u32, cap: u32) -> (r: bool)
    ensures
        r == (rejections <= cap),
{
    rejections <= cap
}

/// The answers of a run whose every answer is rejected, from the answer
/// with the count `rejections`. The loop asks again while
/// `retry_after_reject` holds.
pub open spec fn spec_answers(cap: int, rejections: int) -> int
    decreases cap + 1 - rejections,
{
    if rejections < 1 || rejections > cap {
        rejections
    } else {
        spec_answers(cap, rejections + 1)
    }
}

/// With the cap `cap`, a run asks for exactly `cap + 1` answers when the
/// check rejects each one.
pub proof fn theorem_a_run_asks_for_cap_plus_one_answers(cap: int, rejections: int)
    requires
        1 <= rejections <= cap + 1,
    ensures
        spec_answers(cap, rejections) == cap + 1,
    decreases cap + 1 - rejections,
{
    if rejections <= cap {
        theorem_a_run_asks_for_cap_plus_one_answers(cap, rejections + 1);
    }
}

/// The saturation of a draw count at `u32::MAX`.
pub open spec fn saturate32(n: int) -> int {
    if n > u32::MAX as int { u32::MAX as int } else { n }
}

/// `beam_draws` as a spec: the product, saturated at `u32::MAX`.
pub open spec fn spec_beam_draws(width: int, expansion: int, max_rounds: int) -> int {
    saturate32(width * expansion * max_rounds)
}

// mirror: crates/autumn-harvest-agent/src/sampling/admit.rs beam_draws
pub fn beam_draws(width: u32, expansion: u32, max_rounds: u32) -> (r: u32)
    ensures
        r == spec_beam_draws(width as int, expansion as int, max_rounds as int),
        r == 0 <==> (width == 0 || expansion == 0 || max_rounds == 0),
{
    proof {
        let w = width as int;
        let e = expansion as int;
        let m = max_rounds as int;
        assert(w * e >= 0 && w * e * m >= 0) by (nonlinear_arith)
            requires w >= 0, e >= 0, m >= 0;
        assert(w * e > u32::MAX as int && m >= 1 ==> w * e * m > u32::MAX as int)
            by (nonlinear_arith)
            requires w * e >= 0, m >= 0;
        assert((w * e == 0 || m == 0) <==> w * e * m == 0) by (nonlinear_arith)
            requires w * e >= 0, m >= 0;
        assert((w == 0 || e == 0) <==> w * e == 0) by (nonlinear_arith)
            requires w >= 0, e >= 0;
        assert(u32::MAX as int * m == 0 <==> m == 0) by (nonlinear_arith)
            requires m >= 0;
        assert(m >= 1 ==> u32::MAX as int * m >= u32::MAX as int) by (nonlinear_arith)
            requires m >= 0;
    }
    width.saturating_mul(expansion).saturating_mul(max_rounds)
}

// mirror: crates/autumn-harvest-agent/src/sampling/admit.rs beam_slots
pub fn beam_slots(width: u32, complete: u32) -> (r: u32)
    ensures
        r <= width,
        complete >= width ==> r == 0,
        complete < width ==> r == width - complete,
{
    width.saturating_sub(complete)
}

/// The steps of a beam run whose round `i` has `live[i]` live beams.
pub open spec fn spec_beam_steps(live: Seq<int>, expansion: int) -> int
    decreases live.len(),
{
    if live.len() == 0 {
        0
    } else {
        live[0] * expansion + spec_beam_steps(live.drop_first(), expansion)
    }
}

/// A run of at most `max_rounds` rounds, each with at most `width` live
/// beams, runs at most `width × expansion × max_rounds` steps. So, when
/// `beam_draws` does not saturate, the steps never pass it, and the
/// admission bounds every schedule.
pub proof fn theorem_a_beam_never_passes_its_draws(
    live: Seq<int>,
    width: int,
    expansion: int,
    max_rounds: int,
)
    requires
        0 <= width,
        0 <= expansion,
        live.len() <= max_rounds,
        forall|i: int| 0 <= i < live.len() ==> 0 <= #[trigger] live[i] <= width,
    ensures
        spec_beam_steps(live, expansion) <= width * expansion * max_rounds,
    decreases live.len(),
{
    if live.len() == 0 {
        assert(width * expansion * max_rounds >= 0) by (nonlinear_arith)
            requires width >= 0, expansion >= 0, max_rounds >= 0;
    } else {
        let rest = live.drop_first();
        assert forall|i: int| 0 <= i < rest.len() implies 0 <= #[trigger] rest[i] <= width by {
            assert(rest[i] == live[i + 1]);
        }
        theorem_a_beam_never_passes_its_draws(rest, width, expansion, max_rounds - 1);
        assert(live[0] * expansion <= width * expansion) by (nonlinear_arith)
            requires 0 <= live[0] <= width, expansion >= 0;
        assert(width * expansion * (max_rounds - 1) + width * expansion
            == width * expansion * max_rounds) by (nonlinear_arith);
    }
}

} // verus!
