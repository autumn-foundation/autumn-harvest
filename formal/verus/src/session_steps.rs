//! The steps of a worker session on the SQLite backend.
//!
//! `acquire_step` decides an acquire, and `member_step` decides a member, a
//! release or a drop release. Both live in `session.rs` of the SQLite crate.
//! The copies below prove these facts:
//!
//! - A past deadline always times out, whatever the row and the slots.
//! - A grant needs a missing row and a free slot. So a grant never takes
//!   the worker past its cap, and a cap of 0 never grants.
//! - A full cap defers, and a defer spends no slot.
//! - Only an active session of this worker with a live lease admits.
//! - A session breaks only while it is active. A refused task never
//!   breaks a session again.

use vstd::prelude::*;

verus! {

/// What an acquire finds for its session id.
pub enum AcquireRow {
    Missing,
    OwnActive,
    Other,
}

/// What an acquire does.
pub enum AcquireStep {
    TimeOut,
    Rejoin,
    Refuse,
    Grant,
    Defer,
}

/// What a session task does.
pub enum MemberStep {
    Admit,
    Refuse,
    BreakHostLost,
    BreakLeaseExpired,
}

/// `acquire_step` as a spec.
pub open spec fn spec_acquire_step(
    past_deadline: bool,
    row: AcquireRow,
    in_use: u32,
    cap: u32,
) -> AcquireStep {
    if past_deadline {
        AcquireStep::TimeOut
    } else {
        match row {
            AcquireRow::OwnActive => AcquireStep::Rejoin,
            AcquireRow::Other => AcquireStep::Refuse,
            AcquireRow::Missing => if in_use < cap {
                AcquireStep::Grant
            } else {
                AcquireStep::Defer
            },
        }
    }
}

// mirror: crates/autumn-harvest-sqlite/src/session.rs acquire_step
pub fn acquire_step(past_deadline: bool, row: AcquireRow, in_use: u32, cap: u32) -> (r: AcquireStep)
    ensures
        r == spec_acquire_step(past_deadline, row, in_use, cap),
        past_deadline ==> r == AcquireStep::TimeOut,
        r == AcquireStep::Grant ==> !past_deadline && row == AcquireRow::Missing && in_use < cap,
        r == AcquireStep::Grant ==> in_use + 1 <= cap,
        cap == 0 ==> r != AcquireStep::Grant,
        r == AcquireStep::Defer ==> !past_deadline && row == AcquireRow::Missing && in_use >= cap,
        r == AcquireStep::Rejoin ==> !past_deadline && row == AcquireRow::OwnActive,
        r == AcquireStep::Refuse ==> !past_deadline && row == AcquireRow::Other,
{
    if past_deadline {
        AcquireStep::TimeOut
    } else {
        match row {
            AcquireRow::OwnActive => AcquireStep::Rejoin,
            AcquireRow::Other => AcquireStep::Refuse,
            AcquireRow::Missing => {
                if in_use < cap {
                    AcquireStep::Grant
                } else {
                    AcquireStep::Defer
                }
            }
        }
    }
}

/// `member_step` as a spec.
pub open spec fn spec_member_step(active: bool, on_this_worker: bool, lease_live: bool) -> MemberStep {
    if !active {
        MemberStep::Refuse
    } else if !on_this_worker {
        MemberStep::BreakHostLost
    } else if !lease_live {
        MemberStep::BreakLeaseExpired
    } else {
        MemberStep::Admit
    }
}

// mirror: crates/autumn-harvest-sqlite/src/session.rs member_step
pub fn member_step(active: bool, on_this_worker: bool, lease_live: bool) -> (r: MemberStep)
    ensures
        r == spec_member_step(active, on_this_worker, lease_live),
        (r == MemberStep::Admit) == (active && on_this_worker && lease_live),
        r == MemberStep::BreakHostLost ==> active && !on_this_worker,
        r == MemberStep::BreakLeaseExpired ==> active && on_this_worker && !lease_live,
        (r == MemberStep::Refuse) == !active,
{
    if !active {
        MemberStep::Refuse
    } else if !on_this_worker {
        MemberStep::BreakHostLost
    } else if !lease_live {
        MemberStep::BreakLeaseExpired
    } else {
        MemberStep::Admit
    }
}

/// The slots in use after `steps` acquires of new sessions on an empty
/// worker. Each acquire sees the slots that the earlier grants took, and
/// `spec_acquire_step` decides it. A grant takes one slot.
pub open spec fn granted(steps: nat, cap: u32) -> nat
    decreases steps,
{
    if steps == 0 {
        0
    } else {
        let before = granted((steps - 1) as nat, cap);
        if spec_acquire_step(false, AcquireRow::Missing, before as u32, cap) == AcquireStep::Grant {
            before + 1
        } else {
            before
        }
    }
}

/// The slots in use never pass the cap, however many acquires run.
pub proof fn theorem_grants_stay_under_the_cap(steps: nat, cap: u32)
    ensures
        granted(steps, cap) <= cap as nat,
    decreases steps,
{
    if steps > 0 {
        theorem_grants_stay_under_the_cap((steps - 1) as nat, cap);
    }
}

} // verus!
