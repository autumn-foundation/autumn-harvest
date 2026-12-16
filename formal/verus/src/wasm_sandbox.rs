//! The bounds of one sandboxed WASM invocation (issue #3087).
//!
//! The copies below equal the kernels in
//! `crates/autumn-harvest-wasm/src/kernel.rs`. The proofs show six things:
//!
//! - A wall-clock deadline never ends early, is at least one tick, and
//!   saturates instead of wrapping.
//! - A guest never runs past its start-to-close budget or the ceiling. A
//!   spent budget never starts the guest.
//! - An accepted guest range lies inside guest memory, and no check
//!   overflows.
//! - An oversized output is refused before any range check.
//! - A live host call that fits cannot push the journal past its byte
//!   budget. No budget sum overflows.
//! - A revoked grant never serves recorded data.

use vstd::prelude::*;

verus! {

/// `crate::kernel::KERNEL_MAX_HOST_CALLS`.
pub const KERNEL_MAX_HOST_CALLS: u64 = 256;

/// `crate::kernel::KERNEL_MAX_NAME_BYTES`.
pub const KERNEL_MAX_NAME_BYTES: u64 = 128;

/// `crate::kernel::KERNEL_MAX_CALL_BYTES`.
pub const KERNEL_MAX_CALL_BYTES: u64 = 65536;

/// `crate::kernel::KERNEL_MAX_JOURNAL_BYTES`.
pub const KERNEL_MAX_JOURNAL_BYTES: u64 = 1048576;

/// `crate::kernel::KERNEL_ENTRY_FRAMING_BYTES`.
pub const KERNEL_ENTRY_FRAMING_BYTES: u64 = 96;

/// `crate::kernel::OutputCheck`.
pub enum OutputCheck {
    TooLarge,
    OutOfBounds,
    Within { start: u64, end: u64 },
}

/// `crate::kernel::ReplayStep`.
pub enum ReplayStep {
    Serve,
    Diverge,
}

/// Division with its remainder: `want = interval * q + r`, `0 <= r < interval`.
proof fn lemma_div_parts(want: int, interval: int)
    requires
        0 <= want,
        0 < interval,
    ensures
        want == interval * (want / interval) + want % interval,
        0 <= want % interval < interval,
        0 <= want / interval,
{
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(want, interval);
    vstd::arithmetic::div_mod::lemma_mod_bound(want, interval);
    vstd::arithmetic::div_mod::lemma_div_pos_is_pos(want, interval);
}

// mirror: crates/autumn-harvest-wasm/src/kernel.rs deadline_ticks_nanos
pub fn deadline_ticks_nanos(want: u128, interval: u128) -> (r: u64)
    ensures
        r >= 1,
        interval == 0 ==> r == u64::MAX,
        interval > 0 && r < u64::MAX ==> (r as int) * (interval as int) >= (want as int),
{
    if interval == 0 {
        return u64::MAX;
    }
    let whole = want / interval;
    proof {
        lemma_div_parts(want as int, interval as int);
    }
    let ticks = if want % interval == 0 {
        whole
    } else {
        proof {
            assert(interval >= 2);
            assert(2 * (whole as int) <= (interval as int) * (whole as int)) by (nonlinear_arith)
                requires
                    interval >= 2,
                    whole >= 0,
            ;
        }
        whole + 1
    };
    proof {
        assert((ticks as int) * (interval as int) >= want as int) by (nonlinear_arith)
            requires
                want as int == (interval as int) * (whole as int) + ((want % interval) as int),
                ((want % interval) as int) < (interval as int),
                ticks == whole || ticks == whole + 1,
                (want % interval) == 0 ==> ticks == whole,
                (want % interval) != 0 ==> ticks == whole + 1,
        ;
        assert(ticks == 0 ==> want == 0) by (nonlinear_arith)
            requires
                want as int == (interval as int) * (whole as int) + ((want % interval) as int),
                ticks == whole || ticks == whole + 1,
                (want % interval) == 0 ==> ticks == whole,
                (want % interval) != 0 ==> ticks == whole + 1,
        ;
    }
    if ticks == 0 {
        1
    } else if ticks > u64::MAX as u128 {
        u64::MAX
    } else {
        ticks as u64
    }
}

// mirror: crates/autumn-harvest-wasm/src/kernel.rs guest_budget_nanos
pub fn guest_budget_nanos(deadline: Option<u128>, elapsed: u128, ceiling: u128) -> (r: Option<
    u128,
>)
    ensures
        deadline is None ==> r == Some(ceiling),
        deadline is Some ==> (r is None <==> elapsed >= deadline->0),
        r is Some ==> r->0 <= ceiling,
        deadline is Some && r is Some ==> elapsed + r->0 <= deadline->0,
        deadline is Some && r is Some && ceiling > 0 ==> r->0 > 0,
{
    match deadline {
        None => Some(ceiling),
        Some(d) => {
            if elapsed < d {
                let remaining = d - elapsed;
                if remaining < ceiling {
                    Some(remaining)
                } else {
                    Some(ceiling)
                }
            } else {
                None
            }
        }
    }
}

// mirror: crates/autumn-harvest-wasm/src/kernel.rs guest_range
pub fn guest_range(ptr: u64, len: u64, mem_len: u64) -> (r: Option<(u64, u64)>)
    ensures
        r is Some <==> (ptr as int) + (len as int) <= (mem_len as int),
        r is Some ==> (r->0).0 == ptr && ((r->0).1 as int) == (ptr as int) + (len as int),
        r is Some ==> (r->0).0 <= (r->0).1 <= mem_len,
{
    if ptr > mem_len || len > mem_len - ptr {
        None
    } else {
        Some((ptr, ptr + len))
    }
}

// mirror: crates/autumn-harvest-wasm/src/kernel.rs check_output
pub fn check_output(ptr: u64, len: u64, mem_len: u64, max: u64) -> (r: OutputCheck)
    ensures
        len > max <==> r is TooLarge,
        r is OutOfBounds <==> (len <= max && (ptr as int) + (len as int) > (mem_len as int)),
        r is Within ==> r->start == ptr && r->end as int == ptr as int + len as int,
        r is Within ==> r->end <= mem_len && r->end - r->start <= max,
{
    if len > max {
        return OutputCheck::TooLarge;
    }
    match guest_range(ptr, len, mem_len) {
        None => OutputCheck::OutOfBounds,
        Some((start, end)) => OutputCheck::Within { start, end },
    }
}

// mirror: crates/autumn-harvest-wasm/src/kernel.rs unpack_output
pub fn unpack_output(bits: u64) -> (r: (u64, u64))
    ensures
        r.0 < 4294967296,
        r.1 < 4294967296,
        r.0 as int * 4294967296 + r.1 as int == bits as int,
{
    proof {
        lemma_div_parts(bits as int, 4294967296);
        assert((bits as int) / 4294967296 < 4294967296) by (nonlinear_arith)
            requires
                bits as int == 4294967296 * ((bits as int) / 4294967296) + (bits as int) % 4294967296,
                0 <= (bits as int) % 4294967296,
                (bits as int) <= (u64::MAX as int),
        ;
    }
    (bits / 4_294_967_296, bits % 4_294_967_296)
}

/// `crate::kernel::KERNEL_CALL_BYTES_CEILING`.
pub const KERNEL_CALL_BYTES_CEILING: u64 = 4194304;

/// `crate::kernel::KERNEL_JOURNAL_BYTES_CEILING`.
pub const KERNEL_JOURNAL_BYTES_CEILING: u64 = 268435456;

/// `crate::kernel::CallBudget`.
pub struct CallBudget {
    pub calls: u64,
    pub call_bytes: u64,
    pub journal_bytes: u64,
}

/// The bytes that one live call that fits reserves.
pub open spec fn reserve(name_len: int, req_len: int, call_bytes: int) -> int {
    KERNEL_ENTRY_FRAMING_BYTES as int + (6 * name_len + 2) + (2 * req_len + 2) + (2 * call_bytes
        + 2)
}

// mirror: crates/autumn-harvest-wasm/src/kernel.rs host_call_fits
pub fn host_call_fits(
    cursor: u64,
    recorded: u64,
    bytes: u64,
    name_len: u64,
    req_len: u64,
    budget: CallBudget,
) -> (r: bool)
    ensures
        r ==> cursor < budget.calls,
        r ==> name_len <= KERNEL_MAX_NAME_BYTES && req_len <= budget.call_bytes,
        r ==> budget.call_bytes <= KERNEL_CALL_BYTES_CEILING && budget.journal_bytes
            <= KERNEL_JOURNAL_BYTES_CEILING,
        r && cursor >= recorded ==> bytes as int + reserve(
            name_len as int,
            req_len as int,
            budget.call_bytes as int,
        ) <= budget.journal_bytes as int,
{
    if budget.call_bytes > KERNEL_CALL_BYTES_CEILING || budget.journal_bytes
        > KERNEL_JOURNAL_BYTES_CEILING {
        return false;
    }
    if cursor >= budget.calls {
        return false;
    }
    if name_len > KERNEL_MAX_NAME_BYTES || req_len > budget.call_bytes {
        return false;
    }
    if cursor < recorded {
        return true;
    }
    let reserve = KERNEL_ENTRY_FRAMING_BYTES + (6 * name_len + 2) + (2 * req_len + 2) + (2
        * budget.call_bytes + 2);
    bytes <= budget.journal_bytes && reserve <= budget.journal_bytes - bytes
}

// mirror: crates/autumn-harvest-wasm/src/kernel.rs replay_step
pub fn replay_step(same_call: bool, recorded_denied: bool, granted: bool) -> (r: ReplayStep)
    ensures
        r is Serve <==> same_call && (recorded_denied || granted),
{
    if !same_call || (!recorded_denied && !granted) {
        ReplayStep::Diverge
    } else {
        ReplayStep::Serve
    }
}

/// A live journal that starts within budget stays within budget after any
/// number of live calls that fit. Each call adds at most its reserve.
pub proof fn theorem_fitting_calls_keep_the_journal_in_budget(
    bytes: int,
    name_len: int,
    req_len: int,
    call_bytes: int,
    journal_bytes: int,
    added: int,
)
    requires
        0 <= bytes,
        0 <= added <= reserve(name_len, req_len, call_bytes),
        bytes + reserve(name_len, req_len, call_bytes) <= journal_bytes,
    ensures
        bytes + added <= journal_bytes,
{
}

} // verus!
