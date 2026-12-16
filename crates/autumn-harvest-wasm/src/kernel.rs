//! Pure kernels of the sandbox (issue #3087).
//!
//! Each function here decides one bound of an invocation. None of them
//! touches wasmtime, a clock or guest memory, so Verus proves each one.
//! `formal/verus/src/wasm_sandbox.rs` holds the copies and the proofs.
//!
//! The kernels work on integers. A `Duration` wrapper converts at the edge,
//! because Verus has no model of `Duration`.

use std::time::Duration;

/// Most host calls of one run, as the kernel counts them.
pub const KERNEL_MAX_HOST_CALLS: u64 = 256;

/// Longest capability name, in bytes, as the kernel counts it.
pub const KERNEL_MAX_NAME_BYTES: u64 = 128;

/// Largest request or response of one host call, in bytes.
pub const KERNEL_MAX_CALL_BYTES: u64 = 64 * 1024;

/// Largest journal of one run, in bytes of its JSON form.
pub const KERNEL_MAX_JOURNAL_BYTES: u64 = 1024 * 1024;

/// An upper bound on the JSON framing of one journal entry.
pub const KERNEL_ENTRY_FRAMING_BYTES: u64 = 96;

/// Nanoseconds in one second.
const NANOS_PER_SECOND: u128 = 1_000_000_000;

#[expect(
    clippy::manual_is_multiple_of,
    clippy::cast_possible_truncation,
    reason = "Verus has no model of `is_multiple_of`, and the branch above the cast bounds `ticks` by `u64::MAX`"
)]
/// The number of epoch ticks that covers `want` nanoseconds.
///
/// It rounds up, so a deadline never ends early. It is at least 1, because
/// a deadline of 0 ticks traps at once. It saturates at `u64::MAX`, so an
/// absurd deadline never wraps to a short one. A zero `interval` gives
/// `u64::MAX`. The proof is in `formal/verus/src/wasm_sandbox.rs`.
#[must_use]
pub const fn deadline_ticks_nanos(want: u128, interval: u128) -> u64 {
    if interval == 0 {
        return u64::MAX;
    }
    let whole = want / interval;
    let ticks = if want % interval == 0 {
        whole
    } else {
        whole + 1
    };
    if ticks == 0 {
        1
    } else if ticks > u64::MAX as u128 {
        u64::MAX
    } else {
        ticks as u64
    }
}

/// The wall-clock budget of the guest, in nanoseconds, or `None`.
///
/// `deadline` is the start-to-close budget of the attempt. `elapsed` is the
/// time that the host spent before the guest starts. `ceiling` is the
/// mandatory wall-clock ceiling of the limits.
///
/// - No deadline gives the ceiling.
/// - An elapsed time at or over the deadline gives `None`. The caller then
///   fails fast and never starts the guest.
/// - Otherwise the remaining time, capped at the ceiling.
///
/// So the guest never runs past its start-to-close budget or the ceiling.
/// The proof is in `formal/verus/src/wasm_sandbox.rs`.
#[must_use]
pub const fn guest_budget_nanos(
    deadline: Option<u128>,
    elapsed: u128,
    ceiling: u128,
) -> Option<u128> {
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

/// The half-open range `ptr..ptr + len` in a guest memory of `mem_len`
/// bytes, or `None` when it does not fit.
///
/// The check never overflows, so a guest pointer near `u64::MAX` cannot
/// wrap into range. The proof is in `formal/verus/src/wasm_sandbox.rs`.
#[must_use]
pub const fn guest_range(ptr: u64, len: u64, mem_len: u64) -> Option<(u64, u64)> {
    if ptr > mem_len || len > mem_len - ptr {
        None
    } else {
        Some((ptr, ptr + len))
    }
}

/// The verdict on the output location that a guest returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputCheck {
    /// The output is longer than the host accepts.
    TooLarge,
    /// The output range leaves guest memory.
    OutOfBounds,
    /// The output is the range `start..end` of guest memory.
    Within {
        /// The first byte.
        start: u64,
        /// One past the last byte.
        end: u64,
    },
}

/// Check an output location of `len` bytes at `ptr` against guest memory.
///
/// The size check comes first. So an oversized output is refused before
/// the host reads a byte of it, whatever its pointer. The proof is in
/// `formal/verus/src/wasm_sandbox.rs`.
#[must_use]
pub const fn check_output(ptr: u64, len: u64, mem_len: u64, max: u64) -> OutputCheck {
    if len > max {
        return OutputCheck::TooLarge;
    }
    match guest_range(ptr, len, mem_len) {
        None => OutputCheck::OutOfBounds,
        Some((start, end)) => OutputCheck::Within { start, end },
    }
}

/// Split the packed `run` result into `(ptr, len)`.
///
/// The guest packs `(ptr << 32) | len`. The caller reinterprets the `i64`
/// as `u64` first, so a high bit in `ptr` never sign-extends. The proof is
/// in `formal/verus/src/wasm_sandbox.rs`.
#[must_use]
pub const fn unpack_output(bits: u64) -> (u64, u64) {
    (bits / 4_294_967_296, bits % 4_294_967_296)
}

/// The largest per-call budget that the kernel admits: 4 MiB.
pub const KERNEL_CALL_BYTES_CEILING: u64 = 4 * 1024 * 1024;

/// The largest journal budget that the kernel admits: 256 MiB.
pub const KERNEL_JOURNAL_BYTES_CEILING: u64 = 256 * 1024 * 1024;

/// The host-call budgets of one run, as the kernel sees them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallBudget {
    /// Most host calls of the run.
    pub calls: u64,
    /// Largest request or response of one call.
    pub call_bytes: u64,
    /// Largest journal.
    pub journal_bytes: u64,
}

/// Whether the next host call stays within the budgets of the run.
///
/// `cursor` is the index of the call. `recorded` is the number of journal
/// entries, so a call below it replays. `bytes` is the size of the journal.
///
/// A live call reserves room for its largest entry. So an admitted call
/// cannot push the journal past its budget. Escaping can grow a name six
/// times, and JSON text two times. A message is already bounded in its
/// escaped form. A budget over its ceiling admits nothing, so no sum can
/// overflow. The proof is in `formal/verus/src/wasm_sandbox.rs`.
#[must_use]
pub const fn host_call_fits(
    cursor: u64,
    recorded: u64,
    bytes: u64,
    name_len: u64,
    req_len: u64,
    budget: CallBudget,
) -> bool {
    if budget.call_bytes > KERNEL_CALL_BYTES_CEILING
        || budget.journal_bytes > KERNEL_JOURNAL_BYTES_CEILING
    {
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
    let reserve = KERNEL_ENTRY_FRAMING_BYTES
        + (6 * name_len + 2)
        + (2 * req_len + 2)
        + (2 * budget.call_bytes + 2);
    bytes <= budget.journal_bytes && reserve <= budget.journal_bytes - bytes
}

/// The step of a host call that has a recorded journal entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayStep {
    /// Give the recorded outcome to the guest.
    Serve,
    /// Stop the run with a divergence.
    Diverge,
}

/// Decide a host call that has a recorded entry.
///
/// A call that differs from its entry diverges. A recorded answer for a
/// capability that is no longer granted diverges too, so a revoked grant
/// never serves recorded data. A recorded denial replays as a denial. The
/// proof is in `formal/verus/src/wasm_sandbox.rs`.
#[must_use]
pub const fn replay_step(same_call: bool, recorded_denied: bool, granted: bool) -> ReplayStep {
    if !same_call || (!recorded_denied && !granted) {
        ReplayStep::Diverge
    } else {
        ReplayStep::Serve
    }
}

/// The nanoseconds of `d`.
#[must_use]
pub const fn nanos(d: Duration) -> u128 {
    d.as_nanos()
}

/// The `Duration` of `n` nanoseconds. It saturates at `Duration::MAX`.
#[must_use]
pub fn from_nanos(n: u128) -> Duration {
    let secs = u64::try_from(n / NANOS_PER_SECOND).unwrap_or(u64::MAX);
    let sub = u32::try_from(n % NANOS_PER_SECOND).unwrap_or(0);
    Duration::new(secs, sub)
}

/// [`guest_budget_nanos`] over `Duration`s.
#[must_use]
pub fn guest_budget(
    deadline: Option<Duration>,
    elapsed: Duration,
    ceiling: Duration,
) -> Option<Duration> {
    guest_budget_nanos(deadline.map(nanos), nanos(elapsed), nanos(ceiling)).map(from_nanos)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u128 = 1_000_000;

    #[test]
    fn deadline_ticks_round_up_clamp_and_saturate() {
        assert_eq!(deadline_ticks_nanos(0, MS), 1);
        assert_eq!(deadline_ticks_nanos(1, MS), 1);
        assert_eq!(deadline_ticks_nanos(MS, MS), 1);
        assert_eq!(deadline_ticks_nanos(MS + 1, MS), 2);
        assert_eq!(deadline_ticks_nanos(1_500_000, MS), 2);
        assert_eq!(deadline_ticks_nanos(300_000 * MS, MS), 300_000);
        assert_eq!(deadline_ticks_nanos(u128::MAX, MS), u64::MAX);
        assert_eq!(deadline_ticks_nanos(u128::MAX, 1), u64::MAX);
        assert_eq!(deadline_ticks_nanos(5, 0), u64::MAX);
    }

    #[test]
    fn guest_budget_charges_pre_guest_time() {
        let s = |n: u64| Duration::from_secs(n);
        assert_eq!(guest_budget(None, s(3), s(10)), Some(s(10)));
        assert_eq!(guest_budget(Some(s(10)), s(3), s(300)), Some(s(7)));
        assert_eq!(guest_budget(Some(s(10)), s(3), s(5)), Some(s(5)));
        assert_eq!(guest_budget(Some(s(4)), s(4), s(300)), None);
        assert_eq!(guest_budget(Some(s(2)), s(5), s(300)), None);
        assert_eq!(guest_budget(Some(s(4)), Duration::ZERO, s(300)), Some(s(4)));
        assert_eq!(
            guest_budget(Some(Duration::MAX), Duration::ZERO, Duration::MAX),
            Some(Duration::MAX)
        );
    }

    #[test]
    fn guest_range_refuses_overflow_and_overrun() {
        assert_eq!(guest_range(0, 0, 0), Some((0, 0)));
        assert_eq!(guest_range(10, 6, 16), Some((10, 16)));
        assert_eq!(guest_range(10, 7, 16), None);
        assert_eq!(guest_range(17, 0, 16), None);
        assert_eq!(guest_range(u64::MAX, 2, u64::MAX), None);
        assert_eq!(guest_range(2, u64::MAX, u64::MAX), None);
    }

    #[test]
    fn check_output_tests_the_size_before_the_range() {
        assert_eq!(check_output(u64::MAX, 9, 8, 8), OutputCheck::TooLarge);
        assert_eq!(check_output(4, 8, 8, 8), OutputCheck::OutOfBounds);
        assert_eq!(
            check_output(0, 8, 8, 8),
            OutputCheck::Within { start: 0, end: 8 }
        );
    }

    #[test]
    fn unpack_output_never_sign_extends() {
        let packed: i64 = (0x8000_0001_u64 << 32 | 7).cast_signed();
        assert!(packed < 0);
        assert_eq!(unpack_output(packed.cast_unsigned()), (0x8000_0001, 7));
        assert_eq!(unpack_output(u64::MAX), (0xFFFF_FFFF, 0xFFFF_FFFF));
    }

    const DEFAULT_BUDGET: CallBudget = CallBudget {
        calls: KERNEL_MAX_HOST_CALLS,
        call_bytes: KERNEL_MAX_CALL_BYTES,
        journal_bytes: KERNEL_MAX_JOURNAL_BYTES,
    };

    #[test]
    fn host_call_fits_keeps_the_journal_in_budget() {
        let admits = |cursor, recorded, bytes, name, req| {
            host_call_fits(cursor, recorded, bytes, name, req, DEFAULT_BUDGET)
        };
        // A replayed call skips the byte check but not the call count.
        assert!(admits(0, 1, u64::MAX, 1, 1));
        assert!(!admits(256, 300, 0, 1, 1));
        // A live call reserves its largest entry.
        assert!(admits(0, 0, 0, 128, 65_536));
        let reserve = 96 + (6 + 2) + (2 + 2) + (2 * 65_536 + 2);
        assert!(admits(0, 0, KERNEL_MAX_JOURNAL_BYTES - reserve, 1, 1));
        assert!(!admits(0, 0, KERNEL_MAX_JOURNAL_BYTES - reserve + 1, 1, 1));
        assert!(!admits(0, 0, 0, 129, 1));
        assert!(!admits(0, 0, 0, 1, 65_537));
    }

    #[test]
    fn host_call_fits_refuses_a_budget_over_its_ceiling() {
        let wide = CallBudget {
            calls: 10,
            call_bytes: KERNEL_CALL_BYTES_CEILING,
            journal_bytes: KERNEL_JOURNAL_BYTES_CEILING,
        };
        assert!(host_call_fits(0, 0, 0, 1, KERNEL_CALL_BYTES_CEILING, wide));
        let over = CallBudget {
            call_bytes: KERNEL_CALL_BYTES_CEILING + 1,
            ..wide
        };
        assert!(!host_call_fits(0, 0, 0, 1, 1, over));
        let over = CallBudget {
            journal_bytes: KERNEL_JOURNAL_BYTES_CEILING + 1,
            ..wide
        };
        assert!(!host_call_fits(0, 0, 0, 1, 1, over));
        assert!(!host_call_fits(10, 0, 0, 1, 1, wide));
    }

    #[test]
    fn replay_step_refuses_a_revoked_grant() {
        assert_eq!(replay_step(false, true, true), ReplayStep::Diverge);
        assert_eq!(replay_step(true, false, false), ReplayStep::Diverge);
        assert_eq!(replay_step(true, true, false), ReplayStep::Serve);
        assert_eq!(replay_step(true, false, true), ReplayStep::Serve);
    }

    #[test]
    fn from_nanos_saturates() {
        assert_eq!(from_nanos(u128::MAX).as_secs(), u64::MAX);
        assert_eq!(from_nanos(nanos(Duration::MAX)), Duration::MAX);
        assert_eq!(from_nanos(1_500_000_000), Duration::from_millis(1500));
    }
}
