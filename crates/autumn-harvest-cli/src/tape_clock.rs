//! Tape clock: the shared horizon of the replay tapes (issue #2862).
//!
//! A tape offset counts from the start of the tape. Each tape clamps its
//! offsets to [`TAPE_HORIZON`] before it replays them. So no offset makes an
//! engine clock overflow, and all tapes saturate at the same point.
//!
//! The horizon is the last instant that the engine timestamps hold, late in
//! year 9999, counted from the Unix epoch. The debounce tape maps an
//! offset to an engine timestamp from that epoch, so its horizon is the same.

use std::time::{Duration, Instant};

/// The largest tape offset. A larger offset saturates to it.
///
/// It is `jiff::Timestamp::MAX`, `9999-12-30T22:00:00.999999999Z`, less the
/// Unix epoch.
pub const TAPE_HORIZON: Duration = Duration::new(253_402_207_200, 999_999_999);

/// Clamps `offset` to [`TAPE_HORIZON`].
#[must_use]
pub fn saturate(offset: Duration) -> Duration {
    offset.min(TAPE_HORIZON)
}

/// Maps tape offsets to monotonic instants for an engine clock.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TapeClock {
    base: Instant,
    /// The instant of the horizon, or the first halving of it that the
    /// platform holds.
    end: Instant,
}

impl TapeClock {
    /// A clock that anchors offset zero at the current instant.
    pub(crate) fn new() -> Self {
        let base = Instant::now();
        // Halving reaches zero, and `base + 0` always fits. So `find_map` ends.
        let end = std::iter::successors(Some(TAPE_HORIZON), |span| Some(*span / 2))
            .find_map(|span| base.checked_add(span))
            .unwrap_or(base);
        Self { base, end }
    }

    /// The instant of `offset`. An offset past the horizon saturates.
    ///
    /// A platform that cannot hold the horizon saturates earlier.
    pub(crate) fn instant(&self, offset: Duration) -> Instant {
        self.base
            .checked_add(saturate(offset))
            .map_or(self.end, |at| at.min(self.end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturate_clamps_only_past_the_horizon() {
        assert_eq!(saturate(Duration::ZERO), Duration::ZERO);
        assert_eq!(saturate(TAPE_HORIZON), TAPE_HORIZON);
        assert_eq!(saturate(Duration::MAX), TAPE_HORIZON);
    }

    #[test]
    fn the_clock_saturates_at_the_horizon() {
        let clock = TapeClock::new();
        let far = clock.instant(TAPE_HORIZON);
        assert_eq!(clock.instant(Duration::MAX), far);
        assert_eq!(far.saturating_duration_since(clock.base), TAPE_HORIZON);
        let near = clock.instant(Duration::from_secs(5));
        assert_eq!(
            near.saturating_duration_since(clock.base),
            Duration::from_secs(5)
        );
    }
}
