//! Tape clock: the shared horizon of the replay tapes (issue #2862).
//!
//! A tape offset counts from the start of the tape. Each tape clamps its
//! offsets to [`TAPE_HORIZON`] before it replays them. So no offset makes an
//! engine clock overflow, and all tapes saturate at the same point.
//!
//! The shed tape and the breaker tape also map offsets to an [`Instant`]. A
//! platform clock that cannot hold the horizon gets a shorter one. Each of
//! those tapes clamps to the horizon of its clock, so the tape and the engine
//! always read the same offset.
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
pub(crate) fn saturate(offset: Duration) -> Duration {
    offset.min(TAPE_HORIZON)
}

/// Maps tape offsets to monotonic instants for an engine clock.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TapeClock {
    base: Instant,
    /// [`TAPE_HORIZON`], or the first halving of it that the platform holds.
    horizon: Duration,
    /// The instant of `horizon`.
    end: Instant,
}

impl TapeClock {
    /// A clock that anchors offset zero at the current instant.
    pub(crate) fn new() -> Self {
        let base = Instant::now();
        // Halving reaches zero, and `base + 0` always fits. So `find_map` ends.
        let (horizon, end) = std::iter::successors(Some(TAPE_HORIZON), |span| Some(*span / 2))
            .find_map(|span| base.checked_add(span).map(|end| (span, end)))
            .unwrap_or((Duration::ZERO, base));
        Self { base, horizon, end }
    }

    /// The largest offset that this clock holds.
    #[cfg(test)]
    pub(crate) const fn horizon(&self) -> Duration {
        self.horizon
    }

    /// Clamps `offset` to the horizon of this clock.
    pub(crate) fn clamp(&self, offset: Duration) -> Duration {
        offset.min(self.horizon)
    }

    /// The instant of `offset`. An offset past the horizon saturates.
    pub(crate) fn instant(&self, offset: Duration) -> Instant {
        self.base
            .checked_add(self.clamp(offset))
            .unwrap_or(self.end)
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
        assert!(clock.horizon() <= TAPE_HORIZON);
        // Each platform clock holds at least 1/16 of the horizon, about 500 years.
        assert!(clock.horizon() >= TAPE_HORIZON / 16);
        #[cfg(target_os = "linux")]
        assert_eq!(clock.horizon(), TAPE_HORIZON);
        let far = clock.instant(clock.horizon());
        assert_eq!(clock.instant(Duration::MAX), far);
        assert_eq!(clock.clamp(Duration::MAX), clock.horizon());
        assert_eq!(far.saturating_duration_since(clock.base), clock.horizon());
        let near = clock.instant(Duration::from_secs(5));
        assert_eq!(
            near.saturating_duration_since(clock.base),
            Duration::from_secs(5)
        );
    }
}
