//! The rules of an eager activity start.
//!
//! A decision that schedules an activity usually writes a queued row. A
//! worker then claims the row and records the start, each in its own
//! transaction. An eager start does all three in the transaction of the
//! decision. The row is written claimed and started by the deciding worker,
//! and the worker runs the body right after the commit.
//!
//! Both backends use this module, so one rule decides which row can start at
//! once. A backend adds only the facts that it alone knows. Postgres adds
//! the free permits and the state of the queue. SQLite runs one body at a
//! time, so it starts at most one row for each decision.
//!
//! An eager start skips the claim. So it skips each gate of the claim too.
//! [`StartNeeds`] names those gates. A row that needs one of them goes to the
//! queue, and the ordinary claim applies the gate.
//!
//! See `docs/design/DESIGN-eager-activity-start.md` for the full argument.

use std::time::Duration;

/// The most rows that one decision starts eagerly.
///
/// It equals the largest claim batch. So one decision never takes more
/// permits than one claim does.
pub const MAX_EAGER_ROWS: usize = 8;

/// The longest time from the write of an eager row to the start of its body.
///
/// Past it, the worker does not run the body. It gives the claim back, and
/// the queue starts the next attempt. A long gap means that a peer can hold
/// the row already, for example after a stall of this process.
pub const MAX_HANDOFF: Duration = Duration::from_secs(1);

/// The shortest attempt timeout or total deadline of an eager row.
///
/// The timeout runs from the write of the row. With a shorter timeout, a
/// slow commit would use a large part of it.
pub const MIN_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(1);

/// The part of a timeout that the hand-off can use, as a divisor.
const HANDOFF_SHARE: u32 = 4;

/// The outcome label of a started row on the `harvest.activity.eager_start`
/// metric. [`Refusal::label`] gives the other ones.
pub const STARTED_LABEL: &str = "started";

/// Why an activity row goes to the queue and does not start eagerly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Refusal {
    /// A concurrency key caps the running rows of the key.
    ConcurrencyKey,
    /// The start takes a rate token.
    RateLimit,
    /// The row has a fairness key, and the queue shares its slots by key.
    FairnessKey,
    /// A worker session pins the row, or the row manages a session.
    Session,
    /// The activity requires worker capabilities.
    Capabilities,
    /// The activity has a circuit breaker.
    CircuitBreaker,
    /// The body is a WASM guest, whose start is recorded after its module
    /// loads.
    Sandboxed,
    /// The run belongs to another build.
    OtherBuild,
    /// An attempt timeout or the time to the total deadline is shorter than
    /// [`MIN_ATTEMPT_TIMEOUT`].
    ShortTimeout,
    /// The worker does not serve the queue of the row, or the row is on
    /// another queue than the first row of the decision.
    OtherQueue,
    /// The worker has no body for the activity.
    NotRegistered,
    /// An operator holds the queue or the activity type.
    Held,
    /// An older row of this worker must start first, or no permit is free.
    NoCapacity,
}

impl Refusal {
    /// The label of this reason on the `harvest.activity.eager_start` metric.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::ConcurrencyKey => "concurrency_key",
            Self::RateLimit => "rate_limit",
            Self::FairnessKey => "fairness_key",
            Self::Session => "session",
            Self::Capabilities => "capabilities",
            Self::CircuitBreaker => "circuit_breaker",
            Self::Sandboxed => "sandboxed",
            Self::OtherBuild => "other_build",
            Self::ShortTimeout => "short_timeout",
            Self::OtherQueue => "other_queue",
            Self::NotRegistered => "not_registered",
            Self::Held => "held",
            Self::NoCapacity => "no_capacity",
        }
    }
}

/// The gates that one activity row needs before its body can start.
///
/// The default needs none, so a backend sets each fact that it reads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)] // Each fact is one gate of the claim.
pub struct StartNeeds {
    /// The row has a concurrency key.
    pub concurrency_key: bool,
    /// The row has a rate limit key.
    pub rate_limit: bool,
    /// The row has a fairness key.
    pub fairness_key: bool,
    /// The row is a member of a worker session, or it manages one.
    pub session: bool,
    /// The activity requires worker capabilities.
    pub capabilities: bool,
    /// The activity has a circuit breaker.
    pub circuit_breaker: bool,
    /// The body is a WASM guest.
    pub sandboxed: bool,
    /// The run is pinned to a build that this worker does not run.
    pub other_build: bool,
    /// The worker does not serve the queue of the row.
    pub other_queue: bool,
    /// The worker has no body for the activity.
    pub not_registered: bool,
    /// The start-to-close timeout of one attempt.
    pub start_to_close: Option<Duration>,
    /// The heartbeat timeout of one attempt.
    pub heartbeat_timeout: Option<Duration>,
    /// The time that is left to the schedule-to-close deadline.
    pub schedule_to_close: Option<Duration>,
}

impl StartNeeds {
    /// The first reason that sends this row to the queue, or `None` when the
    /// row can start at once.
    #[must_use]
    pub fn refusal(&self) -> Option<Refusal> {
        [
            (self.not_registered, Refusal::NotRegistered),
            (self.other_queue, Refusal::OtherQueue),
            (self.other_build, Refusal::OtherBuild),
            (self.session, Refusal::Session),
            (self.capabilities, Refusal::Capabilities),
            (self.concurrency_key, Refusal::ConcurrencyKey),
            (self.rate_limit, Refusal::RateLimit),
            (self.fairness_key, Refusal::FairnessKey),
            (self.circuit_breaker, Refusal::CircuitBreaker),
            (self.sandboxed, Refusal::Sandboxed),
            (self.short_timeout(), Refusal::ShortTimeout),
        ]
        .into_iter()
        .find_map(|(needed, refusal)| needed.then_some(refusal))
    }

    /// Whether a timeout is under [`MIN_ATTEMPT_TIMEOUT`].
    fn short_timeout(&self) -> bool {
        [
            self.start_to_close,
            self.heartbeat_timeout,
            self.schedule_to_close,
        ]
        .into_iter()
        .flatten()
        .any(|timeout| timeout < MIN_ATTEMPT_TIMEOUT)
    }
}

/// The longest hand-off of a worker that beats each `heartbeat_interval` and
/// is stale after `stale_after`.
///
/// Orphan reclaim takes the rows of a stale worker. The last heartbeat can be
/// one interval old at the write of a row. So the row is safe for
/// `stale_after` less one interval. The hand-off gets half of that, and at
/// most [`MAX_HANDOFF`].
///
/// An interval past `stale_after` means that the worker beats once, at its
/// start. Then only `stale_after` counts.
#[must_use]
pub fn worker_handoff(heartbeat_interval: Duration, stale_after: Duration) -> Duration {
    let safe = stale_after
        .checked_sub(heartbeat_interval)
        .filter(|safe| !safe.is_zero())
        .unwrap_or(stale_after);
    (safe / 2).min(MAX_HANDOFF)
}

/// The longest hand-off of an attempt with these timeouts, on a worker with
/// the bound `longest`.
///
/// It is `longest`, or a quarter of the shortest timeout when that is less.
#[must_use]
pub fn handoff_bound(longest: Duration, timeouts: [Option<Duration>; 3]) -> Duration {
    timeouts
        .into_iter()
        .flatten()
        .map(|timeout| timeout / HANDOFF_SHARE)
        .fold(longest, Duration::min)
}

/// The activity permits that eager starts leave to the claim loops.
///
/// An eager row starts ahead of the rows that wait in the queue. The reserve
/// bounds that. A claim loop always finds a permit that no eager start can
/// take, so each queued row still starts in queue order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PermitReserve {
    /// The databases that the worker claims from. Each keeps one permit.
    pub claim_targets: usize,
    /// The activity permits of the worker.
    pub total: usize,
    /// Whether the last claim shows that more rows wait in the queue.
    pub backlog: bool,
}

/// The part of the permits that a backlog keeps, as a divisor.
const BACKLOG_SHARE: usize = 4;

/// The permits that an eager start must leave free.
///
/// `formal/verus/src/eager_start.rs` proves that it is at least one, and at
/// least one for each claim target.
const fn permits_to_keep(claim_targets: usize, total: usize, backlog: bool) -> usize {
    let base = if claim_targets > 1 { claim_targets } else { 1 };
    let share = total / BACKLOG_SHARE;
    if backlog && share > base { share } else { base }
}

/// How many of `wanted` rows can start, with `free` free permits of which
/// `keep` stay free.
///
/// `formal/verus/src/eager_start.rs` proves that the grants of any run of
/// decisions leave `keep` permits free.
#[allow(
    clippy::implicit_saturating_sub,
    reason = "the text is the text of its Verus mirror"
)]
const fn permits_to_grant(free: usize, keep: usize, wanted: usize) -> usize {
    let spare = if free > keep { free - keep } else { 0 };
    let capped = if wanted < MAX_EAGER_ROWS {
        wanted
    } else {
        MAX_EAGER_ROWS
    };
    if spare < capped { spare } else { capped }
}

/// Whether activity rows still wait in the queue, by the last claim.
///
/// `was` is the answer before the claim. `asked` is the row limit of the
/// claim, `claimed` its rows, and `activities` its activity rows. A short
/// claim took every row that it could. A full claim with an activity row
/// leaves more rows behind. A full claim with workflow tasks only says
/// nothing about activities.
///
/// `formal/verus/src/eager_start.rs` proves these three cases.
#[must_use]
pub const fn backlog_after(was: bool, asked: usize, claimed: usize, activities: usize) -> bool {
    if claimed < asked {
        false
    } else {
        was || activities > 0
    }
}

impl PermitReserve {
    /// The permits that an eager start must leave free. It is at least one.
    #[must_use]
    pub const fn keep_free(self) -> usize {
        permits_to_keep(self.claim_targets, self.total, self.backlog)
    }

    /// How many of `wanted` rows can start now, with `free` free permits.
    ///
    /// It is at most [`MAX_EAGER_ROWS`], and it leaves
    /// [`keep_free`](Self::keep_free) permits free.
    #[must_use]
    pub const fn grant(self, free: usize, wanted: usize) -> usize {
        permits_to_grant(free, self.keep_free(), wanted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn reserve(claim_targets: usize, total: usize, backlog: bool) -> PermitReserve {
        PermitReserve {
            claim_targets,
            total,
            backlog,
        }
    }

    #[test]
    fn the_backlog_follows_the_last_claim() {
        // A short claim emptied the queue.
        assert!(!backlog_after(true, 8, 7, 7));
        assert!(!backlog_after(true, 1, 0, 0));
        // A full claim with an activity row leaves more rows behind.
        assert!(backlog_after(false, 8, 8, 1));
        assert!(backlog_after(false, 1, 1, 1));
        // A full claim of workflow tasks says nothing about activities.
        assert!(!backlog_after(false, 8, 8, 0));
        assert!(backlog_after(true, 8, 8, 0));
    }

    #[test]
    fn a_plain_row_starts() {
        assert_eq!(StartNeeds::default().refusal(), None);
        let timed = StartNeeds {
            start_to_close: Some(Duration::from_secs(30)),
            heartbeat_timeout: Some(MIN_ATTEMPT_TIMEOUT),
            ..StartNeeds::default()
        };
        assert_eq!(timed.refusal(), None);
    }

    #[test]
    fn each_gate_sends_the_row_to_the_queue() {
        let base = StartNeeds::default();
        let short = Some(MIN_ATTEMPT_TIMEOUT.saturating_sub(Duration::from_millis(1)));
        let cases = [
            (
                StartNeeds {
                    concurrency_key: true,
                    ..base
                },
                Refusal::ConcurrencyKey,
            ),
            (
                StartNeeds {
                    rate_limit: true,
                    ..base
                },
                Refusal::RateLimit,
            ),
            (
                StartNeeds {
                    fairness_key: true,
                    ..base
                },
                Refusal::FairnessKey,
            ),
            (
                StartNeeds {
                    session: true,
                    ..base
                },
                Refusal::Session,
            ),
            (
                StartNeeds {
                    capabilities: true,
                    ..base
                },
                Refusal::Capabilities,
            ),
            (
                StartNeeds {
                    circuit_breaker: true,
                    ..base
                },
                Refusal::CircuitBreaker,
            ),
            (
                StartNeeds {
                    sandboxed: true,
                    ..base
                },
                Refusal::Sandboxed,
            ),
            (
                StartNeeds {
                    other_build: true,
                    ..base
                },
                Refusal::OtherBuild,
            ),
            (
                StartNeeds {
                    other_queue: true,
                    ..base
                },
                Refusal::OtherQueue,
            ),
            (
                StartNeeds {
                    not_registered: true,
                    ..base
                },
                Refusal::NotRegistered,
            ),
            (
                StartNeeds {
                    start_to_close: short,
                    ..base
                },
                Refusal::ShortTimeout,
            ),
            (
                StartNeeds {
                    heartbeat_timeout: short,
                    ..base
                },
                Refusal::ShortTimeout,
            ),
        ];
        let mut labels = std::collections::HashSet::new();
        for (needs, refusal) in cases {
            assert_eq!(needs.refusal(), Some(refusal), "{needs:?}");
            labels.insert(refusal.label());
        }
        labels.insert(Refusal::Held.label());
        labels.insert(Refusal::NoCapacity.label());
        assert_eq!(labels.len(), 13, "each reason has its own label");
    }

    #[test]
    fn the_handoff_uses_at_most_a_quarter_of_a_timeout() {
        let bound = |timeouts: [Option<u64>; 3]| {
            handoff_bound(
                MAX_HANDOFF,
                timeouts.map(|secs| secs.map(Duration::from_secs)),
            )
        };
        assert_eq!(bound([None, None, None]), MAX_HANDOFF);
        assert_eq!(bound([Some(60), None, None]), MAX_HANDOFF);
        assert_eq!(bound([Some(60), Some(2), None]), Duration::from_millis(500));
        assert_eq!(
            bound([Some(1), Some(2), Some(60)]),
            Duration::from_millis(250)
        );
        assert_eq!(
            bound([None, None, Some(1)]),
            Duration::from_millis(250),
            "a total deadline bounds the hand-off too"
        );
        assert_eq!(
            handoff_bound(Duration::from_millis(100), [None; 3]),
            Duration::from_millis(100)
        );
    }

    #[test]
    fn the_handoff_ends_before_the_worker_can_be_stale() {
        let bound = |millis| {
            let interval = Duration::from_millis(millis);
            let stale = crate::shard_rules::worker_stale_secs(interval);
            let stale = Duration::from_secs(stale.unsigned_abs());
            let bound = worker_handoff(interval, stale);
            assert!(interval + bound < stale, "{millis} ms");
            bound
        };
        assert_eq!(bound(5_000), MAX_HANDOFF);
        assert_eq!(bound(500), Duration::from_millis(250));
        let year = Duration::from_secs(31_536_000);
        assert_eq!(worker_handoff(Duration::MAX, year), MAX_HANDOFF);
        for millis in 1..10_000 {
            assert!(bound(millis) >= Duration::from_millis(250), "{millis} ms");
        }
    }

    #[test]
    fn one_permit_never_starts_a_row() {
        assert_eq!(reserve(1, 1, false).grant(1, 1), 0);
        assert_eq!(reserve(1, 2, false).grant(2, 1), 1);
    }

    #[test]
    fn a_grant_leaves_the_reserve_free() {
        for targets in 0..5 {
            for total in [1, 2, 8, 50] {
                for backlog in [false, true] {
                    let reserve = reserve(targets, total, backlog);
                    assert!(reserve.keep_free() >= 1);
                    for free in 0..=total {
                        for wanted in 0..12 {
                            let granted = reserve.grant(free, wanted);
                            assert!(granted <= wanted && granted <= MAX_EAGER_ROWS);
                            assert!(granted == 0 || free - granted >= reserve.keep_free());
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_backlog_keeps_a_quarter_of_the_permits() {
        assert_eq!(reserve(1, 50, true).keep_free(), 12);
        assert_eq!(reserve(1, 50, false).keep_free(), 1);
        assert_eq!(reserve(4, 8, true).keep_free(), 4);
        assert_eq!(reserve(1, 50, true).grant(14, 8), 2);
    }
}
