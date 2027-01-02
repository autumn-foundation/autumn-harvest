//! The time that a drain takes from a body of its own.
//!
//! The bodies of a drain share one task with its claims, its finalizes and
//! its barriers. So a body that blocks its thread also holds each other body.
//! So does a commit that waits for another writer. The held body can have its
//! answer already, and it cannot send a heartbeat. Its timeouts must not
//! count that time, or a body that ended in time would run again.
//!
//! [`DrainTime`] adds up the time that the drain holds its thread. A body
//! that gets its next turn reads how much the sum grew since its last one.
//! A drain that waits does not hold its thread, so that time does count.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The time that one drain held its thread.
#[derive(Debug)]
pub struct DrainTime {
    base: Instant,
    /// The sum of the polls that ended, in nanoseconds.
    ended: AtomicU64,
    /// The start of the poll that runs now, in nanoseconds after `base`.
    /// [`IDLE`] when none runs.
    began: AtomicU64,
}

/// No poll of the drain runs.
const IDLE: u64 = u64::MAX;

impl Default for DrainTime {
    fn default() -> Self {
        Self {
            base: Instant::now(),
            ended: AtomicU64::new(0),
            began: AtomicU64::new(IDLE),
        }
    }
}

impl DrainTime {
    /// Run one poll of the drain.
    pub fn poll<T>(&self, poll: impl FnOnce() -> T) -> T {
        self.began.store(self.now(), Ordering::Release);
        let polled = poll();
        self.ended.store(self.total(), Ordering::Release);
        self.began.store(IDLE, Ordering::Release);
        polled
    }

    fn now(&self) -> u64 {
        u64::try_from(self.base.elapsed().as_nanos()).unwrap_or(IDLE - 1)
    }

    /// The sum, with the poll that runs now.
    fn total(&self) -> u64 {
        let began = self.began.load(Ordering::Acquire);
        let running = if began == IDLE {
            0
        } else {
            self.now().saturating_sub(began)
        };
        self.ended.load(Ordering::Acquire).saturating_add(running)
    }
}

/// The clock of one body.
#[derive(Debug)]
pub struct BodyClock<'a> {
    time: &'a DrainTime,
    started: Instant,
    /// The sum at the end of the last turn of this body.
    seen: u64,
    /// The time that the drain took between the turns.
    stalled: Duration,
}

impl<'a> BodyClock<'a> {
    /// Start the clock of a body.
    pub fn start(time: &'a DrainTime) -> Self {
        Self {
            time,
            started: Instant::now(),
            seen: time.total(),
            stalled: Duration::ZERO,
        }
    }

    /// Run one turn of the body. `turn` gets the time that the drain took
    /// since the last turn.
    pub fn turn<T>(&mut self, turn: impl FnOnce(Duration) -> T) -> T {
        let stall = Duration::from_nanos(self.time.total().saturating_sub(self.seen));
        self.stalled = self.stalled.saturating_add(stall);
        let done = turn(stall);
        self.seen = self.time.total();
        done
    }

    /// Run `work` on this clock. Each poll is one turn.
    pub async fn run<F: Future>(&mut self, work: F) -> F::Output {
        let mut work = std::pin::pin!(work);
        std::future::poll_fn(|cx| self.turn(|_| work.as_mut().poll(cx))).await
    }

    /// The time since the start, without the time that the drain took.
    pub fn elapsed(&self) -> Duration {
        self.started.elapsed().saturating_sub(self.stalled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LONG: Duration = Duration::from_millis(40);
    /// Less than [`LONG`], and more than the steps between two waits take.
    const SHORT: Duration = Duration::from_millis(20);

    /// The time of another lane does not count. An own turn and a wait of
    /// the whole drain do.
    #[test]
    fn a_body_does_not_pay_for_the_other_lanes() {
        let time = DrainTime::default();
        let mut body = time.poll(|| BodyClock::start(&time));
        // The drain waits, for example for the answer of the body.
        std::thread::sleep(LONG);
        assert!(time.poll(|| body.turn(|stall| stall)) < SHORT);
        assert!(body.elapsed() >= LONG);

        // Another lane blocks before the next turn.
        let stall = time.poll(|| {
            std::thread::sleep(LONG);
            body.turn(|stall| stall)
        });
        assert!(stall >= LONG);
        assert!(body.elapsed() + LONG <= body.started.elapsed());

        // The body blocks the thread itself.
        let before = body.elapsed();
        time.poll(|| body.turn(|_| std::thread::sleep(LONG)));
        assert!(body.elapsed() >= before + LONG);
        assert!(time.poll(|| body.turn(|stall| stall)) < SHORT);
    }
}
