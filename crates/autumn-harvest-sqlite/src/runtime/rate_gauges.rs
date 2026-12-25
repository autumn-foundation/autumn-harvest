//! The rate-limit gauges and the throttle count of an idle pass.
//!
//! The Postgres sampler records `harvest.rate_limit.tokens_available{key}`
//! and `harvest.rate_limit.refill_rate{key}` once per gauge interval. A
//! bucket lives on each shard, so it sums the tokens of a key over the
//! shards and takes the largest refill rate. Here a file is one shard. The
//! files of one process post their reads to one [`RateGaugeBoard`], and
//! each sample records the sum over the files on the board.
//!
//! An idle Postgres poll records `harvest.rate_limit.throttled{activity}`
//! for each activity with a due task that waits for a token. An idle pass
//! here does the same, with the rule of [`dispatch::throttled_activities`].

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use autumn_harvest::builder::DEFAULT_GAUGE_SAMPLE_INTERVAL;

use super::SqliteRuntime;
use crate::dispatch;

/// The rate-limit reads of one file: the balance and the refill rate in
/// effect, by bucket key.
type FileReads = HashMap<String, (f64, f64)>;

/// The rate-limit reads of the files of one process.
///
/// A runtime posts its own reads only. A runtime that closes takes its
/// reads off the board, so a closed file adds no stale tokens.
#[derive(Debug, Default)]
pub struct RateGaugeBoard {
    files: Mutex<HashMap<u64, FileReads>>,
    next: AtomicU64,
}

impl RateGaugeBoard {
    /// A new seat on the board.
    fn seat(self: &Arc<Self>) -> GaugeSeat {
        GaugeSeat {
            board: Arc::clone(self),
            id: self.next.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// Put the reads of `seat` on the board. Returns the sum of the tokens
    /// and the largest refill rate of each key over the files.
    fn post(&self, id: u64, reads: FileReads) -> Vec<(String, f64, f64)> {
        let mut files = self.files.lock().unwrap_or_else(PoisonError::into_inner);
        files.insert(id, reads);
        let mut total: HashMap<&str, (f64, f64)> = HashMap::new();
        for (key, (tokens, rate)) in files.values().flatten() {
            let entry = total.entry(key).or_insert((0.0, 0.0));
            entry.0 += tokens;
            entry.1 = entry.1.max(*rate);
        }
        let mut rows: Vec<_> = total
            .into_iter()
            .map(|(key, (tokens, rate))| (key.to_owned(), tokens, rate))
            .collect();
        drop(files);
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }
}

/// The seat of one runtime on a [`RateGaugeBoard`]. A drop takes the reads
/// of the runtime off the board.
#[derive(Debug)]
pub(super) struct GaugeSeat {
    board: Arc<RateGaugeBoard>,
    id: u64,
}

impl GaugeSeat {
    /// A seat on a board of its own, for a runtime that shares no board.
    pub(super) fn alone() -> Self {
        Arc::new(RateGaugeBoard::default()).seat()
    }
}

impl Drop for GaugeSeat {
    fn drop(&mut self) {
        self.board
            .files
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.id);
    }
}

impl SqliteRuntime {
    /// Post the rate-limit reads of this file to `board`, the board of the
    /// process.
    ///
    /// Each sample then records the sum of the tokens of a key over the
    /// files on the board, as the Postgres sampler sums the shards. A
    /// runtime with no shared board records the reads of its own file.
    pub fn share_rate_gauges(&mut self, board: &Arc<RateGaugeBoard>) {
        self.rate_gauge_seat = board.seat();
    }

    /// Record the rate-limit gauges at most once per gauge interval of the
    /// runtime clock.
    ///
    /// Each pass calls it, and only a recorder that is on reads the
    /// buckets. A failed read logs a warning and records nothing, as a
    /// failed Postgres sample does.
    pub(super) fn sample_rate_limits(&mut self, now_ms: i64) {
        // The interval of the Postgres gauge samplers, in milliseconds.
        let interval = i64::try_from(DEFAULT_GAUGE_SAMPLE_INTERVAL.as_millis()).unwrap_or(i64::MAX);
        if !self.metrics.is_enabled()
            || self
                .rate_gauge_at
                .is_some_and(|at| now_ms.saturating_sub(at) < interval)
        {
            return;
        }
        self.rate_gauge_at = Some(now_ms);
        let buckets = match dispatch::gauge_buckets(&self.conn) {
            Ok(buckets) => buckets,
            Err(error) => {
                tracing::warn!(%error, "rate limit gauge sample failed");
                return;
            }
        };
        let at = dispatch::millis(now_ms);
        let reads = buckets
            .into_iter()
            .map(|(key, bucket)| {
                let rate = bucket.pacing.effective(at).refill_rate;
                (key, (bucket.available(now_ms), rate))
            })
            .collect();
        let seat = &self.rate_gauge_seat;
        for (key, tokens, rate) in seat.board.post(seat.id, reads) {
            self.metrics
                .record_rate_limit_tokens_available(&key, tokens);
            self.metrics.record_rate_limit_refill_rate(&key, rate);
        }
    }

    /// Record `harvest.rate_limit.throttled` once for each activity with a
    /// due task in a served queue that waits for a token, after an idle
    /// pass.
    ///
    /// A claim that defers a task records its own throttle and moves the
    /// run time of the task past `now_ms`. So a pass never counts one wait
    /// twice. A failed read logs a warning and records nothing.
    pub(super) fn record_idle_throttles(&self, now_ms: i64) {
        if !self.metrics.is_enabled() {
            return;
        }
        match dispatch::throttled_activities(&self.conn, now_ms, self.served_queues.as_deref()) {
            Ok(names) => {
                for name in names {
                    self.metrics.record_rate_limit_throttled(&name);
                }
            }
            Err(error) => tracing::warn!(%error, "rate limit throttle scan failed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{FileReads, RateGaugeBoard};

    /// The reads of one file, from `(key, tokens, refill rate)` rows.
    fn reads(rows: &[(&str, f64, f64)]) -> FileReads {
        rows.iter()
            .map(|(key, tokens, rate)| ((*key).to_owned(), (*tokens, *rate)))
            .collect()
    }

    /// The rows that a post returns, from `(key, tokens, refill rate)`.
    fn rows(rows: &[(&str, f64, f64)]) -> Vec<(String, f64, f64)> {
        rows.iter()
            .map(|(key, tokens, rate)| ((*key).to_owned(), *tokens, *rate))
            .collect()
    }

    /// A post sums the tokens of a key over the files of the board and
    /// takes the largest refill rate. A new read of a file replaces its
    /// old read, so a key that the file no longer reads leaves the board.
    #[test]
    fn a_board_sums_the_tokens_of_a_key_and_takes_the_largest_refill_rate() {
        let board = Arc::new(RateGaugeBoard::default());
        let first = board.seat();
        let second = board.seat();
        assert_eq!(
            board.post(first.id, reads(&[("k", 1.5, 2.0), ("only", 1.0, 1.0)])),
            rows(&[("k", 1.5, 2.0), ("only", 1.0, 1.0)])
        );
        assert_eq!(
            board.post(second.id, reads(&[("k", 2.0, 0.5)])),
            rows(&[("k", 3.5, 2.0), ("only", 1.0, 1.0)])
        );
        assert_eq!(
            board.post(first.id, reads(&[("k", 0.5, 1.0)])),
            rows(&[("k", 2.5, 1.0)])
        );
    }

    /// A dropped seat takes the reads of its file off the board. So a
    /// closed file adds no stale tokens and no stale refill rate.
    #[test]
    fn a_dropped_seat_takes_its_reads_off_the_board() {
        let board = Arc::new(RateGaugeBoard::default());
        let first = board.seat();
        let second = board.seat();
        board.post(first.id, reads(&[("k", 1.0, 3.0)]));
        board.post(second.id, reads(&[("k", 2.0, 1.0)]));
        drop(first);
        assert_eq!(
            board.post(second.id, reads(&[("k", 2.0, 1.0)])),
            rows(&[("k", 2.0, 1.0)])
        );
    }
}
