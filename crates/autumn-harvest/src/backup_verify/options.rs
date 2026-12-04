//! The shards to verify and the knobs of one verification run.

use super::{
    DEFAULT_MAX_SKEW_SECS, DEFAULT_PROBE_LIMIT, DEFAULT_REPLAY_SAMPLE, DEFAULT_WORKER_STALE_SECS,
    MAX_REPLAY_SAMPLE,
};

// ── Verification driver (db-gated) ───────────────────────────────────────────

/// One shard to inspect: its logical id and the DSN of the **restored scratch**
/// database that holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardTarget {
    /// The logical shard id, matching what `ExecutionId::shard()` decodes.
    pub shard_id: i32,
    /// Connection string for the restored scratch database.
    pub dsn: String,
}

impl ShardTarget {
    /// Build a target for `shard_id` at `dsn`.
    #[must_use]
    pub fn new(shard_id: i32, dsn: impl Into<String>) -> Self {
        Self {
            shard_id,
            dsn: dsn.into(),
        }
    }
}

/// Knobs for one verification run. Every field has a conservative default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyOptions {
    /// How many non-terminal histories to sample and replay per shard.
    pub replay_sample: usize,
    /// Cap on rows returned per probe. Exact counts are always reported; only
    /// the sample identifiers are bounded.
    ///
    /// Floored at `1` at the probe site: a non-positive value would emit
    /// `LIMIT 0` and make every probe read as clean.
    pub probe_limit: i64,
    /// Worker-heartbeat staleness threshold, in seconds, used by the
    /// dead-worker and broken-session probes.
    pub worker_stale_secs: i64,
    /// Cross-shard restore-point skew above which a `RestorePointSkew`
    /// advisory is raised.
    pub max_skew_secs: i64,
    /// The shard a pre-sharding (`ShardId::UNENCODED`) target id resolves to.
    ///
    /// Mirrors `ShardRouter::shard_for_execution` and
    /// `ShardedDbPool::pool_for_execution`. Both fall back to the fleet's
    /// configured default shard for the sentinel, never to whichever shard
    /// happens to be observing the reference. Defaults to `0`, the
    /// overwhelmingly common configuration.
    pub default_shard: i32,
    /// The operator has confirmed every DSN points at a scratch database.
    ///
    /// Required by the CLI's live-DSN guard (AC4); the library itself does not
    /// enforce it, since the library caller supplies the DSNs directly.
    pub scratch_ack: bool,
}

impl Default for VerifyOptions {
    fn default() -> Self {
        Self {
            replay_sample: DEFAULT_REPLAY_SAMPLE,
            probe_limit: DEFAULT_PROBE_LIMIT,
            worker_stale_secs: DEFAULT_WORKER_STALE_SECS,
            max_skew_secs: DEFAULT_MAX_SKEW_SECS,
            default_shard: 0,
            scratch_ack: false,
        }
    }
}

impl VerifyOptions {
    /// Set the per-shard replay sample size (clamped to [`MAX_REPLAY_SAMPLE`]).
    #[must_use]
    pub const fn with_replay_sample(mut self, n: usize) -> Self {
        self.replay_sample = if n > MAX_REPLAY_SAMPLE {
            MAX_REPLAY_SAMPLE
        } else {
            n
        };
        self
    }

    /// Record the operator's scratch-database acknowledgement.
    #[must_use]
    pub const fn with_scratch_ack(mut self, ack: bool) -> Self {
        self.scratch_ack = ack;
        self
    }

    /// Set the worker-heartbeat staleness threshold, in seconds.
    #[must_use]
    pub const fn with_worker_stale_secs(mut self, secs: i64) -> Self {
        self.worker_stale_secs = secs;
        self
    }

    /// Set the per-probe row cap.
    ///
    /// For the cross-shard reference scan this is a *page* size, not a hard
    /// ceiling. The scan pages through complete owner groups until the shard
    /// is exhausted (see `scan_reference_events`). Raising it trades memory for
    /// fewer round trips.
    #[must_use]
    pub const fn with_probe_limit(mut self, limit: i64) -> Self {
        self.probe_limit = limit;
        self
    }

    /// Set the shard a pre-sharding (`ShardId::UNENCODED`) target id resolves
    /// to, matching the fleet's configured default shard.
    #[must_use]
    pub const fn with_default_shard(mut self, shard_id: i32) -> Self {
        self.default_shard = shard_id;
        self
    }
}
