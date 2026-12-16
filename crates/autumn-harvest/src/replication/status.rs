//! The shard generation and the lag and RPO readings.

/// A shard's write-authority epoch.
///
/// Monotonic and per-shard. A freshly migrated database starts at `0`. Each
/// [`bump_generation`](super::bump_generation) increments it by one. The value travels to the standby
/// with the data, so a promoted standby continues from the epoch of its
/// primary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShardGeneration(pub(super) i64);

impl ShardGeneration {
    /// The epoch a freshly-migrated database is seeded at.
    pub const INITIAL: Self = Self(0);

    /// Wrap a raw epoch value.
    ///
    /// The field is private to match the newtype convention of [`ShardId`](crate::types::ShardId). A
    /// generation only ever comes from the database, so a caller has no reason
    /// to reach past the constructor.
    #[must_use]
    pub const fn new(generation: i64) -> Self {
        Self(generation)
    }

    /// The raw epoch value.
    #[must_use]
    pub const fn as_i64(self) -> i64 {
        self.0
    }
}

impl std::fmt::Display for ShardGeneration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// One connected standby, as reported by `pg_stat_replication` on the primary.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StandbyLag {
    /// `pg_stat_replication.state` — `streaming`, `catchup`, `startup`, ...
    pub state: String,
    /// `pg_stat_replication.replay_lag` in seconds.
    ///
    /// `None` when Postgres has not yet computed one (no feedback round-trip
    /// has completed). Never coerced to `0.0`: see the module docs.
    pub replay_lag_seconds: Option<f64>,
    /// WAL bytes between `pg_current_wal_lsn()` and this standby's `replay_lsn`.
    pub lag_bytes: Option<i64>,
}

/// One replication slot, as reported by `pg_replication_slots` on the primary.
///
/// Slots outlive their walsender: a disabled subscription or a dead standby
/// leaves an inactive slot pinning WAL. The primary then cannot know the time
/// lag, but it knows the byte backlog. So this is tracked apart from
/// [`StandbyLag`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SlotLag {
    /// `pg_replication_slots.slot_name`.
    pub slot_name: String,
    /// Whether a walsender currently holds the slot.
    pub active: bool,
    /// WAL bytes between `pg_current_wal_lsn()` and the slot's
    /// `confirmed_flush_lsn` (logical) or `restart_lsn` (physical).
    pub lag_bytes: Option<i64>,
}

/// What the primary can currently say about replication for one shard.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ReplicationStatus {
    /// The replication views could not be read — most often because the
    /// connecting role lacks `pg_monitor`.
    ///
    /// Deliberately a *status*, not an error: a missing `GRANT` must degrade
    /// the RPO signal, never take the sampler down with it.
    Unavailable {
        /// Why the read failed, for logs and the admin surface.
        reason: String,
    },
    /// The views were read. Either collection may still be empty — an empty
    /// `standbys` means replication is **down**, not healthy.
    Observed {
        /// Rows from `pg_stat_replication`.
        standbys: Vec<StandbyLag>,
        /// Rows from `pg_replication_slots`.
        slots: Vec<SlotLag>,
        /// What the watermark trail can say about the RPO.
        ///
        /// Resolution is bounded below by the beat interval: a healthy
        /// deployment reports somewhere between zero and one interval, never a
        /// hard zero.
        heartbeat: WatermarkReading,
    },
}

/// What the watermark trail can say about a shard's RPO.
///
/// Five states, not `Option<f64>`, because several "no number" cases mean
/// opposite things. Collapsing them is dangerous. A trail the standby has
/// fallen off the end of means the RPO is **huge**. A trail with nothing
/// confirmed yet means it is merely **unmeasured**. A trail this process
/// could not even read is neither one — it is a state `replay_lag` must
/// never be allowed to paper over.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum WatermarkReading {
    /// The age of the newest watermark the slowest standby has confirmed.
    Measured(f64),
    /// The standby is further behind than the **whole retained trail**, so the
    /// true RPO is at least `floor_seconds` and unbounded above.
    ///
    /// This must never fall back to `pg_stat_replication.replay_lag`. That
    /// column freezes for a stuck logical apply worker. A stuck apply worker is
    /// precisely how a trail gets exhausted. So the fallback would replace a
    /// known-enormous RPO with a small stale one, just as an operator decides
    /// whether to fail over.
    BeyondTrail {
        /// The age of the *oldest* retained watermark: a lower bound.
        floor_seconds: f64,
    },
    /// Nothing to say yet — no slot, no beat written, or the first beat not
    /// yet confirmed. Distinct from [`Self::BeyondTrail`]: here `replay_lag` is
    /// a legitimate fallback, because a standby that has consumed nothing has
    /// not stalled mid-apply.
    Unknown,
    /// Some, but not all, DR slots for this shard have a confirmed position.
    ///
    /// Distinct from [`Self::Unknown`] on purpose. `Unknown` means "nothing
    /// has consumed anything yet", where `replay_lag` is still a fair
    /// fallback. This means "one target is unmeasurable while another is
    /// fine" — an abandoned or never-connected slot sitting next to a
    /// healthy standby. Falling back to `replay_lag` here would report only
    /// the healthy standby's small lag. That would hide the abandoned slot
    /// completely, which is the failure this variant exists to stop.
    PartiallyMeasured {
        /// The watermark reading for the slots that DO have a position, if
        /// the trail has confirmed one for them yet. Never backed by
        /// `replay_lag`.
        measured_seconds: Option<f64>,
        /// How many matching slots have no position at all. The separate
        /// signal an abandoned slot pages on, since it does not show up in
        /// `measured_seconds`.
        unmeasurable_slots: usize,
    },
    /// The watermark trail could not be read (a query error).
    ///
    /// Not the same as [`Self::Unknown`]: an unmeasured trail may still trust
    /// `replay_lag`. A trail read that FAILED is different — it is the one
    /// moment `replay_lag` is least trustworthy. It is frozen or NULL
    /// whenever a logical apply worker is stuck, which is the incident this
    /// trail exists to measure. Never eligible for the `replay_lag` fallback.
    Failed,
}

impl WatermarkReading {
    /// The measured or floor seconds for the states that carry one directly,
    /// never via the `replay_lag` fallback.
    ///
    /// A private helper `measure_rpo` uses to fold its own [`Self::Measured`]
    /// / [`Self::BeyondTrail`] result into a `PartiallyMeasured` reading
    /// without duplicating the match.
    #[cfg(feature = "db")]
    pub(super) const fn measured_or_floor_seconds(&self) -> Option<f64> {
        match self {
            Self::Measured(seconds) => Some(*seconds),
            Self::BeyondTrail { floor_seconds } => Some(*floor_seconds),
            Self::Unknown | Self::PartiallyMeasured { .. } | Self::Failed => None,
        }
    }
}

impl ReplicationStatus {
    /// The measured RPO in seconds — how much acknowledged work failing over
    /// right now would lose.
    ///
    /// Prefers the watermark trail over `pg_stat_replication.replay_lag`. That
    /// precedence is the whole point, not a tie-break. `replay_lag` comes from
    /// the reply messages of the subscriber. A subscriber whose apply worker is
    /// **stuck** stops replying. That is precisely the incident an RPO number
    /// exists for. `replay_lag` then stays NULL or frozen while real data loss
    /// accumulates. This was measured: blocking the apply worker of a
    /// subscriber grew the byte backlog monotonically while `replay_lag` stayed
    /// NULL.
    ///
    /// `None` means unknown, and unknown is not zero. See
    /// [`Self::max_replay_lag_seconds`].
    ///
    /// When the standby has fallen off the end of the retained trail, this
    /// returns the **lower bound**, not `None`. An absent series alarms on
    /// nothing, and `standbys` is still non-zero there. So the shard would
    /// page on neither signal. The floor is at least the retention window,
    /// which clears any sane threshold. It understates the number but tells the
    /// truth about the severity. [`Self::rpo_is_lower_bound`] distinguishes
    /// the two.
    #[must_use]
    pub fn rpo_seconds(&self) -> Option<f64> {
        match self {
            Self::Unavailable { .. } => None,
            Self::Observed { heartbeat, .. } => match heartbeat {
                WatermarkReading::Measured(seconds) => Some(*seconds),
                WatermarkReading::BeyondTrail { floor_seconds } => Some(*floor_seconds),
                WatermarkReading::Unknown => self.max_replay_lag_seconds(),
                // Never falls back to `replay_lag`: see the two variants'
                // docs for why each is a moment `replay_lag` is untrustworthy.
                WatermarkReading::PartiallyMeasured {
                    measured_seconds, ..
                } => *measured_seconds,
                WatermarkReading::Failed => None,
            },
        }
    }

    /// How many DR slots for this shard have no confirmed position at all.
    ///
    /// `0` in every state except [`WatermarkReading::PartiallyMeasured`]. This
    /// is the separate signal an abandoned or never-connected slot pages on,
    /// since it does not lower [`Self::rpo_seconds`] the way a
    /// slow-but-connected standby would.
    #[must_use]
    pub const fn unmeasurable_slot_count(&self) -> usize {
        match self {
            Self::Observed {
                heartbeat:
                    WatermarkReading::PartiallyMeasured {
                        unmeasurable_slots, ..
                    },
                ..
            } => *unmeasurable_slots,
            _ => 0,
        }
    }

    /// Whether [`Self::rpo_seconds`] is an exact reading or only a lower bound.
    ///
    /// An operator deciding whether to fail over needs the difference.
    /// "42 seconds" and "at least an hour, how much more is unknown" are
    /// different decisions.
    #[must_use]
    pub const fn rpo_is_lower_bound(&self) -> bool {
        matches!(
            self,
            Self::Observed {
                heartbeat: WatermarkReading::BeyondTrail { .. },
                ..
            }
        )
    }

    /// Worst-case replay lag across every connected standby, in seconds, as
    /// Postgres itself reports it.
    ///
    /// Exposed beside [`Self::rpo_seconds`], so an operator can see the two
    /// disagree. A large watermark RPO next to a NULL `replay_lag` is the
    /// signature of a stuck apply worker.
    ///
    /// `None` means *unknown*, and unknown is the honest answer in three
    /// distinct situations that all look like "no number". The views were
    /// unreadable, or no standby is connected at all, or **any** connected
    /// standby has not reported a `replay_lag` yet. Each is a reason to
    /// page, and none of them is `0.0`.
    ///
    /// A worst-case reduction must treat one missing reading as unknown, not
    /// absent. Dropping an unmeasurable standby from the `max` and keeping the
    /// rest would let a healthy peer mask it. The fleet's worst case would
    /// then read as that peer's small lag.
    #[must_use]
    pub fn max_replay_lag_seconds(&self) -> Option<f64> {
        let Self::Observed { standbys, .. } = self else {
            return None;
        };
        if standbys.is_empty() {
            return None;
        }
        let mut worst = f64::NEG_INFINITY;
        for standby in standbys {
            worst = worst.max(standby.replay_lag_seconds?);
        }
        Some(worst)
    }

    /// Worst-case WAL backlog in bytes across standbys **and** slots.
    ///
    /// Slots are included precisely because they survive the walsender: this
    /// stays a real number through the disconnection that makes
    /// [`Self::max_replay_lag_seconds`] unknowable.
    #[must_use]
    pub fn max_lag_bytes(&self) -> Option<i64> {
        let Self::Observed {
            standbys, slots, ..
        } = self
        else {
            return None;
        };
        standbys
            .iter()
            .filter_map(|s| s.lag_bytes)
            .chain(slots.iter().filter_map(|s| s.lag_bytes))
            .max()
    }

    /// How many standbys currently have a walsender on the primary.
    ///
    /// `0` is the "replication is down" signal of the starter alert. It is
    /// deliberately *not* a lag threshold, because a dead standby produces no
    /// lag reading.
    #[must_use]
    pub const fn connected_standbys(&self) -> usize {
        match self {
            Self::Unavailable { .. } => 0,
            Self::Observed { standbys, .. } => standbys.len(),
        }
    }

    /// Inactive slots — WAL retained for a standby that is not consuming it.
    #[must_use]
    pub fn inactive_slots(&self) -> usize {
        match self {
            Self::Unavailable { .. } => 0,
            Self::Observed { slots, .. } => slots.iter().filter(|s| !s.active).count(),
        }
    }
}
