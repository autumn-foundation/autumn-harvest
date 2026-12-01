//! The state of the owner decider loop.

use super::owner_wakes::OWNER_HINTS_MAX;
use super::poll::{
    OWNER_DECIDER_WARN_INTERVAL, OWNER_SCAN_SAFETY_MIN, OWNER_TAKE_BACKOFF_MAX, PollPermits,
};
use crate::error::{HarvestError, HarvestResult};
use crate::models::TaskQueueItem;
use crate::queue;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

/// One ended future of an owner decider (issue #2255).
pub(super) enum DeciderEvent {
    /// A scan ended.
    Scanned(HarvestResult<queue::OwnerScan>),
    /// The take of one execution ended.
    Taken(uuid::Uuid, OwnerTake),
    /// A key lookup of hinted executions ended (issue #2308).
    Keyed(Vec<uuid::Uuid>, HarvestResult<Vec<queue::OwnerRow>>),
}

/// The claim-order key of a ready execution (issue #2308): the higher
/// effective priority first, then the earlier claim-order due time.
type ReadyKey = (std::cmp::Reverse<i32>, jiff::Timestamp);

/// The local state of one owner decider (issue #2255).
///
/// It holds execution ids and their claim keys only. The task rows hold the
/// work.
// struct_excessive_bools: each flag is an independent condition of the loop.
// An enum of their product would have more states than the loop can reach.
#[allow(clippy::struct_excessive_bools)]
pub(super) struct DeciderState {
    /// The poll interval. It is the base of the take backoff and the scan gap.
    poll: Duration,
    /// Owner mode is on, and the decider runs.
    pub(super) active: bool,
    /// The executions to take, best claim key first (issue #2308). `queued`
    /// maps each one to its key.
    pub(super) ready: std::collections::BTreeSet<(ReadyKey, uuid::Uuid)>,
    pub(super) queued: HashMap<uuid::Uuid, ReadyKey>,
    /// The hinted executions that wait for a key.
    pub(super) unkeyed: HashSet<uuid::Uuid>,
    /// The executions of the key lookup in flight. A lookup runs while this
    /// set is not empty.
    pub(super) keying_execs: HashSet<uuid::Uuid>,
    /// A finished lookup grants one take pass. No new lookup starts and no
    /// unkeyed hint blocks a take until [`Self::end_pass`]. So a steady
    /// stream of hints cannot starve dispatch (issue #2308).
    pass_granted: bool,
    /// The executions with a take in flight.
    pub(super) in_flight: HashSet<uuid::Uuid>,
    /// The executions that a wake named while their take ran.
    rewake: HashSet<uuid::Uuid>,
    /// The executions whose takes found nothing: the end of the backoff
    /// and the number of misses in a row.
    backoff: HashMap<uuid::Uuid, (std::time::Instant, u32)>,
    /// A scan runs.
    pub(super) scanning: bool,
    /// The time of the next scan.
    pub(super) scan_at: std::time::Instant,
    /// A listener receives the owner wakes of this shard.
    wakes_live: bool,
    /// The last warn-level log.
    warned: Option<std::time::Instant>,
}

impl DeciderState {
    pub(super) fn new(poll: Duration) -> Self {
        Self {
            poll,
            active: false,
            ready: std::collections::BTreeSet::new(),
            queued: HashMap::new(),
            unkeyed: HashSet::new(),
            keying_execs: HashSet::new(),
            pass_granted: false,
            in_flight: HashSet::new(),
            rewake: HashSet::new(),
            backoff: HashMap::new(),
            scanning: false,
            scan_at: std::time::Instant::now(),
            wakes_live: false,
            warned: None,
        }
    }

    /// Owner mode is on. On the change from off, scan at once.
    pub(super) const fn activate(&mut self, now: std::time::Instant) {
        if !self.active {
            self.active = true;
            self.scan_at = now;
        }
    }

    /// Owner mode is off. Forget every hint.
    pub(super) fn deactivate(&mut self) {
        self.active = false;
        self.ready.clear();
        self.queued.clear();
        self.unkeyed.clear();
        self.pass_granted = false;
        self.rewake.clear();
        self.backoff.clear();
    }

    /// A new tenure brings a backlog that no wake named. Scan at once, with
    /// no backoff.
    pub(super) fn tenure_changed(&mut self) {
        self.scan_at = std::time::Instant::now();
        self.backoff.clear();
    }

    /// Queue a ranked row. A new key replaces the old one. A full queue
    /// drops its worst entry for a better row, and drops a row that is not
    /// better: the scan finds it again.
    pub(super) fn queue(&mut self, row: queue::OwnerRow) {
        self.insert(row.exec_id, (std::cmp::Reverse(row.priority), row.due_at));
    }

    /// Queue `exec` with `key`. See [`Self::queue`].
    pub(super) fn insert(&mut self, exec: uuid::Uuid, key: ReadyKey) {
        self.unkeyed.remove(&exec);
        if let Some(old) = self.queued.remove(&exec) {
            self.ready.remove(&(old, exec));
        } else if self.ready.len() >= OWNER_HINTS_MAX {
            let Some(&(worst_key, worst)) = self.ready.last() else {
                return;
            };
            if key >= worst_key {
                return;
            }
            self.ready.remove(&(worst_key, worst));
            self.queued.remove(&worst);
        }
        self.queued.insert(exec, key);
        self.ready.insert((key, exec));
    }

    /// A wake named `exec`. A wake is news, so it ends the backoff. The
    /// hint has no key yet. A wake during a take queues the execution again
    /// after the take. A wake during a key lookup keeps the hint, because the
    /// lookup may have read the row before the commit of the wake. A full
    /// set drops the hint: the scan finds the row.
    pub(super) fn hint(&mut self, exec: uuid::Uuid) {
        self.backoff.remove(&exec);
        if self.in_flight.contains(&exec) {
            self.rewake.insert(exec);
        } else if !self.queued.contains_key(&exec) && self.unkeyed.len() < OWNER_HINTS_MAX {
            self.unkeyed.insert(exec);
        }
    }

    /// Start a key lookup for the unkeyed hints. Empty while one runs.
    pub(super) fn begin_keying(&mut self) -> Vec<uuid::Uuid> {
        if self.pass_granted || !self.keying_execs.is_empty() || self.unkeyed.is_empty() {
            return Vec::new();
        }
        let execs: Vec<_> = self.unkeyed.drain().collect();
        self.keying_execs.extend(execs.iter().copied());
        execs
    }

    /// A key lookup of `requested` ended. `None` is a failed lookup: queue
    /// the hints unranked, so a wake is not lost. A scan key stays. A row that
    /// the lookup did not return is not due, or it is gone. A wake that came
    /// during the lookup keeps its hint. The scan finds the rest later.
    pub(super) fn keyed(&mut self, requested: &[uuid::Uuid], rows: Option<Vec<queue::OwnerRow>>) {
        for exec in requested {
            self.keying_execs.remove(exec);
        }
        self.pass_granted = true;
        if !self.active {
            return;
        }
        match rows {
            Some(rows) => {
                for row in rows {
                    self.queue(row);
                }
            }
            None => {
                for exec in requested {
                    if !self.queued.contains_key(exec) {
                        self.insert_unranked(*exec);
                    }
                }
            }
        }
    }

    /// Whether `free` permits cover every ready row, every hint and every
    /// execution of the lookup in flight. Only then can the take order not
    /// matter, so the lookup is skipped.
    pub(super) fn permits_cover_all(&self, free: usize) -> bool {
        free >= self.ready.len() + self.unkeyed.len() + self.keying_execs.len()
    }

    /// Whether a hint waits for its key. A take must wait too. Else a ready
    /// row of lower rank would take the permit that the hint should have.
    pub(super) fn ranking(&self) -> bool {
        !self.keying_execs.is_empty() || (!self.unkeyed.is_empty() && !self.pass_granted)
    }

    /// The take pass of a finished lookup is over. The next lookup may start.
    pub(super) const fn end_pass(&mut self) {
        self.pass_granted = false;
    }

    /// Queue `exec` with the key of a row that is due now at normal
    /// priority.
    fn insert_unranked(&mut self, exec: uuid::Uuid) {
        self.insert(exec, (std::cmp::Reverse(0), jiff::Timestamp::now()));
    }

    /// Queue every unkeyed hint unranked. Free permits cover all of them, so
    /// their order cannot matter and the lookup would only cost a statement.
    pub(super) fn rank_unkeyed_unranked(&mut self) {
        let execs: Vec<_> = self.unkeyed.drain().collect();
        for exec in execs {
            self.insert_unranked(exec);
        }
    }

    /// The best execution to take, skipping one that is in flight or backs
    /// off.
    pub(super) fn pop(&mut self, now: std::time::Instant) -> Option<(uuid::Uuid, ReadyKey)> {
        while let Some((key, exec)) = self.ready.pop_first() {
            self.queued.remove(&exec);
            let backs_off = self
                .backoff
                .get(&exec)
                .is_some_and(|(until, _)| *until > now);
            if !self.in_flight.contains(&exec) && !backs_off {
                return Some((exec, key));
            }
        }
        None
    }

    /// A take of `exec` claimed its row.
    pub(super) fn took(&mut self, exec: uuid::Uuid) {
        self.in_flight.remove(&exec);
        self.rewake.remove(&exec);
        self.backoff.remove(&exec);
    }

    /// A take of `exec` found nothing or failed.
    pub(super) fn missed(&mut self, exec: uuid::Uuid, now: std::time::Instant) {
        self.in_flight.remove(&exec);
        if self.rewake.remove(&exec) {
            self.hint(exec);
            return;
        }
        let misses = self.backoff.get(&exec).map_or(0, |(_, misses)| misses + 1);
        let wait = owner_take_backoff(self.poll, misses);
        self.backoff.insert(exec, (now + wait, misses));
    }

    /// Record whether a listener receives the owner wakes. When it starts to
    /// listen again, scan at once: a wake sent in the gap is lost.
    pub(super) const fn set_wakes_live(&mut self, live: bool, now: std::time::Instant) {
        if live && !self.wakes_live {
            self.scan_at = now;
        }
        self.wakes_live = live;
    }

    /// A scan ended. A full scan scans again when the queue drains. Else the
    /// next scan runs at the first due row or after the gap, whichever comes
    /// first. The gap is one poll interval, or the safety gap while wakes
    /// are live.
    pub(super) fn scanned(
        &mut self,
        now: std::time::Instant,
        full: bool,
        next_due: Option<Duration>,
    ) {
        self.scanning = false;
        let safety = if self.wakes_live {
            self.poll.max(OWNER_SCAN_SAFETY_MIN)
        } else {
            self.poll
        };
        self.scan_at = if full {
            now
        } else {
            now + next_due.map_or(safety, |due| due.min(safety))
        };
    }

    /// Whether a scan can start now, apart from its time.
    pub(super) fn can_scan(&self, limit: usize) -> bool {
        !self.scanning && self.ready.len() < limit
    }

    /// Whether a scan starts now.
    pub(super) fn may_scan(&self, now: std::time::Instant, limit: usize) -> bool {
        self.can_scan(limit) && now >= self.scan_at
    }

    /// The executions that a scan skips: queued, in flight or backing off.
    /// Old backoff entries go, so the list stays bounded.
    pub(super) fn skip(&mut self, now: std::time::Instant) -> Vec<uuid::Uuid> {
        let horizon = OWNER_TAKE_BACKOFF_MAX * 2;
        self.backoff
            .retain(|_, (until, _)| now.saturating_duration_since(*until) < horizon);
        self.queued
            .keys()
            .chain(self.unkeyed.iter())
            .chain(self.keying_execs.iter())
            .chain(self.in_flight.iter())
            .copied()
            .chain(
                self.backoff
                    .iter()
                    .filter(|(_, (until, _))| *until > now)
                    .map(|(exec, _)| *exec),
            )
            .collect()
    }

    /// Whether a warn-level log is due. Other failures log at debug level.
    pub(super) fn may_warn(&mut self, now: std::time::Instant) -> bool {
        let due = self
            .warned
            .is_none_or(|last| now.duration_since(last) >= OWNER_DECIDER_WARN_INTERVAL);
        if due {
            self.warned = Some(now);
        }
        due
    }
}

/// The backoff after `misses` earlier misses in a row (issue #2255): one
/// poll interval, doubled per miss, at most [`OWNER_TAKE_BACKOFF_MAX`].
pub(super) fn owner_take_backoff(poll: Duration, misses: u32) -> Duration {
    poll.saturating_mul(1u32 << misses.min(16))
        .min(OWNER_TAKE_BACKOFF_MAX)
}

/// What one owner take returned (issue #2255).
pub(super) enum OwnerTake {
    /// The take claimed the row. The held permit goes to its dispatch.
    Taken(Box<TaskQueueItem>, PollPermits),
    /// No row was `PENDING` and due, or a gate refused it.
    Empty,
    /// The take failed.
    Failed(HarvestError),
}
