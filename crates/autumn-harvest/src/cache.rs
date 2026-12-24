//! LRU cache for suspended workflow states.
//!
//! When a workflow suspends, its full event history and the next DB event-id
//! are cached keyed by execution UUID. The next task for that execution fetches
//! only *delta* events: timer firings and signals appended since the last
//! suspension. It prepends the cached snapshot and skips a full history reload
//! from Postgres.
//!
//! This is the in-process companion to Postgres-level sticky routing. Sticky
//! routing keeps follow-up tasks on the owning worker (issue #235). This cache
//! makes a task on the owning worker a cheap delta load, not a full load.
//!
//! The cache has a fixed maximum size with LRU eviction. An evicted entry makes
//! the next task fall back to a full history load (cold path). That is always
//! correct, only slower.
//!
//! An entry can also hold the suspended workflow itself (issue #1798). A warm
//! task then resumes the parked future with the delta events and does not
//! replay history. See [`crate::resident`]. The worker takes an entry on a
//! hit and puts it back only after a suspension commits.
//!
//! The cache has two bounds: an entry count and a byte budget. It evicts the
//! least recently used entries when it passes either one. Each entry charges
//! an estimate of its heap. See [`estimate_entry_bytes`].
//!
//! This module is pure data structure logic and does NOT require the `db` feature.

use lru::LruCache;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use uuid::Uuid;

use crate::decision_owner::OwnerKey;
use crate::event::WorkflowEvent;
use crate::resident::Residency;

/// Cached state for a suspended workflow execution.
///
/// The worker inserts an entry after each suspension. The next task for the
/// same execution uses it to avoid a full history reload.
#[derive(Debug, Clone)]
pub struct CachedWorkflowState {
    /// All events present in the history at the point of the last suspension.
    ///
    /// On a cache hit the worker fetches only events with
    /// `event_id >= next_event_id`, the delta since the last suspension. It
    /// prepends this snapshot to rebuild the full history for the executor,
    /// with no second read of the old events from Postgres.
    pub events: Vec<WorkflowEvent>,

    /// The `next_event_id` at the time of the last suspension.
    ///
    /// Delta queries use `WHERE event_id >= next_event_id` to load only the
    /// events appended after the last suspension (timer firings, signals).
    pub next_event_id: i32,
}

/// Stored history bytes for events with `event_id < through` (issue #1804).
///
/// The worker keeps this mark with the cache entry. On a cache hit it sums
/// only the events at or after `through`. This keeps the byte check off the
/// full history on the warm path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HistoryBytesMark {
    /// Sum of `pg_column_size(event_data)` below `through`.
    pub(crate) bytes: u64,
    /// First event id that `bytes` does not include.
    pub(crate) through: i32,
    /// Incremental sums since the last full sum. The worker re-sums the
    /// full history when this reaches its interval.
    pub(crate) warm_steps: u32,
}

/// The fixed heap of one entry: the LRU node, the key and the vector header.
const ENTRY_OVERHEAD_BYTES: u64 = 256;

/// The heap of a parsed event, per byte of its JSON. The measurement in
/// `docs/rnd/2026-12-13-workflow-cache-entry-bytes.md` sets it.
const PARSED_BYTES_PER_JSON_BYTE: u64 = 3;

/// The fixed heap that a parked handler future keeps with its context. The
/// measurement in `docs/rnd/2026-12-13-workflow-cache-entry-bytes.md` sets
/// it.
const RESIDENT_BASE_BYTES: u64 = 8 * 1024;

/// The heap that a parked future keeps per byte of history JSON, as a
/// divisor. The replay state and the locals of the body grow with the run.
/// A local can hold more than this, and no estimate can see it.
const RESIDENT_JSON_DIVISOR: u64 = 2;

/// The JSON size of the events of one snapshot, and how many events it
/// counts.
///
/// A history only grows, so the next snapshot of a run counts only the
/// events after `counted`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct EventBytes {
    json: u64,
    counted: usize,
}

impl EventBytes {
    /// Counts `events`, from the end of `prior` when it fits.
    ///
    /// A history shorter than `prior` is counted again in full.
    pub(crate) fn measure(prior: Option<Self>, events: &[WorkflowEvent]) -> Self {
        let (mut json, from) = match prior {
            Some(prior) if prior.counted <= events.len() => (prior.json, prior.counted),
            _ => (0, 0),
        };
        for event in &events[from..] {
            json = json.saturating_add(json_len(event));
        }
        Self {
            json,
            counted: events.len(),
        }
    }

    /// The estimated heap of an entry with these events.
    const fn charge(self, parked: bool) -> u64 {
        let events = self.json.saturating_mul(PARSED_BYTES_PER_JSON_BYTE);
        let resident = if parked {
            RESIDENT_BASE_BYTES.saturating_add(self.json / RESIDENT_JSON_DIVISOR)
        } else {
            0
        };
        ENTRY_OVERHEAD_BYTES
            .saturating_add(events)
            .saturating_add(resident)
    }
}

/// The JSON length of `event`. A counting writer allocates nothing.
pub(crate) fn json_len(event: &WorkflowEvent) -> u64 {
    struct Count(u64);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(buf.len() as u64);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    // A `WorkflowEvent` always serializes. A failure counts what it wrote.
    let _ = serde_json::to_writer(&mut count, event);
    count.0
}

/// The estimated heap of a cache entry that holds `events`, with a parked
/// future when `parked` is set.
///
/// The estimate is the JSON size of the events times a parse factor, plus a
/// fixed overhead. A parked future adds a fixed part and a part that grows
/// with the JSON size. The record
/// `docs/rnd/2026-12-13-workflow-cache-entry-bytes.md` measures each part.
///
/// `#[doc(hidden)]`: the measurement test calls it. Not a stable API.
#[doc(hidden)]
#[must_use]
pub fn estimate_entry_bytes(events: &[WorkflowEvent], parked: bool) -> u64 {
    EventBytes::measure(None, events).charge(parked)
}

/// One cache entry: the event snapshot, the resident state of its
/// suspension, and the stored-history byte mark if any.
struct CacheEntry {
    state: CachedWorkflowState,
    resident: Residency,
    // Only the `db` worker reads the mark.
    #[cfg_attr(not(feature = "db"), allow(dead_code))]
    history_bytes: Option<HistoryBytesMark>,
    /// The shard and decision partition of the execution, if the caller
    /// knows them (issue #2251). A fenced owner drops each entry of its
    /// partition. Only the db-gated worker reads the key.
    #[cfg_attr(not(feature = "db"), allow(dead_code))]
    owner_key: Option<OwnerKey>,
    /// The JSON size of the events of `state`.
    event_bytes: EventBytes,
    /// The bytes that this entry charges against the budget.
    charge: u64,
}

/// The entries that one insert pushed out or refused.
///
/// Dropping the value drops each parked handler future. The caller drops it
/// outside the cache lock.
#[must_use = "drop the displaced entries outside the cache lock"]
pub(crate) struct Displaced(
    // The value exists to be dropped. Only tests read it.
    #[allow(dead_code)] Vec<(CachedWorkflowState, Residency)>,
);

impl Displaced {
    /// The number of entries that left the cache.
    #[cfg(test)]
    pub(crate) const fn len(&self) -> usize {
        self.0.len()
    }

    /// The next event ids of the entries that left, in order.
    #[cfg(test)]
    pub(crate) fn next_event_ids(&self) -> Vec<i32> {
        self.0
            .iter()
            .map(|(state, _)| state.next_event_id)
            .collect()
    }
}

impl From<Option<(CachedWorkflowState, Residency)>> for Displaced {
    fn from(entry: Option<(CachedWorkflowState, Residency)>) -> Self {
        Self(entry.into_iter().collect())
    }
}

/// One taken entry: the snapshot, its resident state, its stored-history
/// byte mark, its owner key and its event count.
pub(crate) type TakenEntry = (
    CachedWorkflowState,
    Residency,
    Option<HistoryBytesMark>,
    Option<OwnerKey>,
    Option<EventBytes>,
);

/// The entries that [`WorkflowCache::close`] (issue #1798) or
/// [`WorkflowCache::evict_partition`] (issue #2251) removed.
///
/// Dropping the value drops each parked handler future and its context.
pub(crate) struct ClosedEntries(#[allow(dead_code)] LruCache<Uuid, CacheEntry>);

impl ClosedEntries {
    /// The number of entries that the cache held.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
}

/// LRU cache mapping workflow execution IDs to their cached replay state.
///
/// Thread-safety: this cache is NOT `Sync` — it should be owned by a single
/// worker task (or wrapped in a `Mutex` if shared).
pub struct WorkflowCache {
    inner: LruCache<Uuid, CacheEntry>,
    resident_enabled: bool,
    /// The most bytes that the entries may charge.
    byte_budget: u64,
    /// The bytes that the entries charge now.
    held: u64,
    /// A copy of `held` that a gauge sampler reads with no lock.
    held_gauge: Arc<AtomicU64>,
    /// The owner-local disk tier (issue #2258). The worker clones it under
    /// the cache lock and does all disk work outside the lock.
    #[cfg(feature = "owner-disk-cache")]
    disk: Option<crate::owner_disk_cache::DiskTier>,
}

impl WorkflowCache {
    /// Create a new cache with the given maximum number of entries.
    ///
    /// If `max_size` is zero, it defaults to a capacity of 1.
    /// The maximum size is also capped at 1,000,000 entries to prevent OOM
    /// conditions when large, arbitrary sizes are requested.
    ///
    /// # Panics
    ///
    /// Panics if the clamped capacity somehow becomes zero (which should be
    /// mathematically impossible due to the clamping bounds).
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::cache::WorkflowCache;
    ///
    /// let cache = WorkflowCache::new(10);
    /// assert_eq!(cache.len(), 0);
    /// ```
    #[must_use]
    pub fn new(max_size: usize) -> Self {
        // Havoc prevention: Cap max capacity to prevent OOM, and floor at 1 to prevent panic.
        let safe_size = max_size.clamp(1, 1_000_000);
        let cap = NonZeroUsize::new(safe_size).unwrap_or(NonZeroUsize::MIN);
        Self {
            inner: LruCache::new(cap),
            resident_enabled: true,
            byte_budget: u64::MAX,
            held: 0,
            held_gauge: Arc::new(AtomicU64::new(0)),
            #[cfg(feature = "owner-disk-cache")]
            disk: None,
        }
    }

    /// Sets the most bytes that the entries may charge. The default has no
    /// byte limit. Zero keeps no entry.
    ///
    /// The cache evicts the least recently used entries when it passes this
    /// budget or its entry cap. An entry that charges more than the whole
    /// budget is not kept.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::cache::WorkflowCache;
    ///
    /// let cache = WorkflowCache::new(10).with_byte_budget(64 * 1024 * 1024);
    /// assert_eq!(cache.byte_budget(), 64 * 1024 * 1024);
    /// assert_eq!(cache.held_bytes(), 0);
    /// ```
    #[must_use]
    pub const fn with_byte_budget(mut self, bytes: u64) -> Self {
        self.byte_budget = bytes;
        self
    }

    /// The most bytes that the entries may charge.
    #[must_use]
    pub const fn byte_budget(&self) -> u64 {
        self.byte_budget
    }

    /// The bytes that the entries charge now.
    #[must_use]
    pub const fn held_bytes(&self) -> u64 {
        self.held
    }

    /// A shared copy of [`Self::held_bytes`]. A gauge sampler reads it with
    /// no lock.
    #[cfg_attr(not(feature = "db"), allow(dead_code))] // Only the db-gated worker samples it.
    pub(crate) fn bytes_gauge(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.held_gauge)
    }

    /// Removes the entry of `exec_id` and gives its bytes back.
    fn pop_entry(&mut self, exec_id: &Uuid) -> Option<CacheEntry> {
        let entry = self.inner.pop(exec_id)?;
        self.release(entry.charge);
        Some(entry)
    }

    /// Gives `charge` bytes back.
    fn release(&mut self, charge: u64) {
        self.held = self.held.saturating_sub(charge);
        self.held_gauge.store(self.held, Ordering::Relaxed);
    }

    /// Attach the owner-local disk tier (issue #2258).
    #[cfg(feature = "owner-disk-cache")]
    #[must_use]
    pub(crate) fn with_disk(mut self, disk: Option<crate::owner_disk_cache::DiskTier>) -> Self {
        self.disk = disk;
        self
    }

    /// The owner-local disk tier, if any (issue #2258).
    #[cfg(feature = "owner-disk-cache")]
    pub(crate) fn disk(&self) -> Option<crate::owner_disk_cache::DiskTier> {
        self.disk.clone()
    }

    /// Sets whether entries keep the suspended workflow resident (issue
    /// #1798). On by default.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::cache::WorkflowCache;
    ///
    /// let cache = WorkflowCache::new(10).with_resident(false);
    /// assert!(!cache.resident_enabled());
    /// ```
    #[must_use]
    pub const fn with_resident(mut self, enabled: bool) -> Self {
        self.resident_enabled = enabled;
        self
    }

    /// Whether entries keep the suspended workflow resident (issue #1798).
    #[must_use]
    pub const fn resident_enabled(&self) -> bool {
        self.resident_enabled
    }

    /// Insert or update a cached workflow state.
    ///
    /// If the cache is full, the least-recently-used entry is evicted.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use uuid::Uuid;
    /// use autumn_harvest::cache::{WorkflowCache, CachedWorkflowState};
    ///
    /// let mut cache = WorkflowCache::new(10);
    /// let state = CachedWorkflowState { events: vec![], next_event_id: 10 };
    /// cache.insert(Uuid::new_v4(), state);
    /// ```
    pub fn insert(&mut self, exec_id: Uuid, state: CachedWorkflowState) {
        drop(self.insert_resident(exec_id, state, Residency::Unknown));
    }

    /// Inserts a snapshot with the resident state of its suspension
    /// (issue #1798).
    ///
    /// When resident state is off, `resident` is not stored. An existing
    /// entry with a later `next_event_id` stays, because a later decision
    /// wrote it. Returns the entries that this call displaced, refused or
    /// evicted, so the caller can drop them outside any lock.
    pub(crate) fn insert_resident(
        &mut self,
        exec_id: Uuid,
        state: CachedWorkflowState,
        resident: Residency,
    ) -> Displaced {
        self.insert_resident_with_history_bytes(exec_id, state, resident, None, None)
    }

    /// [`Self::insert_resident`] that also stores the stored-history byte
    /// mark of the snapshot (issue #1804) and the decision partition of the
    /// execution (issue #2251).
    ///
    /// It counts the JSON size of every event. A caller with the count of
    /// an earlier snapshot uses [`Self::insert_counted`].
    pub(crate) fn insert_resident_with_history_bytes(
        &mut self,
        exec_id: Uuid,
        state: CachedWorkflowState,
        resident: Residency,
        history_bytes: Option<HistoryBytesMark>,
        owner_key: Option<OwnerKey>,
    ) -> Displaced {
        let event_bytes = EventBytes::measure(None, &state.events);
        self.insert_counted(
            exec_id,
            state,
            resident,
            history_bytes,
            owner_key,
            event_bytes,
        )
    }

    /// [`Self::insert_resident_with_history_bytes`] with the event size
    /// counted already.
    ///
    /// The caller counts the events outside the cache lock, from the count
    /// of the snapshot that it took.
    pub(crate) fn insert_counted(
        &mut self,
        exec_id: Uuid,
        state: CachedWorkflowState,
        resident: Residency,
        history_bytes: Option<HistoryBytesMark>,
        owner_key: Option<OwnerKey>,
        event_bytes: EventBytes,
    ) -> Displaced {
        let resident = if self.resident_enabled {
            resident
        } else {
            Residency::Unknown
        };
        if self
            .inner
            .peek(&exec_id)
            .is_some_and(|existing| existing.state.next_event_id > state.next_event_id)
        {
            return Displaced(vec![(state, resident)]);
        }
        let charge = event_bytes.charge(resident.is_parked());
        let mut displaced = Vec::new();
        if charge > self.byte_budget {
            // An entry over the whole budget would push every other entry
            // out. The older entry of the run leaves too.
            if let Some(older) = self.pop_entry(&exec_id) {
                displaced.push((older.state, older.resident));
            }
            displaced.push((state, resident));
            return Displaced(displaced);
        }
        let pushed = self.inner.push(
            exec_id,
            CacheEntry {
                state,
                resident,
                history_bytes,
                owner_key,
                event_bytes,
                charge,
            },
        );
        self.held = self.held.saturating_add(charge);
        if let Some((_, entry)) = pushed {
            self.held = self.held.saturating_sub(entry.charge);
            displaced.push((entry.state, entry.resident));
        }
        // The new entry fits the budget alone, and it is the most recent.
        // So the loop stops before it reaches the new entry.
        while self.held > self.byte_budget {
            let Some((_, entry)) = self.inner.pop_lru() else {
                break;
            };
            self.held = self.held.saturating_sub(entry.charge);
            displaced.push((entry.state, entry.resident));
        }
        self.held_gauge.store(self.held, Ordering::Relaxed);
        Displaced(displaced)
    }

    /// Removes an entry and returns its snapshot and resident state
    /// (issue #1798).
    ///
    /// The worker takes the entry on a hit, so no other task can resume the
    /// same parked future.
    #[cfg_attr(not(feature = "db"), allow(dead_code))] // Only the db-gated worker takes entries.
    pub(crate) fn take(&mut self, exec_id: &Uuid) -> Option<(CachedWorkflowState, Residency)> {
        self.take_with_history_bytes(exec_id)
            .map(|(state, resident, _)| (state, resident))
    }

    /// [`Self::take`] that also returns the stored-history byte mark of the
    /// entry (issue #1804).
    #[cfg_attr(not(feature = "db"), allow(dead_code))] // Only the db-gated worker takes entries.
    pub(crate) fn take_with_history_bytes(
        &mut self,
        exec_id: &Uuid,
    ) -> Option<(CachedWorkflowState, Residency, Option<HistoryBytesMark>)> {
        self.take_entry(exec_id)
            .map(|(state, resident, history_bytes, ..)| (state, resident, history_bytes))
    }

    /// [`Self::take_with_history_bytes`] that also returns the owner key of
    /// the entry (issue #2253). A decision of another key must not use the
    /// entry: the run moved to another database.
    ///
    /// It also returns the event count of the entry. The next insert of the
    /// run then counts only the new events.
    #[cfg_attr(not(feature = "db"), allow(dead_code))] // Only the db-gated worker takes entries.
    pub(crate) fn take_entry(&mut self, exec_id: &Uuid) -> Option<TakenEntry> {
        self.pop_entry(exec_id).map(|entry| {
            (
                entry.state,
                entry.resident,
                entry.history_bytes,
                entry.owner_key,
                Some(entry.event_bytes),
            )
        })
    }

    /// Closes the cache when the worker stops (issue #1798).
    ///
    /// The method removes every entry and stops resident capture. A task
    /// that outlives the shutdown drain then cannot park a future again. The
    /// caller drops the returned entries outside the cache lock.
    #[cfg_attr(not(feature = "db"), allow(dead_code))] // Only the db-gated worker closes the cache.
    #[must_use = "drop the closed entries outside the cache lock"]
    pub(crate) fn close(&mut self) -> ClosedEntries {
        self.resident_enabled = false;
        let empty = LruCache::new(self.inner.cap());
        self.held = 0;
        self.held_gauge.store(0, Ordering::Relaxed);
        ClosedEntries(std::mem::replace(&mut self.inner, empty))
    }

    /// Removes every entry of the partition `key` (issue #2251).
    ///
    /// A fenced owner calls this when it unloads the partition. A new
    /// tenure then starts cold, as rule R4 of the lease ADR requires. The
    /// caller drops the returned entries outside the cache lock, because
    /// each one can hold a parked handler future.
    #[must_use = "drop the evicted entries outside the cache lock"]
    #[cfg_attr(not(feature = "db"), allow(dead_code))] // Only the db-gated worker unloads a partition.
    pub(crate) fn evict_partition(&mut self, key: OwnerKey) -> ClosedEntries {
        let doomed: Vec<Uuid> = self
            .inner
            .iter()
            .filter(|(_, entry)| entry.owner_key == Some(key))
            .map(|(id, _)| *id)
            .collect();
        let cap = NonZeroUsize::new(doomed.len()).unwrap_or(NonZeroUsize::MIN);
        let mut evicted = LruCache::new(cap);
        for id in doomed {
            if let Some(entry) = self.pop_entry(&id) {
                evicted.push(id, entry);
            }
        }
        ClosedEntries(evicted)
    }

    /// Drop every entry of each partition in `keys`, in one pass (issue
    /// #2252).
    ///
    /// The owner loop drops many partitions at once on a release or a
    /// switch-off. One pass keeps the cache lock short.
    #[must_use = "drop the evicted entries outside the cache lock"]
    #[cfg_attr(not(feature = "db"), allow(dead_code))] // Only the db-gated worker unloads a partition.
    pub(crate) fn evict_partitions(&mut self, keys: &[OwnerKey]) -> ClosedEntries {
        let keys: std::collections::HashSet<OwnerKey> = keys.iter().copied().collect();
        let doomed: Vec<Uuid> = self
            .inner
            .iter()
            .filter(|(_, entry)| entry.owner_key.is_some_and(|k| keys.contains(&k)))
            .map(|(id, _)| *id)
            .collect();
        let cap = NonZeroUsize::new(doomed.len()).unwrap_or(NonZeroUsize::MIN);
        let mut evicted = LruCache::new(cap);
        for id in doomed {
            if let Some(entry) = self.pop_entry(&id) {
                evicted.push(id, entry);
            }
        }
        ClosedEntries(evicted)
    }

    /// Look up a cached workflow state, marking it as recently used.
    ///
    /// Returns `None` if the execution ID is not in the cache.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use uuid::Uuid;
    /// use autumn_harvest::cache::WorkflowCache;
    ///
    /// let mut cache = WorkflowCache::new(10);
    /// assert!(cache.get(&Uuid::new_v4()).is_none());
    /// ```
    #[must_use]
    pub fn get(&mut self, exec_id: &Uuid) -> Option<&CachedWorkflowState> {
        self.inner.get(exec_id).map(|entry| &entry.state)
    }

    /// Whether the cache holds an entry for `exec_id`. The check does not
    /// change the LRU order.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use uuid::Uuid;
    /// use autumn_harvest::cache::WorkflowCache;
    ///
    /// let cache = WorkflowCache::new(10);
    /// assert!(!cache.contains(&Uuid::new_v4()));
    /// ```
    #[must_use]
    pub fn contains(&self, exec_id: &Uuid) -> bool {
        self.inner.contains(exec_id)
    }

    /// Remove a cached workflow state, returning it if present.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use uuid::Uuid;
    /// use autumn_harvest::cache::WorkflowCache;
    ///
    /// let mut cache = WorkflowCache::new(10);
    /// let id = Uuid::new_v4();
    /// assert!(cache.remove(&id).is_none());
    /// ```
    pub fn remove(&mut self, exec_id: &Uuid) -> Option<CachedWorkflowState> {
        self.pop_entry(exec_id).map(|entry| entry.state)
    }

    /// Returns the number of entries currently in the cache.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::cache::WorkflowCache;
    ///
    /// let cache = WorkflowCache::new(10);
    /// assert_eq!(cache.len(), 0);
    /// ```
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Returns `true` if the cache contains no entries.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::cache::WorkflowCache;
    ///
    /// let cache = WorkflowCache::new(10);
    /// assert!(cache.is_empty());
    /// ```
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
}

impl std::fmt::Debug for WorkflowCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("WorkflowCache");
        d.field("len", &self.inner.len())
            .field("cap", &self.inner.cap())
            .field("held_bytes", &self.held)
            .field("byte_budget", &self.byte_budget)
            .field("resident_enabled", &self.resident_enabled);
        // Issue #2258: whether an owner disk tier is attached.
        #[cfg(feature = "owner-disk-cache")]
        d.field("disk", &self.disk.is_some());
        // The gauge repeats `held_bytes`, so the output leaves it out.
        d.finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resident::ResidentWorkflow;

    fn make_state(next_event_id: i32) -> CachedWorkflowState {
        CachedWorkflowState {
            events: vec![],
            next_event_id,
        }
    }

    #[test]
    fn cache_stores_and_retrieves() {
        let mut cache = WorkflowCache::new(10);
        let id = Uuid::new_v4();
        let state = CachedWorkflowState {
            events: vec![],
            next_event_id: 5,
        };

        cache.insert(id, state);

        let retrieved = cache.get(&id).expect("should find cached state");
        assert_eq!(retrieved.next_event_id, 5);
        assert!(retrieved.events.is_empty());

        assert_eq!(cache.len(), 1);
        assert!(!cache.is_empty());
    }

    #[test]
    fn cache_evicts_lru() {
        let mut cache = WorkflowCache::new(2);

        let id1 = Uuid::new_v4();
        let id2 = Uuid::new_v4();
        let id3 = Uuid::new_v4();

        cache.insert(id1, make_state(1));
        cache.insert(id2, make_state(2));

        // Cache is full (size 2). Inserting a third should evict id1 (LRU).
        cache.insert(id3, make_state(3));

        assert_eq!(cache.len(), 2);
        assert!(cache.get(&id1).is_none(), "id1 should have been evicted");
        assert!(cache.get(&id2).is_some(), "id2 should still be present");
        assert!(cache.get(&id3).is_some(), "id3 should be present");
    }

    #[test]
    fn cache_remove_returns_entry() {
        let mut cache = WorkflowCache::new(5);
        let id = Uuid::new_v4();

        cache.insert(id, make_state(10));
        let removed = cache.remove(&id);
        assert!(removed.is_some());
        assert_eq!(
            removed
                .expect("removed entry should not be None")
                .next_event_id,
            10
        );
        assert!(cache.is_empty());
    }

    #[test]
    fn cache_keeps_history_bytes_mark_with_its_entry() {
        // Issue #1804: the byte mark lives and dies with its entry.
        let mut cache = WorkflowCache::new(5);
        let id = Uuid::new_v4();
        let mark = HistoryBytesMark {
            bytes: 1_234,
            through: 7,
            warm_steps: 0,
        };

        let _ = cache.insert_resident_with_history_bytes(
            id,
            make_state(7),
            Residency::Unknown,
            Some(mark),
            None,
        );
        let (_, _, taken) = cache.take_with_history_bytes(&id).expect("entry");
        assert_eq!(taken, Some(mark), "the take returns the mark");
        assert!(
            cache.take_with_history_bytes(&id).is_none(),
            "the take removes the entry"
        );

        cache.insert(id, make_state(8));
        let (_, _, taken) = cache.take_with_history_bytes(&id).expect("entry");
        assert_eq!(taken, None, "a plain insert stores no mark");
    }

    /// Issue #2253: a take returns the owner key, so a decision can refuse
    /// an entry of another database. `contains` keeps the entry.
    #[test]
    fn take_entry_returns_the_owner_key() {
        use crate::decision_owner::DecisionPartition;
        use crate::types::ShardId;
        let key = OwnerKey {
            shard: ShardId::new(1),
            partition: DecisionPartition::new(3).expect("in range"),
        };
        let mut cache = WorkflowCache::new(4);
        let id = Uuid::new_v4();
        let _ = cache.insert_resident_with_history_bytes(
            id,
            make_state(2),
            Residency::Unknown,
            None,
            Some(key),
        );
        assert!(cache.contains(&id), "contains keeps the entry");
        let (_, _, _, taken, _) = cache.take_entry(&id).expect("entry");
        assert_eq!(taken, Some(key));
        assert!(!cache.contains(&id), "a take removes the entry");
    }

    #[test]
    fn evict_partitions_drops_each_listed_partition_in_one_pass() {
        use crate::decision_owner::DecisionPartition;
        use crate::types::ShardId;
        let key = |p| OwnerKey {
            shard: ShardId::new(0),
            partition: DecisionPartition::new(p).expect("in range"),
        };
        let mut cache = WorkflowCache::new(8);
        let ids: Vec<Uuid> = (0..3).map(|_| Uuid::new_v4()).collect();
        for (id, p) in ids.iter().zip([1, 2, 3]) {
            let _ = cache.insert_resident_with_history_bytes(
                *id,
                make_state(1),
                Residency::Unknown,
                None,
                Some(key(p)),
            );
        }
        let evicted = cache.evict_partitions(&[key(1), key(3)]);
        assert_eq!(evicted.len(), 2);
        drop(evicted);
        assert!(cache.get(&ids[0]).is_none());
        assert!(cache.get(&ids[1]).is_some());
        assert!(cache.get(&ids[2]).is_none());
    }

    #[test]
    fn evict_partition_drops_only_that_partition() {
        use crate::decision_owner::DecisionPartition;
        use crate::types::ShardId;
        let key = |shard, n| OwnerKey {
            shard: ShardId::new(shard),
            partition: DecisionPartition::new(n).expect("in range"),
        };
        let mut cache = WorkflowCache::new(8);
        let ids: Vec<Uuid> = (0..5).map(|_| Uuid::new_v4()).collect();
        let (first, second, other, untagged, remote) = (ids[0], ids[1], ids[2], ids[3], ids[4]);
        let tags = [
            (first, Some(key(0, 3))),
            (second, Some(key(0, 3))),
            (other, Some(key(0, 4))),
            (untagged, None),
            (remote, Some(key(1, 3))),
        ];
        for (id, partition) in tags {
            let _ = cache.insert_resident_with_history_bytes(
                id,
                make_state(1),
                Residency::Unknown,
                None,
                partition,
            );
        }
        let evicted = cache.evict_partition(key(0, 3));
        assert_eq!(evicted.len(), 2);
        assert!(cache.get(&first).is_none() && cache.get(&second).is_none());
        assert!(cache.get(&other).is_some(), "another partition stays");
        assert!(cache.get(&untagged).is_some(), "an untagged entry stays");
        assert!(
            cache.get(&remote).is_some(),
            "partition 3 of another database stays"
        );
        assert_eq!(cache.evict_partition(key(0, 9)).len(), 0);
    }

    #[test]
    fn cache_get_missing_returns_none() {
        let mut cache = WorkflowCache::new(5);
        assert!(cache.get(&Uuid::new_v4()).is_none());
    }

    #[test]
    fn cache_handles_zero_size_safely() {
        let cache = WorkflowCache::new(0);
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn cache_handles_max_size_without_oom() {
        let cache = WorkflowCache::new(usize::MAX);
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn cache_lru_access_updates_recency() {
        let mut cache = WorkflowCache::new(2);

        let id1 = Uuid::new_v4();
        let id2 = Uuid::new_v4();
        let id3 = Uuid::new_v4();

        cache.insert(id1, make_state(1));
        cache.insert(id2, make_state(2));

        // Access id1 to make it recently used (id2 is now LRU).
        let _ = cache.get(&id1);

        // Insert id3 -- should evict id2 (LRU), not id1.
        cache.insert(id3, make_state(3));

        assert!(
            cache.get(&id1).is_some(),
            "id1 should still be present (recently accessed)"
        );
        assert!(
            cache.get(&id2).is_none(),
            "id2 should have been evicted (LRU)"
        );
        assert!(cache.get(&id3).is_some(), "id3 should be present");
    }

    /// Waits for one signal.
    fn signal_workflow(
        ctx: &crate::context::WorkflowContext,
        _input: serde_json::Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + '_>,
    > {
        Box::pin(async move { ctx.wait_for_signal("go").await.map_err(|e| e.to_string()) })
    }

    /// A resident workflow parked on a signal wait.
    async fn resident() -> ResidentWorkflow {
        let history = vec![WorkflowEvent::WorkflowStarted {
            input: serde_json::Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }];
        let (_outcome, resident) = crate::resident::start(
            crate::types::ExecutionId::new(),
            history,
            signal_workflow,
            serde_json::Value::Null,
        )
        .await;
        resident.expect("a signal wait stays resident")
    }

    #[tokio::test]
    async fn take_removes_the_entry_with_its_resident_workflow() {
        let mut cache = WorkflowCache::new(5);
        let id = Uuid::new_v4();
        let _ = cache.insert_resident(id, make_state(7), Residency::Parked(resident().await));

        let (state, live) = cache.take(&id).expect("entry is present");
        assert_eq!(state.next_event_id, 7);
        assert!(
            live.is_parked(),
            "the resident workflow comes with the entry"
        );
        assert!(cache.take(&id).is_none(), "a take removes the entry");
    }

    #[tokio::test]
    async fn close_releases_every_entry_and_stops_resident_capture() {
        let mut cache = WorkflowCache::new(5);
        let _ = cache.insert_resident(
            Uuid::new_v4(),
            make_state(3),
            Residency::Parked(resident().await),
        );
        cache.insert(Uuid::new_v4(), make_state(5));

        let closed = cache.close();
        assert_eq!(closed.len(), 2, "close hands back every entry");
        drop(closed);
        assert!(cache.is_empty(), "a closed cache holds no entry");
        assert!(!cache.resident_enabled());

        // A task that outlives the shutdown drain cannot park a future again.
        let id = Uuid::new_v4();
        let _ = cache.insert_resident(id, make_state(7), Residency::Parked(resident().await));
        let (_, live) = cache.take(&id).expect("the snapshot is kept");
        assert!(
            !live.is_parked(),
            "a closed cache keeps no resident workflow"
        );
    }

    #[test]
    fn an_entry_keeps_the_miss_reason_of_its_suspension() {
        // Issue #2007: the next decision reports why it replays.
        let mut cache = WorkflowCache::new(5);
        let id = Uuid::new_v4();
        let _ = cache.insert_resident(
            id,
            make_state(7),
            Residency::Missed(crate::telemetry::ResidentOutcome::Race),
        );
        let (_, residency) = cache.take(&id).expect("entry is present");
        assert!(
            matches!(
                residency,
                Residency::Missed(crate::telemetry::ResidentOutcome::Race)
            ),
            "{residency:?}"
        );
    }

    #[test]
    fn a_later_snapshot_is_not_replaced_by_an_earlier_one() {
        let mut cache = WorkflowCache::new(5);
        let id = Uuid::new_v4();
        cache.insert(id, make_state(9));
        let refused = cache.insert_resident(id, make_state(4), Residency::Unknown);

        assert_eq!(refused.next_event_ids(), [4]);
        assert_eq!(cache.get(&id).map(|state| state.next_event_id), Some(9));
    }

    #[tokio::test]
    async fn disabled_resident_state_keeps_only_the_snapshot() {
        let mut cache = WorkflowCache::new(5).with_resident(false);
        let id = Uuid::new_v4();
        let _ = cache.insert_resident(id, make_state(7), Residency::Parked(resident().await));

        let (state, live) = cache.take(&id).expect("entry is present");
        assert_eq!(state.next_event_id, 7);
        assert!(
            !live.is_parked(),
            "a disabled cache must drop the resident workflow"
        );
    }

    fn marker(pad: usize) -> WorkflowEvent {
        WorkflowEvent::MarkerRecorded {
            name: "m".to_string(),
            details: serde_json::json!({ "pad": "x".repeat(pad) }),
        }
    }

    fn state_with(events: usize, pad: usize, next_event_id: i32) -> CachedWorkflowState {
        CachedWorkflowState {
            events: (0..events).map(|_| marker(pad)).collect(),
            next_event_id,
        }
    }

    #[test]
    fn the_byte_budget_evicts_the_least_recently_used_entries() {
        let one = estimate_entry_bytes(&state_with(4, 100, 1).events, false);
        let mut cache = WorkflowCache::new(100).with_byte_budget(one * 2);
        let ids: Vec<Uuid> = (0..3).map(|_| Uuid::new_v4()).collect();
        for id in &ids {
            let _ = cache.insert_resident(*id, state_with(4, 100, 1), Residency::Unknown);
        }
        assert_eq!(cache.len(), 2, "the third entry pushed one out");
        assert!(!cache.contains(&ids[0]), "the oldest entry left first");
        assert!(cache.contains(&ids[1]) && cache.contains(&ids[2]));
        assert_eq!(cache.held_bytes(), one * 2);
    }

    #[test]
    fn the_entry_cap_still_evicts_under_a_large_byte_budget() {
        let mut cache = WorkflowCache::new(2).with_byte_budget(u64::MAX);
        for _ in 0..3 {
            cache.insert(Uuid::new_v4(), make_state(1));
        }
        assert_eq!(cache.len(), 2);
        assert_eq!(
            cache.held_bytes(),
            estimate_entry_bytes(&[], false) * 2,
            "the evicted entry gives its bytes back"
        );
    }

    #[test]
    fn an_entry_over_the_whole_budget_is_not_kept() {
        let big = state_with(64, 1_000, 9);
        let mut cache =
            WorkflowCache::new(10).with_byte_budget(estimate_entry_bytes(&big.events, false) - 1);
        let id = Uuid::new_v4();
        cache.insert(id, make_state(3));
        let refused = cache.insert_resident(id, big, Residency::Unknown);
        assert_eq!(refused.len(), 2, "the new and the older entry both leave");
        assert!(cache.is_empty());
        assert_eq!(cache.held_bytes(), 0);
    }

    #[test]
    fn a_zero_byte_budget_keeps_no_entry() {
        let mut cache = WorkflowCache::new(10).with_byte_budget(0);
        cache.insert(Uuid::new_v4(), make_state(1));
        assert!(cache.is_empty());
        assert_eq!(cache.held_bytes(), 0);
    }

    #[test]
    fn every_removal_gives_its_bytes_back() {
        use crate::decision_owner::DecisionPartition;
        use crate::types::ShardId;
        let key = OwnerKey {
            shard: ShardId::new(0),
            partition: DecisionPartition::new(1).expect("in range"),
        };
        let mut cache = WorkflowCache::new(10);
        let gauge = cache.bytes_gauge();
        let ids: Vec<Uuid> = (0..4).map(|_| Uuid::new_v4()).collect();
        for id in &ids {
            let _ = cache.insert_resident_with_history_bytes(
                *id,
                state_with(2, 50, 1),
                Residency::Unknown,
                None,
                Some(key),
            );
        }
        let each = estimate_entry_bytes(&state_with(2, 50, 1).events, false);
        assert_eq!(cache.held_bytes(), each * 4);
        assert_eq!(gauge.load(std::sync::atomic::Ordering::Relaxed), each * 4);

        assert!(cache.take(&ids[0]).is_some());
        assert_eq!(cache.held_bytes(), each * 3, "a take");
        assert!(cache.remove(&ids[1]).is_some());
        assert_eq!(cache.held_bytes(), each * 2, "a remove");
        drop(cache.evict_partition(key));
        assert_eq!(cache.held_bytes(), 0, "a partition eviction");

        cache.insert(ids[3], make_state(1));
        drop(cache.close());
        assert_eq!(cache.held_bytes(), 0, "a close");
        assert_eq!(gauge.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_parked_entry_counts_the_resident_allowance() {
        let mut cache = WorkflowCache::new(10);
        let id = Uuid::new_v4();
        let _ = cache.insert_resident(id, make_state(1), Residency::Parked(resident().await));
        assert_eq!(cache.held_bytes(), estimate_entry_bytes(&[], true));
        assert!(estimate_entry_bytes(&[], true) > estimate_entry_bytes(&[], false));
    }

    #[test]
    fn an_incremental_count_matches_a_full_count() {
        let short = state_with(3, 20, 3).events;
        let long = state_with(7, 20, 7).events;
        let prior = EventBytes::measure(None, &short);
        assert_eq!(
            EventBytes::measure(Some(prior), &long),
            EventBytes::measure(None, &long)
        );
        // A history shorter than the prior count is counted again in full.
        assert_eq!(
            EventBytes::measure(Some(EventBytes::measure(None, &long)), &short),
            prior
        );
    }

    #[test]
    fn a_take_returns_the_event_count_of_its_entry() {
        let mut cache = WorkflowCache::new(10);
        let id = Uuid::new_v4();
        let state = state_with(3, 10, 3);
        let counted = EventBytes::measure(None, &state.events);
        cache.insert(id, state);
        let (.., event_bytes) = cache.take_entry(&id).expect("entry");
        assert_eq!(event_bytes, Some(counted));
    }

    #[test]
    fn cached_state_stores_events_and_next_event_id() {
        use crate::event::WorkflowEvent;
        use jiff::Timestamp;
        let mut cache = WorkflowCache::new(5);
        let id = Uuid::new_v4();

        let state = CachedWorkflowState {
            events: vec![WorkflowEvent::WorkflowStarted {
                input: serde_json::Value::Null,
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            }],
            next_event_id: 42,
        };
        cache.insert(id, state);

        let retrieved = cache.get(&id).expect("should be present");
        assert_eq!(retrieved.next_event_id, 42);
        assert_eq!(retrieved.events.len(), 1);
    }
}
