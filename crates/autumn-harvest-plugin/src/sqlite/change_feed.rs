//! The sources of one `GET /workflows/changes/stream` in a fleet.
//!
//! A Postgres change stream listens to each shard, so it hears a run on any
//! shard, from any node. A SQLite fleet keeps its runs in many files, and a
//! stream hub reaches the readers of its own process only. So the unscoped
//! stream of a fleet has these sources:
//!
//! ```text
//! the control file, driven here ─► its hub ─────────────┐
//! each fleet file, driven here ──► its hub ─────────────┼─► one signal ─► changed frames
//! a file that opens later ───────► its hub, at the open ┤
//! a file of a sibling process ───► a poll each 500 ms ──┘
//! ```
//!
//! - The end of the control hub ends the stream, as a closed `LISTEN` does.
//!   A fleet file closes when it is idle, so its end only detaches its hub.
//! - A file that a driver of this process opens joins each stream before
//!   the driver takes a command. A poll also joins each running file, so a
//!   stream that starts during an open misses no file for long. A poll
//!   keeps the hub of a file whose driver still starts.
//! - A file that this process does not drive is polled. A poll reads the
//!   size and the time of the file and its WAL. Only a change of these
//!   reads the events table. The read counts the runs that gained an
//!   event, as one drain of the hub counts the runs that it names.
//! - A poll reads the files on this volume only. A slot of another host is
//!   not on this volume, and a list reports it as an unavailable shard.
//! - A triage change or a search attribute upsert of another process
//!   appends no event. So no poll counts it. The list shows it at its next
//!   safety fetch.
//! - A file that moves between this process and a sibling can count one
//!   change twice. A frame is a hint to fetch the list again, so a repeat
//!   costs one fetch.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::{Duration, SystemTime};

use autumn_harvest_sqlite::SqliteReader;
use autumn_web::fleet_layout::FleetDbKey;

use super::stream_hub::{ChangeEnd, ChangeSubscription};
use super::{HarvestFleet, HarvestSqlite};
use crate::stream_core::WorkflowChangeSignal;

/// How often a stream polls the files that this process does not drive,
/// and joins the files that opened.
pub const CHANGE_POLL: Duration = Duration::from_millis(500);

/// How many polls pass between two reads of the tenant list. A tenant file
/// that a sibling creates joins the poll within this many polls.
const LIST_EVERY: u32 = 10;

/// The change streams of one fleet, so a file that opens joins each one.
#[derive(Default)]
pub struct FleetFeeds {
    next: AtomicU64,
    feeds: Mutex<HashMap<u64, Weak<FeedFiles>>>,
}

impl FleetFeeds {
    fn lock(&self) -> MutexGuard<'_, HashMap<u64, Weak<FeedFiles>>> {
        self.feeds.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Add `files` to the streams. Returns the id that
    /// [`forget`](Self::forget) takes.
    pub(crate) fn register(&self, files: &Arc<FeedFiles>) -> u64 {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.lock().insert(id, Arc::downgrade(files));
        id
    }

    /// Remove the stream `id`.
    pub(crate) fn forget(&self, id: u64) {
        self.lock().remove(&id);
    }

    /// Join the hub of the file `key` to each stream. `generation` names
    /// the driver that opened the file, so a stream joins each driver once.
    pub(crate) fn opened(&self, key: &FleetDbKey, generation: u64, handle: &HarvestSqlite) {
        let feeds: Vec<Arc<FeedFiles>> = {
            let mut feeds = self.lock();
            feeds.retain(|_, feed| feed.strong_count() > 0);
            feeds.values().filter_map(Weak::upgrade).collect()
        };
        for feed in feeds {
            feed.join(key, generation, handle);
        }
    }
}

/// The hubs of the fleet files that one stream follows, by file.
pub struct FeedFiles {
    signal: Arc<WorkflowChangeSignal>,
    /// The start generation of the driver of each file, and its hub.
    hubs: Mutex<HashMap<FleetDbKey, (u64, ChangeSubscription)>>,
}

impl FeedFiles {
    fn new(signal: Arc<WorkflowChangeSignal>) -> Self {
        Self {
            signal,
            hubs: Mutex::new(HashMap::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<FleetDbKey, (u64, ChangeSubscription)>> {
        self.hubs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Follow the hub of the driver `generation` of the file `key`.
    fn join(&self, key: &FleetDbKey, generation: u64, handle: &HarvestSqlite) {
        let mut hubs = self.lock();
        if hubs
            .get(key)
            .is_some_and(|(joined, hub)| *joined == generation && hub.is_live())
        {
            return;
        }
        let hub = handle.subscribe_changes_into(Arc::clone(&self.signal), ChangeEnd::Detach);
        hubs.insert(key.clone(), (generation, hub));
        drop(hubs);
    }

    /// Follow each driver that runs in `live`, and leave each driver that
    /// ended.
    ///
    /// A driver that starts joins its hub before its slot runs. So a hub of
    /// a starting slot stays. A hub of a generation newer than the read
    /// also stays: its start came after the read.
    pub(crate) fn reconcile(&self, live: &LiveFiles) {
        for (key, generation, handle) in &live.running {
            self.join(key, *generation, handle);
        }
        let alive: HashSet<(&FleetDbKey, u64)> = live
            .running
            .iter()
            .map(|(key, generation, _)| (key, *generation))
            .chain(
                live.starting
                    .iter()
                    .map(|(key, generation)| (key, *generation)),
            )
            .collect();
        let mut hubs = self.lock();
        hubs.retain(|key, (generation, _)| {
            *generation > live.newest || alive.contains(&(key, *generation))
        });
        drop(hubs);
    }
}

/// The drivers of this process at one read of the fleet registry.
pub struct LiveFiles {
    /// Each file whose driver runs, with its start generation.
    pub(crate) running: Vec<(FleetDbKey, u64, HarvestSqlite)>,
    /// Each file whose driver starts now, with its start generation.
    pub(crate) starting: Vec<(FleetDbKey, u64)>,
    /// The newest start generation at the read. A later start takes a
    /// higher one, and a generation never comes back.
    pub(crate) newest: u64,
}

/// The size and the time of a file and of its WAL. A commit changes one
/// of them, so an equal stamp means that no commit came.
type Stamp = [Option<(u64, SystemTime)>; 2];

/// The stamp of the Harvest file at `path`, or `None` for no file.
fn stamp(path: &Path) -> Option<Stamp> {
    let of = |path: &Path| {
        let meta = std::fs::metadata(path).ok()?;
        Some((meta.len(), meta.modified().ok()?))
    };
    let main = of(path)?;
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    Some([Some(main), of(Path::new(&wal))])
}

/// The changes of a file after `since`, and its new cursor. With no
/// `since`, it reads the cursor and counts no change. A rewound cursor
/// counts one change, so a stream fetches the list again.
fn count_since(
    reader: &SqliteReader,
    since: Option<i64>,
) -> autumn_harvest_sqlite::SqliteResult<(u64, i64)> {
    let Some(cursor) = since else {
        return reader.event_cursor().map(|cursor| (0, cursor));
    };
    let read = reader.runs_changed_after(cursor)?;
    let rewound = u64::from(read.rewound);
    Ok((read.runs.saturating_add(rewound), read.cursor))
}

/// What a poll knows of one file.
struct Seen {
    stamp: Stamp,
    /// The highest event `rowid` that a read counted. `None` when the
    /// first read of the file failed: the next read only sets it.
    cursor: Option<i64>,
}

/// The cursors of the files that one stream polls.
#[derive(Default)]
struct Cursors {
    files: HashMap<PathBuf, Seen>,
}

impl Cursors {
    /// Note the state of each file in `paths` as the start of the stream.
    /// A change after it counts. It blocks on file IO.
    fn baseline(paths: &[PathBuf]) -> Self {
        let mut cursors = Self::default();
        for path in paths {
            let Some(stamp) = stamp(path) else {
                continue;
            };
            let cursor = SqliteReader::open(path)
                .and_then(|reader| reader.event_cursor())
                .ok();
            cursors.files.insert(path.clone(), Seen { stamp, cursor });
        }
        cursors
    }

    /// The stamp of `path` when it differs from the stamp of the last read.
    fn moved(&self, path: &Path) -> Option<Stamp> {
        let now = stamp(path)?;
        let same = self.files.get(path).is_some_and(|seen| seen.stamp == now);
        (!same).then_some(now)
    }

    /// Count the changes of each file in `paths` since its last read. It
    /// blocks on file IO.
    ///
    /// A file with no entry did not exist at the start, so each of its
    /// runs counts.
    fn poll(&mut self, paths: &[PathBuf]) -> u64 {
        let mut changes = 0u64;
        for path in paths {
            let Some(now) = self.moved(path) else {
                continue;
            };
            let Ok(reader) = SqliteReader::open(path) else {
                continue;
            };
            let entry = self.files.get(path).map_or(Some(0), |seen| seen.cursor);
            let read = count_since(&reader, entry).map(|(counted, cursor)| {
                changes = changes.saturating_add(counted);
                cursor
            });
            if let Ok(cursor) = read {
                let seen = Seen {
                    stamp: now,
                    cursor: Some(cursor),
                };
                self.files.insert(path.clone(), seen);
            }
        }
        changes
    }

    /// The cursor of the last read of `path`, if a read set one.
    fn cursor(&self, path: &Path) -> Option<i64> {
        self.files.get(path).and_then(|seen| seen.cursor)
    }

    /// Note the read of a file that this process drives at `cursor`.
    fn advance(&mut self, path: &Path, stamp: Stamp, cursor: i64) {
        let seen = Seen {
            stamp,
            cursor: Some(cursor),
        };
        self.files.insert(path.to_path_buf(), seen);
    }
}

/// The sources of one change stream. Its drop leaves every source.
pub struct ChangeFeed {
    signal: Arc<WorkflowChangeSignal>,
    /// The hub of the one file of a scoped stream, or of the control file.
    control: Arc<Mutex<Option<ChangeSubscription>>>,
    /// A scoped stream holds its handle, so a tenant file stays open.
    _file: Option<HarvestSqlite>,
    /// The fleet hubs of an unscoped stream.
    files: Option<Arc<FeedFiles>>,
    /// The fleet and the join id of an unscoped stream.
    fleet: Option<(HarvestFleet, u64)>,
    poll: Option<tokio::task::JoinHandle<()>>,
}

impl ChangeFeed {
    /// The stream of one file: a tenant route, or the one Harvest file of
    /// an app with no fleet. The end of its hub ends the stream.
    pub(crate) fn of_file(handle: HarvestSqlite) -> Self {
        let control = handle.subscribe_changes();
        Self {
            signal: control.signal(),
            control: Arc::new(Mutex::new(Some(control))),
            _file: Some(handle),
            files: None,
            fleet: None,
            poll: None,
        }
    }

    /// The unscoped stream of a fleet.
    ///
    /// `control` holds the control Harvest once this process drives the
    /// control file. A standby process polls the control file until its
    /// takeover. The handler awaits the first read of each file, so a
    /// change after the answer counts.
    pub(crate) async fn of_fleet(
        control: Arc<OnceLock<HarvestSqlite>>,
        fleet: HarvestFleet,
    ) -> Self {
        let signal = Arc::new(WorkflowChangeSignal::default());
        let hub = control
            .get()
            .map(|handle| handle.subscribe_changes_into(Arc::clone(&signal), ChangeEnd::Stream));
        let control_hub = Arc::new(Mutex::new(hub));
        let files = Arc::new(FeedFiles::new(Arc::clone(&signal)));
        let id = fleet.join_changes(&files);
        let watch = Watch {
            signal: Arc::clone(&signal),
            control,
            control_hub: Arc::clone(&control_hub),
            files: Arc::downgrade(&files),
            fleet: fleet.clone(),
            watched: fleet.change_watch_files().await,
        };
        let paths = watch.paths();
        let cursors = tokio::task::spawn_blocking(move || Cursors::baseline(&paths))
            .await
            .unwrap_or_default();
        let poll = tokio::spawn(watch.run(cursors));
        Self {
            signal,
            control: control_hub,
            _file: None,
            files: Some(files),
            fleet: Some((fleet, id)),
            poll: Some(poll),
        }
    }

    /// The signal that the producer of the stream reads.
    pub(crate) fn signal(&self) -> Arc<WorkflowChangeSignal> {
        Arc::clone(&self.signal)
    }
}

impl Drop for ChangeFeed {
    fn drop(&mut self) {
        if let Some(poll) = self.poll.take() {
            poll.abort();
        }
        if let Some((fleet, id)) = self.fleet.take() {
            fleet.leave_changes(id);
        }
        // The subscriptions leave their hubs as they drop.
        self.files.take();
        self.control
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }
}

/// The poll loop of one unscoped stream.
struct Watch {
    signal: Arc<WorkflowChangeSignal>,
    control: Arc<OnceLock<HarvestSqlite>>,
    control_hub: Arc<Mutex<Option<ChangeSubscription>>>,
    files: Weak<FeedFiles>,
    fleet: HarvestFleet,
    /// The Harvest file of each fleet database, by key.
    watched: Vec<(FleetDbKey, PathBuf)>,
}

impl Watch {
    /// Whether the stream follows the hub of the control file.
    fn has_control_hub(&self) -> bool {
        self.control_hub
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// The files that a poll reads: each fleet file, and the control file
    /// while a sibling process drives it.
    fn paths(&self) -> Vec<PathBuf> {
        let control = (!self.has_control_hub())
            .then(|| self.fleet.control_file().map(Path::to_path_buf))
            .flatten();
        self.watched
            .iter()
            .map(|(_, path)| path.clone())
            .chain(control)
            .collect()
    }

    /// Follow the control hub once this process takes the control file
    /// over. Its end then ends the stream.
    fn take_control_over(&self) {
        let mut hub = self
            .control_hub
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if hub.is_none()
            && let Some(handle) = self.control.get()
        {
            *hub = Some(handle.subscribe_changes_into(Arc::clone(&self.signal), ChangeEnd::Stream));
        }
        drop(hub);
    }

    async fn run(mut self, mut cursors: Cursors) {
        let mut polls = 0u32;
        let mut ours_before: HashSet<PathBuf> = self
            .fleet
            .running_files()
            .running
            .iter()
            .map(|(_, _, handle)| handle.path().to_path_buf())
            .collect();
        loop {
            tokio::time::sleep(CHANGE_POLL).await;
            let Some(files) = self.files.upgrade() else {
                return;
            };
            let live = self.fleet.running_files();
            files.reconcile(&live);
            drop(files);
            let running = live.running;
            polls = polls.wrapping_add(1);
            if polls.is_multiple_of(LIST_EVERY) {
                self.watched = self.fleet.change_watch_files().await;
            }
            let ours: HashSet<PathBuf> = running
                .iter()
                .map(|(_, _, handle)| handle.path().to_path_buf())
                .collect();
            let mut changes = 0u64;
            for (_, _, handle) in &running {
                let path = handle.path().to_path_buf();
                let Some(now) = cursors.moved(&path) else {
                    continue;
                };
                // The hub counts each change of a file that this process
                // drives, so its cursor moves with no count. A file that
                // a sibling drove at the last poll counts the changes
                // since that poll once.
                let since = cursors
                    .cursor(&path)
                    .filter(|_| !ours_before.contains(&path));
                let read = handle.read(move |reader| count_since(reader, since)).await;
                if let Ok((counted, cursor)) = read {
                    changes = changes.saturating_add(counted);
                    cursors.advance(&path, now, cursor);
                }
            }
            let paths: Vec<PathBuf> = self
                .paths()
                .into_iter()
                .filter(|path| !ours.contains(path))
                .collect();
            let Ok((back, polled)) = tokio::task::spawn_blocking(move || {
                let changes = cursors.poll(&paths);
                (cursors, changes)
            })
            .await
            else {
                return;
            };
            cursors = back;
            ours_before = ours;
            // The poll above read the control file of a sibling up to now,
            // so a takeover after it loses no change of that file.
            self.take_control_over();
            self.signal.note_changes(changes.saturating_add(polled));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::driver::{Driver, Registry, Retention};
    use super::super::handle::Catalog;
    use super::*;

    /// The generations of the hubs that `files` follows, by file.
    fn joined(files: &FeedFiles) -> Vec<(FleetDbKey, u64)> {
        let hubs = files.lock();
        let mut joined: Vec<_> = hubs
            .iter()
            .map(|(key, (generation, _))| (key.clone(), *generation))
            .collect();
        drop(hubs);
        joined.sort_by_key(|(_, generation)| *generation);
        joined
    }

    /// A driver joins each stream before its slot runs. A poll in that
    /// window keeps the hub, so no commit of the open goes unheard.
    #[tokio::test]
    async fn a_reconcile_keeps_the_hub_of_a_starting_driver() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let registry = Registry::empty();
        let path = dir.path().join("t.harvest.db");
        let runtime = Driver::open(&path, &registry).expect("open");
        let retention = Arc::new(Retention::new(&registry.retention));
        let driver = Driver::start(
            runtime,
            Duration::from_millis(20),
            Arc::clone(&retention),
            None,
        );
        let reader = SqliteReader::open(&path).expect("a reader");
        let handle = HarvestSqlite::new(
            driver.sender.clone(),
            reader,
            path,
            Arc::new(Catalog::of(&registry)),
            retention,
            Arc::clone(&driver.hub),
        );
        let key = FleetDbKey::Slot(3);
        let files = FeedFiles::new(Arc::new(WorkflowChangeSignal::default()));
        files.join(&key, 4, &handle);

        let starting = LiveFiles {
            running: Vec::new(),
            starting: vec![(key.clone(), 4)],
            newest: 4,
        };
        files.reconcile(&starting);
        assert_eq!(joined(&files), [(key.clone(), 4)], "the slot starts");

        // The read came before the start took its generation.
        let before = LiveFiles {
            running: Vec::new(),
            starting: Vec::new(),
            newest: 3,
        };
        files.reconcile(&before);
        assert_eq!(
            joined(&files),
            [(key.clone(), 4)],
            "a read before the start"
        );

        let ended = LiveFiles {
            running: Vec::new(),
            starting: Vec::new(),
            newest: 4,
        };
        files.reconcile(&ended);
        assert_eq!(
            joined(&files),
            [] as [(FleetDbKey, u64); 0],
            "the driver ended"
        );

        let running = LiveFiles {
            running: vec![(key.clone(), 5, handle.clone())],
            starting: Vec::new(),
            newest: 5,
        };
        files.reconcile(&running);
        assert_eq!(joined(&files), [(key, 5)], "the driver runs");
        drop(files);
        drop(handle);
        driver.shutdown().await;
    }
}
