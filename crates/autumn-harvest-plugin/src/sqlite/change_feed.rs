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
//! a file of a sibling process ───► a poll each 500 ms ──┤
//! a slot of another host ────────► its change mark ─────┘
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
//!   not on this volume. So each host with slot ownership counts the
//!   changes of the files that it drives in its row of
//!   `harvest_fleet_change_marks` on the control database. A poll reads
//!   the rows of the other hosts, and counts the growth of each row. A
//!   mark follows its change by at most one poll.
//! - A triage change or a search attribute upsert appends no event. A
//!   trigger of the file adds one to `harvest_row_marks` at each such
//!   change. So a poll reads that count too, and counts its growth.
//! - A file that moves between this process and a sibling can count one
//!   change twice. A frame is a hint to fetch the list again, so a repeat
//!   costs one fetch.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, SystemTime};

use autumn_harvest_sqlite::SqliteReader;
use autumn_web::fleet_layout::FleetDbKey;

use super::inbox::Inbox;
use super::stream_hub::{ChangeEnd, ChangeSubscription};
use super::{HarvestFleet, HarvestSqlite};
use crate::stream_core::WorkflowChangeSignal;

/// How often a stream polls the files that this process does not drive,
/// and joins the files that opened.
pub const CHANGE_POLL: Duration = Duration::from_millis(500);

/// How many polls pass between two reads of the tenant list. A tenant file
/// that a sibling creates joins the poll within this many polls.
const LIST_EVERY: u32 = 10;

/// How long a host gathers changes before it writes its change mark. It
/// bounds the writes on the control database to a few each second.
const MARK_GAP: Duration = Duration::from_millis(200);

/// The writer of the change mark of this host.
///
/// It follows the hub of each file that this process drives, as a change
/// stream does. It adds the changes that it counts to the row of this host
/// in `harvest_fleet_change_marks`. A change stream on another host reads
/// that row. A fleet with no slot ownership writes no mark: each process
/// then reaches each file on its own volume.
pub struct ChangeMarks;

impl ChangeMarks {
    /// Start the writer of the fleet `fleet`. Returns `None` for a fleet
    /// with no slot ownership. The writer runs until its task is aborted.
    pub(crate) fn spawn(
        fleet: &HarvestFleet,
        inbox: &Arc<Inbox>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let owner = fleet
            .database_fleet()
            .ownership()?
            .owner()
            .as_str()
            .to_owned();
        let fleet = fleet.clone();
        let inbox = Arc::clone(inbox);
        Some(tokio::spawn(async move {
            let signal = Arc::new(WorkflowChangeSignal::default());
            let files = Arc::new(FeedFiles::new(Arc::clone(&signal)));
            let joined = Joined {
                id: fleet.join_changes(&files),
                fleet: fleet.clone(),
            };
            let mut pending = 0u64;
            loop {
                tokio::select! {
                    changes = signal.next_changes() => match changes {
                        Some(changes) => pending = pending.saturating_add(changes),
                        None => break,
                    },
                    () = tokio::time::sleep(CHANGE_POLL) => {}
                }
                files.reconcile(&fleet.running_files());
                if pending == 0 {
                    continue;
                }
                match inbox.mark_changes(&owner, pending).await {
                    Ok(()) => pending = 0,
                    Err(error) => tracing::debug!(%error, "cannot write the change mark"),
                }
                tokio::time::sleep(MARK_GAP).await;
            }
            drop(joined);
        }))
    }
}

/// A join of a fleet's streams. Its drop leaves them.
struct Joined {
    fleet: HarvestFleet,
    id: u64,
}

impl Drop for Joined {
    fn drop(&mut self) {
        self.fleet.leave_changes(self.id);
    }
}

/// What one stream knows of the change marks of the other hosts.
struct Marks {
    inbox: Arc<Inbox>,
    /// The owner id of this host. Its own row is skipped: the hubs and the
    /// poll count each change of this host.
    owner: String,
    /// The change count of each other host at the last read.
    seen: HashMap<String, i64>,
}

impl Marks {
    /// The marks of the fleet `fleet` at the start of a stream, or `None`
    /// for a fleet with no slot ownership or no inbox.
    async fn baseline(fleet: &HarvestFleet) -> Option<Self> {
        let owner = fleet
            .database_fleet()
            .ownership()?
            .owner()
            .as_str()
            .to_owned();
        let inbox = Arc::clone(fleet.inbox()?);
        let seen = inbox.change_marks().await.unwrap_or_default();
        Some(Self { inbox, owner, seen })
    }

    /// The changes of the other hosts since the last read.
    ///
    /// A row that grew counts its growth. A new row, or a row that went
    /// back, counts one change, so the client fetches the list again. A
    /// failed read counts nothing, and the next read counts its changes.
    async fn poll(&mut self) -> u64 {
        let Ok(now) = self.inbox.change_marks().await else {
            return 0;
        };
        let mut changes = 0u64;
        for (owner, seq) in &now {
            if *owner == self.owner {
                continue;
            }
            let counted = match self.seen.get(owner) {
                Some(before) if seq == before => 0,
                Some(before) if seq > before => u64::try_from(seq - before).unwrap_or(1),
                _ => 1,
            };
            changes = changes.saturating_add(counted);
        }
        self.seen = now;
        changes
    }
}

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

/// The read position of a file: the highest event `rowid` that a read
/// counted, and the count of its row changes with no event.
type FileCursor = (i64, i64);

/// The changes of a file after `since`, and its new cursor. With no
/// `since`, it reads the cursor and counts no change. A rewound cursor
/// counts one change, so a stream fetches the list again.
///
/// A row change count that grew counts its growth. A count that went back
/// counts one change.
fn count_since(
    reader: &SqliteReader,
    since: Option<FileCursor>,
) -> autumn_harvest_sqlite::SqliteResult<(u64, FileCursor)> {
    let rows = reader.row_mark()?;
    let Some((cursor, rows_before)) = since else {
        return reader.event_cursor().map(|cursor| (0, (cursor, rows)));
    };
    let read = reader.runs_changed_after(cursor)?;
    let rewound = u64::from(read.rewound);
    let row_changes = match rows.cmp(&rows_before) {
        std::cmp::Ordering::Equal => 0,
        std::cmp::Ordering::Greater => u64::try_from(rows - rows_before).unwrap_or(1),
        std::cmp::Ordering::Less => 1,
    };
    let changes = read
        .runs
        .saturating_add(rewound)
        .saturating_add(row_changes);
    Ok((changes, (read.cursor, rows)))
}

/// What a poll knows of one file.
struct Seen {
    stamp: Stamp,
    /// The position of the last read. `None` when the first read of the
    /// file failed: the next read only sets it.
    cursor: Option<FileCursor>,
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
                .and_then(|reader| count_since(&reader, None))
                .map(|(_, cursor)| cursor)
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
            let entry = self
                .files
                .get(path)
                .map_or(Some((0, 0)), |seen| seen.cursor);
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
    fn cursor(&self, path: &Path) -> Option<FileCursor> {
        self.files.get(path).and_then(|seen| seen.cursor)
    }

    /// Note the read of a file that this process drives at `cursor`.
    fn advance(&mut self, path: &Path, stamp: Stamp, cursor: FileCursor) {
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
    pub(crate) async fn of_fleet(control: Arc<super::ControlCell>, fleet: HarvestFleet) -> Self {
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
            marks: Marks::baseline(&fleet).await,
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
    control: Arc<super::ControlCell>,
    control_hub: Arc<Mutex<Option<ChangeSubscription>>>,
    files: Weak<FeedFiles>,
    fleet: HarvestFleet,
    /// The Harvest file of each fleet database, by key.
    watched: Vec<(FleetDbKey, PathBuf)>,
    /// The change marks of the other hosts, or `None` with no ownership.
    marks: Option<Marks>,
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
        // Only a driver of this process takes the file over. A front
        // handle of a shared control file is not a takeover.
        if hub.is_none()
            && let Some(handle) = self.control.driver()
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
            let marked = match self.marks.as_mut() {
                Some(marks) => marks.poll().await,
                None => 0,
            };
            self.signal
                .note_changes(changes.saturating_add(polled).saturating_add(marked));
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
