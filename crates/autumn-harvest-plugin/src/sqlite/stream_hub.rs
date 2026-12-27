//! The in-process stream hub of one Harvest SQLite file.
//!
//! Postgres sends live progress and durable stream wakes with `NOTIFY`.
//! `SQLite` has no `NOTIFY`. So the runtime gives them to the hub of its
//! file, and the hub gives them to the readers of the same process.
//!
//! Postgres also sends a `NOTIFY` for each appended event. The driver
//! drains the change notes of its runtime after each write, and gives them
//! to [`StreamHub::changed`]. A reader of the execution event stream wakes
//! on them.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use autumn_harvest::activity_progress::{
    ActivityProgress, ActivityProgressSink, WorkflowProgressSink,
};
use autumn_harvest::progress::ProgressNotifyPayload;
use autumn_harvest::types::ExecutionId;
use autumn_harvest_sqlite::ProgressSink;
use autumn_harvest_sqlite::change_notes::ChangeNote;
use tokio::sync::{broadcast, watch};

use crate::stream_core::WorkflowChangeSignal;

/// The live chunks that wait for one reader of a run. A reader that falls
/// further behind loses the oldest chunks, and the publish never blocks.
pub const PROGRESS_HUB_CAPACITY: usize = 256;

/// The live progress and the durable wakes of the runs of one file.
///
/// A channel of a run exists while a reader follows the run. The last
/// reader that goes removes it. A publish with no reader drops, as a
/// `NOTIFY` with no listener does.
///
/// The hub sees the writes of its own process only. A run that another
/// process drives sends nothing here.
#[derive(Default)]
pub struct StreamHub {
    state: Mutex<HubState>,
}

#[derive(Default)]
struct HubState {
    /// The end of the driver closed the hub. A new reader gets a closed
    /// channel.
    closed: bool,
    progress: HashMap<ExecutionId, ProgressChannel>,
    /// The wake count of each run. A reader waits for a change, so the
    /// wakes before a wait merge into one.
    durable: HashMap<ExecutionId, watch::Sender<u64>>,
    /// The event wake count of each run, merged as the durable wakes are.
    events: HashMap<ExecutionId, watch::Sender<u64>>,
    /// Each change stream reader, by its subscription id.
    changes: HashMap<u64, ChangeReader>,
    /// The id of the next change stream reader.
    next_change: u64,
}

/// What the end of the hub does to a change stream reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeEnd {
    /// The end closes the signal, so the stream ends. A stream of one file
    /// ends with its file, as a stream ends with a closed `LISTEN`.
    Stream,
    /// The end only detaches the reader. A fleet file closes when it is
    /// idle, and the stream follows the other files of the fleet.
    Detach,
}

/// One change stream reader of a hub.
struct ChangeReader {
    signal: Arc<WorkflowChangeSignal>,
    end: ChangeEnd,
}

impl HubState {
    /// Close the signal of each change stream reader that ends with the
    /// hub, and forget every reader.
    fn close_changes(&mut self) {
        for (_, reader) in self.changes.drain() {
            if reader.end == ChangeEnd::Stream {
                reader.signal.close();
            }
        }
    }
}

/// The wakes that a [`DurableSubscription`] follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WakeLane {
    /// The durable stream wakes.
    Durable,
    /// The appended events and the row changes of the run.
    Events,
}

impl HubState {
    /// Wake the readers of `exec` on `lane`. A channel with no reader goes.
    fn wake(&mut self, exec: ExecutionId, lane: WakeLane) {
        let map = self.lane(lane);
        let Some(sender) = map.get(&exec) else {
            return;
        };
        if sender.receiver_count() == 0 {
            map.remove(&exec);
        } else {
            sender.send_modify(|count| *count = count.wrapping_add(1));
        }
    }

    const fn lane(&mut self, lane: WakeLane) -> &mut HashMap<ExecutionId, watch::Sender<u64>> {
        match lane {
            WakeLane::Durable => &mut self.durable,
            WakeLane::Events => &mut self.events,
        }
    }
}

/// The live channel of one run.
struct ProgressChannel {
    sender: broadcast::Sender<ProgressNotifyPayload>,
    /// The highest workflow `seq` that the channel sent.
    ///
    /// A drive of a parked run runs its body again to the same wait. The
    /// body then sends its last chunks again with the same `seq`. A reader
    /// keeps the first chunk of a `seq`, so the channel drops the repeat.
    last_workflow_seq: Option<u64>,
}

impl ProgressChannel {
    fn new() -> Self {
        Self {
            sender: broadcast::channel(PROGRESS_HUB_CAPACITY).0,
            last_workflow_seq: None,
        }
    }
}

impl StreamHub {
    fn lock(&self) -> MutexGuard<'_, HubState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Follow the live chunks of `exec`.
    pub(crate) fn subscribe_progress(self: &Arc<Self>, exec: ExecutionId) -> ProgressSubscription {
        let mut state = self.lock();
        let rx = if state.closed {
            broadcast::channel(1).1
        } else {
            state
                .progress
                .entry(exec)
                .or_insert_with(ProgressChannel::new)
                .sender
                .subscribe()
        };
        ProgressSubscription {
            hub: Arc::downgrade(self),
            exec,
            rx: Some(rx),
        }
    }

    /// Follow the durable stream wakes of `exec`.
    pub(crate) fn subscribe_durable(self: &Arc<Self>, exec: ExecutionId) -> DurableSubscription {
        self.subscribe_lane(exec, WakeLane::Durable)
    }

    /// Follow the event wakes of `exec`: its appended events and the
    /// changes of its row.
    pub(crate) fn subscribe_events(self: &Arc<Self>, exec: ExecutionId) -> EventSubscription {
        self.subscribe_lane(exec, WakeLane::Events)
    }

    fn subscribe_lane(self: &Arc<Self>, exec: ExecutionId, lane: WakeLane) -> DurableSubscription {
        let mut state = self.lock();
        let rx = if state.closed {
            watch::channel(0).1
        } else {
            state
                .lane(lane)
                .entry(exec)
                .or_insert_with(|| watch::channel(0).0)
                .subscribe()
        };
        DurableSubscription {
            hub: Arc::downgrade(self),
            exec,
            lane,
            rx: Some(rx),
        }
    }

    /// Follow the changes of every run of the file.
    ///
    /// A closed hub gives a closed signal, so the stream ends at once.
    pub(crate) fn subscribe_changes(self: &Arc<Self>) -> ChangeSubscription {
        self.subscribe_changes_into(Arc::new(WorkflowChangeSignal::default()), ChangeEnd::Stream)
    }

    /// Note the changes of every run of the file on `signal`, which the
    /// readers of other files can share.
    ///
    /// The end of the hub closes `signal` for [`ChangeEnd::Stream`]. For
    /// [`ChangeEnd::Detach`] it only stops the notes. A closed hub then
    /// takes no reader.
    pub(crate) fn subscribe_changes_into(
        self: &Arc<Self>,
        signal: Arc<WorkflowChangeSignal>,
        end: ChangeEnd,
    ) -> ChangeSubscription {
        let mut state = self.lock();
        let id = state.next_change;
        state.next_change = id.wrapping_add(1);
        if !state.closed {
            let reader = ChangeReader {
                signal: Arc::clone(&signal),
                end,
            };
            state.changes.insert(id, reader);
        } else if end == ChangeEnd::Stream {
            signal.close();
        }
        drop(state);
        ChangeSubscription {
            hub: Arc::downgrade(self),
            id,
            signal,
        }
    }

    /// Wake the event readers of each run in `notes`, and count the
    /// changes for each change stream reader.
    ///
    /// Postgres sends one `NOTIFY` on the events channel for an append and
    /// for a row change. So each note kind wakes the same readers.
    ///
    /// Postgres merges the notes of one transaction into one `NOTIFY` for
    /// each run. The driver drains the notes after each write. So a drain
    /// counts one notification for each run that it names.
    pub(crate) fn changed(&self, notes: &[ChangeNote]) {
        let mut state = self.lock();
        for note in notes {
            state.wake(note.exec, WakeLane::Events);
        }
        if !state.changes.is_empty() {
            let runs = notes.iter().map(|note| note.exec).collect::<HashSet<_>>();
            let runs = u64::try_from(runs.len()).unwrap_or(u64::MAX);
            for reader in state.changes.values() {
                reader.signal.note_changes(runs);
            }
        }
        drop(state);
    }

    /// Send `payload` to the readers of `exec`. It never blocks.
    ///
    /// A workflow chunk at or below the last sent `seq` drops. An activity
    /// chunk always goes, because a retry counts its index from 0 again.
    fn publish(&self, exec: ExecutionId, payload: ProgressNotifyPayload) {
        let mut state = self.lock();
        let Some(channel) = state.progress.get_mut(&exec) else {
            return;
        };
        if !payload.activity {
            if channel
                .last_workflow_seq
                .is_some_and(|last| payload.seq <= last)
            {
                return;
            }
            channel.last_workflow_seq = Some(payload.seq);
        }
        if channel.sender.send(payload).is_err() {
            // No reader is left.
            state.progress.remove(&exec);
        }
    }

    /// Wake the durable readers of `exec`.
    fn wake(&self, exec: ExecutionId) {
        self.wake_lane(exec, WakeLane::Durable);
    }

    fn wake_lane(&self, exec: ExecutionId, lane: WakeLane) {
        let mut state = self.lock();
        state.wake(exec, lane);
        drop(state);
    }

    /// Close every channel. Each reader sees the end, and a later reader
    /// gets a closed channel.
    pub(crate) fn close(&self) {
        let mut state = self.lock();
        state.closed = true;
        state.progress.clear();
        state.durable.clear();
        state.events.clear();
        state.close_changes();
    }

    /// Forget the change stream reader `id`.
    fn forget_changes(&self, id: u64) {
        let mut state = self.lock();
        state.changes.remove(&id);
        drop(state);
    }

    /// Remove the live channel of `exec` when no reader follows it.
    fn forget_progress(&self, exec: ExecutionId) {
        let mut state = self.lock();
        if state
            .progress
            .get(&exec)
            .is_some_and(|channel| channel.sender.receiver_count() == 0)
        {
            state.progress.remove(&exec);
        }
    }

    /// Remove the wake channel of `exec` when no reader follows it.
    fn forget_lane(&self, exec: ExecutionId, lane: WakeLane) {
        let mut state = self.lock();
        let map = state.lane(lane);
        if map
            .get(&exec)
            .is_some_and(|sender| sender.receiver_count() == 0)
        {
            map.remove(&exec);
        }
        drop(state);
    }

    /// The runs with a live channel and with a durable channel.
    #[cfg(test)]
    fn channels(&self) -> (usize, usize) {
        let state = self.lock();
        (state.progress.len(), state.durable.len())
    }

    /// The runs with an event wake channel.
    #[cfg(test)]
    fn event_channels(&self) -> usize {
        self.lock().events.len()
    }

    /// The change stream readers.
    #[cfg(test)]
    fn change_channels(&self) -> usize {
        self.lock().changes.len()
    }
}

/// What one wait on a [`ProgressSubscription`] got.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProgressRecv {
    /// A live chunk: a workflow chunk, or an activity chunk when its
    /// `activity` flag is set.
    Chunk(ProgressNotifyPayload),
    /// The reader fell behind, and this many of the oldest chunks dropped.
    Lagged(u64),
    /// The driver of the file stopped. No chunk comes again.
    Closed,
}

/// The live chunks of one run, from
/// [`HarvestSqlite::subscribe_progress`](super::HarvestSqlite::subscribe_progress).
///
/// The hub keeps the channel of the run while a subscription lives. The
/// subscription does not keep the hub. A dropped hub closes it.
pub struct ProgressSubscription {
    hub: Weak<StreamHub>,
    exec: ExecutionId,
    rx: Option<broadcast::Receiver<ProgressNotifyPayload>>,
}

impl ProgressSubscription {
    /// Wait for the next live chunk.
    pub async fn recv(&mut self) -> ProgressRecv {
        let Some(rx) = self.rx.as_mut() else {
            return ProgressRecv::Closed;
        };
        match rx.recv().await {
            Ok(payload) => ProgressRecv::Chunk(payload),
            Err(broadcast::error::RecvError::Lagged(missed)) => ProgressRecv::Lagged(missed),
            Err(broadcast::error::RecvError::Closed) => ProgressRecv::Closed,
        }
    }
}

impl Drop for ProgressSubscription {
    fn drop(&mut self) {
        // The receiver goes first, so the count below no longer holds it.
        drop(self.rx.take());
        if let Some(hub) = self.hub.upgrade() {
            hub.forget_progress(self.exec);
        }
    }
}

/// The durable stream wakes of one run, from
/// [`HarvestSqlite::subscribe_durable`](super::HarvestSqlite::subscribe_durable),
/// or its event wakes, from
/// [`HarvestSqlite::subscribe_events`](super::HarvestSqlite::subscribe_events).
///
/// The hub keeps the channel of the run while a subscription lives. The
/// subscription does not keep the hub. A dropped hub closes it.
pub struct DurableSubscription {
    hub: Weak<StreamHub>,
    exec: ExecutionId,
    lane: WakeLane,
    rx: Option<watch::Receiver<u64>>,
}

impl DurableSubscription {
    /// Wait for the next wake. Returns `false` when the driver of the file
    /// stopped.
    ///
    /// The wakes that came since the last wait count as one.
    pub async fn woken(&mut self) -> bool {
        let Some(rx) = self.rx.as_mut() else {
            return false;
        };
        rx.changed().await.is_ok()
    }
}

impl Drop for DurableSubscription {
    fn drop(&mut self) {
        // The receiver goes first, so the count below no longer holds it.
        drop(self.rx.take());
        if let Some(hub) = self.hub.upgrade() {
            hub.forget_lane(self.exec, self.lane);
        }
    }
}

/// The event wakes of one run. It waits as a [`DurableSubscription`] does.
pub type EventSubscription = DurableSubscription;

/// The changes of every run of one file, for one change stream.
///
/// The hub notes each change on the signal while the subscription lives.
/// The subscription does not keep the hub. A dropped hub closes the signal.
pub struct ChangeSubscription {
    hub: Weak<StreamHub>,
    id: u64,
    signal: Arc<WorkflowChangeSignal>,
}

impl ChangeSubscription {
    /// The signal that the producer of the change stream reads.
    pub(crate) fn signal(&self) -> Arc<WorkflowChangeSignal> {
        Arc::clone(&self.signal)
    }

    /// Whether the hub still notes changes for this subscription. A
    /// dropped or a closed hub notes none.
    pub(crate) fn is_live(&self) -> bool {
        self.hub.upgrade().is_some_and(|hub| {
            let state = hub.lock();
            !state.closed && state.changes.contains_key(&self.id)
        })
    }
}

impl Drop for ChangeSubscription {
    fn drop(&mut self) {
        if let Some(hub) = self.hub.upgrade() {
            hub.forget_changes(self.id);
        }
    }
}

impl Drop for StreamHub {
    /// A dropped hub closes each change stream reader, as a dropped hub
    /// closes the channels of the other readers.
    fn drop(&mut self) {
        self.state
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .close_changes();
    }
}

/// The progress sink of the runtime of one file.
///
/// The runtime holds the only one. Its drop closes the hub, so each reader
/// sees the end of its driver, as a reader on Postgres sees a dropped
/// `LISTEN` connection.
pub struct HubSink(pub(crate) Arc<StreamHub>);

impl Drop for HubSink {
    fn drop(&mut self) {
        self.0.close();
    }
}

impl WorkflowProgressSink for HubSink {
    fn publish_workflow(&self, execution_id: ExecutionId, seq: u64, chunk: serde_json::Value) {
        self.0.publish(
            execution_id,
            ProgressNotifyPayload {
                seq,
                chunk,
                activity: false,
            },
        );
    }
}

impl ActivityProgressSink for HubSink {
    /// The chunk goes on the channel of its run with the envelope and the
    /// flag of the Postgres progress channel.
    fn publish(&self, progress: ActivityProgress) {
        self.0.publish(
            progress.execution_id,
            ProgressNotifyPayload {
                seq: progress.index,
                chunk: progress.wire_chunk(),
                activity: true,
            },
        );
    }
}

impl ProgressSink for HubSink {
    fn wake_durable(&self, execution_id: ExecutionId) {
        self.0.wake(execution_id);
    }
}

#[cfg(test)]
mod tests;
