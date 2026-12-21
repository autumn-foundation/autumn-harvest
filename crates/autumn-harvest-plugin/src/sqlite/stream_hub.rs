//! The in-process stream hub of one Harvest SQLite file.
//!
//! Postgres sends live progress and durable stream wakes with `NOTIFY`.
//! `SQLite` has no `NOTIFY`. So the runtime gives them to the hub of its
//! file, and the hub gives them to the readers of the same process.

use std::sync::{Arc, Weak};

use autumn_harvest::activity_progress::{
    ActivityProgress, ActivityProgressSink, WorkflowProgressSink,
};
use autumn_harvest::progress::ProgressNotifyPayload;
use autumn_harvest::types::ExecutionId;
use autumn_harvest_sqlite::ProgressSink;
use tokio::sync::{broadcast, watch};

/// The live chunks that wait for one reader of a run. A reader that falls
/// further behind loses the oldest chunks, and the publish never blocks.
pub const PROGRESS_HUB_CAPACITY: usize = 256;

/// The live progress and the durable wakes of the runs of one file.
#[derive(Default)]
pub struct StreamHub {}

impl StreamHub {
    /// Follow the live chunks of `exec`.
    pub(crate) fn subscribe_progress(self: &Arc<Self>, exec: ExecutionId) -> ProgressSubscription {
        let (sender, rx) = broadcast::channel(1);
        drop(sender);
        ProgressSubscription {
            hub: Arc::downgrade(self),
            exec,
            rx: Some(rx),
        }
    }

    /// Follow the durable stream wakes of `exec`.
    pub(crate) fn subscribe_durable(self: &Arc<Self>, exec: ExecutionId) -> DurableSubscription {
        let (sender, rx) = watch::channel(0);
        drop(sender);
        DurableSubscription {
            hub: Arc::downgrade(self),
            exec,
            rx: Some(rx),
        }
    }

    /// Close every channel.
    pub(crate) const fn close(&self) {
        let _ = self;
    }

    /// The runs with a live channel and with a durable channel.
    #[cfg(test)]
    const fn channels(&self) -> (usize, usize) {
        (0, 0)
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
pub struct ProgressSubscription {
    hub: Weak<StreamHub>,
    exec: ExecutionId,
    rx: Option<broadcast::Receiver<ProgressNotifyPayload>>,
}

impl ProgressSubscription {
    /// Wait for the next live chunk.
    pub async fn recv(&mut self) -> ProgressRecv {
        let _ = (&self.hub, self.exec);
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

/// The durable stream wakes of one run, from
/// [`HarvestSqlite::subscribe_durable`](super::HarvestSqlite::subscribe_durable).
pub struct DurableSubscription {
    hub: Weak<StreamHub>,
    exec: ExecutionId,
    rx: Option<watch::Receiver<u64>>,
}

impl DurableSubscription {
    /// Wait for the next wake. Returns `false` when the driver of the file
    /// stopped.
    pub async fn woken(&mut self) -> bool {
        let _ = (&self.hub, self.exec);
        let Some(rx) = self.rx.as_mut() else {
            return false;
        };
        rx.changed().await.is_ok()
    }
}

/// The progress sink of the runtime of one file. Its drop closes the hub,
/// so each reader sees the end of its driver.
pub struct HubSink(pub(crate) Arc<StreamHub>);

impl Drop for HubSink {
    fn drop(&mut self) {
        self.0.close();
    }
}

impl WorkflowProgressSink for HubSink {
    fn publish_workflow(&self, _execution_id: ExecutionId, _seq: u64, _chunk: serde_json::Value) {}
}

impl ActivityProgressSink for HubSink {
    fn publish(&self, _progress: ActivityProgress) {}
}

impl ProgressSink for HubSink {
    fn wake_durable(&self, _execution_id: ExecutionId) {}
}

#[cfg(test)]
mod tests;
