//! The relay of the live chunks of a remote activity body.
//!
//! A serving process runs the body of a remote activity. The stream hub of
//! its run lives on the driver of its file, often in another process. So
//! the body sends each chunk to a [`ProgressRelay`]. Each heartbeat flush
//! of the claim writes the waiting chunks to the `progress` cell of the
//! market row, under the fence of the claim. The driver of the file reads
//! the cell at its next sync and hands each chunk to its own hub once.
//!
//! A write holds the chunks of the last write and the new ones. So a sync
//! that misses one flush still gets each chunk. The window keeps at most
//! [`ACTIVITY_PROGRESS_QUEUE`] chunks, and a full window drops the oldest,
//! as a full Postgres sender drops a chunk.
//!
//! Postgres sends each chunk with `NOTIFY`, which reaches a reader in any
//! process. Here a chunk reaches the readers on the driver of the file, as
//! an inline chunk does.

use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};

use autumn_harvest::activity_progress::{
    ACTIVITY_PROGRESS_QUEUE, ActivityProgress, ActivityProgressSink,
};

/// The chunks of one remote attempt that wait for a market write.
#[derive(Debug, Default)]
pub(super) struct ProgressRelay {
    window: Mutex<Window>,
}

#[derive(Debug, Default)]
struct Window {
    /// The chunks of the last write and the newer chunks, oldest first.
    chunks: VecDeque<ActivityProgress>,
    /// The index of the newest chunk that a write holds. `None` before the
    /// first write.
    sent: Option<u64>,
}

impl ActivityProgressSink for ProgressRelay {
    fn publish(&self, progress: ActivityProgress) {
        let mut window = self.window.lock().unwrap_or_else(PoisonError::into_inner);
        window.chunks.push_back(progress);
        if window.chunks.len() > ACTIVITY_PROGRESS_QUEUE {
            window.chunks.pop_front();
        }
    }
}

impl ProgressRelay {
    /// The chunks of the next write, or `None` when no chunk came since the
    /// last write.
    pub(super) fn pending(&self) -> Option<Vec<ActivityProgress>> {
        let window = self.window.lock().unwrap_or_else(PoisonError::into_inner);
        let newest = window.chunks.back()?.index;
        if window.sent.is_some_and(|sent| newest <= sent) {
            return None;
        }
        Some(window.chunks.iter().cloned().collect())
    }

    /// Note that a write holds `batch`. The chunks that the write before it
    /// held go, so the next write holds this batch and the newer chunks.
    pub(super) fn sent(&self, batch: &[ActivityProgress]) {
        let Some(newest) = batch.last().map(|chunk| chunk.index) else {
            return;
        };
        let mut window = self.window.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(before) = window.sent {
            while window
                .chunks
                .front()
                .is_some_and(|chunk| chunk.index <= before)
            {
                window.chunks.pop_front();
            }
        }
        window.sent = Some(window.sent.map_or(newest, |sent| sent.max(newest)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use autumn_harvest::{ActivityExecId, ExecutionId};

    fn chunk(index: u64) -> ActivityProgress {
        ActivityProgress {
            execution_id: ExecutionId::new(),
            activity_id: ActivityExecId::new(),
            activity_type: "speak".to_owned(),
            attempt: 1,
            index,
            chunk: serde_json::json!(index),
        }
    }

    fn indexes(batch: &[ActivityProgress]) -> Vec<u64> {
        batch.iter().map(|chunk| chunk.index).collect()
    }

    #[test]
    fn a_write_holds_the_last_batch_and_the_new_chunks() {
        let relay = ProgressRelay::default();
        assert!(relay.pending().is_none(), "no chunk yet");
        relay.publish(chunk(0));
        relay.publish(chunk(1));
        let first = relay.pending().unwrap();
        relay.sent(&first);
        assert!(relay.pending().is_none(), "no new chunk");

        relay.publish(chunk(2));
        let second = relay.pending().unwrap();
        assert_eq!(indexes(&second), [0, 1, 2]);
        relay.sent(&second);
        relay.publish(chunk(3));
        assert_eq!(
            indexes(&relay.pending().unwrap()),
            [2, 3],
            "the chunks of the write before the last go"
        );
    }

    #[test]
    fn a_full_window_drops_the_oldest_chunk() {
        let relay = ProgressRelay::default();
        let count = u64::try_from(ACTIVITY_PROGRESS_QUEUE).unwrap() + 1;
        for index in 0..count {
            relay.publish(chunk(index));
        }
        let batch = relay.pending().unwrap();
        assert_eq!(batch.len(), ACTIVITY_PROGRESS_QUEUE);
        assert_eq!(batch[0].index, 1);
    }
}
