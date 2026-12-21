//! Live progress: the sink that takes the ephemeral chunks of the runtime.

use std::sync::Arc;

use autumn_harvest::activity_progress::{ActivityProgressSink, WorkflowProgressSink};
use autumn_harvest::progress::{PROGRESS_MAX_CHUNKS_PER_CYCLE, collect_progress_chunks};
use autumn_harvest::{ExecutionId, WorkflowCommand};

use super::SqliteRuntime;

/// Where the live progress of a [`SqliteRuntime`] goes.
///
/// `SQLite` has no `NOTIFY`. So the runtime gives each workflow chunk of a
/// committed cycle to [`WorkflowProgressSink::publish_workflow`]. An activity
/// attempt gives each chunk to [`ActivityProgressSink::publish`] while it
/// runs. A committed cycle that offered durable chunks calls
/// [`Self::wake_durable`] once.
///
/// A sink must not block. It drops what it cannot send.
pub trait ProgressSink: WorkflowProgressSink + ActivityProgressSink {
    /// Wake the readers of the durable stream of `execution_id`.
    ///
    /// A reader treats the wake as a hint and reads the table again.
    fn wake_durable(&self, execution_id: ExecutionId);
}

impl SqliteRuntime {
    /// Send the live progress of this runtime to `sink`. `None` drops it,
    /// which is the default.
    ///
    /// Call it before the first drive. A parked workflow does not hold the
    /// sink, so a later call applies from the next cycle.
    pub fn set_progress_sink(&mut self, sink: Option<Arc<dyn ProgressSink>>) {
        self.progress_sink = sink;
    }

    /// The sink of the activity attempts of this runtime.
    pub(super) fn activity_progress_sink(&self) -> Option<Arc<dyn ActivityProgressSink>> {
        self.progress_sink
            .clone()
            .map(|sink| sink as Arc<dyn ActivityProgressSink>)
    }

    /// Send the progress of one committed cycle of `exec`.
    ///
    /// Call it after the commit only. Postgres sends its `NOTIFY` in the
    /// cycle transaction, so a rolled-back cycle sends nothing there. This
    /// order gives the same result.
    ///
    /// The live chunks go first, within the cycle cap of the Postgres
    /// worker. The durable wake goes last, once, when the cycle offered a
    /// durable chunk. The Postgres post-commit sender also wakes after the
    /// write.
    pub(super) fn deliver_progress<'c>(
        &self,
        exec: ExecutionId,
        commands: impl IntoIterator<Item = &'c WorkflowCommand>,
    ) {
        let Some(sink) = &self.progress_sink else {
            return;
        };
        let mut durable = false;
        let chunks = collect_progress_chunks(commands.into_iter().inspect(|cmd| {
            durable |= matches!(cmd, WorkflowCommand::PublishDurableProgress { .. });
        }));
        for (seq, chunk) in chunks.send {
            sink.publish_workflow(exec, seq, chunk.clone());
        }
        if chunks.dropped > 0 {
            tracing::warn!(
                workflow_exec_id = %exec,
                dropped = chunks.dropped,
                cap = PROGRESS_MAX_CHUNKS_PER_CYCLE,
                "progress chunks exceeded per-cycle ceiling; excess dropped (best-effort)"
            );
        }
        if durable {
            sink.wake_durable(exec);
        }
    }
}
