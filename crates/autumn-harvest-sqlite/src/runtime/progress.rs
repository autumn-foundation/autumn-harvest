//! Live progress: the sink that takes the ephemeral chunks of the runtime.

use std::sync::Arc;

use autumn_harvest::ExecutionId;
use autumn_harvest::activity_progress::{ActivityProgressSink, WorkflowProgressSink};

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
}
