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

    /// Hand the relayed chunks of a remote attempt to the progress sink, in
    /// order. Returns the index of the last chunk handed over, or `after`
    /// when none went.
    ///
    /// A serving process sends the chunks of a remote body through the task
    /// market, sealed with [`seal_progress`](crate::remote_wire::seal_progress).
    /// The driver of the file hands them to the sink here. So a stream
    /// reader of the run gets them as it gets an inline chunk. A batch can repeat
    /// the chunks of the batch before it, so each chunk at or below `after`
    /// is skipped. A batch that does not open logs a warning and hands over
    /// nothing. With no sink, nothing goes.
    #[must_use]
    pub fn relay_remote_progress(
        &self,
        sealed: &serde_json::Value,
        after: Option<u64>,
    ) -> Option<u64> {
        let Some(sink) = &self.progress_sink else {
            return after;
        };
        let chunks = match crate::remote_wire::open_progress(&self.payload_codecs, sealed) {
            Ok(chunks) => chunks,
            Err(error) => {
                tracing::warn!(%error, "a relayed progress batch does not open; it drops");
                return after;
            }
        };
        let mut last = after;
        for chunk in chunks {
            if last.is_some_and(|seen| chunk.index <= seen) {
                continue;
            }
            last = Some(chunk.index);
            sink.publish(chunk);
        }
        last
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

impl SqliteRuntime {
    /// Record the run changes of this connection, or stop to record them.
    ///
    /// Each append records the run of its events. A triage change and a
    /// search attribute upsert record the run too. Drain the notes with
    /// [`take_change_notes`](Self::take_change_notes) after each command
    /// and each pass. The default records nothing.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when
    /// `SQLite` refuses a statement.
    pub fn record_change_notes(&mut self, on: bool) -> crate::SqliteResult<()> {
        self.change_notes = if on {
            crate::change_notes::install(&self.conn)?;
            crate::change_notes::Recording::On
        } else {
            crate::change_notes::uninstall(&self.conn)?;
            crate::change_notes::Recording::Off
        };
        Ok(())
    }

    /// Take the run changes that committed since the last call.
    ///
    /// A rolled-back write leaves no note. A run that changed many times
    /// gives one note with the count. Without
    /// [`record_change_notes`](Self::record_change_notes) the list is empty.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
    /// read or the delete fails.
    pub fn take_change_notes(&self) -> crate::SqliteResult<Vec<crate::change_notes::ChangeNote>> {
        if self.change_notes == crate::change_notes::Recording::Off {
            return Ok(Vec::new());
        }
        crate::change_notes::drain(&self.conn)
    }
}
