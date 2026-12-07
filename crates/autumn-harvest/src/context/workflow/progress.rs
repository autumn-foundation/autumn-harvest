//! Current details and progress publication.

use crate::context::WorkflowContext;
use crate::context::command::WorkflowCommand;
use crate::context::history_policy::{
    DURABLE_STREAM_MAX_CHUNKS, cap_progress_chunk, encode_progress_seq,
};
use crate::error::HarvestResult;

impl WorkflowContext {
    // ── Command drain ─────────────────────────────────────────────────

    /// Set a durable, human-readable status breadcrumb for this execution (issue #473).
    ///
    /// Calls are **last-write-wins**: the worker takes the most recently emitted
    /// value and overwrites `harvest_workflow_executions.current_details`.
    /// Passing an empty string **clears** the breadcrumb (persists `NULL`
    /// rather than an empty string) — issue #593.
    ///
    /// The value is **suppressed during replay** (zero new `harvest_events` rows,
    /// zero replay-determinism impact), mirroring the zero-footprint contract of
    /// Query handlers (#234) and `upsert_search_attrs`.
    ///
    /// The value is capped at [`DEFAULT_CURRENT_DETAILS_CAP_BYTES`] (configurable
    /// via `HarvestBuilder::with_current_details_cap`). Values longer than the cap
    /// are truncated to the cap boundary on a UTF-8 character boundary. The
    /// clear decision uses the **pre-truncation** input (#593). An extreme cap
    /// (e.g. `0`, or smaller than the first UTF-8 character) can truncate a
    /// non-empty status to an empty string. That status is dropped as a
    /// no-op, not misread as an explicit clear. It never erases a previously
    /// stored breadcrumb.
    ///
    /// Operators can read the latest value from `GET /workflows/{id}` and
    /// `GET /workflows` without fan-out queries or a live worker.
    pub fn set_current_details(&self, details: impl Into<String>) {
        if self.is_replaying() {
            return;
        }
        let raw = details.into();
        let explicit_clear = raw.is_empty();
        let capped = if raw.len() > self.current_details_cap {
            // floor_char_boundary is not yet stable (tracking #93743); scan back
            // manually to the nearest valid UTF-8 character boundary.
            let mut boundary = self.current_details_cap;
            while !raw.is_char_boundary(boundary) {
                boundary -= 1;
            }
            raw[..boundary].to_string()
        } else {
            raw
        };
        self.push_command(WorkflowCommand::SetCurrentDetails {
            value: capped,
            explicit_clear,
        });
    }

    /// Publish an ordered, **ephemeral** progress chunk to any live SSE
    /// subscriber (issue #791).
    ///
    /// This is a live-output side channel for long-running or streaming
    /// workflows, such as AI agents and large imports. It pushes ordered chunks.
    /// The worker delivers them over Postgres `LISTEN`/`NOTIFY` to a connected
    /// `GET /workflows/{id}/stream` subscriber.
    ///
    /// # Semantics
    ///
    /// - **Best-effort**: a chunk is dropped when no subscriber is connected.
    ///   There is no durable buffer, no delivery guarantee, and no back-pressure
    ///   on the workflow.
    /// - **Replay-neutral**: this is a **no-op during replay** and appends
    ///   **nothing** to `harvest_events`. There is no new `WorkflowEvent`
    ///   variant and no migration. A workflow that publishes progress produces
    ///   byte-for-byte the same event history as one that does not.
    /// - **Content MAY be non-deterministic**: precisely because chunks are
    ///   never recorded or replayed, the payload can reflect live wall-clock
    ///   state, partial output, token streams, etc. (This is the one place a
    ///   workflow may emit non-deterministic data safely.)
    /// - **Ordered `seq`**: each published chunk carries a monotonic, epoch-
    ///   prefixed sequence number. `seq` is a **logical-position identity**, not
    ///   a per-chunk counter. It strictly increases as the workflow advances.
    ///   A re-driven position (spurious wake / rolled-back retry)
    ///   deterministically re-emits the **same** `seq`. So a subscriber should
    ///   **dedupe by `seq` (keep-first)** for at-most-once-per-position display.
    ///   Forward `seq` **jumps** show gaps after a
    ///   reconnect. A re-emitted chunk MAY carry different content for a
    ///   non-deterministic chunk — the first-delivered is canonical. `seq` is
    ///   per `exec_id`; a continue-as-new successor is a new `exec_id` on a new
    ///   stream whose `seq` restarts.
    /// - **Size-capped**: a chunk whose serialized JSON exceeds
    ///   [`PROGRESS_CHUNK_MAX_BYTES`] (Postgres `NOTIFY` payload headroom) is
    ///   **replaced** with a truncation marker
    ///   (`{"_harvest_progress_truncated": true, "bytes": <original_len>}`).
    ///   It is not dropped, so the ordered slot and the "content cut" signal
    ///   survive.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `chunk` cannot be serialized
    /// to JSON. This is the only fallible part of the call; on replay it always
    /// returns `Ok(())` without touching `chunk`. Serialization failure is
    /// effectively unreachable for a well-formed chunk, so fire-and-forget usage
    /// (`let _ = ctx.publish_progress(..);`) is fine.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher mutex is poisoned (mirroring
    /// [`is_replaying`](Self::is_replaying)).
    pub fn publish_progress(&self, chunk: impl serde::Serialize) -> HarvestResult<()> {
        // Single matcher lock: read the replay flag AND the epoch together. Lock
        // the matcher directly, NOT via `match_history`/`is_replaying()`. Then
        // this read never triggers the `pump_signal_handlers` post-hook, like
        // `info()`.
        //
        // - Replay-neutrality gate: a progress chunk is never recorded or
        //   replayed. So on replay, push no command and consume no seq slot,
        //   like `set_current_details` (#593) and query handlers (#234).
        //   Return BEFORE any serialization or command push.
        // - Epoch = the loaded-history length at this cycle's start. It is a
        //   pure function of the recorded history, because the matcher's events
        //   vec is immutable within a cycle. So it is constant across every
        //   `publish_progress` call in the cycle.
        // - Monotonicity across cycles: a chunk fires LIVE in a later cycle
        //   only at a live position PAST the previous frontier. That requires
        //   the loaded history (epoch) to grow. A same-position re-drive
        //   (spurious wake / rolled-back retry) re-emits the SAME seq.
        let epoch = {
            // Issue #952: the sealed-run clause matters here too — see
            // `replay_suppresses_side_effects`. Locked separately from that
            // predicate (rather than via `match_history`) so this read still
            // triggers no `pump_signal_handlers` post-hook.
            if self.replay_suppresses_side_effects() {
                return Ok(());
            }
            let matcher = self.matcher.lock().expect("matcher lock poisoned");
            matcher.event_count()
        };
        let value = cap_progress_chunk(&chunk)?;
        let local_index = self
            .progress_local_index
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let seq = encode_progress_seq(epoch, local_index);
        self.push_command(WorkflowCommand::PublishProgress { seq, chunk: value });
        Ok(())
    }

    /// Publish a durable, resumable output chunk (issue #1974).
    ///
    /// This is the opt-in durable mode of [`publish_progress`](Self::publish_progress).
    /// The worker stores the chunk in `harvest_stream_chunks` in the same
    /// transaction as the decision cycle. A reader of
    /// `GET /workflows/{id}/stream/durable` gets every stored chunk in order.
    /// It can disconnect and resume after its last offset.
    ///
    /// - **Offset**: the 0-based ordinal of this call in the workflow body.
    ///   The SSE `id:` carries it. A re-drive gives a chunk the same offset,
    ///   and the store keeps the first copy.
    ///   The store never fills an offset below the highest stored offset. A
    ///   chunk after a failed call can therefore be lost to a reader.
    /// - **Determinism**: the content can change between runs. The number and
    ///   order of calls must be deterministic, as for any workflow code.
    /// - **Replay-neutral**: during replay the call claims its offset and
    ///   pushes no command. No event goes to `harvest_events`.
    /// - **Bounded**: [`DURABLE_STREAM_MAX_CHUNKS`] chunks per execution, then
    ///   one terminal marker. A chunk above [`PROGRESS_CHUNK_MAX_BYTES`]
    ///   becomes a truncation marker, as in the best-effort mode.
    /// - **Postgres only**: the SQLite runtime ignores the chunk.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `chunk` cannot be
    /// serialized. On replay it returns `Ok(())` without touching `chunk`.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher mutex is poisoned.
    pub fn publish_durable_progress(&self, chunk: impl serde::Serialize) -> HarvestResult<()> {
        // Claim the offset first, also on replay. Otherwise each later chunk
        // moves down one offset and collides with a stored row.
        let offset = self
            .durable_progress_ordinal
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.durable_replay_suppresses() {
            return Ok(());
        }
        // Bound the queue at cap + 1. The extra command lets the store see
        // the overflow and write its marker. Check first, so a call over the
        // bound does no serialization. Take the slot only after serialization
        // succeeds, because a failed call queues nothing.
        let queued = &self.durable_progress_queued;
        if queued.load(std::sync::atomic::Ordering::Relaxed) > u64::from(DURABLE_STREAM_MAX_CHUNKS)
        {
            return Ok(());
        }
        let value = cap_progress_chunk(&chunk)?;
        queued.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.push_command(WorkflowCommand::PublishDurableProgress {
            offset,
            chunk: value,
        });
        Ok(())
    }
}
