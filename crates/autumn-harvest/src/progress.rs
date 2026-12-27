//! Progress chunks and durable stream rules that both backends share.
//!
//! A backend stores, claims and reads. The rules live here, so the Postgres
//! store and the SQLite store cannot drift apart. Nothing in this module
//! sends SQL.

use serde_json::Value;

use crate::context::WorkflowCommand;

/// Payload of one live progress chunk on the progress channel of a run
/// (issue #791).
///
/// On Postgres this is the wire envelope of the `NOTIFY` payload. The whole
/// envelope must fit within the 8000-byte `NOTIFY` limit. The context caps
/// the `chunk` (see
/// [`PROGRESS_CHUNK_MAX_BYTES`](crate::context::PROGRESS_CHUNK_MAX_BYTES)) to
/// leave headroom for the envelope.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ProgressNotifyPayload {
    /// Monotonic, epoch-prefixed sequence number (strictly increasing over the
    /// execution's lifetime, so a reconnecting subscriber can detect gaps).
    pub seq: u64,
    /// The published chunk (JSON; possibly a truncation marker if the original
    /// exceeded the size cap).
    pub chunk: Value,
    /// True for a chunk from an activity (issue #2268). Its `seq` is the index
    /// of the chunk in its attempt, not the workflow `seq` above. The stream
    /// route sends it as an `activity` frame with no `id:`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub activity: bool,
}

/// Per-decision-cycle ceiling on the `ctx.publish_progress` chunks that the
/// worker forwards (issue #791).
///
/// On Postgres each chunk is one serial `SELECT pg_notify(...)` in the persist
/// transaction. This bounds the round-trips of a pathological publish loop,
/// and its burst into the shared Postgres async NOTIFY queue. Excess chunks
/// in a single cycle are dropped best-effort (progress is disposable).
pub const PROGRESS_MAX_CHUNKS_PER_CYCLE: usize = 10_000;

/// The live progress chunks of one decision cycle, within the cycle cap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CycleProgressChunks<'a> {
    /// The `(seq, chunk)` pairs to send, in emission order.
    pub send: Vec<(u64, &'a Value)>,
    /// The chunks over [`PROGRESS_MAX_CHUNKS_PER_CYCLE`] that drop.
    pub dropped: usize,
}

/// Collect the live progress chunks of one cycle, in emission order.
///
/// The first [`PROGRESS_MAX_CHUNKS_PER_CYCLE`] chunks are sent. The caller
/// logs the dropped count once, not once per chunk. A backend can pass a
/// slice of commands or a filtered iterator over one.
#[must_use]
pub fn collect_progress_chunks<'a>(
    commands: impl IntoIterator<Item = &'a WorkflowCommand>,
) -> CycleProgressChunks<'a> {
    let mut send = Vec::new();
    let mut dropped = 0usize;
    for cmd in commands {
        if let WorkflowCommand::PublishProgress { seq, chunk } = cmd {
            if send.len() >= PROGRESS_MAX_CHUNKS_PER_CYCLE {
                dropped += 1;
            } else {
                send.push((*seq, chunk));
            }
        }
    }
    CycleProgressChunks { send, dropped }
}

/// Offset of the terminal marker that a capped durable stream stores.
///
/// The marker sorts after every real chunk, so a reader sees it last. A
/// reader that resumes after it gets nothing more, which is correct.
pub const DURABLE_STREAM_TRUNCATION_OFFSET: i64 = i64::MAX;

/// One durable stream chunk to store, from the drained command list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableStreamChunk {
    /// The call ordinal. It orders the chunks and is the dedup key.
    pub offset: i64,
    /// The chunk, already size-capped by the context.
    pub chunk: Value,
}

/// Collect this cycle's durable stream chunks, in emission order (issue #1974).
///
/// Pure. The offset is a `u64` call ordinal and the column is an `i64`. The
/// cast clamps below [`DURABLE_STREAM_TRUNCATION_OFFSET`], so a real chunk can
/// never take the marker slot.
#[must_use]
pub fn collect_durable_stream_chunks(commands: &[WorkflowCommand]) -> Vec<DurableStreamChunk> {
    commands
        .iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::PublishDurableProgress { offset, chunk } => Some(DurableStreamChunk {
                offset: i64::try_from(*offset)
                    .unwrap_or(i64::MAX)
                    .min(DURABLE_STREAM_TRUNCATION_OFFSET - 1),
                chunk: chunk.clone(),
            }),
            _ => None,
        })
        .collect()
}

/// The chunk that a capped durable stream stores at
/// [`DURABLE_STREAM_TRUNCATION_OFFSET`].
#[must_use]
pub fn durable_stream_truncation_marker(max_chunks: u32) -> Value {
    serde_json::json!({
        "_harvest_stream_truncated": true,
        "max_chunks": max_chunks,
    })
}

/// What a store holds for the durable stream of one run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoredStreamChunks {
    /// The lowest stored real offset. The marker is not a real offset.
    pub lowest: Option<i64>,
    /// The highest stored real offset.
    pub highest: Option<i64>,
    /// True when the store holds the truncation marker.
    pub truncated: bool,
}

/// The rows that one append writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamAppendPlan<'a> {
    /// The chunks to insert, in offset order, with no repeated offset.
    pub insert: Vec<&'a DurableStreamChunk>,
    /// The truncation marker to insert at [`DURABLE_STREAM_TRUNCATION_OFFSET`].
    pub marker: Option<Value>,
}

/// The first step of an append plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamAppend<'a> {
    /// The stored bounds decide the plan.
    Ready(StreamAppendPlan<'a>),
    /// The bounds cannot decide. Read the count of stored real rows, then
    /// call [`plan_stream_append_counted`].
    NeedsCount,
}

/// Plan an append of durable stream chunks from the stored bounds alone
/// (issues #1974 and #2083).
///
/// **Keep-first dedup.** A re-driven cycle offers the same offsets again.
/// The plan never offers a stored offset, so a reader never sees a chunk
/// change or repeat. The store backs this up with a conflict-free insert.
///
/// **Monotonic.** The plan admits only offsets above the highest stored real
/// offset. A reader can hold a cursor above a hole that a failed call left.
/// A later chunk in that hole is below the cursor, so no reader would get it.
/// The plan drops it.
///
/// **Cap.** Once the run holds `max_chunks` real chunks, the plan drops newer
/// chunks and adds one marker. The marker latches: a later batch adds
/// nothing, also when a later worker has a larger cap. No stored chunk then
/// follows a dropped one.
///
/// The count read touches every stored chunk of a run. So the plan asks for
/// it only when the span of the stored offsets cannot decide the cap. See
/// [`plan_stream_append_counted`].
#[must_use]
pub fn plan_stream_append<'a>(
    stored: &StoredStreamChunks,
    chunks: &'a [DurableStreamChunk],
    max_chunks: u32,
) -> StreamAppend<'a> {
    plan(stored, None, chunks, max_chunks).map_or(StreamAppend::NeedsCount, StreamAppend::Ready)
}

/// Plan an append with `count`, the number of stored real rows.
///
/// [`plan_stream_append`] gives the same plan whenever it needs no count.
#[must_use]
pub fn plan_stream_append_counted<'a>(
    stored: &StoredStreamChunks,
    count: u64,
    chunks: &'a [DurableStreamChunk],
    max_chunks: u32,
) -> StreamAppendPlan<'a> {
    plan(stored, Some(count), chunks, max_chunks).unwrap_or_else(|| StreamAppendPlan {
        insert: Vec::new(),
        marker: None,
    })
}

/// The append plan. `None` when the count is absent and the span cannot
/// decide the cap.
fn plan<'a>(
    stored: &StoredStreamChunks,
    count: Option<u64>,
    chunks: &'a [DurableStreamChunk],
    max_chunks: u32,
) -> Option<StreamAppendPlan<'a>> {
    if stored.truncated {
        return Some(StreamAppendPlan {
            insert: Vec::new(),
            marker: None,
        });
    }
    // Admit by the real row count, so the cap holds for any stored offsets.
    // Only offsets above the highest stored real offset are new. This also
    // drops a re-driven offset, which is already stored. Only new offsets use
    // the budget.
    let mut new_chunks: Vec<&DurableStreamChunk> = chunks
        .iter()
        .filter(|c| stored.highest.is_none_or(|h| c.offset > h))
        .collect();
    new_chunks.sort_by_key(|c| c.offset);
    new_chunks.dedup_by_key(|c| c.offset);
    let admit = admitted_count(stored, count, max_chunks, new_chunks.len())?;
    // Gate the marker on new chunks that did not fit. A re-drive offers only
    // stored offsets, so it drops nothing and writes no marker.
    let marker = (admit < new_chunks.len()).then(|| durable_stream_truncation_marker(max_chunks));
    new_chunks.truncate(admit);
    Some(StreamAppendPlan {
        insert: new_chunks,
        marker,
    })
}

/// How many of `new` new chunks the cap admits for a run (issue #2083).
///
/// The stored offsets are distinct and lie in the span of the lowest and
/// highest stored real offsets. The marker is absent, since its presence
/// returned earlier. So the stored row count cannot exceed the span. Suppose
/// the span plus the new chunks fits the cap. Then the room is at least the
/// new chunks, whatever the count is. So the count would change nothing. A
/// long stream therefore needs no count until the span nears the cap.
///
/// Returns `None` when the span cannot decide and `count` is absent.
fn admitted_count(
    stored: &StoredStreamChunks,
    count: Option<u64>,
    max_chunks: u32,
    new: usize,
) -> Option<usize> {
    let span = match (stored.lowest, stored.highest) {
        (Some(low), Some(high)) => i128::from(high) - i128::from(low) + 1,
        _ => 0,
    };
    let new_wide = i128::try_from(new).unwrap_or(i128::MAX);
    if span.saturating_add(new_wide) <= i128::from(max_chunks) {
        return Some(new);
    }
    let remaining = u64::from(max_chunks).saturating_sub(count?);
    Some(usize::try_from(remaining).unwrap_or(usize::MAX).min(new))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::BTreeMap;

    /// A store of one run that applies the plan as the Postgres store does.
    ///
    /// An insert keeps a stored row, as `ON CONFLICT DO NOTHING` does.
    #[derive(Default)]
    struct Store {
        rows: BTreeMap<i64, Value>,
        counts_read: usize,
    }

    impl Store {
        fn append(&mut self, chunks: &[DurableStreamChunk], max_chunks: u32) -> usize {
            if chunks.is_empty() {
                return 0;
            }
            let real = || {
                self.rows
                    .keys()
                    .copied()
                    .filter(|o| *o != DURABLE_STREAM_TRUNCATION_OFFSET)
            };
            let stored = StoredStreamChunks {
                lowest: real().min(),
                highest: real().max(),
                truncated: self.rows.contains_key(&DURABLE_STREAM_TRUNCATION_OFFSET),
            };
            let plan = match plan_stream_append(&stored, chunks, max_chunks) {
                StreamAppend::Ready(plan) => plan,
                StreamAppend::NeedsCount => {
                    self.counts_read += 1;
                    let count = u64::try_from(real().count()).expect("count");
                    plan_stream_append_counted(&stored, count, chunks, max_chunks)
                }
            };
            let mut inserted = 0;
            for chunk in plan.insert {
                if let std::collections::btree_map::Entry::Vacant(slot) =
                    self.rows.entry(chunk.offset)
                {
                    slot.insert(chunk.chunk.clone());
                    inserted += 1;
                }
            }
            if let Some(marker) = plan.marker {
                self.rows
                    .entry(DURABLE_STREAM_TRUNCATION_OFFSET)
                    .or_insert(marker);
            }
            inserted
        }

        fn all(&self) -> Vec<(i64, Value)> {
            self.rows.iter().map(|(o, v)| (*o, v.clone())).collect()
        }

        fn offsets(&self) -> Vec<i64> {
            self.rows.keys().copied().collect()
        }
    }

    const fn chunk(offset: i64, value: Value) -> DurableStreamChunk {
        DurableStreamChunk {
            offset,
            chunk: value,
        }
    }

    fn batch(offsets: &[i64]) -> Vec<DurableStreamChunk> {
        offsets.iter().map(|&o| chunk(o, json!(o))).collect()
    }

    #[test]
    fn the_cap_drops_the_newest_and_records_one_terminal_marker() {
        let mut store = Store::default();
        assert_eq!(store.append(&batch(&[0, 1, 2]), 2), 2);
        // A later batch, also over the cap, adds no row and no second marker.
        assert_eq!(store.append(&batch(&[3]), 2), 0);
        // A raised cap does not reopen the gate. The stored rows stay a prefix.
        assert_eq!(store.append(&batch(&[4]), 50), 0);

        let rows = store.all();
        assert_eq!(rows.len(), 3, "two chunks and one marker: {rows:?}");
        assert_eq!(rows[..2], [(0, json!(0)), (1, json!(1))]);
        assert_eq!(rows[2].0, DURABLE_STREAM_TRUNCATION_OFFSET);
        assert_eq!(rows[2].1["_harvest_stream_truncated"], json!(true));
        assert_eq!(rows[2].1["max_chunks"], json!(2));
    }

    #[test]
    fn a_re_driven_batch_at_the_cap_is_not_a_truncation() {
        let mut store = Store::default();
        store.append(&batch(&[0, 1]), 2);
        store.append(&batch(&[0, 1]), 2);
        assert_eq!(
            store.all(),
            vec![(0, json!(0)), (1, json!(1))],
            "a re-driven batch at exactly the cap drops nothing, so no marker"
        );
    }

    #[test]
    fn the_cap_holds_when_stored_offsets_are_not_a_prefix() {
        // A call that fails to serialize leaves its offset unused, so stored
        // offsets can have holes. A hole row still counts against the cap.
        let mut store = Store::default();
        store.append(&batch(&[0, 2]), 3);
        store.append(&batch(&[3, 4]), 3);
        let offsets = store.offsets();
        let real = offsets
            .iter()
            .filter(|o| **o != DURABLE_STREAM_TRUNCATION_OFFSET)
            .count();
        assert_eq!(real, 3, "never more real rows than the cap: {offsets:?}");
        assert_eq!(
            offsets.last(),
            Some(&DURABLE_STREAM_TRUNCATION_OFFSET),
            "a dropped chunk is visible as the marker: {offsets:?}"
        );
    }

    #[test]
    fn a_hole_behind_the_highest_stored_offset_is_never_filled() {
        let mut store = Store::default();
        store.append(&[chunk(1, json!(1))], 100);
        assert_eq!(
            store.append(&[chunk(0, json!(0))], 100),
            0,
            "a late chunk below the highest offset is dropped"
        );
        let rerun = [
            chunk(0, json!(0)),
            chunk(1, json!("again")),
            chunk(2, json!(2)),
        ];
        assert_eq!(
            store.append(&rerun, 100),
            1,
            "only the offset above the highest is stored"
        );
        assert_eq!(
            store.all(),
            vec![(1, json!(1)), (2, json!(2))],
            "the hole stays empty and the first copy stays canonical"
        );
    }

    #[test]
    fn a_dropped_hole_chunk_writes_no_truncation_marker() {
        let mut store = Store::default();
        store.append(&batch(&[2]), 1);
        store.append(&batch(&[0]), 1);
        assert_eq!(store.all(), vec![(2, json!(2))]);
    }

    #[test]
    fn an_unordered_first_batch_stores_every_offset() {
        let mut store = Store::default();
        assert_eq!(
            store.append(&batch(&[2, 0, 1]), 100),
            3,
            "the rule compares with stored rows, not the batch"
        );
        assert_eq!(store.offsets(), vec![0, 1, 2]);
    }

    #[test]
    fn a_mixed_batch_at_the_cap_marks_only_the_new_chunk() {
        let mut store = Store::default();
        store.append(&batch(&[2]), 1);
        assert_eq!(store.append(&batch(&[0, 3]), 1), 0);
        let rows = store.all();
        assert_eq!(rows.len(), 2, "one chunk and one marker: {rows:?}");
        assert_eq!(rows[0], (2, json!(2)));
        assert_eq!(rows[1].0, DURABLE_STREAM_TRUNCATION_OFFSET);
    }

    #[test]
    fn a_repeated_offset_in_one_batch_is_stored_once() {
        let mut store = Store::default();
        let repeated = [chunk(0, json!("first")), chunk(0, json!("second"))];
        assert_eq!(store.append(&repeated, 10), 1);
        assert_eq!(store.all(), vec![(0, json!("first"))]);
    }

    /// The admission edge cases of `stream_append_count_perf.rs`, which the
    /// Postgres store keeps.
    #[test]
    fn the_admission_edge_cases_of_the_postgres_store_hold() {
        let marker = DURABLE_STREAM_TRUNCATION_OFFSET;
        let run = |seed: &[i64], batches: &[&[i64]], cap: u32| {
            let mut store = Store::default();
            store.append(&batch(seed), 1_000_000);
            let written: Vec<usize> = batches
                .iter()
                .map(|b| store.append(&batch(b), cap))
                .collect();
            (written, store.offsets())
        };

        let (written, stored) = run(&[0, 1, 2, 5], &[&[3, 4, 6, 7, 8, 9, 10, 11], &[12]], 10);
        assert_eq!(written, [6, 0]);
        assert_eq!(stored, [0, 1, 2, 5, 6, 7, 8, 9, 10, 11, marker]);

        let (written, stored) = run(&[-5, -4, -3, -2, -1, 0, 1, 2], &[&[3, 4, 5]], 10);
        assert_eq!(written, [2]);
        assert_eq!(stored, [-5, -4, -3, -2, -1, 0, 1, 2, 3, 4, marker]);

        let (written, stored) = run(&[0, 1, 2, 3, 4], &[&[5, 6, 7, 8, 9]], 100);
        assert_eq!(written, [5]);
        assert_eq!(stored, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);

        let (written, stored) = run(&[0, 1, 2], &[&[0, 1, 2], &[1, 2]], 3);
        assert_eq!(written, [0, 0]);
        assert_eq!(stored, [0, 1, 2]);

        let (written, stored) = run(&[0, 1, 2, 3, 4, 5, 6, 7], &[&[8, 9], &[10]], 10);
        assert_eq!(written, [2, 0]);
        assert_eq!(stored, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, marker]);
    }

    /// The count read touches every stored chunk of a run. The span of the
    /// stored offsets bounds the count, so a span that fits skips the read.
    #[test]
    fn the_count_is_read_only_when_the_span_reaches_the_cap() {
        let mut store = Store::default();
        store.append(&batch(&[0, 1, 2]), 10);
        store.append(&batch(&[3, 4]), 10);
        assert_eq!(store.counts_read, 0, "a span that fits needs no count");
        store.append(&batch(&[5, 6, 7, 8, 9, 10]), 10);
        assert_eq!(store.counts_read, 1, "a span over the cap reads the count");
    }

    #[test]
    fn a_counted_plan_admits_up_to_the_room_left() {
        let stored = StoredStreamChunks {
            lowest: Some(0),
            highest: Some(9),
            truncated: false,
        };
        let new = batch(&[10, 11, 12]);
        let plan = plan_stream_append_counted(&stored, 8, &new, 10);
        let offsets: Vec<i64> = plan.insert.iter().map(|c| c.offset).collect();
        assert_eq!(offsets, [10, 11]);
        assert_eq!(
            plan.marker,
            Some(json!({"_harvest_stream_truncated": true, "max_chunks": 10}))
        );
    }

    #[test]
    fn the_durable_chunks_of_a_cycle_keep_their_order_and_clamp_below_the_marker() {
        let commands = [
            WorkflowCommand::PublishDurableProgress {
                offset: 1,
                chunk: json!("b"),
            },
            WorkflowCommand::PublishProgress {
                seq: 9,
                chunk: json!("live"),
            },
            WorkflowCommand::PublishDurableProgress {
                offset: u64::MAX,
                chunk: json!("far"),
            },
        ];
        assert_eq!(
            collect_durable_stream_chunks(&commands),
            vec![
                chunk(1, json!("b")),
                chunk(DURABLE_STREAM_TRUNCATION_OFFSET - 1, json!("far")),
            ]
        );
    }

    #[test]
    fn the_live_chunks_of_a_cycle_stop_at_the_cycle_cap() {
        let over = PROGRESS_MAX_CHUNKS_PER_CYCLE + 3;
        let commands: Vec<WorkflowCommand> = (0..over)
            .map(|i| WorkflowCommand::PublishProgress {
                seq: u64::try_from(i).expect("seq"),
                chunk: json!(i),
            })
            .chain(std::iter::once(WorkflowCommand::PublishDurableProgress {
                offset: 0,
                chunk: json!("stored"),
            }))
            .collect();
        let collected = collect_progress_chunks(&commands);
        assert_eq!(collected.send.len(), PROGRESS_MAX_CHUNKS_PER_CYCLE);
        assert_eq!(collected.dropped, 3);
        assert_eq!(collected.send[0], (0, &json!(0)));
        assert_eq!(
            collected.send.last().map(|(seq, _)| *seq),
            Some(u64::try_from(PROGRESS_MAX_CHUNKS_PER_CYCLE - 1).expect("seq"))
        );
    }

    #[test]
    fn an_activity_flag_is_left_off_the_wire_when_false() {
        let workflow = ProgressNotifyPayload {
            seq: 7,
            chunk: json!({"step": 1}),
            activity: false,
        };
        assert_eq!(
            serde_json::to_value(&workflow).expect("json"),
            json!({"seq": 7, "chunk": {"step": 1}})
        );
        let back: ProgressNotifyPayload =
            serde_json::from_value(json!({"seq": 7, "chunk": {"step": 1}})).expect("parse");
        assert_eq!(back, workflow);
    }

    #[test]
    fn a_truncated_stream_plans_nothing() {
        let stored = StoredStreamChunks {
            lowest: Some(0),
            highest: Some(1),
            truncated: true,
        };
        let new = batch(&[2]);
        assert_eq!(
            plan_stream_append(&stored, &new, 100),
            StreamAppend::Ready(StreamAppendPlan {
                insert: Vec::new(),
                marker: None,
            })
        );
    }
}
