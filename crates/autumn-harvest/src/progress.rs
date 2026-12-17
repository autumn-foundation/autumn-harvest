//! Progress chunks and durable stream rules that both backends share.
//!
//! A backend stores, claims and reads. The rules live here, so the Postgres
//! store and the SQLite store cannot drift apart. Nothing in this module
//! sends SQL.

use serde_json::Value;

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

/// Plan an append from the stored bounds alone.
#[must_use]
#[allow(clippy::missing_const_for_fn, reason = "a stub")]
pub fn plan_stream_append<'a>(
    _stored: &StoredStreamChunks,
    _chunks: &'a [DurableStreamChunk],
    _max_chunks: u32,
) -> StreamAppend<'a> {
    StreamAppend::Ready(StreamAppendPlan {
        insert: Vec::new(),
        marker: None,
    })
}

/// Plan an append with the count of stored real rows.
#[must_use]
#[allow(clippy::missing_const_for_fn, reason = "a stub")]
pub fn plan_stream_append_counted<'a>(
    _stored: &StoredStreamChunks,
    _count: u64,
    _chunks: &'a [DurableStreamChunk],
    _max_chunks: u32,
) -> StreamAppendPlan<'a> {
    StreamAppendPlan {
        insert: Vec::new(),
        marker: None,
    }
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
