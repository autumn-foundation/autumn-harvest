# DESIGN-2914: close the three gaps of the per-owner workflow state cache

Issue #2914 shows that Harvest already runs the Temporal cache model in one
process. The database stays the only source of truth, and each worker keeps
a fenced in-memory copy of the runs that it drives. Three gaps remain:

- **G1.** The SQLite runtime replays the workflow body from its start on
  each decision. The Postgres worker keeps the parked future resident.
- **G2.** The Postgres cold path reads the full history two times.
- **G3.** The Postgres `WorkflowCache` has an entry cap and no byte cap.

This record plans all three. None of them adds RocksDB, Redis or a shared
cache.

## Acceptance criteria

The issue states its criteria in prose. This list numbers them.

| AC | Gap | Criterion |
|---|---|---|
| G2.1 | G2 | A cold load reads the full history once. A `max(event_id)` probe gives the next event id for the wake ingest. |
| G2.2 | G2 | The ingest keeps the timer and signal order of `merge_wake_events`, at the probed next event id. |
| G2.3 | G2 | The byte sum for the history cap covers every stored event, the ingested events too. |
| G1.1 | G1 | A SQLite decision resumes the parked workflow with only the delta. It does not replay the body. |
| G1.2 | G1 | Ownership is the `<db>.lock` holder. No epoch fence is added. |
| G1.3 | G1 | A `PRAGMA data_version` change drops every resident entry. The resume rules of `resident.rs` apply unchanged, so any other delta declines and replays cold. |
| G1.4 | G1 | A byte budget bounds the resident entries, as `history_cache.rs` does. No entry count. |
| G1.5 | G1 | An entry fills only after the cycle's transaction commits. It drops when the run ends. |
| G1.6 | G1 | An operator switch gates the feature. It is on by default. |
| G1.7 | G1 | Parity tests prove that a resident decision equals a cold replay on SQLite. |
| G3.1 | G3 | An operator setting `workflow_cache_bytes` sits beside `workflow_cache_size`. The cache evicts when it passes either limit. |
| G3.2 | G3 | A record in `docs/rnd/` gives the measured size of a resident entry for the bench workflow and the agent loop. |
| G3.3 | G3 | A gauge exports the cache size in bytes. |

## Planning

### Brainstorm: ways to close each gap

G2, the double read:

1. Probe `max(event_id)`, ingest, then read the full history with its bytes.
2. Read the full history with its bytes, ingest, then read the delta and
   add its bytes.
3. Ingest first at a cached next event id. Fall back on a conflict.

G1, SQLite resident runs:

1. Hold the resident workflow in the history cache entry of the run.
2. Hold it in a second map with its own budget.
3. Port the whole Postgres `WorkflowCache` to SQLite.
4. Keep the runtime in one long-lived task that owns each future.

G3, the byte cap:

1. Estimate an entry from its stored history bytes, plus a fixed
   allowance for a parked future.
2. Walk the parsed events and sum their heap size.
3. Serialize each entry to JSON at insert and take the length.

### Reverse brainstorm: how to make the cache wrong

| Way to fail | Guard |
|---|---|
| Resume a future after a cancel request. SQLite keeps the request on the run row, not in the history. | The resident key holds the cancel reason. The runtime also skips the resume while a cancel is pending. |
| Resume with the clock of an old cycle. A live `system_now` then returns a stale time. | Each resume sets the drive clock of the context from the new cycle. |
| Keep an entry after a cycle that did not commit. A later resume then skips a write. | The runtime keeps the new resident in a local value. It moves into the entry only after `apply_commands` commits. |
| Keep an entry after another connection wrote. | The resident lives in the history cache entry, so the `data_version` clear drops it. |
| Keep an entry after an update or a signal on the same connection. `data_version` does not change for those. | The update and signal events reach the delta. The resume rules decline an unexpected event. |
| Keep an entry after a setter changes the context inputs, such as the metrics recorder or a handler. | Each such setter drops every resident entry. |
| Let resident memory grow without a bound. | The history budget bounds the entries. Each resident entry also counts an allowance that grows with its history. |
| Ingest at a stale next event id on the cold path. | The probe reads the index under the same transaction rules as before. A conflict re-drives the task, as today. |
| Count the bytes of a history without its ingested events. | The single full read runs after the ingest, so its byte sum covers them. |
| Let one large run push out every other run. | A history over the whole budget stays out of the cache, as today. |

### Six thinking hats

- **White (facts).** At 160 activities, SQLite spends 74.0% of its
  instructions on the replay from the start. The Postgres cold path costs
  138 ms p50 at 10k events, and one read costs 64 ms. The Postgres cache
  caps entries at 1,000 and has no byte budget.
- **Red (feel).** G1 touches the decision loop of every SQLite run, so a
  bug there is the most visible. A default-on switch must be safe.
- **Black (risk).** A resumed future that decides differently from a cold
  replay corrupts a run. The reverse brainstorm lists each known path. The
  parity tests compare stored histories byte by byte.
- **Yellow (value).** G1 turns an O(n²) SQLite run into O(n) for the
  resident shapes. G2 halves the cold read for every Postgres decision.
  G3 makes the cache safe to grow.
- **Green (ideas).** Hold the resident in the history entry, so every
  existing drop rule covers it at no cost. Reuse `load_next_event_id` from
  the activity path for G2.
- **Blue (process).** Land G2 first, then G3, then G1, in one branch.
  Write each red test before its code.

### Decisions

**G2.** Option 1. `activity_start::load_next_event_id` already answers the
probe with one index descent. The full read after the ingest gives the
history and its bytes. The warm path already ingests before its second
read, so the cold path now has the same order.

**G1.** Option 1, with these parts:

- The core crate gets two hidden public entry points. The first drives a
  cold cycle and returns the parked workflow. The second resumes it with a
  lent history. Both reuse the Postgres code paths.
- The history cache entry holds the resident workflow and the length of
  the history that the parked drive saw. That length counts the planned
  signal events too, because the cycle commits them with its commands.
- The runtime fills the entry only after `apply_commands` commits a
  suspension, with no local activity in it. Every other outcome, and every
  error, drops the resident.
- `SqliteRuntime::set_resident_workflows(bool)` is the switch. It is on by
  default.
- Each resident entry counts an allowance in the history budget: 8 KiB,
  plus half the JSON bytes of its history. An entry over the budget keeps
  its history and drops the resident.
- The metrics recorder of the runtime gets one resident outcome per
  decision, as on Postgres.

**G3.** Option 1. An entry costs an estimate from the JSON size of its
events. The charge is 256 bytes, plus 3 times the JSON bytes. A parked
future adds 8 KiB plus half the JSON bytes. The factors come from
[`2026-12-13-workflow-cache-entry-bytes.md`](../rnd/2026-12-13-workflow-cache-entry-bytes.md).
The cache counts the JSON bytes into a counting writer, with no allocation.
A delta store counts the new events only, so a warm decision does not walk
the whole history. An entry larger than the whole budget is not kept.

## Test plan

| AC | Red test |
|---|---|
| G2.1 | `cold_history_read_tests::a_cold_load_reads_the_full_history_once` counts codec decodes. |
| G2.2, G2.3 | `cold_history_read_tests::a_cold_load_ingests_a_pending_signal_at_the_next_event_id` |
| G1.1, G1.7 | SQLite runtime tests count body runs and compare the stored history with a run that has the switch off. |
| G1.3 | A write from another connection drops the resident. A cancel and an update after a park replay cold. |
| G1.4 | A zero budget keeps no resident. A budget under the allowance keeps none. |
| G1.5 | A run that ends leaves no entry, in its cycle or by a terminate or a cascade seal. A failed commit or a rolled-back seal keeps the state that the database holds. |
| G1.6 | The switch is on by default, and off keeps no resident. |
| G3.1 | `cache.rs` unit tests evict on the byte limit and on the entry limit. |
| G3.2 | `tests/workflow_cache_entry_bytes.rs` measures the heap and bounds the estimate. |
| G3.3 | A gauge test reads the bytes that the cache holds. |
