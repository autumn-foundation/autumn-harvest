# Workflow cache entry size

> **Status:** measurement record. It sets the byte estimate of a
> `WorkflowCache` entry and the default of `workflow_cache_bytes`.
> **Result:** the parsed history costs 1.4 to 2.7 times its JSON size. The
> estimate charges 3 times, so it covers every measured shape.

## Question

The cache had an entry limit only. One entry can hold 2 KiB or 2 MiB, so an
entry limit does not bound memory. A byte budget needs a cost for each entry.
The worker cannot measure the heap of an entry at run time. So the cache
charges an estimate, and this record checks the estimate against the real
heap.

## Method

```sh
cargo test -p autumn-harvest --no-default-features --features testing \
  --test workflow_cache_entry_bytes -- --nocapture
```

The test binary installs a counting global allocator. It measures three
values for each shape:

- **JSON bytes.** The serialized size of the events. The cache counts this
  value with no allocation.
- **Parsed heap.** The live heap of the decoded `Vec<WorkflowEvent>`.
- **Parked future.** The live heap of a parked handler future and its
  context, with the history taken out. A resident entry holds this part.

Two workflows run:

- **Bench workflow.** The sequential activity chain of the replay bench. Each
  decision schedules one activity with a small JSON input.
- **Agent loop.** Each round calls a model activity with a reply of about
  2 KiB, then four tool activities.

## Results

| Shape | Events | JSON bytes | Parsed heap | Heap / JSON | Parked future | Estimate |
|---|---:|---:|---:|---:|---:|---:|
| Bench workflow | 19 | 2,295 | 3,345 | 1.46 | 4,938 | 16,480 |
| Bench workflow | 199 | 24,436 | 35,204 | 1.44 | 6,954 | 93,974 |
| Bench workflow | 1,999 | 246,736 | 354,703 | 1.44 | 41,514 | 872,024 |
| Agent loop | 33 | 43,725 | 114,616 | 2.62 | 23,946 | 161,485 |
| Agent loop | 113 | 153,257 | 402,416 | 2.63 | 52,746 | 544,847 |

The estimate column is for a resident entry. It is 1.2 to 2.2 times the
measured heap plus the parked future.

## Findings

1. **The parsed heap follows the JSON size.** The ratio is flat across
   history length. It depends on the shape of the payloads. Small JSON
   objects cost more per byte than strings, because each map and each key
   is a separate allocation. The agent loop has more nested objects, so its
   ratio is higher.
2. **The parked future grows with the run.** A handler that keeps its
   results in local variables keeps them in the future. The bench workflow
   keeps little, so its future grows slowly. The agent loop keeps the tool
   results of each round in its transcript. Its replay state also grows by
   five activities each round. So its future grows at about one quarter of
   the JSON rate.
3. **A fixed overhead matters only for short runs.** A 19-event run has a
   heap of about 3 KiB. Map entries, the LRU node and the residency state add
   a few hundred bytes.

## Decision

The cache charges each entry this estimate:

| Part | Charge |
|---|---|
| Each entry | 256 bytes |
| Events | 3 × JSON bytes |
| Parked future, when resident | 8 KiB + JSON bytes / 2 |

The factor of 3 covers the agent loop with a margin. A payload shape with a
ratio above 3 can pass the budget by the difference. The test fails when an
estimate is under the measured heap or over four times that heap. So a
change to the event shape or the parked state that breaks the estimate turns
the test red.

The cache counts JSON bytes incrementally. A decision that appends a delta
counts the new events only.

**Default budget: 256 MiB.** A full default cache holds 1000 entries. 1000
bench runs of 200 events charge about 90 MiB, so the default acts only on
long histories. 1000 agent loops of 113 events would charge about 520 MiB,
so the byte limit holds such a worker near 256 MiB.

## Limits

- The test measures the decoded history and the parked state. It does not
  measure the allocator overhead or fragmentation, which add to the process
  RSS.
- An offloaded payload is loaded back before the cache stores the entry. Its
  bytes count as part of the event JSON.
- The estimate is a cost model, not an RSS limit. Use the gauge
  `harvest.workflow.cache_bytes` with the process RSS to tune the budget.
