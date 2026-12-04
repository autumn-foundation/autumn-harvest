# `DagSlotScheduler::min_slots` — work bound and one placement list

`min_slots` scans slot counts from one up, because list scheduling is not
monotone in the slot count. Each probe called `schedule`. That call rebuilt
the downstream edge lists and cloned every task name into a placement list.
The scan reads only the run time of a rejected probe.

Every number is a deterministic count from `valgrind`. Wall-clock timing is
not admissible evidence on this machine.

## Workload

`benches/dag_slot_schedule_profile.rs`: a layered DAG of 50 tasks per layer,
three upstreams each, 11 distinct durations. The harness runs the slack
analysis. It then asks for the fewest slots that finish within
`DAG_SLOT_TARGET_PCT` percent of the unbounded run time.

```sh
cargo bench -p autumn-harvest --no-default-features --features testing \
  --bench dag_slot_schedule_profile --no-run
valgrind --tool=callgrind <binary>
valgrind --tool=dhat <binary>
```

`DAG_SLOT_LAYERS` sets the depth (default 40, so 2000 tasks).

## Profile before the change

Default size, 2000 tasks, target 125%, 90.8 M instructions in total.

| Entry | Inclusive Ir | Share |
|---|---|---|
| `DagSlotScheduler::min_slots` | 77.8 M | 85.7% |
| `DagSlotScheduler::schedule` (24 probes) | 65.4 M | 72.1% |
| `__rust_alloc` + `__rust_dealloc` | 41.7 M | 45.9% |
| placement list (`SpecFromIter<SlotPlacement>`) | 13.8 M | 15.2% |
| downstream lists (`RawVec<usize>::grow_one`) | 13.2 M | 14.5% |

## Change

1. `min_slots` builds the downstream lists once. A probe returns start
   times, slots and run time only. The scan builds placements for the slot
   count that it returns.
2. `k` slots hold at most `k * makespan` of busy time. A slot count under
   `ceil(work / target)` therefore cannot meet the target. The scan starts
   at that bound, so it skips no slot count that can succeed.

`min_slots_matches_a_scan_from_one_slot` compares the result with a scan of
`schedule` from one slot, over many targets.

## Result

Callgrind `Ir` and dhat blocks. The slot count and run time that each row
prints are identical before and after.

| Workload | Ir before | Ir after | Delta | Blocks before | Blocks after | Delta |
|---|---|---|---|---|---|---|
| 500 tasks, 125% | 22,760,284 | 4,326,687 | -81.0% | 27,178 | 5,011 | -81.6% |
| 1000 tasks, 125% | 45,477,533 | 8,133,375 | -82.1% | 55,249 | 10,082 | -81.8% |
| 2000 tasks, 125% | 90,787,861 | 15,734,600 | -82.7% | 111,390 | 20,223 | -81.8% |
| 2000 tasks, 101% | 110,411,581 | 16,922,758 | -84.7% | 135,180 | 20,236 | -85.0% |
| 2000 tasks, 200% | 60,965,714 | 15,728,435 | -74.2% | 75,706 | 20,222 | -73.3% |

Bytes allocated at 2000 tasks, 125%: 11,910,138 to 3,628,826 (-69.5%).

Change 1 alone (scan from one slot) gives 45,516,108 Ir and 20,494 blocks at
2000 tasks, 125%. That is -49.9% Ir and -81.6% blocks. Change 2 gives the
rest. Its gain depends on the DAG. This DAG keeps the slots busy, so the
bound lands on the answer. A deep, narrow DAG gets a looser bound.
