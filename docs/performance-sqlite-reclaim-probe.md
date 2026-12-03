# `SqliteRuntime` run reclaim: probe before the `UPDATE`

**Status: baseline recorded. The change follows in the next commit.**

## Workload

`crates/autumn-harvest-sqlite/benches/runtime_throughput_profile.rs` opens one
database and drives `M` short runs of 3 activities each, through the public
`SqliteRuntime::start_workflow` and `run_until_blocked` entry points. The
difference between `M = 300` and `M = 100`, divided by 200, is the steady
cost of one run. The schema setup cancels out.

## Profile (baseline, `M = 100`, in memory)

`valgrind --tool=dhat`, total bytes allocated by the whole process:

| Site | Bytes | Share | Blocks |
|---|---:|---:|---:|
| `reclaim_running_for_execution` → `btreeBeginTrans` → `pcache1FetchStage2` | 34,947,200 | 38.1% | 400 |
| `reclaim_running_for_execution` → `sqlite3BtreeOpen` → `sqlite3PagerSetPagesize` | 1,644,800 | 1.8% | 400 |
| `reclaim_running_for_execution` → `allocateTempSpace` | 1,641,600 | 1.8% | 400 |
| `enqueue_activity` → `memjrnlWrite` (rollback journal) | 3,599,616 | 3.9% | 3,488 |
| Total of the process | 91,778,037 | 100% | 149,312 |

So the run reclaim accounts for **41.7% of the bytes allocated**. It runs
once per drive cycle, which is 4 times per run, and allocates about 95 KB
each time. It accounts for 4.46% of instructions (`callgrind`, inclusive).

The reclaim is one statement:

```sql
UPDATE harvest_tasks SET state = 'PENDING' WHERE state = 'RUNNING' AND exec_id = ?1
```

It searches `idx_harvest_tasks_exec_state_seq (exec_id, state, seq)`, and it
changes `state`, a column of that index. SQLite cannot update an index while
it walks it. So the `UPDATE` first copies the matching row ids into an
ephemeral table (`OpenEphemeral` in `EXPLAIN`). The ephemeral table gets its
own pager, and the page cache allocates its first bulk of pages. That costs
the same when no row matches, and almost every drive matches no row: a row
stays `RUNNING` only after a caller drops a drive future (issue #2024).

## Baseline (per run, steady state)

| Measure | Tool | Per run |
|---|---|---:|
| Instructions, `blocked` mode, memory | callgrind | 1,839,903 |
| Instructions, `idle` mode, memory | callgrind | 1,908,586 |
| Bytes allocated, memory | dhat | 920,505 |
| Allocations, memory | dhat | 1,455.8 |
| `fsync` calls, file | `strace -c` | 8.195 |
| `pwrite64` calls, file | `strace -c` | 138.08 |
