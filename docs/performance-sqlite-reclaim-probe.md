# `SqliteRuntime` run reclaim: probe before the `UPDATE`

**Outcome: shipped.** A short run allocates 42% fewer bytes and runs 3.3%
fewer instructions. No stored format, query result or public signature
changed.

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

## Change

`queue::reclaim_running_for_execution` now runs a read probe first:

```sql
SELECT EXISTS (SELECT 1 FROM harvest_tasks WHERE exec_id = ?1 AND state = 'RUNNING')
```

The probe is a covering seek on the same index and opens no ephemeral table.
The `UPDATE` runs only when the probe finds a row, and it returns the same
count as before. A drive holds `&mut SqliteRuntime`, so no other drive of
this process changes the rows between the probe and the `UPDATE`. The
`UPDATE` still checks its own `WHERE` clause.

Two unit tests in `queue.rs` pin the change. One checks that the reclaim
flips only the `RUNNING` rows of its own run. The other checks the plan: the
probe seeks the index and has no `OpenEphemeral`, and the `UPDATE` still has
one. If a later SQLite drops the ephemeral table, that test says the probe
may be unneeded.

## Measurement (per run, steady state, same machine and session)

| Measure | Tool | Before | After | Change |
|---|---|---:|---:|---:|
| Bytes allocated, memory | dhat | 920,505 | 533,442 | **−42.0%** |
| Allocations, memory | dhat | 1,455.8 | 1,428.7 | −1.9% |
| Instructions, `blocked` mode, memory | callgrind | 1,839,903 | 1,779,706 | −3.3% |
| Instructions, `idle` mode, memory | callgrind | 1,908,586 | 1,833,825 | −3.9% |
| `fsync` calls, file | `strace -c` | 8.195 | 8.195 | 0 |
| `pwrite64` calls, file | `strace -c` | 138.08 | 137.76 | −0.2% |

The bytes clear the 10% allocation floor. The instruction change is real but
under the 5% floor on its own. The change ships on the allocation result. The
`fsync` count does not move, because a no-op `UPDATE` dirties no page.

## Reproduce

```sh
cargo build --release -p autumn-harvest-sqlite --bench runtime_throughput_profile
B=$(ls -t target/release/deps/runtime_throughput_profile-* | grep -v '\.d$' | head -1)
for M in 100 300; do
  SQLITE_THROUGHPUT_WORKFLOWS=$M valgrind --tool=callgrind --callgrind-out-file=cg.$M "$B"
  SQLITE_THROUGHPUT_WORKFLOWS=$M SQLITE_THROUGHPUT_MODE=idle \
    valgrind --tool=callgrind --callgrind-out-file=cgi.$M "$B"
  SQLITE_THROUGHPUT_WORKFLOWS=$M valgrind --tool=dhat --dhat-out-file=dh.$M "$B"
  mkdir -p db.$M && SQLITE_THROUGHPUT_WORKFLOWS=$M SQLITE_THROUGHPUT_DB=$PWD/db.$M \
    strace -f -c -e trace=fsync,fdatasync,pwrite64 "$B" > /dev/null
done
```

Subtract the `M = 100` totals from the `M = 300` totals and divide by 200.
Check out the parent commit for the baseline.
