# SQLite runtime: the drain of sealed runs

This page records what `SqliteRuntime` spends to learn which runs its own
connection sealed. A `TEMP` trigger writes each sealed run into
`temp.harvest_sealed_runs`. After every cycle, start and seal, the runtime
calls [`sealed_runs::drain`](../crates/autumn-harvest-sqlite/src/runtime/sealed_runs.rs)
to drop the cached history and the resident of each such run.

The drain was one statement:

```sql
DELETE FROM temp.harvest_sealed_runs RETURNING exec_id
```

Most calls find the table empty. A run seals once, but the runtime drains
after each of its cycles.

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or a `dhat` allocation count. Wall-clock timing
is not admissible evidence on this shared-vCPU machine.

## Workload

[`benches/runtime_throughput_profile.rs`](../crates/autumn-harvest-sqlite/benches/runtime_throughput_profile.rs)
opens one database and drives `M` runs of 3 activities each through the
public `start_workflow` and `run_until_blocked`. This is the throughput shape
of an embedded worker. [`benches/runtime_drive_profile.rs`](../crates/autumn-harvest-sqlite/benches/runtime_drive_profile.rs)
drives one run of 100 activities.

```bash
cargo bench -p autumn-harvest-sqlite --bench runtime_throughput_profile \
  --bench runtime_drive_profile --no-run
TP=target/release/deps/runtime_throughput_profile-<hash>
DR=target/release/deps/runtime_drive_profile-<hash>
valgrind --tool=callgrind --callgrind-out-file=tp.cg "$TP"
mkdir db && SQLITE_THROUGHPUT_DB=$PWD/db \
  valgrind --tool=callgrind --callgrind-out-file=tp-file.cg "$TP"
valgrind --tool=callgrind --callgrind-out-file=dr.cg "$DR"
valgrind --tool=dhat --dhat-out-file=tp.dhat.json "$TP"
valgrind --tool=dhat --dhat-out-file=dr.dhat.json "$DR"
callgrind_annotate --inclusive=yes tp.cg | grep sealed_runs::drain
```

To profile the drain alone, add
`--toggle-collect='autumn_harvest_sqlite::runtime::sealed_runs::drain'`.

## Baseline

Measured on `trunk-dev` at `1dbf553`. Totals are for the whole process.

| Harness | Total `Ir` | `drain` inclusive | Share | `drain` calls |
| ------- | ---------: | ----------------: | ----: | ------------: |
| throughput, M=100, memory | 207,821,694 | 10,953,883 | 5.27% | 500 |
| throughput, M=200, memory | 404,676,759 | 21,852,056 | 5.40% | 1,000 |
| throughput, M=400, memory | 803,282,134 | 43,995,494 | 5.48% | 2,000 |
| throughput, M=200, file (WAL) | 419,313,677 | 21,709,717 | 5.18% | 1,000 |
| drive, N=100 | 67,134,271 | 2,230,725 | 3.32% | 102 |

The cost is linear in `M`: about 21,850 `Ir` for each call, empty or not.
Of the 1,000 calls at M=200, 800 find the table empty.

`dhat`, whole process:

| Harness | Total bytes | Total blocks | `drain` bytes | `drain` blocks |
| ------- | ----------: | -----------: | ------------: | -------------: |
| throughput, M=200 | 235,653,954 | 267,721 | 112,154,632 | 9,804 |
| drive, N=100 | 27,050,158 | 43,163 | — | — |

The drain allocates 47.59% of all heap bytes in the throughput harness.

### Where the drain spends

The largest site is one stack for each empty call:
`btreeBeginTrans` → `getPageNormal` → `pcache1FetchStage2` → `malloc`. It is
87,368 bytes per call, 69,894,400 bytes over the 800 empty calls. A
`DELETE` opens a write transaction on the `TEMP` database, so SQLite builds
the page cache of the temp pager again on each call. A non-empty call adds
the same allocation, plus a rollback journal header for the rows it deletes.

Self cost inside the drain (toggle-collect, M=200):

| Function | Self `Ir` | Share of drain |
| -------- | --------: | -------------: |
| `memset` (the new page cache) | 4,348,837 | 19.92% |
| `_int_malloc` | 3,152,334 | 14.44% |
| `malloc_consolidate` | 1,938,643 | 8.88% |
| `sqlite3VdbeExec` | 822,200 | 3.77% |
| `pthread_mutex_lock` | 778,924 | 3.57% |

None of this work is needed when the table is empty.
