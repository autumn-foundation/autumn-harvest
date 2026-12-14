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

## Change

The drain reads the table with a `SELECT`, which opens only a read
transaction. It runs `DELETE FROM temp.harvest_sealed_runs` only when it
read a row. A plain `DELETE` with no `WHERE` clears the table in one pass.
The rows come back in `rowid` order, as `RETURNING` gave them.

A seal that rolls back still leaves no row, and each seal is still drained
once. Three unit tests in `sealed_runs.rs` lock that behavior. They pass
before and after the change.

## After

Same harnesses, same machine, same session.

| Harness | `Ir` before | `Ir` after | Delta |
| ------- | ----------: | ---------: | ----: |
| throughput, M=100, memory | 207,821,694 | 200,387,654 | -3.58% |
| throughput, M=200, memory | 404,676,759 | 390,141,802 | -3.59% |
| throughput, M=400, memory | 803,282,134 | 774,237,829 | -3.62% |
| throughput, M=200, file (WAL) | 419,313,677 | 404,323,545 | -3.57% |
| drive, N=100 | 67,134,271 | 65,429,148 | -2.54% |

The drain itself falls from 21,852,056 to 7,153,229 `Ir` at M=200
(-67.27%). An empty call now costs about 3,400 `Ir`. The 200 calls that
find a row still pay for the rollback journal of their `DELETE`.

`dhat`, whole process:

| Harness | Bytes before | Bytes after | Delta | Blocks before | Blocks after | Delta |
| ------- | -----------: | ----------: | ----: | ------------: | -----------: | ----: |
| throughput, M=200 | 235,653,954 | 137,087,502 | -41.83% | 267,721 | 260,079 | -2.85% |
| drive, N=100 | 27,050,158 | 16,969,301 | -37.27% | 43,163 | 42,350 | -1.88% |

The bytes clear the 10% allocation floor. The instruction delta is under
the 5% floor on its own. Peak heap does not change: the page cache was
freed at the end of each call.

## Not done

- A Rust-side flag set by a user function in the trigger would skip the
  `SELECT` as well. It needs the `functions` feature of `rusqlite`, and a
  flag does not roll back with a seal.
- A high-water `rowid` would skip most `DELETE`s. SQLite reuses the largest
  `rowid` after a rollback, so a drain inside an open transaction could miss
  a later seal.
