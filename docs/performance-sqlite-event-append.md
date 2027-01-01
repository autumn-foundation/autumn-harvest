# The insert triggers of an event append on SQLite

Each event of each run on `SqliteRuntime` goes through one statement: an
`INSERT` into `harvest_events`. The insert fires a guard, projection
triggers and a partial index. This page measures what the insert costs,
and which rule costs it.

Baseline at `trunk-dev` `7abc567`. The [change](#change) below tests the
start of the event text first: -23.61% `Ir` and -68.34% heap bytes for one short run
in memory.

## Workload

Two committed harnesses drive whole runs from their start to their end:

- [`runtime_throughput_profile`](../crates/autumn-harvest-sqlite/benches/runtime_throughput_profile.rs):
  `M` short runs of three activities on one database, in memory or on a
  file. `M=300` less `M=100`, divided by 200, is the cost of one run with
  no setup.
- [`dag_drive_profile`](../crates/autumn-harvest-sqlite/benches/dag_drive_profile.rs):
  one `#[dag]` run. `graph` has `N` layers of ten nodes. `mapped` maps one
  activity over `N` orders. `DAG_PROFILE_RESIDENT=0` replays each decision
  cold.

No run here sends an external request, and no run is an entity.

## Profile

Total `Ir` (callgrind) and heap (dhat), whole program:

| Workload | `Ir` | Heap bytes | Heap blocks |
|---|---:|---:|---:|
| short runs, memory, M=100 | 452,554,862 | 490,663,895 | 234,470 |
| short runs, memory, M=300 | 1,248,981,343 | 1,447,650,361 | 649,561 |
| short runs, file, M=100 | 460,859,863 | 531,614,924 | 191,847 |
| short runs, file, M=300 | 1,277,932,122 | 1,570,286,622 | 522,606 |
| `graph` N=6, cold | 326,924,445 | 122,409,204 | 295,862 |
| `graph` N=24, cold | 1,501,425,395 | 518,006,931 | 1,740,329 |
| `graph` N=24, resident | 1,121,785,511 | 442,047,469 | 1,033,989 |
| `mapped` N=200, cold | 313,890,158 | 264,671,342 | 199,589 |
| `mapped` N=800, cold | 1,073,780,748 | 1,004,546,405 | 705,649 |
| `mapped` N=800, resident | 1,545,935,143 | 1,328,774,598 | 951,488 |

`store::append_event_seq` is the insert. Its share of each run, inclusive:

| Workload | `Ir` | Heap bytes, large sites only |
|---|---:|---:|
| short runs, memory, M=300 | 38.04% | 68.7% |
| short runs, file, M=300 | 36.11% | 74.9% |
| `graph` N=24, cold | 18.64% | 41.9% |
| `graph` N=24, resident | 24.75% | 49.2% |
| `mapped` N=800, cold | 37.30% | 72.2% |

Top self entries of the short runs in memory at M=300:

| Self entry | `Ir` | Share |
|---|---:|---:|
| `memset` | 135,129,681 | 10.82% |
| `sqlite3VdbeExec` | 119,025,830 | 9.53% |
| `_int_malloc` | 70,849,427 | 5.67% |
| `memcpy` | 61,323,036 | 4.91% |
| `jsonTranslateTextToBlob` | 37,740,696 | 3.02% |

The largest heap site of each workload is one site: the page cache of a new
B-tree, inside the insert. It is 59.7% of the bytes of the short runs in
memory, 62.9% of `mapped` N=800 and 36.5% of `graph` N=24.
[`performance-dag-drive.md`](performance-dag-drive.md) measured the same DAG
runs on 26 December. The cold `mapped` run at N=800 then took 172,558,948
bytes, not 1,004,546,405.

## Hypothesis

Three rules test the event type with `IN` over a list of three or six
constants: the two triggers of `harvest_external_outbox_pending`, and the
`WHERE` of the index `harvest_events_external_outcome_idx`. `SQLite` builds a
temporary B-tree for an `IN` list of more than two constants. So each
append opens and drops three temporary B-trees, each with its own page cache.

The same three rules and the entity projection trigger each read the type
with `json_extract`. A trigger does not share its parsed JSON with the next
one, so each append parses the whole event four times (11.27% of the `Ir` of
the resident `graph` run).

An event text starts with its type. A prefix test can tell that the type is
not one of those that a rule wants. Then the rule needs no parse and no
B-tree.

## Change

- The two outbox triggers and the outcome index test
  `event_json NOT GLOB '{"type":"[^E\]*'` first. The entity trigger does the
  same with `S`. The test reads ten bytes for a text of the serializer.
- A text that starts in another way passes the test, and the next term reads
  its type as before. That covers a codec that writes `data` first, white
  space, and an escaped letter. So each rule accepts the same events.
- The type test after it is a `CASE`, not an `IN` list, so it builds no
  B-tree.
- An open replaces the old index and triggers of an older file, in one
  transaction. It builds the index again with one scan of the events. A
  current file gets no write.

The recorded events, the pending rows and the entity rows do not change. A
text that is not JSON no longer fails these three rules when its start names
another type. No writer of the crate stores such a text.

Same harness binaries, same session, same machine:

| Workload | `Ir` before | `Ir` after | Delta |
|---|---:|---:|---:|
| short runs, memory, M=100 | 452,554,862 | 358,112,074 | -20.87% |
| short runs, memory, M=300 | 1,248,981,343 | 966,463,213 | -22.62% |
| short runs, file, M=100 | 460,859,863 | 367,669,696 | -20.22% |
| short runs, file, M=300 | 1,277,932,122 | 996,672,746 | -22.01% |
| `graph` N=6, cold | 326,924,445 | 286,391,994 | -12.40% |
| `graph` N=24, cold | 1,501,425,395 | 1,328,916,682 | -11.49% |
| `graph` N=24, resident | 1,121,785,511 | 950,085,721 | -15.31% |
| `mapped` N=200, cold | 313,890,158 | 254,952,182 | -18.78% |
| `mapped` N=800, cold | 1,073,780,748 | 836,023,339 | -22.14% |
| `mapped` N=800, resident | 1,545,935,143 | 1,312,433,713 | -15.10% |
| one short run, memory | 3,982,132 | 3,041,755 | -23.61% |
| one short run, file | 4,085,361 | 3,145,015 | -23.02% |

| Workload | Bytes before | Bytes after | Delta | Blocks before | Blocks after | Delta |
|---|---:|---:|---:|---:|---:|---:|
| short runs, memory, M=100 | 490,663,895 | 163,494,971 | -66.68% | 234,470 | 204,251 | -12.89% |
| short runs, memory, M=300 | 1,447,650,361 | 466,461,850 | -67.78% | 649,561 | 558,246 | -14.06% |
| short runs, file, M=100 | 531,614,924 | 204,279,266 | -61.57% | 191,847 | 161,502 | -15.82% |
| short runs, file, M=300 | 1,570,286,622 | 588,260,928 | -62.54% | 522,606 | 430,693 | -17.59% |
| `graph` N=6, cold | 122,409,204 | 65,731,260 | -46.30% | 295,862 | 290,773 | -1.72% |
| `graph` N=24, cold | 518,006,931 | 291,918,531 | -43.65% | 1,740,329 | 1,718,688 | -1.24% |
| `graph` N=24, resident | 442,047,469 | 215,910,374 | -51.16% | 1,033,989 | 1,012,332 | -2.09% |
| `mapped` N=200, cold | 264,671,342 | 82,139,238 | -68.97% | 199,589 | 182,916 | -8.35% |
| `mapped` N=800, cold | 1,004,546,405 | 284,170,949 | -71.71% | 705,649 | 638,584 | -9.50% |
| `mapped` N=800, resident | 1,328,774,598 | 608,278,982 | -54.22% | 951,488 | 884,412 | -7.05% |
| one short run, memory | 4,784,932 | 1,514,834 | -68.34% | 2,075 | 1,769 | -14.75% |
| one short run, file | 5,193,358 | 1,919,908 | -63.03% | 1,653 | 1,345 | -18.63% |

`append_event_seq` falls from 38.04% to 20.03% of the short runs in memory.
On an append with another type, the outbox rules take 31 VM steps, not 83.
`an_append_of_another_event_fills_no_temporary_table` guards that bound.

## Postgres

Postgres stores the type in its own column, and its triggers test that
column. It has no JSON parse and no temporary table here, so the change has
no Postgres part.

## What is left

Three statements still fill a page cache for a temporary B-tree, 28.1% of
the heap bytes of the short runs in memory after the change:

- `queue::next_ready_task`, the claim: 16.9%.
- `store::take_start_pending`: 5.6%.
- `remote_task::close_running`: 5.6%.

[`performance-sqlite-step-temp-tables.md`](performance-sqlite-step-temp-tables.md)
measures their causes and removes the three tables.

## Reproduce

```bash
BIN=$(cargo bench -p autumn-harvest-sqlite --bench runtime_throughput_profile \
  --no-run --message-format=json | jq -r 'select(.executable != null) | .executable')
for M in 100 300; do
  export SQLITE_THROUGHPUT_WORKFLOWS=$M
  valgrind --tool=callgrind --callgrind-out-file=cg.$M "$BIN"
  valgrind --tool=dhat --num-callers=40 --dhat-out-file=dhat.$M "$BIN"
done
callgrind_annotate --inclusive=yes cg.300
```

[`performance-dag-drive.md`](performance-dag-drive.md) gives the command for
the DAG runs. `SQLITE_THROUGHPUT_DB=<directory>` selects the file runs.
