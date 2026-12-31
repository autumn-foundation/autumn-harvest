# The insert triggers of an event append on SQLite

Each event of each run on `SqliteRuntime` goes through one statement: an
`INSERT` into `harvest_events`. The insert fires the append-only guard and
five `AFTER INSERT` or index rules. This page measures what the insert costs,
and which rule costs it.

Baseline at `trunk-dev` `7abc567`.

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
