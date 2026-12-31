# The built document of a stored DAG, between cold decisions

A cold decision replays its run from history. For a [stored DAG](stored-dags.md)
it first parsed, hashed and built the pinned document again. A pin never
changes in a run. [A stored DAG run](performance-stored-dag-drive.md) named
this as the next cost.

Baseline at `trunk-dev` `c2f2f94`. The [change](#change) below keeps the built
DAG of recent pins in process memory: -41.52% `Ir` for a cold run of 80
list-then-act pairs, and -37.50% heap blocks for 40.

## Workload

[`benches/stored_dag_drive_profile.rs`](../crates/autumn-harvest-sqlite/benches/stored_dag_drive_profile.rs),
as in [that page](performance-stored-dag-drive.md#workload), with the same
commands. `cold` is `STORED_DAG_PROFILE_RESIDENT=0`.

## Profile

Inclusive `Ir` of the cold `steps` run at N=80, callgrind, 2,828,384,848 in
total:

| Function | `Ir` | Share |
|---|---:|---:|
| `stored_dag::workflow::handle` | 2,046,264,606 | 72.35% |
| `dag::run_unified_dag` | 820,520,172 | 29.01% |
| `StoredDagDocument::compile` | 693,644,436 | 24.52% |
| `StoredDagDocument::canonical_json`, twice for each decision | 164,107,748 | 5.80% |
| `dag_expr::Condition::compile` | 130,036,765 | 4.60% |

`handle` spends the 43.34% that is not in `run_unified_dag` on the document:
the parse, the hash, the build and the copies of the built graph.

## Change

`stored_dag::cache` keeps the built DAG of each recent pin. A cold decision
with an equal pin takes it, and skips the parse, the hash and the build. The
walker now borrows the graph, so it copies no task list.

The cache cannot change a result:

- The hash only finds an entry. A hit also needs the whole pin to equal the
  pin that the entry was built from. So a document that was changed under its
  old hash still fails the run with `HashMismatch`.
- The compare is exact. `0.0` and `-0.0` differ, and the key order counts,
  because both change the hash.
- A failed load is never stored. A run by name still checks the name.

The code is shared, so Postgres and SQLite both use it. A run by name builds
its resolved pin through the same cache.

## Result

`Ir`, callgrind, whole program, on the same machine in the same session.
Repeated runs differ by up to 0.2%:

| Shape | N | Mode | Before | After | Delta |
|---|---:|---|---:|---:|---:|
| `orders` | 200 | cold | 277,297,527 | 275,363,797 | -0.70% |
| `orders` | 800 | cold | 907,442,842 | 905,897,930 | -0.17% |
| `orders` | 1600 | cold | 1,757,589,246 | 1,756,695,489 | -0.05% |
| `steps` | 20 | cold | 293,227,242 | 217,660,873 | -25.77% |
| `steps` | 40 | cold | 829,939,364 | 533,378,436 | -35.73% |
| `steps` | 80 | cold | 2,828,384,848 | 1,654,180,073 | -41.52% |
| `orders` | 200 | resident | 289,610,254 | 288,829,509 | -0.27% |
| `orders` | 800 | resident | 1,341,854,230 | 1,340,063,327 | -0.13% |
| `orders` | 1600 | resident | 3,647,172,666 | 3,642,992,713 | -0.11% |
| `steps` | 20 | resident | 149,591,342 | 148,838,367 | -0.50% |
| `steps` | 40 | resident | 266,644,461 | 265,094,827 | -0.58% |
| `steps` | 80 | resident | 597,108,627 | 593,601,574 | -0.59% |

Heap, dhat, whole program:

| Shape | N | Mode | Bytes before | After | Delta | Blocks before | After | Delta |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| `orders` | 800 | cold | 306,194,525 | 306,141,342 | -0.02% | 784,208 | 782,898 | -0.17% |
| `steps` | 40 | cold | 151,464,039 | 112,516,662 | -25.71% | 1,107,884 | 692,426 | -37.50% |
| `orders` | 800 | resident | 628,831,113 | 628,877,358 | +0.01% | 991,776 | 991,230 | -0.06% |
| `steps` | 40 | resident | 63,415,608 | 63,470,229 | +0.09% | 244,254 | 243,347 | -0.37% |

The gain grows with the size of the document and the number of cold
decisions. The `orders` document has seven nodes, so its run does not gain. A
resident run loads its document once, so it does not gain either.

The compare of the pin is 5.75% of the cold `steps` run at N=80 after the
change.

## Memory

The heap at exit grows by 441,898 bytes for the `steps` document at N=40. Its
canonical JSON has about 18,600 bytes, so an entry keeps about 24 bytes per
byte of JSON. The cache holds at most 128 DAGs and 1 MiB of JSON, so a full
cache is near 25 MB for each process.
