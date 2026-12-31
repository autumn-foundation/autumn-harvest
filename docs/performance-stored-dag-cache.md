# The built document of a stored DAG, between cold decisions

A cold decision replays its run from history. For a [stored DAG](stored-dags.md)
it first parsed, hashed and built the pinned document again. A pin never
changes in a run. [A stored DAG run](performance-stored-dag-drive.md) named
this as the next cost.

Baseline at `trunk-dev` `c2f2f94`.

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
