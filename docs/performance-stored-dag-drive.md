# A stored DAG run from its store row to its end

A stored DAG is a JSON document that the engine runs without a new build
([Stored DAGs](stored-dags.md)). Its run does work that a `#[dag]` run does
not do. Each cold decision parses, checks and builds the document again. Each
decision evaluates the `when` texts that it walks past. No page measured
this.

Baseline at `trunk-dev` `95a2884`. The [change](#change) below copies no
output that a condition does not read: -14.08% `Ir` for a cold run of 80
pairs, and -19.95% heap blocks for 40 pairs.

## Workload

[`benches/stored_dag_drive_profile.rs`](../crates/autumn-harvest-sqlite/benches/stored_dag_drive_profile.rs)
is new. It checks a document, publishes and activates it in a
`SqliteDagStore`, reads the active row, and runs it on an in-memory
`SqliteRuntime` until it completes. `STORED_DAG_PROFILE_SHAPE` selects:

- `orders`: the `orders_nightly` document of [Stored DAGs](stored-dags.md).
  `fetch_orders` returns `N` orders of ~230 bytes. A `when` text reads their
  count, `enrich_order` maps over the ids, and a gate waits for a signal.
- `steps`: `N` list-then-act pairs of one `proxy` activity, as in the node id
  example of that page. `act_i` has a `when` text and a `with` template over
  the output of `list_i`, which holds ten orders.

`STORED_DAG_PROFILE_RESIDENT=0` turns resident workflows off, so each
decision replays the run cold. A resident run also replays cold when its
worker restarts, when the cache evicts it, and when an activity fails.

```bash
BIN=$(cargo bench -p autumn-harvest-sqlite --bench stored_dag_drive_profile \
  --no-run --message-format=json | jq -r 'select(.executable != null) | .executable')
for r in 1 0; do
  for s in "orders 200" "orders 800" "orders 1600" "steps 20" "steps 40" "steps 80"; do
    set -- $s
    export STORED_DAG_PROFILE_SHAPE=$1 STORED_DAG_PROFILE_N=$2 STORED_DAG_PROFILE_RESIDENT=$r
    valgrind --tool=callgrind --callgrind-out-file=cg.$1.$2.r$r "$BIN"
    valgrind --tool=dhat --num-callers=40 --dhat-out-file=dhat.$1.$2.r$r "$BIN"
  done
done
callgrind_annotate --inclusive=yes cg.steps.80.r0
```

## Profile

Total `Ir`, callgrind, whole program:

| Shape | N | Resident `Ir` | Cold `Ir` |
|---|---:|---:|---:|
| `orders` | 200 | 357,161,302 | 355,392,545 |
| `orders` | 800 | 1,617,588,508 | 1,220,854,500 |
| `orders` | 1600 | 4,189,087,033 | 2,385,922,604 |
| `steps` | 20 | 166,851,732 | 341,112,815 |
| `steps` | 40 | 302,396,930 | 981,985,148 |
| `steps` | 80 | 669,700,152 | 3,355,652,348 |

The resident `orders` run is quadratic. That is the re-park cost of issue
#3166. The cold `steps` run replays each pair once per later pair.

Inclusive rows. The rows nest:

| Function | `orders` N=800 resident | `orders` N=800 cold | `steps` N=80 cold |
|---|---:|---:|---:|
| `stored_dag::workflow::handle` | 11.30% | 24.64% | 74.87% |
| `dag::run_unified_dag` | 11.25% | 24.51% | 37.98% |
| `DagTask::dispatch_decision` | 6.38% | 14.50% | 32.17% |
| `dag_expr::Condition::run` | 4.52% | 10.19% | 22.84% |
| `StoredDagDocument::compile` | 0.08% | 0.13% | 20.92% |
| `StoredDagDocument::canonical_json` | 0.01% | 0.02% | 4.89% |

Top self entries of the cold `steps` run at N=80:

| Self entry | `Ir` | Share |
|---|---:|---:|
| `_int_malloc` | 437,421,374 | 13.04% |
| `_int_free` | 343,320,317 | 10.23% |
| `malloc` | 222,593,828 | 6.63% |
| `sha2::sha256::compress` (software path) | 169,881,340 | 5.06% |
| `free` | 142,065,532 | 4.23% |
| `malloc_consolidate` | 118,335,300 | 3.53% |
| `memcpy` | 112,384,336 | 3.35% |
| `Value::serialize` into a Rhai `Dynamic` | 78,106,320 | 2.33% |
| `btree::map::IntoIter::dying_next` | 77,247,821 | 2.30% |
| `String::clone` | 70,709,118 | 2.11% |

Heap totals, dhat, whole program:

| Shape | N | Mode | Bytes | Blocks |
|---|---:|---|---:|---:|
| `orders` | 800 | resident | 1,361,861,025 | 1,151,013 |
| `orders` | 800 | cold | 1,047,958,005 | 1,013,098 |
| `steps` | 40 | resident | 138,551,458 | 264,178 |
| `steps` | 40 | cold | 260,364,171 | 1,392,668 |

Share of the heap blocks below `DagTask::dispatch_decision`: 15.03%, 29.87%,
9.04% and 36.87%, in the order of the rows.

## Hypothesis

One `when` check copied each upstream output up to three times:

1. `dispatch_decision` cloned each output into a new `Vec<Value>`.
2. `dag_expr::bind` converted each clone to a Rhai `Dynamic`.
3. `bind` cloned that `Dynamic`. The node name took one copy and the
   `upstream` map took the other.

A usual text, such as `list_3.items.len() > 0`, reads one name and never
reads `upstream`. So copies 1 and 3 have no reader. A replay evaluates each
condition again, so a cold run pays for them once per decision.

## Change

- `DagCondition` keeps a condition text as a `Condition`, not as a closure.
  `dispatch_decision` lends it the outputs, with no clone.
- A closure with one upstream borrows its output as a slice of one. A closure
  with more upstreams still gets a cloned slice, because its signature is
  public.
- `bind` converts an output for a name only when the text contains that name.
  It fills the `upstream` map only when the text contains `upstream`. An
  unread name stays in the scope as `()`, because Rhai resolves a name by its
  place in the compile scope.

No result changes. The property test `an_unread_output_changes_no_result`
compares each evaluation with one that binds every output. The walker is
shared code, so Postgres and SQLite both run the change.

## Result

`Ir`, callgrind, whole program, on the same machine in the same session. Totals of repeated runs differ by up to 0.2%:

| Shape | N | Mode | Before | After | Delta |
|---|---:|---|---:|---:|---:|
| `orders` | 200 | resident | 357,161,302 | 343,932,244 | -3.70% |
| `orders` | 800 | resident | 1,617,588,508 | 1,565,936,222 | -3.19% |
| `orders` | 1600 | resident | 4,189,087,033 | 4,095,085,768 | -2.24% |
| `orders` | 200 | cold | 355,392,545 | 330,969,907 | -6.87% |
| `orders` | 800 | cold | 1,220,854,500 | 1,123,881,832 | -7.94% |
| `orders` | 1600 | cold | 2,385,922,604 | 2,189,127,699 | -8.25% |
| `steps` | 20 | resident | 166,851,732 | 163,145,087 | -2.22% |
| `steps` | 40 | resident | 302,396,930 | 294,954,450 | -2.46% |
| `steps` | 80 | resident | 669,700,152 | 654,953,926 | -2.20% |
| `steps` | 20 | cold | 341,112,815 | 306,776,496 | -10.07% |
| `steps` | 40 | cold | 981,985,148 | 857,214,067 | -12.71% |
| `steps` | 80 | cold | 3,355,652,348 | 2,883,307,754 | -14.08% |

Heap, dhat, whole program:

| Shape | N | Mode | Bytes before | After | Delta | Blocks before | After | Delta |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| `orders` | 800 | resident | 1,361,861,025 | 1,350,252,740 | -0.85% | 1,151,013 | 1,058,151 | -8.07% |
| `orders` | 800 | cold | 1,047,958,005 | 1,027,613,312 | -1.94% | 1,013,098 | 850,583 | -16.04% |
| `steps` | 40 | resident | 138,551,458 | 136,905,145 | -1.19% | 264,178 | 251,258 | -4.89% |
| `steps` | 40 | cold | 260,364,171 | 224,953,623 | -13.60% | 1,392,668 | 1,114,888 | -19.95% |

`DagTask::dispatch_decision` itself, inclusive `Ir`:

| Run | Before | After | Delta |
|---|---:|---:|---:|
| `orders` N=800 resident | 103,279,221 | 50,706,282 | -50.90% |
| `orders` N=800 cold | 176,976,745 | 88,737,356 | -49.86% |
| `steps` N=80 cold | 1,079,627,999 | 569,282,604 | -47.27% |

A resident run gains less, because it evaluates each condition once.

## Ideas, not implemented

| Idea | Upper bound | Why not here |
|---|---|---|
| Keep the built DAG of a document between cold decisions, by its hash | `StoredDagDocument::compile`, 24.02% of the cold `steps` run at N=80 after the change | Done later. See [the cache](performance-stored-dag-cache.md). |
| Encode the document once per decision. `content_hash` and `compile` each encode it | About half of `canonical_json`, 4.89% of the same run before the change | The cache now skips both on a hit. |
| Convert only the fields that a condition reads | The rest of `dispatch_decision`, 19.74% of the same run after the change | It needs the Rhai syntax tree, which is behind the `internals` feature. |
