# dag-blast-radius: which activity outage costs a DAG run the most

A circuit breaker trips per activity, and one activity can back many DAG
nodes. This example fails every task of one activity at a time. It applies
each trigger rule, as the worker does, and compares the run with a baseline
in which every task succeeds.

```sh
cargo run -p dag-blast-radius
```

Each `ActivityOutage` lists three sets of tasks:

| Field | Meaning |
|---|---|
| `failed` | The tasks that pass their trigger rule and fail. |
| `lost` | The tasks that succeed in the baseline but not in the outage. |
| `activated` | The tasks that succeed only in the outage, such as a `OneFailed` fallback. |

The outages sort by blast radius, largest first.

- A signal gate dispatches no activity, so it never fails.
- A mapped node fails when its mapped upstream leaves no array. A
  `CollectAll` mapped node survives an outage of its own activity.
- A `condition` reads runtime outputs. The analysis assumes that each
  condition passes, and lists each such task in `conditional`.

The analysis reads only the public DAG API. It sends no SQL and reads no
clock. `cargo test -p dag-blast-radius` runs its unit tests.
