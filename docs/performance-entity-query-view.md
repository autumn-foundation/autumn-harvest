# Entity snapshot replay: the query view that each replayed op publishes

This page measures idea 2 of the
[entity snapshot replay profile](performance-entity-snapshot-replay.md#ideas-not-implemented).
The loop of `Entity::run` (`crates/autumn-harvest/src/entity.rs`) keeps a
view for the state and stats queries. After each op it calls
`Published::of`. That serializes the whole state to a `Value` and drops the
old view. A query reads the view only after the workflow future returns
`Pending` or ends. The query drivers (`executor::drive_query_replay`,
`WorkflowHandle::execute_query_in_process`, the SQLite query replay and the
test harness) all run the query after the drive stops. So a replay of N ops
builds N views, and no query reads N - 1 of them.

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or a `dhat` allocation count. Wall-clock
timing is not admissible evidence on this shared-vCPU machine.

## Workload

[`benches/entity_snapshot_replay_profile.rs`](../crates/autumn-harvest/benches/entity_snapshot_replay_profile.rs)
replays a recorded entity history through `executor::run_workflow`. That is
the cold decision of a worker after a cache miss, an owner disk-cache hit or
a declined resident. The
[profile page](performance-entity-snapshot-replay.md#workload) describes the
`counter` and `cart` shapes and the two layouts. The cart state grows to
20 KB with 200 items.

```bash
BIN=$(cargo bench -p autumn-harvest --features testing \
  --bench entity_snapshot_replay_profile --no-run --message-format=json 2>/dev/null \
  | jq -r 'select(.reason=="compiler-artifact" and .target.name=="entity_snapshot_replay_profile") | .executable')
for spec in cart:interleaved:50 cart:interleaved:200 cart:interleaved:800 \
  cart:batched:800 counter:interleaved:800 counter:batched:800; do
  IFS=: read -r shape layout n <<< "$spec"
  export ENTITY_SNAPSHOT_REPLAY_PROFILE_LAYOUT=$layout ENTITY_SNAPSHOT_REPLAY_PROFILE_SHAPE=$shape \
    ENTITY_SNAPSHOT_REPLAY_PROFILE_N=$n ENTITY_SNAPSHOT_REPLAY_PROFILE_HISTORY=$shape-$layout-$n.json
  ENTITY_SNAPSHOT_REPLAY_PROFILE_MODE=record "$BIN"
  valgrind --tool=callgrind --branch-sim=no --cache-sim=no \
    --toggle-collect='entity_snapshot_replay_profile::replay' \
    --callgrind-out-file="cg.$shape.$layout.$n" "$BIN"
done
export ENTITY_SNAPSHOT_REPLAY_PROFILE_LAYOUT=interleaved ENTITY_SNAPSHOT_REPLAY_PROFILE_SHAPE=cart \
  ENTITY_SNAPSHOT_REPLAY_PROFILE_N=800 ENTITY_SNAPSHOT_REPLAY_PROFILE_HISTORY=cart-interleaved-800.json
callgrind_annotate --inclusive=yes --tree=calling cg.cart.interleaved.800
valgrind --tool=dhat --dhat-out-file=dhat.json "$BIN"
```

## Baseline

`trunk-dev` at `b2d26a3`, measured 2026-12-16. The `Ir` column is the
inclusive cost of `replay` only.

| Shape | Layout | N | `Ir` |
| ----- | ------ | -: | ---: |
| cart | interleaved | 50 | 15,847,283 |
| cart | interleaved | 200 | 250,967,975 |
| cart | interleaved | 800 | 1,730,652,017 |
| cart | batched | 800 | 1,732,339,830 |
| counter | interleaved | 800 | 16,761,574 |
| counter | batched | 800 | 20,133,259 |

The direct callees of the entity loop, cart, interleaved, N=800:

| Callee | Calls | Inclusive `Ir` | Share of `replay` |
| ------ | ----: | -------------: | ----------------: |
| `record_snapshot` | 801 | 530,851,673 | 30.67% |
| `Published::of` | 801 | 362,189,564 | 20.93% |
| `checkpoint_due` | 800 | 228,121,542 | 13.18% |
| `drop_glue::<Value>`, the old view | 800 | 177,398,988 | 10.25% |
| `boxed`, the handler and its state copy | 800 | 130,553,391 | 7.54% |
| `__rust_dealloc`, the old state | 280,599 | 37,252,362 | 2.15% |

The view and the drop of the old view are 539,588,552 `Ir`, 31.18% of the
cart replay. That is the target. The top self costs of the same run are
allocator work: `_int_malloc` 18.22%, `_int_free` 13.57%,
`malloc_consolidate` 8.22%, `malloc` 5.76% and `free` 5.29%. The escape of
JSON strings is 6.51%.

`dhat`, whole process, cart, interleaved, N=800. The process also decodes
the 14.8 MB history file.

| Counter | Value |
| ------- | ----: |
| Total blocks | 4,294,556 |
| Total bytes | 567,551,168 |
| Peak bytes | 215,551,187 |

Host: 4 logical CPUs, valgrind-3.22.0.
