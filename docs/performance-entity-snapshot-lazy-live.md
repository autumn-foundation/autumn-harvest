# Entity snapshot replay: the live snapshot that a replay drops

This page measures idea 1 of the
[entity snapshot replay profile](performance-entity-snapshot-replay.md#ideas-not-implemented).
The loop of `Entity::run` records a state snapshot at the start of each run
and after each op. `record_snapshot` (`crates/autumn-harvest/src/entity.rs`)
serializes the state to a live `Value` first. It then calls
`WorkflowContext::record_entity_snapshot`
(`crates/autumn-harvest/src/context/workflow/history.rs`). In a replay that
call returns the recorded snapshot and drops the live one unread. So each
replayed op serializes the whole state once for nothing, and frees it.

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
for layout in interleaved batched; do
  for shape in counter cart; do
    for n in 50 200 800; do
      export ENTITY_SNAPSHOT_REPLAY_PROFILE_LAYOUT=$layout ENTITY_SNAPSHOT_REPLAY_PROFILE_SHAPE=$shape \
        ENTITY_SNAPSHOT_REPLAY_PROFILE_N=$n ENTITY_SNAPSHOT_REPLAY_PROFILE_HISTORY=$shape-$layout-$n.json
      ENTITY_SNAPSHOT_REPLAY_PROFILE_MODE=record "$BIN"
      valgrind --tool=callgrind --branch-sim=no --cache-sim=no \
        --toggle-collect='entity_snapshot_replay_profile::replay' \
        --callgrind-out-file="cg.$shape.$layout.$n" "$BIN"
    done
  done
done
export ENTITY_SNAPSHOT_REPLAY_PROFILE_LAYOUT=interleaved ENTITY_SNAPSHOT_REPLAY_PROFILE_SHAPE=cart \
  ENTITY_SNAPSHOT_REPLAY_PROFILE_N=800 ENTITY_SNAPSHOT_REPLAY_PROFILE_HISTORY=cart-interleaved-800.json
callgrind_annotate --inclusive=yes --tree=calling cg.cart.interleaved.800
valgrind --tool=dhat --dhat-out-file=dhat.json "$BIN"
```

`--toggle-collect` counts only the bench function `replay`. It leaves out the
file read, its decode and the history check. The `cart` recording at N=800
takes about 2.5 minutes outside valgrind. The tables below leave out
`batched` at N=50.

## Baseline

Measured on `trunk-dev` at `578b7f0`. Host: 4 logical CPUs,
valgrind-3.22.0, Rust 1.99.1, measured 2026-12-15.

| Shape | Layout | N | `replay` `Ir` |
| ----- | ------ | -: | ------------: |
| cart | interleaved | 50 | 21,735,256 |
| cart | interleaved | 200 | 342,407,808 |
| cart | interleaved | 800 | 2,373,973,746 |
| cart | batched | 200 | 344,304,150 |
| cart | batched | 800 | 2,368,646,741 |
| counter | interleaved | 50 | 1,239,392 |
| counter | interleaved | 200 | 5,055,974 |
| counter | interleaved | 800 | 19,158,700 |
| counter | batched | 200 | 5,676,081 |
| counter | batched | 800 | 22,586,336 |

The profile page measured 2,495,319,396 `Ir` for the cart headline. Later
merges moved it to 2,373,973,746.

### Where the cart replay spends (interleaved, N=800)

The rows are inclusive and nest, so they do not sum.

| Function | Calls | Inclusive `Ir` | Share of `replay` |
| -------- | ----: | -------------: | ----------------: |
| `record_snapshot` | 801 | 1,148,980,282 | 48.40% |
| `serialize_field::<&Cart>` of the live snapshot | 801 | 371,970,049 | 15.67% |
| `serialize_field::<&EntityStats>` of the live snapshot | 801 | 1,965,434 | 0.08% |
| `record_entity_snapshot` | 801 | 467,400,633 | 19.69% |
| `match_entity_snapshot` (clones the recorded value) | 801 | 288,301,817 | 12.14% |
| The drop of the unused live snapshot, in `record_entity_snapshot` | 801 | 178,939,417 | 7.54% |
| The decode of the recorded snapshot | 801 | 272,835,496 | 11.49% |
| `Published::of` | 801 | 394,949,019 | 16.64% |
| `checkpoint_due` | 800 | 204,949,004 | 8.63% |

The live snapshot and its drop are 552,874,900 `Ir`, 23.29% of the
replay. Every recorded snapshot matched, so the replay used none of them.

`dhat`, whole process, cart, interleaved, N=800: 672,791,924 bytes in
5,284,867 blocks. Peak: 215,688,353 bytes in 2,006,951 blocks.

## Hypothesis

`record_entity_snapshot` reads a live value only at the frontier. Pass a
closure that builds it, and call the closure only there. A replayed op then
serializes no live snapshot and frees none. The bound is 23.29% of the cart
replay. The recorded history and the replayed state do not change.

## Change

`record_entity_snapshot` takes `live: impl FnOnce() -> HarvestResult<Value>`
in place of a built `Value`. The `Matched` arm returns the recorded value and
does not call `live`. A replay of a value that a cancelled scope captured
does not call it either. The frontier calls it once and records the result,
as before. The `NotRecorded` and `Diverged` arms record nothing, but they
still call `live`. So a state that does not serialize fails there as it did
before. Only a replay that matched a recorded snapshot skips the
serialization. The live run recorded that snapshot, so the same state
serialized then.

`a_replayed_snapshot_builds_no_live_value` in `entity.rs` checks that the
replay calls the closure zero times and the frontier calls it once. The
other entity and cancellation-scope unit tests pass unchanged.

## After

Same harness, same machine, same session.

| Shape | Layout | N | `Ir` before | `Ir` after | Delta |
| ----- | ------ | -: | ----------: | ---------: | ----: |
| cart | interleaved | 50 | 21,735,256 | 15,607,506 | -28.19% |
| cart | interleaved | 200 | 342,407,808 | 247,594,537 | -27.69% |
| cart | interleaved | 800 | 2,373,973,746 | 1,707,569,723 | -28.07% |
| cart | batched | 200 | 344,304,150 | 248,456,779 | -27.84% |
| cart | batched | 800 | 2,368,646,741 | 1,709,216,077 | -27.84% |
| counter | interleaved | 50 | 1,239,392 | 1,059,688 | -14.50% |
| counter | interleaved | 200 | 5,055,974 | 4,355,137 | -13.86% |
| counter | interleaved | 800 | 19,158,700 | 16,376,334 | -14.52% |
| counter | batched | 200 | 5,676,081 | 4,952,142 | -12.75% |
| counter | batched | 800 | 22,586,336 | 19,705,614 | -12.75% |

The cart saving is 666,404,023 `Ir`, more than the bound of 552,874,900.
`record_snapshot` falls from 1,148,980,282 to 530,889,425 `Ir`.
`Published::of` falls from 394,949,019 to 362,189,564 `Ir`, with no change
to its code. With fewer blocks on the heap, `malloc` and `free` cost less
for each call that remains. The split between rows moves with the heap
layout, so read the totals, not the rows.

`dhat`, whole process, cart, interleaved, N=800. The process also decodes
the 14.8 MB history file, so the replay share of the delta is larger.

| Counter | Before | After | Delta |
| ------- | -----: | ----: | ----: |
| Total blocks | 5,284,867 | 4,294,556 | -18.74% |
| Total bytes | 672,791,924 | 567,551,168 | -15.64% |
| Peak bytes | 215,688,353 | 215,551,187 | -0.06% |

Both the instruction delta and the allocation delta clear their floors.

## What is left

The profile page lists the other ideas. Publishing the query view lazily is
now the largest: `Published::of` is 21.21% of the cart replay. The clone in
`match_entity_snapshot` is 16.49%.
