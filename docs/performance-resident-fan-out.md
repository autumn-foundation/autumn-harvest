# Resident resume of a wide fan-out on the SQLite runtime

A fan-out workflow starts `N` activities in one decision and joins them.
On `SqliteRuntime` all `N` results then land in one delta. A resident
workflow resumes that delta as one step per result (issue #2008, risk
R10). Each step parks every unresolved sibling again. This page measures
that path.

Baseline at `trunk-dev` `3cebe80`. The [change](#change) below sizes the
re-park lists once: -30.69% heap bytes at N=400, -7.35% `Ir` at N=800.
Issue #3166 tracks the quadratic term.

## Workload

[`benches/fan_out_drive_profile.rs`](../crates/autumn-harvest-sqlite/benches/fan_out_drive_profile.rs)
is new. It starts one `fan_out_workflow` on an in-memory `SqliteRuntime`.
The workflow joins `FAN_OUT_PROFILE_N` calls of `execute_activity_raw`
with `try_join_all`. Each call carries the ~230-byte order payload of
`runtime_drive_profile.rs`. The harness drives the run with
`run_until_blocked` until it completes. `FAN_OUT_PROFILE_RESIDENT=0` turns
resident workflows off, so each decision replays cold.

```bash
BIN=$(cargo bench -p autumn-harvest-sqlite --bench fan_out_drive_profile \
  --no-run --message-format=json | jq -r 'select(.executable != null) | .executable')
for n in 200 400 800; do
  for r in 1 0; do
    FAN_OUT_PROFILE_RESIDENT=$r FAN_OUT_PROFILE_N=$n valgrind --tool=callgrind \
      --branch-sim=no --cache-sim=no --callgrind-out-file=cg.$n.r$r "$BIN"
  done
done
callgrind_annotate --inclusive=yes cg.800.r1
FAN_OUT_PROFILE_N=400 valgrind --tool=dhat --num-callers=30 \
  --dhat-out-file=dhat.400 "$BIN"
```

## Profile

Total `Ir`, callgrind, whole program:

| N | Resident `Ir` | Cold `Ir` | Resident / cold |
|---:|---:|---:|---:|
| 200 | 177,122,930 | 141,423,368 | 1.25 |
| 400 | 393,093,389 | 249,637,536 | 1.57 |
| 800 | 1,068,557,680 | 468,280,650 | 2.28 |

The cold total grows 1.77x, then 1.88x, per doubling of N. The resident
total grows 2.22x, then 2.72x. So the resident resume is quadratic. The
drain runs every activity in one pass, and one cold cycle then matches
every result. The resident resume runs `N` steps instead. Step `i` parks
`N - i` siblings again, so the run parks about `N²/2` waits.

With 20 runs per point, the two modes cost the same at `N=3` (763.0M
against 763.2M) and at `N=10`. The cold replay is 1.0% cheaper at `N=25`,
3.4% at `N=50` and 10.7% at `N=100`.

Inclusive rows of the resident run at N=800:

| Function | Inclusive `Ir` | Share |
|---|---:|---:|
| `SqliteRuntime::drive_loaded_cycle` | 983,656,261 | 92.05% |
| `worker::drain_ready` | 261,505,928 | 24.47% |
| `WorkflowContext::begin_resident_cycle` | 224,944,338 | 21.05% |
| `WorkflowContext::push_command` | 209,745,507 | 19.63% |
| `ResidentWorkflow::capture` | 148,533,181 | 13.90% |
| `Awaiting::take_from` | 92,686,842 | 8.67% |
| `WorkflowOutcome` drop | 84,500,708 | 7.91% |
| `RawVec<BufferedCommand>::grow_one` | 45,657,007 | 4.27% |
| `executor::classify_cycle` | 37,448,650 | 3.50% |
| `RawVec<WorkflowCommand>::grow_one` | 29,326,115 | 2.74% |

Top self entries at N=800:

| Self entry | `Ir` | Share |
|---|---:|---:|
| `memcpy` | 250,349,093 | 23.43% |
| `_int_malloc` | 83,122,117 | 7.78% |
| `WorkflowContext::push_command` | 50,955,960 | 4.77% |
| `_int_free` | 42,058,733 | 3.94% |
| `sqlite3VdbeExec` | 41,961,146 | 3.93% |
| `Awaiting::take_from` | 28,196,000 | 2.64% |
| `malloc` | 26,315,303 | 2.46% |
| `drive_loaded_cycle` | 22,844,647 | 2.14% |
| `malloc_consolidate` | 22,325,624 | 2.09% |
| `cancellation_scope::route_command` | 16,981,200 | 1.59% |

Dhat at N=400, resident: 212,777,736 bytes in 241,301 blocks. Cold:
63,473,778 bytes in 157,277 blocks. Two sites hold most of the resident
bytes:

| Site | Bytes | Share | Blocks |
|---|---:|---:|---:|
| `push_command` grows the command buffer, from `begin_resident_cycle` | 66,885,760 | 31.4% | 2,688 |
| `step` grows its list of waits, inlined in `drive_loaded_cycle` | 59,450,368 | 27.9% | 2,684 |
| `capture` builds the parked list | 9,289,120 | 4.4% | 2,684 |
| `take_from` makes a closed channel per park | 6,987,288 | 3.3% | 79,401 |

## Hypothesis

Each step builds its list of waits and the command buffer one push at a
time, from empty. A `WorkflowCommand` is large, so each regrowth copies
every wait that the list already holds. The final length of both lists is
known before the first push: the count of parked siblings. One allocation
of that size removes each regrowth and its copy. The bytes of the two
sites should fall by about half, and the `grow_one` rows should go.

This does not change the number of steps or of waits. The quadratic term
stays. See [What is left](#what-is-left).

## Change

`ResidentWorkflow::step` sizes its list of waits and its list of re-parked
ids to the count of unresolved awaits. A step that resolves every await
allocates nothing, as before. `WorkflowContext::begin_resident_cycle` reserves
room for every wait in the command buffer before it pushes them. The
order and content of the commands do not change.

Same harness, same session, callgrind whole program, resident on:

| N | Before `Ir` | After `Ir` | Delta |
|---:|---:|---:|---:|
| 200 | 177,122,930 | 173,514,011 | -2.04% |
| 400 | 393,093,389 | 379,854,392 | -3.37% |
| 800 | 1,068,557,680 | 990,063,935 | -7.35% |

The cold run at N=800 is unchanged: 468,241,173 `Ir`. Both `grow_one`
rows are gone from the resident profile. The sequential drive of
`runtime_drive_profile` at N=200 moves from 167,791,421 to 167,810,293
`Ir` (+0.01%).

Dhat at N=400:

| Counter | Before | After | Delta |
|---|---:|---:|---:|
| Total bytes | 212,777,736 | 147,478,207 | -30.69% |
| Total blocks | 241,301 | 234,781 | -2.70% |
| Command buffer bytes | 66,885,760 | 43,100,864 | -35.56% |
| List of waits bytes | 59,450,368 | 20,428,800 | -65.64% |

## What is left

The resident resume is still quadratic and still costs more than a cold
replay on this shape. At N=800 after the change, `begin_resident_cycle`
is 18.17% of `Ir`, `ResidentWorkflow::capture` 15.01%, `Awaiting::take_from`
9.38% and the `WorkflowOutcome` drop 8.35%. Each one is O(parked) per step.

Issue #3166 lists three options. The first keeps re-parked siblings out of
the command shuttle, so an intermediate step costs O(new commands). The
second declines a resume whose re-park work exceeds a cold replay. The
third drops the closed channel that `take_from` makes per park. Each one
changes the resident protocol or `WorkflowCommand`, so each needs a
design decision.
