# The window of an agent delta turn: no copy per turn

This page profiles the message list that each agent turn copies. A run in the
delta form sends only its new messages, but it first copied its whole window.
The size check of the same requests is on the
[request measure page](performance-agent-request-measure.md).

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or a `dhat` allocation count. Wall-clock timing
is not admissible evidence on this shared-vCPU machine.

## Workload

Three existing benches drive the public entry points of an agent run.

- `loop`: [`agent_loop_replay_profile`](../crates/autumn-harvest-agent/benches/agent_loop_replay_profile.rs)
  replays one recorded run of N tool rounds. Each tool result holds 1,024
  bytes. A worker makes this replay for each cold decision.
- `durable`: [`durable_agent_replay_profile`](../crates/autumn-harvest-agent/benches/durable_agent_replay_profile.rs)
  replays a durable agent with N user messages.
- `live`: [`agent_sqlite_drive_profile`](../crates/autumn-harvest-agent/benches/agent_sqlite_drive_profile.rs)
  drives a whole live agent on a SQLite file, with its commits. `session` has
  N user messages, and `loop` has N tool rounds.

## Baseline

Measured 2026-12-25 at `dd553d2` (Rust 1.99.1, valgrind-3.22.0, 4 logical
CPUs). The hash seed is fixed. "Replay" is the inclusive cost of the bench
function `replay`.

| Shape | N | Total `Ir` | Replay `Ir` |
|---|---:|---:|---:|
| `loop` `delta` | 25 | 14,557,771 | 10,125,434 |
| `loop` `delta` | 50 | 32,577,361 | 24,538,120 |
| `loop` `delta` | 100 | 81,880,823 | 67,179,733 |
| `loop` `delta` | 200 | 234,162,748 | 204,496,969 |
| `loop` `delta` | 400 | 752,153,142 | 693,640,225 |
| `loop` `full` | 100 | 330,530,743 | 202,523,492 |
| `durable` `tool` | 50 | 179,903,595 | 118,243,816 |
| `durable` `tool` | 200 | 2,352,456,746 | 1,769,542,538 |
| `durable` `chat` | 200 | 1,356,497,591 | 1,061,824,375 |
| `live` `loop` | 100 | 884,188,191 | |
| `live` `session` | 25 | 1,448,594,829 | |
| `live` `session` | 50 | 8,089,511,449 | |

`dhat`, whole program:

| Shape | N | Heap bytes | Blocks | Peak bytes |
|---|---:|---:|---:|---:|
| `loop` `delta` | 100 | 20,350,952 | 109,005 | 2,276,928 |
| `loop` `full` | 100 | 92,283,148 | 445,366 | 42,151,608 |
| `durable` `tool` | 50 | 43,346,021 | 203,985 | 15,043,427 |
| `live` `session` | 25 | 389,457,496 | 1,707,371 | 13,123,154 |

The target, inclusive, as a share of the whole program:

| Shape | N | `measured_request` | Drop of the `KeptWindow` | Sum |
|---|---:|---:|---:|---:|
| `loop` `delta` | 100 | 23.16% | 13.56% | 36.72% |
| `loop` `delta` | 400 | 40.80% | 24.72% | 65.52% |
| `durable` `tool` | 50 | 5.41% | 3.01% | 8.42% |
| `live` `session` | 50 | 9.14% | 4.45% | 13.59% |

At `loop` `delta`, N=100, `measured_request` also makes 52.42% of the heap
bytes and 60.97% of the blocks. The top self costs there are `_int_malloc`
(19.97%), SHA-256 (10.12%), `_int_free` (9.01%), `malloc` (5.80%) and JSON
string escaping (4.99%).

## Hypothesis

`measured_request` clones the window into each request. `send_turn` takes that
clone out again, copies the new messages into the delta, and keeps the clone
as the `KeptWindow` for the prefix check of the next segment. So a run of N
rounds makes N copies of a growing list, and drops N - 1 of them unread. Only
the last one can have a reader. A segment only adds to its window after a
turn, so the sent window is a prefix of the messages of the run. The segment
can cut the kept window from those messages when it ends. The bound is the
sum in the table above.

## Change

- `measured_request` returns the request with an empty message list. It
  already had the size of the window, so the clone had no reader there.
- `send_turn` reads the window of the run. A delta copies the new messages
  only. The full form copies the window, because the request owns its list.
- `Progress::take_kept_window` makes the `KeptWindow` one time, when the
  segment ends. It moves the messages out of the run and drops those after the
  sent window.

The kept window must hold the exact messages of its digest. A wrong one would
make the next turn a delta on a window that the run never sent. A segment that
fails before its prefix check has another list, so `sent_is_prefix` guards the
move. Such a segment keeps the window that it got. A debug build also hashes
the messages at that point, so each agent test checks the rule.

A segment that ends after a full turn now keeps its window too. Before, only a
delta turn did. The next segment then compares the window in place of a hash.
The answer of the check is the same.

The recorded history does not change. The two builds record byte-identical
`loop` histories. The `durable` histories differ in clock values only: the
incarnation id, the run ids made from it, and `last_active_ms`.

## Results

The same host, session, histories and hash seed. Before is the baseline.

| Shape | N | Before `Ir` | After `Ir` | Total | Replay |
|---|---:|---:|---:|---:|---:|
| `loop` `delta` | 25 | 14,557,771 | 12,387,035 | -14.91% | -21.51% |
| `loop` `delta` | 50 | 32,577,361 | 23,770,992 | -27.03% | -35.88% |
| `loop` `delta` | 100 | 81,880,823 | 46,621,487 | -43.06% | -52.47% |
| `loop` `delta` | 200 | 234,162,748 | 92,263,029 | -60.60% | -69.38% |
| `loop` `delta` | 400 | 752,153,142 | 183,669,997 | -75.58% | -81.98% |
| `loop` `full` | 100 | 330,530,743 | 330,691,545 | +0.05% | +0.08% |
| `durable` `tool` | 50 | 179,903,595 | 162,204,052 | -9.84% | -14.97% |
| `durable` `tool` | 200 | 2,352,456,746 | 2,278,622,828 | -3.14% | -4.17% |
| `durable` `chat` | 200 | 1,356,497,591 | 1,055,620,389 | -22.18% | -28.34% |
| `live` `loop` | 100 | 884,188,191 | 847,350,521 | -4.17% | |
| `live` `session` | 25 | 1,448,594,829 | 1,286,402,596 | -11.20% | |
| `live` `session` | 50 | 8,089,511,449 | 6,844,564,922 | -15.39% | |

`loop` `full` sends its whole window each turn, so it still copies it.

`dhat`, whole program:

| Shape | N | Heap bytes before | After | Delta | Blocks before | After | Delta |
|---|---:|---:|---:|---:|---:|---:|---:|
| `loop` `delta` | 100 | 20,350,952 | 9,712,757 | -52.27% | 109,005 | 42,655 | -60.87% |
| `loop` `full` | 100 | 92,283,148 | 92,283,148 | +0.00% | 445,366 | 445,366 | +0.00% |
| `durable` `tool` | 50 | 43,346,021 | 38,614,768 | -10.92% | 203,985 | 171,092 | -16.13% |
| `live` `session` | 25 | 389,457,496 | 346,330,810 | -11.07% | 1,707,371 | 1,402,293 | -17.87% |

The peak heap does not change in the first three rows. It rises by 3,072 bytes
(0.02%) in `live` `session`.

The replay of `loop` `delta` is now linear: N=200 to N=400 costs
2.00 times the instructions. It cost 3.39 times before.

## Ideas, not implemented

1. **Carry the window across the ops of a durable agent.** Each op still
   measures its whole transcript one time. `Window::from` is 1,071,551,182
   `Ir`, 15.66% of the live `session` at N=50 after this change.
2. **Trust the in-memory transcript store.** The model turn activity hashes
   the whole prefix that it reads from the store, to refuse a changed window.
   That is 500,321,264 `Ir`, 56.58% of the live `loop` at N=100. `callgrind`
   runs the software SHA-256, so a CPU with SHA instructions pays less. A
   change here needs a new method on the public `TranscriptStore` trait.

## Reproduce

The [durable agent page](performance-durable-agent-replay.md) shows the
`getrandom` shim that fixes the hash seed (`$FIX`).

```bash
cargo bench -p autumn-harvest-agent --features sqlite \
  --bench agent_loop_replay_profile --bench durable_agent_replay_profile \
  --bench agent_sqlite_drive_profile --no-run
BIN=target/release/deps/agent_loop_replay_profile-<hash>
export AGENT_LOOP_REPLAY_PROFILE_N=100
AGENT_LOOP_REPLAY_PROFILE_RECORD=delta-100.json "$BIN"
AGENT_LOOP_REPLAY_PROFILE_HISTORY=delta-100.json LD_PRELOAD=$FIX valgrind \
  --tool=callgrind --branch-sim=no --cache-sim=no --callgrind-out-file=cg.out "$BIN"
callgrind_annotate --inclusive=yes cg.out | grep 'profile::replay\|measured_request\|KeptWindow'
AGENT_LOOP_REPLAY_PROFILE_HISTORY=delta-100.json LD_PRELOAD=$FIX valgrind \
  --tool=dhat --dhat-out-file=dhat.json "$BIN"
LIVE=target/release/deps/agent_sqlite_drive_profile-<hash>
AGENT_SQLITE_DRIVE_SHAPE=session AGENT_SQLITE_DRIVE_N=50 LD_PRELOAD=$FIX valgrind \
  --tool=callgrind --branch-sim=no --cache-sim=no \
  --toggle-collect='*agent_sqlite_drive_profile::drive*' "$LIVE"
```

Check out the baseline commit for the before numbers, and the change commit
for the after numbers.
