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

Measured 2026-12-25 at `dd553d2` (Rust 1.100.1, valgrind-3.22.0, 4 logical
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
