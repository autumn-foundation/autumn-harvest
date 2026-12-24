# The size of each agent request: one measure per message

This page profiles the size check of an agent turn. `agent_loop` measures each
request against the request cap before it sends it. It also measures the next
request before it runs a tool round. The replay of the whole run is on the
[`agent_loop` page](performance-agent-loop-replay.md).

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or a `dhat` allocation count. Wall-clock timing
is not admissible evidence on this shared-vCPU machine.

## Workload

Two existing benches replay a recorded run through
`run_workflow_with_state_history_policy_and_caps`. The SQLite runtime calls
that entry point for each cold decision.

- `loop`: [`agent_loop_replay_profile`](../crates/autumn-harvest-agent/benches/agent_loop_replay_profile.rs),
  one run of N tool rounds. Each tool result holds 1,024 bytes.
- `durable`: [`durable_agent_replay_profile`](../crates/autumn-harvest-agent/benches/durable_agent_replay_profile.rs),
  a durable agent with N user messages and a window of 200 messages.
- `record`: `loop` in its record mode. It makes the whole run of N rounds, and
  each decision replays the history so far.

## Baseline

Measured 2026-12-24 at `3d82af8` (Rust 1.99.1, valgrind-3.22.0, 4 logical
CPUs). The hash seed is fixed. "Replay" is the inclusive cost of the bench
function `replay`.

| Shape | N | Total `Ir` | Replay `Ir` |
|---|---:|---:|---:|
| `loop` `delta` | 25 | 23,776,116 | 19,344,014 |
| `loop` `delta` | 50 | 69,565,553 | 61,527,570 |
| `loop` `delta` | 100 | 231,685,401 | 216,975,587 |
| `loop` `delta` | 200 | 839,821,196 | 810,150,085 |
| `loop` `delta` | 400 | 3,295,684,960 | 3,238,192,023 |
| `loop` `full` | 100 | 481,387,431 | 353,329,397 |
| `durable` `tool` | 50 | 328,289,225 | 265,398,281 |
| `durable` `tool` | 200 | 2,749,253,511 | 2,158,047,180 |
| `durable` `chat` | 200 | 1,532,105,379 | 1,232,754,155 |
| `record` `delta` | 50 | 2,450,024,878 | |

`dhat`, whole program:

| Shape | N | Heap bytes | Blocks | Peak bytes |
|---|---:|---:|---:|---:|
| `loop` `delta` | 100 | 68,592,371 | 175,675 | 2,276,924 |
| `loop` `full` | 100 | 140,538,167 | 512,236 | 42,151,604 |
| `durable` `tool` | 50 | 61,489,176 | 227,515 | 15,043,423 |

`loop` `delta`, N=100, inclusive costs, as a share of the replay. The rows
nest:

| Function | `Ir` | Share |
|---|---:|---:|
| `json_len` of a `ModelTurnRequest` (201 calls) | 120,268,667 | 55.43% |
| `workflow::round_budget` | 93,868,596 | 43.26% |
| `workflow::sized_request` | 78,204,910 | 36.04% |
| `Vec<ChatMessage>::clone` | 35,353,883 | 16.29% |
| Drop of the `ModelTurnRequest` in `round_budget` | 13,207,698 | 6.09% |

The top self costs of the whole program are JSON string escaping (43.70%),
`_int_malloc` (10.94%), `_int_free` (5.15%), `memcpy` (4.38%) and SHA-256
(3.58%).

## Hypothesis

Each round encodes the whole transcript to JSON two times, only to count the
bytes. `round_budget` also clones the transcript to add one message to it.
The messages of a transcript never change after they join it. So their sizes
can be kept as a running sum. Each round then encodes only its new messages
and the fixed fields of the request. The bound is `json_len` plus the clone
and the drop in `round_budget`: 151,108,709 `Ir`, 69.64% of the replay.
