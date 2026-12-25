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

## Change

- `Window` (`src/window.rs`) holds the messages of a run and the sum of their
  JSON sizes. A push measures the new message. No method changes a message in
  place, so the sum cannot become old.
- `measured_request` encodes the request with an empty list, then adds the
  size of the window.
- `round_budget` adds the size of the placeholder answers to the size of the
  window. It clones no transcript.

The size must equal the size of the encoded request, byte for byte. A recorded
run near the cap replays another stop otherwise. Three checks hold that:

- The property test `the_size_equals_the_encoded_size` compares the size with
  the encoded list, for each way to build a window.
- `a_round_budget_starts_at_the_size_of_the_whole_next_request` compares the
  budget with the whole encoded request.
- `measured_request` has a `debug_assert_eq!` against the encoded request, so
  each test that runs the loop checks each turn.

## Measurement

Same host, same session, same harness, same recorded histories. "Total" is the
change of the whole program.

| Shape | N | Counter | Before `Ir` | After `Ir` | Delta | Total |
|---|---:|---|---:|---:|---:|---:|
| `loop` `delta` | 25 | replay | 19,344,014 | 10,097,915 | -47.80% | -38.88% |
| `loop` `delta` | 50 | replay | 61,527,570 | 24,543,578 | -60.11% | -53.15% |
| `loop` `delta` | 100 | replay | 216,975,587 | 67,256,880 | -69.00% | -64.62% |
| `loop` `delta` | 200 | replay | 810,150,085 | 205,760,108 | -74.60% | -71.97% |
| `loop` `delta` | 400 | replay | 3,238,192,023 | 701,301,743 | -78.34% | -76.94% |
| `loop` `full` | 100 | replay | 353,329,397 | 202,823,368 | -42.60% | -31.28% |
| `durable` `tool` | 50 | replay | 265,398,281 | 236,201,502 | -11.00% | -8.90% |
| `durable` `tool` | 200 | replay | 2,158,047,180 | 1,931,999,692 | -10.47% | -8.24% |
| `durable` `chat` | 200 | replay | 1,232,754,155 | 1,236,610,491 | +0.31% | +0.24% |
| `record` `delta` | 50 | total | 2,450,024,878 | 1,155,252,992 | -52.85% | -52.85% |

The replay of `loop` `delta` grew 4.00 times from N=200 to N=400. It now grows
3.41 times. One clone and one drop of the window per turn stay, so it is still
quadratic, with a smaller factor.

`durable` `chat` costs 0.31% more. An op of that shape makes one model turn and
no tool round, so it measured its window once before too.

`dhat`, whole program:

| Shape | N | Heap bytes before | After | Delta | Blocks before | After | Delta |
|---|---:|---:|---:|---:|---:|---:|---:|
| `loop` `delta` | 100 | 68,592,371 | 20,337,340 | -70.35% | 175,675 | 108,805 | -38.06% |
| `loop` `full` | 100 | 140,538,167 | 92,283,136 | -34.34% | 512,236 | 445,366 | -13.05% |
| `durable` `tool` | 50 | 61,489,176 | 51,166,230 | -16.79% | 227,515 | 219,206 | -3.65% |

The peak heap does not change in any row.

### A live run on SQLite

[`agent_sqlite_drive_profile`](performance-agent-sqlite-drive.md) drives a whole
live agent on a database file, with its commits. Before is `c4da5ee`. After is
the same commit with this change. The hash seed is random here, which moves a
total by about 0.1%.

| Shape | N | Before `Ir` | After `Ir` | Delta |
|---|---:|---:|---:|---:|
| `loop` | 50 | 321,017,778 | 281,825,942 | -12.21% |
| `loop` | 100 | 1,042,548,574 | 884,182,766 | -15.19% |
| `session` | 25 | 1,748,694,429 | 1,448,213,669 | -17.18% |
| `session` | 50 | 10,533,104,674 | 8,089,626,261 | -23.20% |

`dhat`, `session`, N=25: heap bytes 489,894,602 to 389,457,496
(-20.50%), blocks 1,806,408 to 1,707,371 (-5.48%). The peak is equal.

## Ideas, not implemented

Idea 1 shipped. See [the window page](performance-agent-window-share.md).

1. **Borrow the window for a delta turn.** `measured_request` still clones the
   window, and `send_turn` drops it when the turn sends only the new messages.
   `measured_request` is 28.61% of the N=100 replay after this change. The
   `KeptWindow` of a durable agent takes that window, so the two must share it.
2. **Carry the window across the ops of a durable agent.** Each op measures its
   whole window one time, because the state holds a plain list. That is
   1,065,857,545 `Ir`, 13.18% of the live `session` at N=50.

## Reproduce

Record the histories with the harness, then replay the same files with each
build. The [durable agent page](performance-durable-agent-replay.md) shows the
`getrandom` shim that fixes the hash seed (`$FIX`).

```bash
cargo bench -p autumn-harvest-agent --bench agent_loop_replay_profile \
  --bench durable_agent_replay_profile --no-run
BIN=target/release/deps/agent_loop_replay_profile-<hash>
export AGENT_LOOP_REPLAY_PROFILE_N=100
AGENT_LOOP_REPLAY_PROFILE_RECORD=delta-100.json "$BIN"
AGENT_LOOP_REPLAY_PROFILE_HISTORY=delta-100.json LD_PRELOAD=$FIX valgrind \
  --tool=callgrind --branch-sim=no --cache-sim=no --callgrind-out-file=cg.out "$BIN"
callgrind_annotate --inclusive=yes cg.out | grep 'profile::replay'
AGENT_LOOP_REPLAY_PROFILE_HISTORY=delta-100.json LD_PRELOAD=$FIX valgrind \
  --tool=dhat --dhat-out-file=dhat.json "$BIN"
```

Check out the baseline commit for the before numbers, and the change commit
for the after numbers.
