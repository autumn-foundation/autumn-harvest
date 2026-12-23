# A live agent run on SQLite: the prefix check of each replayed op

This page profiles a whole live agent run on `SqliteRuntime`. It counts the
decisions, the model turns, the tool calls and the commits. The other agent
pages measure one part: the
[replay of a recorded run](performance-durable-agent-replay.md) or
[one model turn](performance-agent-model-turn.md).

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or a `dhat` allocation count. Wall-clock timing
is not admissible evidence on this shared-vCPU machine.

## Workload

[`benches/agent_sqlite_drive_profile.rs`](../crates/autumn-harvest-agent/benches/agent_sqlite_drive_profile.rs)
opens a database file, registers the agent and drives it through the public
`sqlite` module. The model and the tool are scripted. Each tool result holds
1,024 bytes.

- `loop`: one `agent_loop` run of N tool rounds, then an answer.
- `session`: a durable agent gets N user messages. The bench drives it after
  each message, as a chat server does. Each message makes one tool call, then
  an answer. A message adds four entries to the transcript, so message 50
  fills the default window of 200.

The counts collect inside the bench function `drive` only. The schema build of
the new database is left out.

## Baseline

Measured 2026-12-23 at `3d82af8` (Rust 1.99.1, valgrind-3.22.0, 4 logical
CPUs, no `sha_ni`).

| Shape | N | `Ir` | Growth |
|---|---:|---:|---:|
| `loop` | 25 | 112,162,009 | |
| `loop` | 50 | 321,709,671 | 2.87x |
| `loop` | 100 | 1,045,794,245 | 3.25x |
| `session` | 10 | 299,515,434 | |
| `session` | 25 | 2,864,071,771 | 9.56x |
| `session` | 50 | 19,110,895,541 | 6.67x |
| `session` | 75 | 60,457,196,035 | 3.16x |

The `loop` run stays resident. It makes 102 decisions at N=50 and starts its
handler once.

The `session` run is cubic. At N=50 it makes 251 decisions, and they enter
`run_segment` 3,975 times. About three decisions per message replay each
earlier message from the start. Each replayed message then works on the whole
window. An agent turn races the activity against the interrupt signal
(`model_turn` in `workflow.rs`), and the resident rules keep a lone wait or a
set of activities only. So such a turn replays cold.

`session`, N=50, inclusive costs. The rows nest in `drive_cycle`:

| Function | `Ir` | Share |
|---|---:|---:|
| `executor::drive_cycle` | 18,263,186,817 | 95.56% |
| `transcript::chain` | 8,785,322,183 | 45.97% |
| `workflow::sized_request` | 2,794,093,333 | 14.62% |
| `workflow::round_budget` | 1,672,641,552 | 8.75% |
| `entity::checkpoint_due` | 1,013,632,938 | 5.30% |
| `entity::commit_op` | 940,254,922 | 4.92% |

`session`, N=50, top self costs:

| Function | Self `Ir` | Share |
|---|---:|---:|
| `sha2` `compress` | 7,251,301,908 | 37.94% |
| `serde_json` `format_escaped_str_contents` | 3,786,060,398 | 19.81% |
| `_int_malloc` | 1,481,582,111 | 7.75% |
| `memcpy` | 958,852,601 | 5.02% |
| `_int_free` | 824,585,651 | 4.31% |
| `malloc` | 577,698,394 | 3.02% |

`run_segment` makes 96% of the `chain` cost. The model activity makes the
rest. `chain` is 45.41% of the run at N=75 too.

`dhat`, whole program, `session`, N=25: 563,854,280 bytes in 1,924,856
blocks.

## Hypothesis

`open_segment` asks `Sent::is_prefix_of` whether the new window still starts
with the last sent window. That call encodes and hashes the whole prefix. The
workflow held those same messages in memory at the last turn, and dropped
them. A compare of the two lists gives the same answer. It reads each byte
once, with no JSON text and no SHA-256.
