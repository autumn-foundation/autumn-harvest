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

## Change

- `send_turn` moves the window of a delta turn into a `KeptWindow`, next to
  its digest. It dropped that window before.
- `AgentState` holds the `KeptWindow` from one op to the next, in memory only
  (`#[serde(skip)]`).
- A replay replaces the state after each op with its decoded snapshot. The
  hidden hook `Entity::carry_unrecorded` moves the `KeptWindow` over.
- `Sent::is_prefix_of_with` compares the messages when the digest of the
  `KeptWindow` is the digest that it checks. In each other case it hashes, as
  before.
- `agent_entity` builds the entity in its own frame. The `agent` walk of the
  stack budget test needs 442 KiB. It needed 445 KiB before, of 448 KiB.

The answer is the same as the answer of the hash, so the recorded history
does not change. The compare is strict: `0.0` and `-0.0` are equal numbers
with different JSON texts, so it reads them as different.
`a_compare_with_the_kept_window_gives_the_answer_of_the_hash` compares each
pair of 18 messages both ways.

A `Mutex` beside the handler can hold the window too. `harvest-verify` cannot
prove the `agent` workflow then. The state field and the hook keep each
workflow of the crate proven.

## Measurement

Same host, same session, same harness.

| Shape | N | Before `Ir` | After `Ir` | Delta |
|---|---:|---:|---:|---:|
| `session` | 10 | 299,515,434 | 232,020,749 | -22.53% |
| `session` | 25 | 2,864,071,771 | 1,854,069,696 | -35.26% |
| `session` | 50 | 19,110,895,541 | 11,171,744,627 | -41.54% |
| `session` | 75 | 60,457,196,035 | 40,612,943,138 | -32.82% |
| `loop` | 50 | 321,709,671 | 321,038,651 | -0.21% |
| `loop` | 100 | 1,045,794,245 | 1,042,630,366 | -0.30% |

At N=50 `chain` falls from 8,785,322,183 to 805,321,353 `Ir`, -90.83%. The
rest of it hashes the new messages of each turn, and the window that the model
activity reads. A `loop` run has one segment, so it has no past prefix to
check.

`dhat`, `session`, N=25: heap bytes 563,854,280 to 527,631,712 (-6.42%),
blocks 1,924,856 to 1,835,296 (-4.65%). Peak heap goes from 13,061,960 to
13,123,154 bytes (+0.47%), because the run now holds the last window.

Past N=50 the trim changes the prefix at each op. The compare then stops at
the first message. The next turn still hashes the whole window for its full
form, so the saving is smaller at N=75.

The random hash seed of `std` maps moves a total by about 0.1%. Two baseline
runs at N=50 gave 19,124,988,191 and 19,110,895,541 `Ir`.

## Ideas, not implemented

Idea 1 shipped in part: a round encodes no old message now. See
[the request measure page](performance-agent-request-measure.md).

1. **Measure a request without a copy.** `sized_request` and `round_budget`
   clone the transcript and encode it to count its bytes. They cost
   4,432,394,126 `Ir`, 39.68% of the run after this change. The
   [`agent_loop` page](performance-agent-loop-replay.md#ideas-not-implemented)
   describes the fix.
2. **Keep an agent turn resident.** A turn that races an activity against a
   signal could stay in memory. Each message then replays the session once or
   not at all, in place of three times. This changes the resident rules of
   the engine, so it needs a decision.
3. **Keep the digest across a trim.** See idea 3 of the
   [durable agent page](performance-durable-agent-replay.md#ideas-not-implemented).

## Reproduce

```bash
cargo bench -p autumn-harvest-agent --features sqlite \
  --bench agent_sqlite_drive_profile --no-run
BIN=target/release/deps/agent_sqlite_drive_profile-<hash>
AGENT_SQLITE_DRIVE_SHAPE=session AGENT_SQLITE_DRIVE_N=50 valgrind \
  --tool=callgrind --branch-sim=no --cache-sim=no \
  --toggle-collect='*agent_sqlite_drive_profile::drive*' \
  --callgrind-out-file=cg.out "$BIN"
callgrind_annotate --inclusive=yes cg.out | grep transcript::chain
AGENT_SQLITE_DRIVE_SHAPE=session AGENT_SQLITE_DRIVE_N=25 valgrind \
  --tool=dhat --dhat-out-file=dhat.json "$BIN"
```

N=50 takes about two minutes. Check out the baseline commit for the before
numbers, and the change commit for the after numbers.
