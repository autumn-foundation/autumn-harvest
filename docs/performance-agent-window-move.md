# `AgentHarness::window`: the window of a turn with no prefix

This page records one change to the agent model turn. A turn with no
`PrefixRef` sends its whole window in `ModelTurnRequest::messages`. That is
the first turn of every run, every turn of a task without `transcript_delta`,
and each retry after `TranscriptPrefixMissing`.
[`AgentHarness::window`](../crates/autumn-harvest-agent/src/harness.rs) took
the messages out of the request, cloned them into the window, and then
dropped the original messages. Nothing read the original messages again.

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or a `dhat` allocation count. Wall-clock timing
is not admissible evidence on this shared-vCPU machine.

## Workload

The existing profile
[`benches/agent_model_turn_profile.rs`](../crates/autumn-harvest-agent/benches/agent_model_turn_profile.rs)
drives T model turns through the public `AgentHarness::model_turn`. The window
grows by an assistant message and a 1,024-byte tool result per turn. At
T=200 it holds 402 messages and 245,821 serialized bytes.
[performance-agent-model-turn.md](performance-agent-model-turn.md#workload)
describes the shapes. This page measures `full`, where each turn sends the
whole window with no prefix, and checks `delta`, where only turn 0 has no
prefix.

```bash
BIN=$(cargo bench -p autumn-harvest-agent --bench agent_model_turn_profile --no-run --message-format=json 2>/dev/null \
  | jq -r 'select(.reason=="compiler-artifact" and .target.name=="agent_model_turn_profile") | .executable')
for shape in full delta; do
  AGENT_MODEL_TURN_PROFILE_SHAPE=$shape AGENT_MODEL_TURN_PROFILE_N=200 valgrind --tool=callgrind \
    --branch-sim=no --cache-sim=no --callgrind-out-file=cg.$shape "$BIN"
  AGENT_MODEL_TURN_PROFILE_SHAPE=$shape AGENT_MODEL_TURN_PROFILE_N=200 valgrind --tool=dhat \
    --dhat-out-file=dhat.$shape "$BIN"
done
callgrind_annotate --inclusive=yes --tree=caller --threshold=99.9 cg.full
```

## Baseline

Measured 2026-12-10 at `5ee13be` (Rust 1.99.1, valgrind-3.22.0, 4 logical
CPUs).

| Shape, T=200 | Program total `Ir` | `model_turn` body `Ir` |
|---|---:|---:|
| `full` | 179,170,220 | 114,151,933 |
| `delta` | 2,226,993,814 | 2,164,310,425 |

A second `full` run gave 179,170,258 `Ir`. The `full` body at T=50 is
8,013,087 `Ir` and at T=100 is 30,155,757 `Ir`.

`full`, T=200, inclusive costs inside the `model_turn` body
(`model_turn_spanned`, which inlines `window`):

| Call | Inclusive Ir | Share of body | Share of program |
|---|---:|---:|---:|
| `Vec<ChatMessage>::clone`, from the body | 46,691,315 | 40.90% | 26.06% |
| `Vec<ChatMessage>::drop`, from the body | 25,855,435 | 22.65% | 14.43% |
| Both | 72,546,750 | 63.55% | 40.49% |

The rest of the program is the profile itself: it clones each request
outside `model_turn` (59,365,684 `Ir`), and the drop of the `ChatRequest`
(35,032,607 `Ir`) frees the window after the model call. Neither is in
`window`.

Top self costs of `full`, T=200: `_int_malloc` 28.62%, `_int_free` 12.65%,
`malloc` 8.14%, `malloc_consolidate` 7.17%, `Vec<ContentPart>::clone`
5.48%, `free` 5.15%, `memcpy` 4.67%. The turn is allocator-bound, and the
clone in `window` is its largest allocator client.

`dhat`, T=200:

| Shape | Total bytes | Total blocks | Peak bytes | Peak blocks |
|---|---:|---:|---:|---:|
| `full` | 79,109,130 | 330,070 | 1,171,737 | 4,826 |
| `delta` | 226,702,530 | 457,865 | 39,378,250 | 164,059 |

## Hypothesis

With no prefix, `window` runs `added.clone()` and drops `added` at the end of
the function. The `remember` digest reads `added` only when there is a
prefix. Moving `added` into the window removes one deep copy of every
message and one free of every message, per turn. The clone and the drop
account for 63.55% of the `full` body. The window and its digest stay
byte-identical.
