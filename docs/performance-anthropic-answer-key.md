# `ClaudeModel`: the key of each answer in a tool loop

This page records the cost of the key that
[`ClaudeModel`](../crates/autumn-harvest-agent/src/anthropic/model.rs) gives
the raw turn of each answer. It follows
[`performance-anthropic-turn-key.md`](performance-anthropic-turn-key.md),
which made the keys of one request share a running hash.

After a response, `ClaudeModel::finish` calls
[`replayable`](../crates/autumn-harvest-agent/src/anthropic/chat.rs) with
`turn_context(request)`. That call builds the whole context again as `Value`s,
then hashes all of it for the key of the new turn. The body of the same
request already hashed that same context, entry by entry, in its
`KeyPrefix`. So each request hashes its context twice.

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or a `dhat` allocation count. Wall-clock timing
is not admissible evidence on this shared-vCPU machine.

## Workload

[`benches/anthropic_tool_loop_profile.rs`](../crates/autumn-harvest-agent/benches/anthropic_tool_loop_profile.rs)
drives T turns through the public `ClaudeModel::chat`, over HTTP to a server
on a thread of the same process. Each answer holds a thinking block, a text
block and one tool call. The loop adds a tool result of 1,024 bytes after
each turn, as `agent_loop` does.

```bash
BIN=$(cargo bench -p autumn-harvest-agent --features anthropic \
  --bench anthropic_tool_loop_profile --no-run --message-format=json 2>/dev/null \
  | jq -r 'select(.reason=="compiler-artifact" and .target.name=="anthropic_tool_loop_profile") | .executable')
for n in 50 100 200; do
  ANTHROPIC_TOOL_LOOP_PROFILE_N=$n valgrind --tool=callgrind --branch-sim=no \
    --cache-sim=no --callgrind-out-file=cg.$n "$BIN"
done
ANTHROPIC_TOOL_LOOP_PROFILE_N=100 valgrind --tool=dhat --dhat-out-file=dhat.json "$BIN"
```

## Baseline

Measured on `trunk-dev` at `088fcdd`. Total instructions of the whole
process, server thread included:

| Turns | Total `Ir` | `finish` inclusive | Share | `replayable` inclusive | Share |
| ----: | ---------: | -----------------: | ----: | ---------------------: | ----: |
| 50 | 428,719,720 | 141,078,373 | 32.91% | 106,311,084 | 24.80% |
| 100 | 1,644,828,770 | 549,999,678 | 33.44% | 412,925,252 | 25.10% |
| 200 | 6,470,950,216 | 2,173,593,398 | 33.59% | 1,627,690,652 | 25.15% |

`finish` holds `replayable`, its `turn_context` and the response parse. At
T=100, `turn_context` is 12.42% of all `Ir` over both of its callers. The
keyed body is 53.52%.

Top self cost at T=100:

| Function | Self `Ir` | Share |
| -------- | --------: | ----: |
| `sha2::sha256::soft::unroll::compress` | 752,121,652 | 45.73% |
| `_int_malloc` | 123,832,659 | 7.53% |
| `serialize_str` into the hash feed | 106,480,520 | 6.47% |
| `_int_free` | 80,018,665 | 4.86% |
| `format_escaped_str_contents` (to a `Vec`) | 76,363,593 | 4.64% |
| `malloc` | 57,535,564 | 3.50% |

`dhat` at T=100: 1,100,152 blocks and 226,601,934 bytes in total.

## Hypothesis

The body ends with a `KeyPrefix` that holds the hash of the whole context of
the request. That is exactly the prefix that the key of the answer needs. If
the body hands that state to `finish`, the answer key hashes only its own
visible blocks. That removes the second `turn_context` build and the second
hash of the context: up to the `replayable` share above, about a quarter of
all `Ir`.

## Change

`request_body_keyed` now returns its `KeyPrefix` with the body. After the
last message, that state holds the hash of the JSON text of the whole
`turn_context`. `ClaudeModel::finish` passes it to `replayable_keyed`, which
clones it and adds only the visible blocks of the answer. `finish` no longer
builds `turn_context`, and it no longer hashes the context.

The hash takes the same bytes as before, so each key is the same, and a
durable `TurnStore` keeps its turns.
`the_answer_key_from_the_body_hash_is_the_key_from_the_context` checks the
keyed answer key against `replayable(&turn_context(request), answer)`, with
escapes and non-ASCII text in the context and in the answer. The public
`replayable`, `turn_key` and `request_body` keep their signatures.

## After

| Turns | Before `Ir` | After `Ir` | Delta |
| ----: | ----------: | ---------: | ----: |
| 50 | 428,719,720 | 288,648,981 | -32.67% |
| 100 | 1,644,828,770 | 1,090,699,496 | -33.69% |
| 200 | 6,470,950,216 | 4,267,740,901 | -34.05% |

`dhat` at T=100:

| Counter | Before | After | Delta |
| ------- | -----: | ----: | ----: |
| Blocks | 1,100,152 | 820,170 | -25.45% |
| Bytes | 226,601,934 | 180,934,918 | -20.15% |
| Peak heap | 2,566,387 | 2,566,499 | +112 |

At T=100, the keyed body is now 80.65% of all `Ir`. `turn_context`, now
called once per request, is 9.29%. `KeyPrefix::key` is 9.90%, unchanged. The
body still clones each wire message into the request `Value`. The loop stays
quadratic, as each request sends the whole conversation.
