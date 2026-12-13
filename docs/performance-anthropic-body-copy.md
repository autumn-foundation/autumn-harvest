# `ClaudeModel`: the copies of the request body in a tool loop

This page records what the request body of
[`ClaudeModel`](../crates/autumn-harvest-agent/src/anthropic/model.rs) spends
on copies of its own messages. It follows
[`performance-anthropic-answer-key.md`](performance-anthropic-answer-key.md),
which left the keyed body at 80.65% of all `Ir` at T=100.

[`chat.rs`](../crates/autumn-harvest-agent/src/anthropic/chat.rs) builds the
body with `serde_json::json!`. That macro takes an expression by reference
and calls `to_value` on it. So `json!({"content": content})` does not move
`content`. It serializes a deep copy, then the original is dropped. The body
does that three times for each request:

- `wire_messages` copies the content of each message.
- `body_with` copies the raw blocks of each replayed assistant turn.
- `body_with` copies the whole `messages` array into the body.

`body_with` also clones each message of the context into the wire list, and
the context is then dropped.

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

Measured on `trunk-dev` at `5f79838`. Total instructions of the whole
process, server thread included:

| Turns | Total `Ir` |
| ----: | ---------: |
| 50 | 288,524,435 |
| 100 | 1,089,823,891 |
| 200 | 4,268,002,573 |

At T=100, `request_body_keyed` is 80.67% inclusive. The `Value` serializer
that `json!` calls for a copy is 14.94% inclusive. Its callers:

| Caller | Inclusive `Ir` | Share |
| ------ | -------------: | ----: |
| `body_with` (`messages` and `tools` into the body) | 76,907,595 | 7.06% |
| `wire_messages` (the content of each message) | 43,116,844 | 3.96% |
| `body_with` (the raw blocks of each replay) | 42,756,465 | 3.92% |

The drop of `Value` trees is 13.98% inclusive. `BTreeMap` and `String`
clones add 4.25% and 3.31%. Most of both is the copies above.

Top self cost at T=100:

| Function | Self `Ir` | Share |
| -------- | --------: | ----: |
| `sha2::sha256::soft::unroll::compress` | 402,880,604 | 36.97% |
| `_int_malloc` | 93,285,496 | 8.56% |
| `format_escaped_str_contents` (to a `Vec`) | 76,363,593 | 7.01% |
| `_int_free` | 60,231,341 | 5.53% |
| `serialize_str` into the hash feed | 56,485,296 | 5.18% |

The SHA-256 of the context and the JSON text of the HTTP body are inherent
to a keyed request. The copies are not.

`dhat` at T=100: 820,165 blocks and 180,852,998 bytes in total. Peak heap
is 2,774,740 bytes.

## Hypothesis

Each copy builds a whole `Value` tree only to drop the source tree. A body
that moves each tree in place does the same work with no copy and no drop.
That removes up to the 14.94% of the serializer, plus the drops and clones
that go with it. The JSON text of the body stays the same.

## Change

`chat.rs` gets a private `object` helper. It builds a JSON object from owned
values, in the order given, with no copy. The body uses it where `json!`
copied an owned `Value`:

- `wire_messages` moves the content of each message into its object, and
  clones the input of a tool call with `Value::clone`.
- `body_with` first asks for the raw blocks of each assistant turn, as each
  replay needs the whole context before its turn. It then moves each message
  of the context into the wire list, and each raw turn into its message.
- `body_with` moves `messages` and `tools` into the body.

The JSON text of the body is the same.
`the_moved_body_has_the_text_of_the_copied_body` compares it with a body
that `json!` builds from copies, with one turn replayed and two not. The
keys of the turns are the same, as the hash reads the same context.

## After

Measured on the same machine in the same session:

| Turns | Before `Ir` | After `Ir` | Delta |
| ----: | ----------: | ---------: | ----: |
| 50 | 288,524,435 | 223,189,680 | -22.64% |
| 100 | 1,089,823,891 | 831,729,623 | -23.68% |
| 200 | 4,268,002,573 | 3,234,047,887 | -24.23% |

`dhat` at T=100:

| Counter | Before | After | Delta |
| ------- | -----: | ----: | ----: |
| Blocks | 820,165 | 350,466 | -57.27% |
| Bytes | 180,852,998 | 102,327,803 | -43.42% |
| Peak heap | 2,774,740 | 1,939,842 | -30.09% |

At T=100, `request_body_keyed` is now 77.48% of all `Ir`, and SHA-256 alone
is 48.44%. The JSON text of the HTTP body is 11.81%. Both are inherent to a
keyed request that sends the whole conversation. The drop of `Value` trees
falls from 13.98% to 8.16%. Most of the rest is the drop of the body after
the send.

What is left needs a change of shape, not a smaller copy. A model that kept
the running hash of a conversation from one request to the next would hash
each message once per run, not once per request. It would have to prove that
the new context starts with the old one, so that is a design decision.
