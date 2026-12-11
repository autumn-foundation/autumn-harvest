# `ClaudeModel`: the turn keys of a tool loop with thinking blocks

This page records the cost of the turn keys of
[`ClaudeModel`](../crates/autumn-harvest-agent/src/anthropic/model.rs) in a
tool loop. The default model asks for adaptive thinking. So each answer can
hold a thinking block, and the model keeps that raw turn under a key. The key
is the SHA-256 of the context before the turn and of its text and tool calls
([`turn_key`](../crates/autumn-harvest-agent/src/anthropic/chat.rs)).

Each request replays each earlier raw turn.
[`request_body`](../crates/autumn-harvest-agent/src/anthropic/chat.rs) finds
each turn by its key. It computes the key of the assistant message at index
`i` from the whole context `keyed[..=i]`. `turn_key` clones that context
into a new `Value`, prints it to a `String`, then hashes the string. So one
request of T turns hashes O(T²) bytes, and a loop of T turns costs O(T³).

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or a `dhat` allocation count. Wall-clock timing
is not admissible evidence on this shared-vCPU machine.

## Workload

[`benches/anthropic_tool_loop_profile.rs`](../crates/autumn-harvest-agent/benches/anthropic_tool_loop_profile.rs)
drives T turns through the public `ClaudeModel::chat`. The client sends each
request over HTTP to a server on a thread of the same process. The server
answers as the API does with thinking on: a thinking block of 512 bytes with
a signature of 256 bytes, a text block and one `lookup` call. The loop adds
the assistant message and a tool result of 1,024 bytes after each turn, as
`agent_loop` does. The system prompt and the task are 1,024 bytes each.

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

Total instructions of the whole process, server thread included:

| Turns | Total `Ir` | `turn_key` inclusive | Share |
| ----: | ---------: | -------------------: | ----: |
| 50 | 2,526,602,044 | 2,322,008,929 | 91.90% |
| 100 | 18,660,325,405 | 17,859,978,428 | 95.71% |
| 200 | 142,774,100,783 | 139,435,856,668 | 97.66% |

Each doubling of T multiplies the total by 7.4 to 7.7. That is the cubic
curve.

Top self cost at T=100:

| Function | Self `Ir` | Share |
| -------- | --------: | ----: |
| `sha2::sha256::soft::unroll::compress` | 11,958,355,148 | 64.08% |
| `serde_json::ser::format_escaped_str` (`Display`) | 1,731,753,790 | 9.28% |
| `_int_malloc` | 965,329,507 | 5.17% |
| `_int_free` | 521,084,432 | 2.79% |
| `memcpy` | 384,962,937 | 2.06% |
| `malloc` | 363,952,002 | 1.95% |
| `malloc_consolidate` | 256,835,568 | 1.38% |
| `BTreeMap<String, Value>::insert` | 209,983,104 | 1.13% |

`Turns::get` inside `request_body` is 93.08% inclusive. `replayable`, the one
key of each answer, is 2.76%. HTTP, the server and the response parse share
the rest.

`dhat` at T=100: 6,711,392 blocks and 1,758,609,471 bytes in total. Peak
heap is 2,774,500 bytes.
