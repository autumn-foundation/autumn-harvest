# `transcript::hex`: the digest hex of an agent model turn

This page records one change to the agent transcript digest. Every model turn
of every agent run calls [`transcript::chain`](../crates/autumn-harvest-agent/src/transcript.rs).
`chain` hashes each message and encodes each SHA-256 digest as 64 hex
characters with `hex`. The delta form hashes the whole held window again on
every turn ([performance-agent-model-turn.md](performance-agent-model-turn.md)),
so `hex` runs once for each message of the window, on each turn.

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
describes the three shapes: `delta`, `full` and `cache`.

## Baseline

Measured 2026-12-05 at `d98b31a` (Rust 1.99.1, valgrind-3.22.0, 4 logical
CPUs, no `sha_ni`).

| Shape, T=200 | Program total `Ir` |
|---|---:|
| `delta` | 2,494,090,602 |
| `full` | 179,080,425 |
| `cache` | 4,005,810,787 |

`delta`, T=200, top self costs:

| Function | Self Ir | Share |
|---|---:|---:|
| `sha2::sha256::soft::unroll::compress` | 1,505,615,720 | 60.37% |
| `serde_json::ser::format_escaped_str` | 371,043,313 | 14.88% |
| `core::fmt::write` | 105,813,949 | 4.24% |
| `Formatter::pad_integral` | 68,989,448 | 2.77% |
| `_int_malloc` | 61,689,335 | 2.47% |
| `__memcpy_avx_unaligned_erms` | 56,724,366 | 2.27% |
| `<u8 as LowerHex>::fmt` | 42,457,864 | 1.70% |
| `<String as fmt::Write>::write_str` | 35,291,264 | 1.41% |
| `_int_free` | 29,111,594 | 1.17% |
| `transcript::hex` | 28,764,705 | 1.15% |
| `Formatter::pad_integral::write_prefix` | 27,430,998 | 1.10% |

`transcript::hex` costs 338,424,729 `Ir` inclusive, 13.57% of the program.
The `fmt` rows above are almost all its callees. Each of its 40,801 calls
formats 32 bytes with `write!("{byte:02x}")`, at about 8,294 `Ir` per digest.

`dhat`, `delta`, T=200: 226,702,479 bytes in 457,861 blocks.

## Hypothesis

`write!` sends each byte through `core::fmt::write`, `pad_integral` and
`LowerHex::fmt`, and then appends two characters through `write_str`. A
lookup in a 16-byte digit table writes the same two characters with two
`String::push` calls. The output string is the same, so stored digests and
recorded `PrefixRef` values still match. The allocation count stays the same,
because `hex` still makes one 64-byte `String` for each digest.
