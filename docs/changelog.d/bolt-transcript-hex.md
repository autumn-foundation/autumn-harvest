## Bolt: the agent transcript digest encodes hex from a table

`transcript::hex` formatted each digest byte with `write!("{byte:02x}")`.
The prefix check of each delta model turn calls it once for each message of
the window. It now looks up each half byte in a digit table. The output is
the same, so recorded digests still match. No behavior, event or API change.

Measured by `agent_model_turn_profile` at T=200 under callgrind:
`delta` 2,494,090,602 → 2,185,590,277 instructions (-12.37%), `cache`
4,005,810,787 → 3,697,309,730 (-7.70%), `full` unchanged. `dhat`
allocations are unchanged. See `docs/performance-transcript-hex.md`.
