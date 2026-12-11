## Bolt: `ClaudeModel` hashes the context of a request once

A request of `ClaudeModel` replays each earlier raw turn by its turn key. It
hashed the whole context again for each earlier assistant turn, through a
`Value` copy and a `String`. So a tool loop of T turns cost O(T³). A request
now keeps one running SHA-256 of its context, and each key adds only its own
blocks. The keys are byte-identical, so a durable `TurnStore` keeps its
turns. No behavior, event or API change.

Measured by `anthropic_tool_loop_profile` (callgrind): T=100 falls from
18,660,325,405 to 1,649,456,772 instructions (-91.16%), and T=200 from
142,774,100,783 to 6,493,318,743 (-95.45%). `dhat` at T=100: allocations fall
from 6,711,392 to 1,100,193 blocks (-83.61%) and from 1,758,609,471 to
226,954,582 bytes (-87.09%). See `docs/performance-anthropic-turn-key.md`.
