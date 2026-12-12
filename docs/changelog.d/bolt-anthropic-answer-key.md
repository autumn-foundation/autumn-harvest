## Bolt: `ClaudeModel` keys each answer from the hash of its request body

After each response, `ClaudeModel` keyed the raw turn of the answer. It built
the whole context of the request again and hashed all of it, although the
body of the same request had just hashed that context. The body now returns
its running hash, and the answer key adds only its own blocks. The keys are
byte-identical, so a durable `TurnStore` keeps its turns. No behavior, event
or API change.

Measured by `anthropic_tool_loop_profile` (callgrind): T=100 falls from
1,644,828,770 to 1,090,699,496 instructions (-33.69%), and T=200 from
6,470,950,216 to 4,267,740,901 (-34.05%). `dhat` at T=100: allocations fall
from 1,100,152 to 820,170 blocks (-25.45%) and from 226,601,934 to
180,934,918 bytes (-20.15%). See `docs/performance-anthropic-answer-key.md`.
