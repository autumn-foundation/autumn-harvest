## Bolt: `ClaudeModel` moves each message into its request body

`serde_json::json!` takes each value by reference and serializes a copy. The
request body of `ClaudeModel` copied each message content, each replayed raw
turn and the whole message list that way, then dropped the originals. The
body now moves each owned `Value` in place. The JSON text of the body and the
turn keys are the same. No behavior, event or API change.

Measured by `anthropic_tool_loop_profile` (callgrind): T=100 falls from
1,089,823,891 to 831,729,623 instructions (-23.68%), and T=200 from
4,268,002,573 to 3,234,047,887 (-24.23%). `dhat` at T=100: allocations fall
from 820,165 to 350,466 blocks (-57.27%) and from 180,852,998 to 102,327,803
bytes (-43.42%). See `docs/performance-anthropic-body-copy.md`.
