## Bolt: an agent model turn with no prefix moves its window

`AgentHarness::window` cloned the messages of a turn with no `PrefixRef`
into the window, then dropped the originals. It now moves them. With a
prefix, it moves the added messages onto the held window. The window and its
digest stay the same. No behavior, event or API change.

Measured by `agent_model_turn_profile` at T=200: the `full` total falls from
179,170,220 to 98,613,866 instructions (-44.96%), and its `model_turn` body
by 72.21% (callgrind). `dhat` allocations fall from 330,070 to 169,870 blocks
(-48.54%) and from 79,109,130 to 40,645,730 bytes (-48.62%). `delta` moves by
-0.13%. See `docs/performance-agent-window-move.md`.
