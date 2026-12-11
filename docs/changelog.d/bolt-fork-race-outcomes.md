## Bolt: a recorded fork ranks each race once per batch

`fork::settle_holds` walked every sibling of a decision again for each held
race loser, to find the winner of its race. A batch of K losers made K × K
lookups. It now ranks the siblings of each decision by resolve position
once per batch, and answers each loser from that ranking. The result is
identical.

Measured by `fork_resolve_profile` (`FORK_RESOLVE_PROFILE_SHAPE=hold`) under
callgrind: K=400 71,660,253 → 34,816,500 instructions (-51.4%), K=800
266,973,945 → 119,103,838 (-55.4%). See
`docs/performance-fork-race-outcomes.md`.
