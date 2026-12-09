## Bolt: a recorded fork indexes its held losers once per batch

`fork::settle_holds` walked the fork and the source histories again for
each held race loser. It found the scheduled position, the occurrence, the
source position, the decision run and the winner timer state each time. A
batch of K losers cost O(K × N). It now finds each answer once per batch,
so the hold path is linear in K. The result is identical.

Measured by `fork_resolve_profile` (`FORK_RESOLVE_PROFILE_SHAPE=hold`) under
callgrind: K=400 34,821,283 → 24,306,902 instructions (-30.2%), K=800
119,108,546 → 75,099,344 (-36.9%). See
`docs/performance-fork-hold-index.md`.
