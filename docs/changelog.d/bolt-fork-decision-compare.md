## Bolt: a recorded fork compares each decision once per batch

`fork::settle_holds` compared every command of the source and fork decisions
again for each held race loser. A batch of K losers compared K × K inputs. It
now keeps one verdict per decision pair for the batch. The result is
identical.

Measured by `fork_resolve_profile` (`FORK_RESOLVE_PROFILE_SHAPE=hold`) under
callgrind: K=400 235,411,713 → 71,622,081 instructions (-69.6%), K=800
915,950,749 → 266,849,911 (-70.9%). See
`docs/performance-fork-decision-compare.md`.
