## Bolt: a recorded fork settles its race losers in quadratic time

`fork::settle_holds` scanned the source history once per sibling of each held
race loser. A fork of `race(join_all(K), timer)` or of a cancelled scope cost
O(K³) in its decision transaction. It now indexes the source terminals once
per batch, so the path is O(K²). The result is identical, and a batch with no
held loser builds no index.

Measured by `fork_resolve_profile` (`FORK_RESOLVE_PROFILE_SHAPE=hold`) under
callgrind: K=400 1,331,229,569 → 235,400,337 instructions (-82.3%), K=800
9,779,136,088 → 915,729,320 (-90.6%). See
`docs/performance-fork-race-winner-index.md`.
