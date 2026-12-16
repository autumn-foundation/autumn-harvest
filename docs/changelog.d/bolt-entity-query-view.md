## Bolt — a replayed entity publishes its query view once

The loop of `Entity::run` serialized the state into the query view after
each op. A query reads the view only after the loop waits or ends, so a
replay built N views and no query read N - 1 of them. The loop now
publishes the view when an await waits and at each exit. A snapshot that
fails after an op still leaves the view of the last op. The recorded
history and the replayed state do not change.
`entity_snapshot_replay_profile` (cart, interleaved, N=800): `Ir` -30.85%
(callgrind), heap blocks -22.88% (dhat). Counter, N=800: `Ir` +0.76%. See
`docs/performance-entity-query-view.md`.
