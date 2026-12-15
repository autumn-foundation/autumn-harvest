## Bolt — a replayed entity snapshot builds no live value

`record_snapshot` serialized the entity state to a live `Value` before each
snapshot. A replay returned the recorded snapshot and dropped the live one
unread. `record_entity_snapshot` now takes a closure and calls it only at the
frontier. The recorded history and the replayed state do not change.
`entity_snapshot_replay_profile` (cart, interleaved, N=800): `Ir` -28.07%
(callgrind), heap blocks -18.74% (dhat). Counter, N=800: `Ir` -14.52%. See
`docs/performance-entity-snapshot-lazy-live.md`.
