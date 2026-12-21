## Bolt — a replayed entity decodes its recorded snapshot in place

A replayed entity op deep-copied its recorded snapshot out of the history
matcher, decoded the copy and freed it. The decode now runs on the recorded
value in place. The recorded history, the replayed state and the drift
error for a snapshot that does not decode do not change.
`entity_snapshot_replay_profile` (interleaved, N=800): cart `Ir` -32.28%,
counter `Ir` -10.90% (callgrind); cart heap blocks -21.44% (dhat). See
`docs/performance-entity-snapshot-recorded-decode.md`.
