## Bolt — a replayed entity does not count its history bytes

After each op, an entity decides if it takes a checkpoint. That decision
serialized the whole loaded history to count its bytes, also when a replay
read the recorded decision and dropped the count. Only a live decision counts
the bytes now, and the count builds no JSON text. An owned history with a
completed activity still counts early, because a match moves the activity
output out of it. Each checkpoint decision stays the same.
`entity_snapshot_replay_profile` (interleaved, N=800, callgrind `Ir`): cart
query -25.74%, counter query -39.54%, live cart decision -6.25%. See
`docs/performance-entity-replayed-checkpoint.md`.
