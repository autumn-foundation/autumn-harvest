## Bolt — a replayed DAG node does not build its input

The `#[dag]` walker copied the bound outputs of each node to build its input.
A replayed node matches by name and dropped that copy unread. The walker now
builds an input only when it dispatches the node. Both backends use this
walker. The recorded history and the input of each compensator do not change.

New bench `dag_drive_profile` (autumn-harvest-sqlite), cold replay of a
24-layer graph: `Ir` -24.39% (callgrind), heap blocks -42.42% (dhat). A run
that stays resident does not gain. See `docs/performance-dag-drive.md`.
