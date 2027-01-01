## Bolt — a claim, a first cycle and a close on SQLite fill no temporary table

Three statements of `SqliteRuntime` each filled a temporary B-tree that they
did not need: the activity claim, the write that clears the start marker, and
the close of the remote tasks of a run. The claim now tests the reserved
session steps with `=`. The marker write has no `RETURNING`. The close reads
first, and writes only when a remote task runs. Behaviour does not change.

Bench `runtime_throughput_profile`, one run of three activities in memory:
-34.12% heap bytes (dhat), -3.19% `Ir` (callgrind). See
`docs/performance-sqlite-step-temp-tables.md`.
