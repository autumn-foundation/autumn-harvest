## Bolt — the cold cycle after a resident decline counts only new events (issue #1975)

A keyed entity parks on a lone signal wait. Each drive on `SqliteRuntime`
resumes the resident for the op, then declines with `NoResolution` and
replays cold. The cold matcher had no byte count, so `checkpoint_due`
serialized the whole history once per op. The driver now reads the count
of the parked matcher with `ResidentWorkflow::counted_prefix` and passes
it to the cold cycle. The SQLite runtime and the Postgres worker both do
this. Each count is the same as before, so no checkpoint decision changes.

`entity_decision_profile` (autumn-harvest-sqlite): -34.23% `Ir` at N=400,
-32.60% at N=200, and -18.76% heap bytes at N=200. See
`docs/performance-entity-cold-cycle-bytes.md`.
