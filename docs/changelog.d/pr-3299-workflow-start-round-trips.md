## Hot path — three round trips for a workflow start

A fresh workflow start waited for the reply of each statement. It took 8 round
trips, and 10 with the admission gate of the management API. It now takes 3.
`BEGIN` goes out with the build policy read, the admission lock and a probe of
the key. The run, its event and its first task go out together. `COMMIT` goes
out alone. A start that attaches to a run takes 5 round trips, not 8.

**The result of a start does not change.** The run insert keeps its
`ON CONFLICT DO NOTHING`, and its reply decides. On a conflict the transaction
rolls back, and the start runs its old statements. A start of a schedule slot,
a capped quota, a `CancelRunning` key or a DR fence keeps the old statements
too. No migration, no new event and no new setting. SQLite does not change: it
runs in process, so it has no round trip.

**The start insert stays prepared.** An absent option of a run, a task or a
schedule rendered `DEFAULT`, so each option set had its own SQL text. It now
binds `NULL`, and the insert has one text. No such column has a database
default, and a test fails when a migration adds one.

**A fix in `tx_pipeline`.** The names of savepoints repeat. A `SAVEPOINT` that
failed in an outer transaction rolled back to an older savepoint of the same
name. That could revive a failed outer transaction. A failed savepoint now
gets no rollback of its own.

Measured in six alternating pairs of the new `workflow_start_bench` for each
case. One connection starts 2.39 times as many workflows at 1 ms of round trip
and 1.45 times as many on loopback. With the gate, the ratios are 3.02 and
1.82. Eight connections gain 2.14 and 2.76 times at 1 ms, and 1.23 and 1.74
times on loopback. See `docs/performance-workflow-start-round-trips.md`.

Proof: `formal/verus/src/start_pipeline.rs` (the pipelined start equals the
sequential start). Tests: `start_pipeline_db_tests`,
`round_trip_pipeline_db_tests` and `table_split_db_tests`.
