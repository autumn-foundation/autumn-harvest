## Hot path — a decision starts its own activity

A decision wrote a `PENDING` activity row, and a worker then claimed it and
recorded `ActivityStarted` in two more transactions. The decision now writes
the row as claimed and started by its own worker, and the body runs right
after the commit. It works on Postgres and on SQLite. It is on by default.
`WorkerConfig::with_eager_activity_start(false)` turns it off.

**The start order changes.** Such an activity can start before older rows of
the queue. A permit reserve always leaves activity slots for the queued rows.
An activity that needs a gate of the claim still goes to the queue: a
concurrency key, a rate limit, a fairness key, a session, required
capabilities, a circuit breaker, a sandboxed guest, another build, a paused
queue or type, or a timeout under one second. On Postgres, a worker with queue
weights, fairness keys, priority ageing, an adaptive limit, a cost hold, a
dispatch channel, owner mode, a DR fence or a payload store starts nothing
eagerly. A row whose `COMMIT` reply is lost, or whose hand-off is late, goes
back to the queue. No migration and no new event. The new counter is
`harvest.activity.eager_start`, by `outcome`. See
`docs/operations/eager-activity-start.md` and
`docs/upgrading/eager-activity-start.md`.

**Replay fix.** A new command beside a running activity was reported as drift
when the start or a heartbeat of that activity was already in history. The
same held for a failed attempt of a local activity, and for an extended
deadline of an external one, beside a recorded marker. The matcher now
consumes these events with the scan of their own activity.

Measured in six alternating pairs of `e2e_bench` (`throughput`, one shard) for
each case. A default worker runs 1.28 times as fast on loopback and 1.29 times
at 1 ms of round trip. Other worker sizes gain 1.12 to 1.27 times. The new
form is faster in each of the 36 pairs, and the server does 27% fewer
transactions. On SQLite, an activity takes two write transactions, not five.
See `docs/performance-eager-activity-start.md`.

Proof: `formal/verus/src/eager_start.rs` (the permit reserve) and
`formal/tla/ActivityClaim.tla` (a row that is born started). Tests:
`eager_activity_start_db_tests`, the SQLite `eager_start` tests and
`replay::tests`.
