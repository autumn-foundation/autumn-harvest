## Hot path — three round trips for each task transaction

A worker waited for the reply of each statement before it sent the next one.
The reads of a task transaction now go out with its `BEGIN`, the writes share
one pipeline, and `COMMIT` goes out alone. The server runs the same statements
in the same order, with the same locks.

Round trips for each transaction: a terminal decision 16 to 3, an activity
completion or failure 9 to 3, an activity start 7 to 3, a scheduling decision
6 to 3. The reads before a decision share one pipeline too. The second history
load now reads only the newer events, and only when a timer or a signal is
due. A batch of up to eight tasks goes as single-row inserts, whose text the
connection keeps prepared. A rare path (an offloaded result, a session, owner
mode and others) keeps its old sequence. No migration, no new event and no
new setting. SQLite has no round trip, so it does not change.

Measured in six alternating pairs of `e2e_bench` (`throughput`, one shard) for
each case. At 1 ms of round trip: 1.55 times with default slots, 1.57 times
with 8 / 16 slots and 1.43 times with 64 / 128 slots. On loopback: 1.20, 1.19
and 1.19 times. The new build is faster in each of the 36 pairs. See
`docs/performance-decision-round-trips.md`.

Proof: `formal/verus/src/tx_pipeline.rs` (a transaction applies all of its
writes or none, for each fault of each statement). Tests:
`round_trip_pipeline_db_tests` (a proxy counts the round trips of a real
worker; a lost claim, a settled activity and a failed `BEGIN` change nothing).
