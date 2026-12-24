## Hot path — one claim takes every free slot, and a second loop runs on demand

A worker runs two claim loops, and each one took half of the free slots. So
two loops split one batch into two statements. A batch claim now asks for
every free slot of the scarcer kind, up to `claim_batch_max`. A follower loop
wakes only when a claim found rows and half a batch of slots is still free.
A follower that stops for permits makes the leader poll once more, so no row
waits for the poll interval. A worker with a slot tuner leaves one permit of
each kind free. A worker that claims one row per statement keeps the earlier
rule. No migration, no new event and no new setting.

The read of new events (`load_history_since_inflated`) has an upper bound
that removes no row. Postgres then keeps its generic plan. With one bound it
planned the read again on up to 42,128 of 72,000 calls.
`load_history_since` now calls the same query.

Measured in six alternating pairs of `e2e_bench` (`throughput`, one shard).
At 1 ms of round trip: 1.14 times with default slots, 1.08 times with 8 / 16
slots, faster in six of six each. On loopback: 1.07 times for both. A worker
with 64 / 128 slots does not change. The new bench knob
`HARVEST_BENCH_WORKER_SLOTS` sets the slots. See
`docs/performance-claim-demand.md`.

Proof: `formal/verus/src/claim_batch.rs` (`claim_batch_size`,
`claim_wakes_peer`). Tests: `claim_concurrency_tests` (the claim overlap with
few and with many slots), `cached_stmt_db_tests`
(`the_read_of_new_events_is_not_planned_on_every_call`) and the worker unit
tests.
