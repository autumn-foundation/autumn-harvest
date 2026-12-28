## Fix: SQLite audit rows match Postgres for trigger starts and failed writes (issue #3195)

Part of the SQLite parity follow-up of PR #3182, the "tenants and audit rows"
section that #2947 left open.

A webhook or connector start on SQLite wrote only its `webhook.trigger` row.
On Postgres the trigger calls the start or the signal-with-start route, and
that route also writes a `workflow.start` or a `workflow.signal_with_start`
row. The SQLite trigger now writes the same row, with the action, status,
target, route, shard and key of the Postgres route, and the actor of the
trigger.

Each SQLite audit row was best effort. Now a start, a signal, a
signal-with-start, an update-with-start, a cancel and a terminate answer `503`
when their `succeeded` row cannot be written, as the Postgres handlers do,
although the write took effect. A failed row, the row of a keyed replay or a
deduplicated start, a pause and the operator routes stay best effort on both
backends.

No `WorkflowEvent` variant, migration or query is new. Tests: the strict-row
and trigger-row tests in `audit_parity` and `trigger_parity` of the SQLite
plugin suite, and the new Postgres suite `write_audit_integration`, which
proves the `succeeded` rows of a start, a signal, a cancel, a
signal-with-start and an update-with-start, and the `503` of a start.
