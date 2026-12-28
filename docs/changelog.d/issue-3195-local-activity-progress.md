## Local activities send live progress on both backends (issue #3195)

A local activity now sends the chunks of `ActivityContext::publish_progress`,
as a dispatched activity does. Before, its context had no sink on either
backend, so each chunk dropped.

- **Postgres.** The workflow task gives each local body a
  `LazyNotifyProgressSink` on the pool of its claim. The sink starts its
  `pg_notify` sender at the first chunk, so a body that sends no chunk costs
  no task. The chunks go on the progress channel of the run as `activity`
  frames.
- **SQLite, inline.** A local body gets the progress sink of its runtime.
- **SQLite, remote decider.** `SqliteRuntime::decide_remote_relaying` takes a
  sink for the local activity of the cycle. `decide_remote` passes the sink
  of the decider runtime. The plugin passes a relay. Each beat of the
  decision claim writes the waiting chunks to the `progress` cell of the
  decision row, and the last chunks go before the verdict. The driver of the
  file relays them to its stream hub, as it relays the chunks of a remote
  activity.

Each chunk carries its attempt and an index from 0, and a retry counts from 0
again. Nothing is stored. No new `WorkflowEvent` variant, no migration.

Tests: `activity_progress_db_tests::a_local_activity_sends_its_live_chunks`
and `a_retried_local_attempt_tags_its_chunks_with_the_new_attempt` (Postgres);
four `remote_progress` tests (SQLite inline, retry, relay and decider sink);
`sqlite_plugin_processes::a_remote_decided_local_activity_chunk_reaches_a_stream_of_its_driver`.
