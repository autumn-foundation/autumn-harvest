## SQLite parity: progress streams, completion triggers and diagnose (issue #2941)

**The SQLite runtime stores durable progress chunks.** It dropped each
`ctx.publish_durable_progress` chunk before. Each cycle now writes its
chunks to `harvest_stream_chunks` in the cycle transaction, with the
shared `plan_stream_append` rules and the Postgres cap. A failed write
fails the cycle. A terminal or erased run takes no chunk, but the terminal
cycle keeps the chunks that it published before its outcome. A purge
removes the chunks with the run, and an erasure deletes them and reports
`stream_chunks_deleted`. `SqliteRuntime::stream_chunks_after` and
`SqliteReader::stream_chunks_after` read them. The stream routes follow
in a later change. Tests: `durable_stream` in the SQLite integration
suite, and the `bookkeeping` conformance scenario, which now compares the
stored chunks of each run.

**The SQLite runtime delivers ephemeral progress.** It dropped each
`ctx.publish_progress` chunk and each activity chunk before. The runtime
now gives the chunks of a committed cycle to a `ProgressSink`, under the
Postgres cap per cycle, and wakes the durable stream once per cycle with
a durable chunk. A rolled-back cycle delivers nothing. The plugin feeds an
in-process stream hub from each driver. `HarvestSqlite::subscribe_progress`
and `subscribe_durable` read it. The streams never leave the process.
Tests: `publish_progress` in the SQLite integration suite and
`sqlite::stream_hub` in the plugin.
