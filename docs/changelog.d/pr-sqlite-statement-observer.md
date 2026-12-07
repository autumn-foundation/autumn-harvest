## The SQLite runtime reports its statements and caches its listing

`SqliteRuntime::observe_statements` and `SqliteReader::observe_statements`
call an observer after each statement that the connection finishes. A
`StatementTrace` holds the statement text with its placeholders, its time,
the run count of the prepared statement and the `SQLite` counters for full
scans, sorts, automatic indexes and steps. An embedder such as littleguy
adds the engine's statements to its own SQL profile. The observer never sees
a bound value. `stop_observing_statements` removes it.
`rusqlite` gains its `trace` feature.

A valgrind profile of `lg serve` found `sqlite3Prepare` at 18% of its
instructions. The listing compiled its query on each call, and so did its
column probe through `pragma_table_info`, which compiles an inner `PRAGMA`
each time. An agent lists its current run on each drive. The listing now
uses `prepare_cached`. The column probes of the listing and of the history
page read the column names of a cached `SELECT * ... LIMIT 0`, which
compiles again after a schema change. The reads of the overlay log, the
policy log, the swarm board and the auth store use `prepare_cached` too.
No `WorkflowEvent` variant and no migration.

Tests: `the_drive_prepares_each_statement_once` drives runs with activities,
a timer and a signal, and lists runs, and fails on any statement whose run
count never passes 1. Transaction statements are exempt, because the
`Transaction` of rusqlite sends them through `execute_batch`.
`a_stopped_observer_sees_nothing` covers the removal. Both are in
`crates/autumn-harvest-sqlite/tests/integration/statement_reuse.rs`.
