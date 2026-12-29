## SQLite: an open reads only the live tasks

`SqliteRuntime::open` puts the tasks that a stopped process left `RUNNING`
back in the queue. No index served that `UPDATE`, so each open read the
whole `harvest_tasks` table. A finished task keeps its input until retention
removes it, so a file of gigabytes on a slow disk opened for minutes.

The statement now repeats the condition of `idx_harvest_tasks_live_queue`,
and SQLite uses that partial index. There is no schema change, no migration
and no new event. Postgres has no such step at start.

Test: `the_reclaim_at_an_open_reads_only_the_live_tasks`.
