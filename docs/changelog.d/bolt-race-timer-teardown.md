## Bolt — a decision tears the timers of its past races down in one statement

A run that waits for a signal or a child with a deadline deletes the timer when
the result wins. A cold replay asked for each past delete again, so decision `R`
sent `R` of them. Postgres now sends one `DELETE` for the whole list
(`queue::delete_pending_timers`). SQLite reads the timer ids of the run once,
and deletes only a timer that has a row. The recorded history does not change.

Bench `composition_drive_profile`, N=400, `Ir` (callgrind): signal inbox
-15.32%, child runs -11.79%. On Postgres a run of 30 races sends 30 timer
deletes, not 465. See `docs/performance-race-timer-teardown.md`.
