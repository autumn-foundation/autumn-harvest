## Bolt — SQLite sealed-run drain reads before it deletes

`sealed_runs::drain` ran `DELETE ... RETURNING` after every cycle, start and
seal. Each call opened a write transaction on the `TEMP` database, and SQLite
built a new 87 KB page cache for it, even with nothing to drain. The drain
now reads with a `SELECT` and deletes only when it read a row.
`runtime_throughput_profile` (M=200): heap bytes -41.83% (dhat), `Ir` -3.59%
(callgrind). `runtime_drive_profile`: heap bytes -37.27%, `Ir` -2.54%. Three
unit tests lock the drain behavior. See
`docs/performance-sqlite-sealed-drain.md`.
