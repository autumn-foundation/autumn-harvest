## Semaphore — Windows no-db shards keep temporary files on the workspace drive

The Windows runner image points `TEMP` at `C:`, the slow system drive. The
SQLite tests open their database files there and sync each commit. The
`test-nodb` job now sets `TMP` and `TEMP` to `runner.temp`, which is on the
workspace drive. No test changes. The tests keep real files and real syncs.
