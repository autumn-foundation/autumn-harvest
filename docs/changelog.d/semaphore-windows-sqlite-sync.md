## Semaphore — Windows no-db shards build SQLite without disk syncs

The SQLite and agent suites took 45 minutes at the median on Windows, and 8 to
9 minutes on Ubuntu and macOS. A probe on one Windows runner timed the same 202
tests at 186 to 233 seconds with syncs and at 8 seconds without. The
`test-nodb` job now sets `LIBSQLITE3_FLAGS=-DSQLITE_NO_SYNC` on Windows only.
Ubuntu and macOS keep real syncs. No test, crate or release build changes.
