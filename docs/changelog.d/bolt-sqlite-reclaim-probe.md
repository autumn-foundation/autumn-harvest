## Bolt: the SQLite run reclaim probes before its `UPDATE`

Each `SqliteRuntime` drive cycle reclaims the `RUNNING` tasks of its run
(issue #2024). The `UPDATE` changes a column of the index that it searches,
so SQLite built an ephemeral b-tree of about 95 KB on every cycle, even when
no row matched. A covering read probe now runs first, and the `UPDATE` runs
only when the probe finds a row. No behavior, schema or signature change.

Measured by `runtime_throughput_profile` (3 activities, per run): bytes
allocated 920,505 → 533,442 (−42.0%, dhat), instructions 1,839,903 →
1,779,706 (−3.3%, callgrind).
