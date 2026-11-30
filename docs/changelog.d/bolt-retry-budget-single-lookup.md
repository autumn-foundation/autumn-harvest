## Bolt: the retry budget registry hashes the activity name once per access

Each `RetryBudgetRegistry` access looked up the bucket with `contains_key`
and then with `get_mut`. That hashed the activity name twice with SipHash.
The access now calls `get_mut` once and inserts only when the bucket is
missing. Behavior is the same. No SQL and no replay impact.

Measured by `retry_storm_profile` under valgrind: instructions
397,677,332 → 328,311,660 (-17.4%). Allocation blocks and bytes do not
change (36 blocks, 872,491 bytes).
