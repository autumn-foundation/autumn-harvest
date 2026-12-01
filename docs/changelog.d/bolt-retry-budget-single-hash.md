## Bolt: the retry budget hashes the activity name once per access

`RetryBudgetRegistry` looked up a bucket with `contains_key` and then
`get_mut`. Each `admit` and `commit` hashed the activity name twice. A hit now
uses one `get_mut`. Only the first call of a type inserts a key. No behavior,
SQL or replay change.

Measured by `retry_storm_profile` (`RS_MODE=budget`) under callgrind:
7,505,782,398 → 6,341,417,854 instructions (-15.5%). The no-budget run is
unchanged at 209,231,862.
