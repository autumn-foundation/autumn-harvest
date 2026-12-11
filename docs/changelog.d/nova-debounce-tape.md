## Debounce tape (Nova)

`autumn_harvest_cli::debounce_tape` replays a trigger log through a
`DebouncePolicy`. It answers how many runs a window starts, how many triggers
it collapses, and how long the first trigger of a burst waits for its run.

`replay` resolves each key with `resolve_debounce_key` and takes each deadline
from `admission_deadlines` and `compute_fire_deadline`, the functions that the
admission path uses. A trigger with no key starts its own run at once. The
report lists each run with its key, first and last trigger, start offset and
trigger count. It flags each run that `max_wait` fired before the trailing
edge. `sweep` replays one tape for a list of windows, so an operator can pick
a window from a real webhook log. The module lives in the CLI crate, not in
core, and uses only the public debounce API. It is pure and in-memory. It adds
no event, no migration and no query.

Twelve unit tests and one doctest in `debounce_tape.rs` cover an empty tape,
a burst, a quiet gap, a trigger at the deadline, the `max_wait` cap, the
default cap, independent keys, keyless triggers, numeric keys, unsorted
input, a zero window and a window sweep.
