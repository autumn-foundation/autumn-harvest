## Outlier tape (Nova)

`autumn_harvest_cli::outlier_tape` replays a fleet trace of task outcomes
through the worker outlier check (issue #1815). It answers which workers a
config would flag, when it flags them, and when they clear.

`replay` records each outcome in a production `TaskOutcomeWindow` per worker.
At each heartbeat it runs the production `detect_outliers` over the fleet. So
the tape shows the real eviction by age and capacity, the real `min_samples`
gate and the real peer medians. The report lists each flag episode with its
flag time, its clear time, its dimensions and the stats at the first flag.
`detection_delay` reads the time from a known fault onset to the first flag.
`sweep` replays one tape for a list of thresholds, so an operator can tune
the check on a real incident trace. The module lives in the CLI crate, not in
core, and uses only the public outlier API. It is pure and in-memory. It adds
no event, no migration and no query.

Thirteen unit tests and one doctest in `outlier_tape.rs` cover an empty tape,
a healthy fleet, a fleet-wide fault, a failing worker that heals, a slow
worker, the window age, the `min_samples` gate, too few peers, a flapping
worker, unsorted input, the heartbeat clamp, the last check and the default
config.
