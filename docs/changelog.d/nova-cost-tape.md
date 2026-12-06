## Cost tape (Nova)

`autumn_harvest_cli::cost_tape` replays a cost-signal trace, such as grid
carbon intensity or a power price, through a `CostHold`. It answers two
questions before deploy. How much cost does a threshold move out of the
expensive windows? How many held tasks does it lose?

`replay` asks the production `CostHold` for each claim, through
`is_deferrable` and `holds`. A held task waits on the poll grid until a claim
sees a low signal. The report gives each task its arrival cost, its claim
cost and its outcome. An outcome is `Ran`, `TimedOut` or `Stranded`. A
`TimedOut` task waited longer than its `schedule_to_start`, which a cost hold
does not suspend. A `Stranded` task has no deadline and saw a signal that never fell. The report
also lists each high window and sums the baseline, held and avoided cost.
`sweep` replays one tape for a list of thresholds. `best` picks the threshold
that avoids the most cost and loses no task.

The signal is high above the threshold, and before the first sample. That
matches `[cost] defer_threshold` of the autumn plugin. The module lives in
the CLI crate and uses only the public `cost_hold` API. It is pure and
in-memory. It adds no event, no migration and no query.

Seventeen unit tests and one doctest in `cost_tape.rs` cover an empty tape, a
held task, an unheld type, the exclusive threshold, the time before the first
sample, a deadline that fails a task, a wait equal to the deadline, a
stranded task, a deadline that ends a never-falling signal, the poll grid, a poll that lands in the next window, a sweep,
a sweep that loses a task at every threshold, unsorted input, non-finite
input and the sample builder.
