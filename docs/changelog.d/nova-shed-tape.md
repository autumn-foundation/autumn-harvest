## Shed tape (Nova)

`autumn_harvest_cli::shed_tape` replays a backlog-age trace through a
`LoadShedPolicy`. It answers how often a band trips, which starts it sheds,
and how many starts leak through when the sampler falls behind.

`replay` drives the production `LoadShedder` with `observe` and `check`. So
the tape shows the real hysteresis, the real stale bound and the real
fail-open behavior. The report lists each shed episode with its trip time, end
time, end reason and peak age. An episode ends `Cleared`, `FailedOpen` or
`Open`. A start that the gate admits only because its last sample went stale
counts as leaked. `sweep` replays one tape for a list of policies, so an
operator can pick a band from a real backlog trace. The module lives in the
CLI crate, not in core, and uses only the public load-shed API. It is pure and
in-memory. It adds no event, no migration and no query.

Eleven unit tests and one doctest in `shed_tape.rs` cover an empty tape, a
spike, the hysteresis band, the inclusive thresholds, a flapping band, a
sample gap that fails open, a late clear, a start at a tripping sample,
unsorted input, the interval clamp and the sample builder.
