## Shed tape (Nova)

`autumn_harvest_cli::shed_tape` replays a backlog-age trace through a
`LoadShedPolicy`. It answers when the queue trips, how long it sheds, how
many starts it refuses, and where a sampler gap fails the gate open.

`replay` drives the production `LoadShedder` with `observe` and `check`, so
the tape shows the real hysteresis and the real stale bound. The report lists
each shed episode with its trip offset, end offset, end cause and peak age.
An episode ends when a sample clears it, when its state goes stale, or not at
all before the tape ends. `sweep` replays one tape for a list of policies, so
an operator can pick `trip_age` and `clear_age` from a real
`harvest.queue.oldest_pending_age` export. The module lives in the CLI crate,
not in core, and uses only the public load shed API. It is pure and
in-memory. It adds no event, no migration and no query.

Eleven unit tests and one doctest in `shed_tape.rs` cover an empty tape, a
young backlog, a trip at the start offset, the hysteresis band, flapping in a
narrow band, a stale fail open in a gap and at the tape end, an open episode,
the interval clamp, unsorted input and the shed ratio.
