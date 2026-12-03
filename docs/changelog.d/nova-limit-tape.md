## Limit tape (Nova)

`autumn_harvest_cli::limit_tape` replays a dependency capacity timeline
through an `AdaptiveLimitPolicy`. It answers how fast the cap follows a
capacity loss or gain, where it settles, and how many attempts fail on the
way.

A tape is a list of phases. Each phase has a base latency and a knee. Above
the knee, latency grows with the concurrency. A phase can also fail every
attempt above its knee, as a hard pool or rate limit does. `replay` drives
the production `AdaptiveLimitRegistry` with `try_acquire` and
`LimitPermit::complete` in virtual time. So the tape shows the real windows,
the real probes and the real backoff. The report lists each cap change and,
for each phase, the settled cap, the analytic fixed point, the time to reach
its band, the goodput and the overload share. `sweep` replays one tape for a
list of policies. The module lives in the CLI crate, not in core, and uses
only the public adaptive-limit API. It is pure and in-memory. It adds no
event, no migration and no query.

Seventeen unit tests and one doctest in `limit_tape.rs` cover a steady
dependency, a capacity loss, a capacity gain, a hard capacity, the error
threshold against a hard capacity, a slower dependency, the slot bound,
reproducibility, the first step, attempts in flight at the end, a phase past
the end, the attempt bound, a truncated horizon, bad tapes, a sweep, the fixed-point clamp and the
settled cap.
