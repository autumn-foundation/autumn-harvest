## `harvest circuit forecast` (Nova)

`harvest circuit forecast` shows what a circuit breaker policy does through
an outage before the outage happens. It is local: it sends no request and
opens no database.

The command replays the breaker state machine against one call every
`--interval-ms` and a dependency that is down for `--outage-secs`. It
reports the trip time, the calls that hit the dead dependency, the probes
and failed probes, and the close time. It also reports how long a healed
dependency stays shielded, and how many healthy calls the breaker turns
away in that time. `--latency-ms` shows how many more calls start before
the trip when failures report late. `--format json` prints one object.

The forecast lives in `autumn-harvest-cli/src/circuit_forecast.rs`. The core
crate is unchanged. It adds no event, no migration and no query. Twelve unit
tests and one doctest cover the threshold, the window, the latency, the
cooldown trade-off, the arrival cap and the argument parser. One test drives
the live `CircuitBreakerRegistry` over 216 policy, latency and outage
combinations and asserts that its counts equal the forecast.
