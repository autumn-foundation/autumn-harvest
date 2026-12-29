## Semaphore — the SQLite breaker tests do not race a cooldown

Two tests tripped a breaker with a 300 ms cooldown and then expected a
deferral. A slow disk used up the cooldown first, and trunk-dev went red on
Windows. The tests now declare a 60 s cooldown and end it with
`end_breaker_cooldown`. They no longer sleep. No product code changes.
