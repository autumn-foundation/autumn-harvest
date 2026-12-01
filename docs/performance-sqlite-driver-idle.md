# SQLite driver: an idle driver waits for its next deadline

**Outcome: one change shipped** ([ADR 0021](adr/0021-sqlite-driver-deadline-wait.md)).
An idle SQLite driver used to run a full drive pass on each tick, four times
each second. It now sleeps until its next deadline, with a ceiling of 5
seconds. With 1,000 parked runs, the idle app uses 95% less CPU. Under
traffic, a durable timer fires 3 ms late on average instead of 99 ms.

| Shape | Measure | Before | After | Change |
|---|---|---:|---:|---:|
| Idle, 1,000 parked runs | instructions each second (model) | 604,383,492 | 31,153,337 | −94.8% |
| Idle, 100 parked runs | instructions each second (model) | 59,027,552 | 3,037,635 | −94.9% |
| Idle, 1,000 parked runs | process CPU, ms each second | 86.9 | 4.7 | −94.6% |
| Idle, 100 parked runs | process CPU, ms each second | 10.7 | 0.7 | −94% |
| Idle, no runs | process CPU, ms each second | 0.7 | 0.0 | at the resolution |
| Timer of 1 s, under traffic | lateness, mean / p50 / p90 / max | 99.2 / 87 / 197 / 250 ms | 3.3 / 3 / 4 / 5 ms | −97% (mean) |
| Timer of 1 s, one run at a time | lateness, mean / p50 / p90 / max | 7.3 / 7 / 8 / 9 ms | 3.4 / 3 / 4 / 7 ms | −53% (mean) |

## What an idle pass costs

`SqliteRuntime::poll_once` drives a decision cycle for each running run. It
does so for a run that only waits for a signal, too. So an idle pass costs
in proportion to the parked runs. The counts below are deterministic
`valgrind --tool=callgrind` instruction counts, for one call, with a warm
history and a compiled statement.

| Parked runs | One idle pass | One `next_wake_after` read | Read ÷ pass |
|---:|---:|---:|---:|
| 0 | 11,623 | 23,761 | — |
| 100 | 14,756,888 | 431,289 | 2.9% |
| 1,000 | 151,095,873 | 4,670,811 | 3.1% |

An idle pass thus costs about 151,000 instructions for each parked run. A
repeat of the 100-run pass differed by 0.06%.

## The model

- **Before.** The driver slept one tick (250 ms) after each idle pass. So it
  ran 4 passes each second: `4 × pass`.
- **After.** The driver sleeps until the next deadline, and at most 5
  seconds. With no deadline, it runs one pass and one read each ceiling:
  `(pass + read) ÷ 5`.

At 1,000 parked runs that is 604.4 million against 31.2 million instructions
each second, 19.4 times fewer. The measured CPU time fell 18.6 times. So the
model and the measurement agree.

The CPU time that is left is the pass at each ceiling. The ceiling only
bounds the effect of a jump of the wall clock. A longer ceiling would cut
that cost in proportion. A pass that skips a run with no new input would cut
it too. Neither is part of this change.

## Timer lateness

The `lateness` mode starts runs of a workflow that stamps the wall clock,
sleeps on a durable timer of 1 second, and stamps again. The output is the
time between the stamps, less the second. It also holds the time that the
cycle takes to arm the timer, so it is an upper bound.

- **One run at a time.** Each run starts after the last one ends, after a
  random pause. The old loop was already close to the deadline here. Its
  ticks start at the pass that armed the timer, so the fourth tick lands on
  the deadline.
- **Under traffic.** 60 runs start at random gaps of 0 to 600 ms. Starts and
  other runs move the old tick against each deadline, so a timer fired
  anywhere in the 250 ms after it was due. The new loop fires it within
  5 ms.

## Why no update hook

An update hook and a commit hook see only the changes of their own
connection. `PRAGMA data_version` changes only for a commit of another
connection. The writer lock refuses a second writer, and each write of this
process is a driver command, which wakes the driver at once. So only time is
left to watch, and `next_wake_after` already reads the next deadline.

## Method

The harness is `crates/autumn-harvest-plugin/benches/sqlite_driver_idle_profile.rs`.
It uses only the public API. The A/B built the same harness twice, once with
the `driver.rs` of the base commit and once with the change. No other file
differs between the two binaries. The machine has 4 vCPUs (Intel Xeon,
2.30 GHz).

- **Instruction counts.** The `component` mode parks the runs on a file,
  drives them to idle, then makes one warm pass and one warm read. It then
  calls each function 10 times. Callgrind collects only inside it.
- **CPU time.** The `idle` mode boots a real app through `TestApp`, parks the
  runs, and waits 3 seconds. It then reads `utime + stime` from
  `/proc/self/stat` over three windows of 10 seconds. The resolution is
  10 ms, 1 ms each second over a window. CPU time is not wall-clock time,
  but it still varies a little on a shared machine. So the instruction
  model is the main evidence, and the CPU time confirms it.
- **Lateness.** This is a wall-clock quantity by nature. The gaps come from
  a fixed-seed generator, so both builds see the same schedule.

## Reproduce

```text
cargo bench -p autumn-harvest-plugin --features sqlite \
  --bench sqlite_driver_idle_profile --no-run --message-format=json
BIN=target/release/deps/sqlite_driver_idle_profile-<hash>

# Instruction counts, for N in 0, 100 and 1000:
SQLITE_IDLE_MODE=component SQLITE_IDLE_N=1000 SQLITE_IDLE_REPS=10 \
  valgrind --tool=callgrind --branch-sim=no --cache-sim=no \
  --toggle-collect='*idle_passes*' "$BIN"
SQLITE_IDLE_MODE=component SQLITE_IDLE_N=1000 SQLITE_IDLE_REPS=10 \
  valgrind --tool=callgrind --branch-sim=no --cache-sim=no \
  --toggle-collect='*next_wake_reads*' "$BIN"

# CPU time of an idle app:
SQLITE_IDLE_MODE=idle SQLITE_IDLE_N=1000 "$BIN"

# Lateness, one run at a time and under traffic:
SQLITE_IDLE_MODE=lateness SQLITE_IDLE_N=20 SQLITE_IDLE_GAP_MS=0 "$BIN"
SQLITE_IDLE_MODE=lateness SQLITE_IDLE_N=60 SQLITE_IDLE_GAP_MS=600 "$BIN"
```

For the "before" binary, put the `driver.rs` of the base commit in place,
build again, and restore the file.
