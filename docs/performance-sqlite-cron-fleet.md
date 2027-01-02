# An app of cron jobs beside runs that wait for a signal

An app on `SqliteRuntime` often hosts both kinds of run. Cron jobs start,
work and end within one drive. Other runs wait days for a person. Each drive
pass visits every open run. So each cron fire also pays for every parked run.
This page measures that cost, and the change that removes most of it.

Baseline at `trunk-dev` `2063caf`. [Measurement](#measurement) has the numbers
after the change.

Each number is an instruction count (`valgrind --tool=callgrind`) or a heap
count (`valgrind --tool=dhat`). Wall-clock time is not evidence on this
shared machine.

## Workload

[`cron_fleet_profile`](../crates/autumn-harvest-sqlite/benches/cron_fleet_profile.rs)
hosts 3 cron jobs that fire each minute, with the default jitter. The
harness moves the clock to the next wake and calls `run_until_idle`, as an
app driver does. `P` runs did `S` activities each and now wait for a signal.
`T` is the number of minutes. `T=4` less `T=2` is the cost of two minutes,
with the setup cancelled.

[`entity_decision_profile`](../crates/autumn-harvest-sqlite/benches/entity_decision_profile.rs)
sends `N` ops to one keyed entity, one drive per op. An entity waits for its
next op on a signal.

[`runtime_throughput_profile`](../crates/autumn-harvest-sqlite/benches/runtime_throughput_profile.rs)
is the control. Its runs never wait for a signal.

## Profile

Whole program:

| Workload | `Ir` | Heap bytes | Heap blocks |
|---|---:|---:|---:|
| cron, P=0, T=2 | 87,606,750 | 41,960,908 | 46,060 |
| cron, P=0, T=4 | 107,977,072 | 67,687,438 | 57,758 |
| cron, P=20, S=3, T=2 | 251,941,022 | 87,387,041 | 180,499 |
| cron, P=20, S=3, T=4 | 386,879,776 | 142,225,914 | 297,979 |
| cron, P=20, S=24, T=2 | 704,260,487 | 219,280,085 | 751,451 |
| cron, P=20, S=24, T=4 | 986,735,630 | 304,161,238 | 1,262,282 |
| cron, P=20, S=96, T=2 | 2,282,277,830 | 680,589,721 | 2,714,194 |
| cron, P=20, S=96, T=4 | 3,065,895,357 | 867,616,896 | 4,573,114 |
| entity, N=50 | 125,567,030 | 35,490,036 | 94,884 |
| entity, N=100 | 226,211,834 | 65,249,602 | 239,055 |
| entity, N=200 | 532,285,331 | 150,367,648 | 760,338 |
| control, M=50 | 197,501,135 | 59,980,028 | 110,894 |
| control, M=150 | 477,326,234 | 154,622,104 | 277,231 |

Two minutes of the same three cron jobs cost 20.4 M `Ir` with no parked run.
With 20 parked runs they cost 134.9 M at `S=3`, 282.5 M at `S=24` and 783.6 M
at `S=96`. So the history of a parked run sets the cost of a cron job.

Top self entries of P=20, S=24, T=4:

| Self entry | `Ir` | Share |
|---|---:|---:|
| `_int_free` | 81,842,132 | 8.29% |
| `sqlite3VdbeExec` | 69,922,998 | 7.09% |
| `_int_malloc` | 58,164,533 | 5.89% |
| `memcpy` | 56,946,183 | 5.77% |
| `malloc` | 54,465,401 | 5.52% |
| `free` | 35,042,336 | 3.55% |
| `btree_map::IntoIter::dying_next` | 25,421,058 | 2.58% |
| `memset` | 23,966,583 | 2.43% |
| `BTreeMap::insert` | 19,609,512 | 1.99% |
| `drop_glue::<serde_json::Value>` | 17,763,666 | 1.80% |

The self costs are flat, and most of them copy and drop JSON. One caller owns
them. `cold_cycle`, the replay of a run from its first event, has these
inclusive shares:

| Workload | `Ir` | Heap bytes | Heap blocks |
|---|---:|---:|---:|
| cron, P=20, S=3, T=4 | 17.36% | 16.22% | 47.22% |
| cron, P=20, S=24, T=4 | 36.28% | 27.10% | 73.43% |
| cron, P=20, S=96, T=4 | 44.06% | – | – |
| entity, N=200 | 52.80% | – | – |

## Hypothesis

A run that waits keeps its suspended body in memory, so that the next
decision needs no replay. A drive with no new event is a redundant wake. An
activity wait then waits again (issue #2008). A signal wait declines with
`ResumeDeclined::NoResolution`. The driver drops the body and replays the
whole history. The replay ends at the same wait.

A signal wait writes no event of its own, as `WaitForActivity` writes none.
So a resident can push the same wait again with its live channel. The check
of issue #2008 then proves that the cycle only waits. That removes one replay
of the history for each parked run in each pass.

## Change

`resident.rs` in `autumn-harvest`, private code only:

- `Awaiting::into_wait` returns `WaitForSignal` for a parked signal. It
  returned a command only for an activity.
- `only_waits_again` compares each wait with the activity id or the signal
  name that the cycle parked. It compared activity ids only.

The checks of issue #2008 hold for a signal too. The cycle must only wait,
and it must not read the replay position. Any other cycle is dropped, and the
run replays cold. A new signal of another name still declines. A cancel still
replays cold.

A lone timer still declines. A cold replay emits its `StartTimer` again, so
its second wait is not a silent one.

Both backends use this module. This page measures SQLite only.

## Measurement

Whole program, the same harness and the same build flags:

| Workload | `Ir` | Heap bytes | Heap blocks |
|---|---|---|---|
| cron, P=0, T=4 | 107,977,072 → 107,983,521 (+0.01%) | 67,687,438 → 67,687,438 (0.00%) | 57,758 → 57,758 (0.00%) |
| cron, P=20, S=3, T=2 | 251,941,022 → 219,086,121 (-13.04%) | 87,387,041 → 78,115,361 (-10.61%) | 180,499 → 114,739 (-36.43%) |
| cron, P=20, S=3, T=4 | 386,879,776 → 321,803,572 (-16.82%) | 142,225,914 → 123,608,307 (-13.09%) | 297,979 → 166,405 (-44.16%) |
| cron, P=20, S=24, T=2 | 704,260,487 → 526,570,690 (-25.23%) | 219,280,085 → 180,639,965 (-17.62%) | 751,451 → 292,757 (-61.04%) |
| cron, P=20, S=24, T=4 | 986,735,630 → 631,584,309 (-35.99%) | 304,161,238 → 226,376,119 (-25.57%) | 1,262,282 → 344,576 (-72.70%) |
| cron, P=20, S=96, T=2 | 2,282,277,830 → 1,608,756,037 (-29.51%) | 680,589,721 → 540,285,139 (-20.62%) | 2,714,194 → 907,679 (-66.56%) |
| cron, P=20, S=96, T=4 | 3,065,895,357 → 1,717,182,243 (-43.99%) | 867,616,896 → 585,144,357 (-32.56%) | 4,573,114 → 958,982 (-79.03%) |
| entity, N=50 | 125,567,030 → 106,982,006 (-14.80%) | 35,490,036 → 30,799,457 (-13.22%) | 94,884 → 55,957 (-41.03%) |
| entity, N=100 | 226,211,834 → 154,517,786 (-31.69%) | 65,249,602 → 47,482,411 (-27.23%) | 239,055 → 83,710 (-64.98%) |
| entity, N=200 | 532,285,331 → 250,643,441 (-52.91%) | 150,367,648 → 81,255,764 (-45.96%) | 760,338 → 139,546 (-81.65%) |
| control, M=50 | 197,501,135 → 197,285,743 (-0.11%) | -0.02% | -0.01% |
| control, M=150 | 477,326,234 → 478,191,303 (+0.18%) | -0.46% | -0.15% |
| activity fan-out, N=200 | 212,877,441 → 213,734,417 (+0.40%) | 68,899,792 → 69,058,792 (+0.23%) | 122,896 → 122,896 (0.00%) |

The fan-out control is
[`fan_out_drive_profile`](../crates/autumn-harvest-sqlite/benches/fan_out_drive_profile.rs).
Each of its cycles waits again for many activities. The record of a parked
await now holds an activity id or a signal name, so it is larger. This shape
pays 0.40% more `Ir`.

Two minutes of the cron jobs (`T=4` less `T=2`) with 20 parked runs:

| `S` | `Ir` | Change | Heap blocks | Change |
|---:|---|---:|---|---:|
| 3 | 134,938,754 → 102,717,451 | -23.88% | 117,480 → 51,666 | -56.02% |
| 24 | 282,475,143 → 105,013,619 | -62.82% | 510,831 → 51,819 | -89.86% |
| 96 | 783,617,527 → 108,426,206 | -86.16% | 1,858,920 → 51,303 | -97.24% |

The cost of a waiting run no longer grows with its history. An entity drive
is now linear in `N`. An op cost 2.0 M `Ir` from N=50 to N=100, and 3.1 M
from N=100 to N=200. It now costs 1.0 M in both.

The gain needs the resident state. The first drive after a restart, and a run
that the resident cache evicted, still replay cold once.

## What is left

- Each pass still visits each parked run, and a visit costs SQL. An empty
  claim opens and commits a transaction (6.8% of `Ir`). A batch with no write
  opens one too. A skip of runs with no new input needs a design decision.
- A lone timer wait still replays cold on each pass.

## Reproduce

```bash
BIN=$(cargo bench -p autumn-harvest-sqlite --bench cron_fleet_profile \
  --no-run --message-format=json | jq -r 'select(.executable != null) | .executable')
export CRON_PROFILE_SCHEDULES=3 CRON_PROFILE_PARKED=20
for S in 3 24 96; do for T in 2 4; do
  export CRON_PROFILE_PARKED_STEPS=$S CRON_PROFILE_TICKS=$T
  valgrind --tool=callgrind --callgrind-out-file=cg.$S.$T "$BIN"
  valgrind --tool=dhat --num-callers=30 --dhat-out-file=dhat.$S.$T "$BIN"
done; done
callgrind_annotate --inclusive=yes cg.24.4
```

`CRON_PROFILE_PARKED=0` gives the jobs alone. Set `ENTITY_DECISION_PROFILE_N`
for the entity, `SQLITE_THROUGHPUT_WORKFLOWS` for the control and
`FAN_OUT_PROFILE_N` for the fan-out.
