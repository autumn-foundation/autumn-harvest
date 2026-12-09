# `fork::settle_holds`: index each held loser once per batch

A recorded fork (issue #2000) settles the race losers of each decision batch
in `settle_holds` (`crates/autumn-harvest/src/fork.rs`). The worker calls it
in the decision transaction, through `serve_recorded_activities`.
[`performance-fork-race-outcomes.md`](performance-fork-race-outcomes.md)
ranked each race once per batch. Its "What remains" section names the
largest term left: `held_for_its_winner` still scans the fork and the source
once per held loser. This page measures that term, then removes it.

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or a dhat count. Wall-clock timing is not
admissible evidence on this shared-vCPU machine.

## Workload

[`benches/fork_resolve_profile.rs`](../crates/autumn-harvest/benches/fork_resolve_profile.rs)
drives the public `fork` API. It resolves a batch of K activities through
`resolve_activity`, then settles it through `settle_holds`, as
`serve_recorded_activities` does. The `hold` shape forks
`race(join_all(K), timer)` where the timer won, so every activity is a held
race loser. The `scope` shape forks a cancellation scope of K activities that
a signal cancelled, so every activity fails closed as unavailable. The
`serve` shape at K=1000 holds no loser and is the control. The harness is
unchanged by this work.

```bash
BIN=$(cargo bench -p autumn-harvest --bench fork_resolve_profile --no-run \
  --message-format=json 2>/dev/null \
  | jq -r 'select(.reason=="compiler-artifact" and .target.name=="fork_resolve_profile") | .executable')
FORK_RESOLVE_PROFILE_SHAPE=hold FORK_RESOLVE_PROFILE_N=400 valgrind \
  --tool=callgrind --branch-sim=no --cache-sim=no --callgrind-out-file=cg.out "$BIN"
callgrind_annotate cg.out
callgrind_annotate --inclusive=yes --threshold=100 cg.out
callgrind_annotate --tree=caller --threshold=100 cg.out
FORK_RESOLVE_PROFILE_SHAPE=hold FORK_RESOLVE_PROFILE_N=400 valgrind \
  --tool=dhat --dhat-out-file=dhat.json "$BIN"
```

## Baseline

Measured on `trunk-dev` at `a0bc4be`, 2026-12-09. Host: 4 logical CPUs,
valgrind-3.22.0.

### Profile, `hold` at K=400

| Entry | Inclusive Ir | Share |
|---|---:|---:|
| Program total | 34,817,431 | 100% |
| `resolve_activity` | 14,175,598 | 40.71% |
| `settle_holds` | 12,666,926 | 36.38% |
| `held_for_its_winner` | 12,382,479 | 35.56% |

Top entries by self cost:

| Entry | Self Ir | Share |
|---|---:|---:|
| `resolve_activity` | 9,290,199 | 26.68% |
| `held_for_its_winner` | 8,429,656 | 24.21% |
| `__memcmp_avx2_movbe` | 6,671,549 | 19.16% |
| `_int_malloc` | 1,742,376 | 5.00% |
| `own_override_indices` collect | 1,300,800 | 3.74% |

The caller tree puts 3,179,475 `Ir` of `memcmp` under `held_for_its_winner`
(160,401 calls). Those are the name compares of `scheduled_occurrence` and
`nth_scheduled`. The rest of `memcmp` is under `resolve_activity`.

`held_for_its_winner` inlines four history walks, and each one runs once
per held loser:

- `position` finds the fork index of the loser. It is O(N).
- `scheduled_occurrence` finds the same index again, then counts the earlier
  activities with the same name. It is O(N).
- `nth_scheduled` finds the source index of that occurrence. It is O(N).
- `decision_siblings` walks back and forward over the decision run, once for
  the source and once for the fork. It is O(K).
- `timer_ended` walks the fork after the winner timer. It is O(N).

So a batch of K held losers costs O(K × N). The `scope` shape takes the same
path, then also calls `scheduled_occurrence` again to build its unavailable
failure.

### Scaling

| Shape | K | Total Ir | `settle_holds` Ir | `held_for_its_winner` Ir |
|---|---:|---:|---:|---:|
| `hold` | 100 | 4,564,245 | 1,013,774 | 940,468 |
| `hold` | 200 | 11,791,166 | 3,462,281 | 3,318,051 |
| `hold` | 400 | 34,821,283 | 12,666,621 | 12,382,295 |
| `hold` | 800 | 119,108,546 | 48,290,509 | 47,725,938 |
| `scope` | 100 | 4,950,731 | 1,370,236 | 933,350 |
| `scope` | 200 | 13,057,934 | 4,670,842 | 3,301,608 |
| `scope` | 400 | 39,727,084 | 17,084,331 | 12,353,859 |
| `scope` | 800 | 136,185,128 | 65,089,464 | 47,668,718 |
| `serve` | 1000 | 119,648,781 | 770,933 | |

`held_for_its_winner` grows about four times for each doubling of K.

### Allocations, `hold`

| K | Total bytes | Total blocks | Peak bytes |
|---:|---:|---:|---:|
| 400 | 1,962,042 | 15,239 | 1,636,439 |
| 800 | 3,917,422 | 30,440 | 3,270,907 |

## Hypothesis

`held_for_its_winner` is 35.56% of `hold` at K=400 and 40.07% at K=800. Each
of its walks answers a question whose answer is fixed for the batch. The
fork index and occurrence of an activity id, and the source index of a name
and occurrence, come from one pass over each history. Every held loser of
one race sits in the same decision run, so that run is found once. The
winner timer of one race is the same for every loser, so its state is
checked once. With those answers indexed once per batch, a batch of K held
losers costs O(N + K) lookups, not O(K × N) steps.

## The change

`settle_holds` now builds one `HoldIndex` for its batch, on the first held
loser. A batch with no held loser never builds it. The index holds:

- `ScheduledPositions`: one pass over each history. It maps each fork
  activity id to the index, name and occurrence of its first
  `ActivityScheduled`. It maps each source name and occurrence to its index.
  The unavailable failure of a loser that is not held reads it too.
- `DecisionRuns`, one for the source and one for the fork. It keeps each run
  that `decision_siblings` found, keyed by its start. Maximal runs do not
  overlap, so the run with the last start at or before an index holds that
  index when its end is past it.
- A memo of `timer_ended` by the fork index of the winner timer.
- The existing `SourceTerminals`, `DecisionVerdicts` and `RaceOutcomes`.

Each answer is the same answer that the old walk gave. Two new tests check
that. `scheduled_positions_match_the_scans` compares the index with
`scheduled_occurrence` and `nth_scheduled` on a history that repeats and
interleaves names and schedules one id twice. `decision_runs_match_the_walk`
compares the run memo with `decision_siblings` for every command of a
history with several decisions, in two orders. The existing settle tests
pass unchanged. `nth_scheduled` is now test-only, as the reference scan.

## After

Same harness, same host, same session.

| Shape | K | Total Ir before | Total Ir after | Delta | `settle_holds` before | `settle_holds` after | Delta |
|---|---:|---:|---:|---:|---:|---:|---:|
| `hold` | 100 | 4,564,245 | 4,092,110 | -10.3% | 1,013,774 | 546,462 | -46.1% |
| `hold` | 200 | 11,791,166 | 9,418,522 | -20.1% | 3,462,281 | 1,085,471 | -68.6% |
| `hold` | 400 | 34,821,283 | 24,306,902 | -30.2% | 12,666,621 | 2,158,203 | -83.0% |
| `hold` | 800 | 119,108,546 | 75,099,344 | -36.9% | 48,290,509 | 4,288,870 | -91.1% |
| `scope` | 100 | 4,950,731 | 4,227,803 | -14.6% | 1,370,236 | 651,459 | -52.5% |
| `scope` | 200 | 13,057,934 | 9,688,007 | -25.8% | 4,670,842 | 1,295,850 | -72.3% |
| `scope` | 400 | 39,727,084 | 25,218,936 | -36.5% | 17,084,331 | 2,579,931 | -84.9% |
| `scope` | 800 | 136,185,128 | 76,258,803 | -44.0% | 65,089,464 | 5,143,352 | -92.1% |
| `serve` | 1000 | 119,648,781 | 119,633,417 | -0.01% | 770,933 | 763,992 | -0.9% |

`settle_holds` now doubles for each doubling of K, so the hold path is
linear in K. `held_for_its_winner` falls from 12,382,295 to 1,182,308 `Ir`
for `hold` at K=400 (-90.5%), and from 47,725,938 to 2,352,121 at K=800
(-95.1%). The `serve` control holds no loser and does not move.

An intermediate build with only `ScheduledPositions` measured 27,548,076
`Ir` for `hold` at K=400 (-20.9%). The run and timer memos give the rest.

dhat, `hold`:

| K | Bytes before | Bytes after | Blocks before | Blocks after | Peak before | Peak after |
|---:|---:|---:|---:|---:|---:|---:|
| 400 | 1,962,042 | 2,046,638 | 15,239 | 15,260 | 1,636,439 | 1,676,523 |
| 800 | 3,917,422 | 4,086,018 | 30,440 | 30,463 | 3,270,907 | 3,350,927 |

The index costs 21 blocks and about 85 KB at K=400 (+4.3% bytes). It holds
one entry per scheduled activity of each history, and lives for one batch.

## What remains

At K=400 after the change, `resolve_activity` is 38.22% of `hold` by self
cost, and most of the `memcmp` is under it. It still scans the fork for the
terminal, the scheduled occurrence, the override indices and the marker of
each activity. `own_override_indices` allocates a `Vec` per call (5.35%). It
is a public entry point that the worker calls once per activity, so an index
there needs a change to its signature.
