# `fork::settle_holds`: rank the race outcomes once per decision

A recorded fork (issue #2000) settles the race losers of each decision batch
in `settle_holds` (`crates/autumn-harvest/src/fork.rs`). The worker calls it
in the decision transaction, through `serve_recorded_activities`.
[`performance-fork-decision-compare.md`](performance-fork-decision-compare.md)
removed the repeated input comparison. Its "What remains" section names the
largest term left: the sibling walk in `source_race_winner`. This page
measures that term, then removes it.

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or a dhat count. Wall-clock timing is not
admissible evidence on this shared-vCPU machine.

## Workload

[`benches/fork_resolve_profile.rs`](../crates/autumn-harvest/benches/fork_resolve_profile.rs)
drives the public `fork` API. The `hold` shape forks
`race(join_all(K), timer)` where the timer won. The `scope` shape forks a
cancellation scope of K activities that a signal cancelled. Each activity
input is a JSON object. Both histories are built before the measured loop.
The harness is unchanged by this work.

```bash
BIN=$(cargo bench -p autumn-harvest --bench fork_resolve_profile --no-run \
  --message-format=json 2>/dev/null \
  | jq -r 'select(.reason=="compiler-artifact" and .target.name=="fork_resolve_profile") | .executable')
FORK_RESOLVE_PROFILE_SHAPE=hold FORK_RESOLVE_PROFILE_N=400 valgrind \
  --tool=callgrind --branch-sim=no --cache-sim=no --callgrind-out-file=cg.out "$BIN"
callgrind_annotate --inclusive=yes cg.out
callgrind_annotate --tree=caller --inclusive=yes cg.out
FORK_RESOLVE_PROFILE_SHAPE=hold FORK_RESOLVE_PROFILE_N=400 valgrind \
  --tool=dhat --dhat-out-file=dhat.json "$BIN"
```

## Baseline

Measured on `trunk-dev` at `baf0123`, 2026-12-08. Host: 4 logical CPUs,
valgrind-3.22.0.

### Profile, `hold` at K=400

| Entry | Inclusive Ir | Share |
|---|---:|---:|
| Program total | 71,672,753 | 100% |
| `settle_holds` | 49,517,828 | 69.09% |
| `held_for_its_winner` | 49,234,710 | 68.69% |
| `source_race_winner` | 37,202,604 | 51.91% |
| Its sibling `find` | 35,406,992 | 49.40% |
| `hash_one` called from that `find` | 25,216,800 | 35.18% |

Top entries by self cost:

| Entry | Self Ir | Share |
|---|---:|---:|
| `RandomState::hash_one` | 13,350,052 | 18.63% |
| `SipHasher13::write` | 12,107,300 | 16.89% |
| The sibling `find` in `source_race_winner` | 10,180,992 | 14.20% |
| `resolve_activity` | 9,290,199 | 12.96% |
| `held_for_its_winner` | 8,347,456 | 11.65% |
| `__memcmp_avx2_movbe` | 6,680,726 | 9.32% |
| `_int_malloc` | 1,741,923 | 2.43% |
| `source_race_winner` | 1,732,412 | 2.42% |

The symbol `hash_one::<&UpdateId>` is the shared body of every 16-byte id
hash. The caller tree puts 25,216,800 of its `Ir` under the sibling `find`.
That is the `SourceTerminals::first_outcome` lookup of each sibling. For
each of the K held losers, `source_race_winner` walks the K siblings of the
decision, and hashes the id of each one. So a batch makes K × K lookups, and
K - 1 of the K walks repeat the first one.

### Scaling

| Shape | K | Total Ir | `settle_holds` Ir | `source_race_winner` Ir |
|---|---:|---:|---:|---:|
| `hold` | 100 | 6,836,962 | 3,286,201 | 2,345,854 |
| `hold` | 200 | 20,956,064 | 12,626,880 | 9,321,503 |
| `hold` | 400 | 71,660,253 | 49,505,292 | 37,189,808 |
| `hold` | 800 | 266,973,945 | 196,155,609 | 148,727,621 |
| `scope` | 100 | 7,206,837 | 3,626,066 | 2,327,352 |
| `scope` | 200 | 22,200,272 | 13,812,904 | 9,294,503 |
| `scope` | 400 | 76,510,664 | 53,867,635 | 37,127,808 |
| `scope` | 800 | 283,928,377 | 212,832,437 | 148,591,614 |

`source_race_winner` grows four times for each doubling of K. The `serve`
shape at K=1000 is the control. It holds no loser. Its total is
119,647,242.

### Allocations, `hold` at K=400

dhat: 1,961,830 bytes in 15,237 blocks. Peak 1,636,439 bytes in 12,814
blocks.

## Hypothesis

`source_race_winner` is 51.91% of `hold` at K=400 and 55.71% at K=800. Each
sibling of a decision has one resolve position: the first outcome of an
activity, or the first fire of a timer after it starts. That position does
not depend on which loser asks. A loser at cancel position `c` has a
provable winner when exactly one other sibling resolves before `c`. So a
list of the sibling resolve positions, sorted once per decision, answers
each loser from its first three entries. The walk then runs once per
decision, not once per loser.

## The change

`settle_holds` now keeps a `RaceOutcomes` memo for its batch. On the first
request for a decision, the memo walks the siblings once. It records the
resolve position of each sibling that resolves, then sorts the pairs. An
activity resolves at its first outcome in `SourceTerminals`. A timer
resolves at its first fire after it starts. `source_race_winner` reads the
sorted prefix that resolves before the cancel of its loser. It leaves the
loser out, and stops after two candidates. So it reads at most three
entries. `held_for_its_winner` passes the decision range that it already
holds, so the winner no longer walks the run again.

The rule is the same. A sibling counts when it resolves before the loser
cancel, and exactly one counting sibling is the winner. The old walk
returned the first counting sibling by position. With exactly one, the
first by position and the first by resolve order are the same sibling. A
batch with no held loser never asks the memo, and an empty `HashMap` does
not allocate.

Two tests cover the change.
`the_terminal_index_finds_the_winner_that_the_scan_finds` compares the
memo with the reference scan on 25,443 race histories. It now shares one
memo across every loser of a history, as a batch does.
`each_decision_of_a_history_ranks_its_own_race` asks about two races in two
decisions. It fails when the memo keeps one ranking for the whole history.

## After

Same harness, same host, same session.

| Shape | K | Total Ir before | Total Ir after | Delta | `settle_holds` before | `settle_holds` after | Delta |
|---|---:|---:|---:|---:|---:|---:|---:|
| `hold` | 100 | 6,836,962 | 4,560,073 | -33.3% | 3,286,201 | 1,013,730 | -69.2% |
| `hold` | 200 | 20,956,064 | 11,787,115 | -43.8% | 12,626,880 | 3,462,358 | -72.6% |
| `hold` | 400 | 71,660,253 | 34,816,500 | -51.4% | 49,505,292 | 12,665,966 | -74.4% |
| `hold` | 800 | 266,973,945 | 119,103,838 | -55.4% | 196,155,609 | 48,289,929 | -75.4% |
| `scope` | 100 | 7,206,837 | 4,946,593 | -31.4% | 3,626,066 | 1,370,240 | -62.2% |
| `scope` | 200 | 22,200,272 | 13,054,408 | -41.2% | 13,812,904 | 4,671,458 | -66.2% |
| `scope` | 400 | 76,510,664 | 39,723,092 | -48.1% | 53,867,635 | 17,084,481 | -68.3% |
| `scope` | 800 | 283,928,377 | 136,180,811 | -52.0% | 212,832,437 | 65,089,289 | -69.4% |
| `serve` | 1000 | 119,647,242 | 119,642,917 | -0.004% | | | |

`source_race_winner` falls from 37,202,604 to 267,897 `Ir` for `hold` at
K=400 (-99.3%), and from 148,727,621 to 535,567 at K=800 (-99.6%). It now
grows linearly in K. The `serve` control holds no loser, and moves within
the `RandomState` noise of its `HashSet`.

dhat, `hold` at K=400:

| | Before | After |
|---|---:|---:|
| Total bytes | 1,961,830 | 1,962,042 |
| Total blocks | 15,237 | 15,239 |
| Peak bytes | 1,636,439 | 1,636,439 |

The memo costs two blocks, 212 bytes in all, for one decision.

## What remains

At K=400 after the change, the self cost of `held_for_its_winner` is 24.21%
of `hold`, and `resolve_activity` is 26.68%. Both still scan the history
once per activity. `held_for_its_winner` finds the fork position of the
loser with `position`, then finds its source position with
`scheduled_occurrence` and `nth_scheduled`. Each is O(N) per loser, so the
hold path stays quadratic. One index of scheduled positions per batch could
answer each of them with a lookup. `resolve_activity` is a public entry
point that the worker calls once per activity, so an index there needs a
change to its signature. Both are left for a later change.
