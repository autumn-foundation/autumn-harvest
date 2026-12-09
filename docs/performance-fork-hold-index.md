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
