# `fork::settle_holds`: compare each decision once per batch

A recorded fork (issue #2000) settles the race losers of each decision batch
in `settle_holds` (`crates/autumn-harvest/src/fork.rs`). The worker calls it
in the decision transaction, through `serve_recorded_activities`.
[`performance-fork-race-winner-index.md`](performance-fork-race-winner-index.md)
made the path quadratic. Its "What remains" section names the largest term
left: `held_for_its_winner` compares every command of the decision again for
each held loser. This page measures that term, then removes it.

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
FORK_RESOLVE_PROFILE_SHAPE=hold FORK_RESOLVE_PROFILE_N=400 valgrind \
  --tool=dhat --dhat-out-file=dhat.json "$BIN"
```

## Baseline

Measured on `trunk-dev` at `c221122`, 2026-12-07. Host: 4 logical CPUs,
valgrind-3.22.0.

### Profile, `hold` at K=400

| Entry | Inclusive Ir | Share |
|---|---:|---:|
| Program total | 235,411,713 | 100% |
| `settle_holds` | 213,258,132 | 90.59% |
| `held_for_its_winner` | 213,072,084 | 90.51% |
| `Value::eq` from `same_command` | 156,761,727 | 66.59% |

Top entries by self cost:

| Entry | Self Ir | Share |
|---|---:|---:|
| `BTreeMap<String, Value>::eq` | 59,989,600 | 25.47% |
| `__memcmp_avx2_movbe` | 42,083,996 | 17.87% |
| `Value::eq` (nested) | 32,882,000 | 13.96% |
| `BTreeMap<String, Value>::eq` (nested) | 28,711,600 | 12.19% |
| `RandomState::hash_one` | 13,350,052 | 5.67% |
| `held_for_its_winner` | 12,985,799 | 5.51% |
| `SipHasher13::write` | 12,063,300 | 5.12% |
| The sibling `find` in `source_race_winner` | 10,232,463 | 4.34% |
| `resolve_activity` | 9,290,199 | 3.94% |

The first four entries are the input comparison. For each of the K held
losers, `held_for_its_winner` zips the K commands of the source decision with
the K commands of the fork decision, and compares each pair of inputs. So a
batch compares K × K inputs. Every loser of one batch sits in the same
decision, so K - 1 of those K passes repeat the first one.

### Scaling

| Shape | K | Total Ir | `settle_holds` Ir | `Value::eq` Ir |
|---|---:|---:|---:|---:|
| `hold` | 100 | 16,885,475 | 13,336,094 | 9,793,970 |
| `hold` | 200 | 61,731,067 | 53,403,263 | 39,250,476 |
| `hold` | 400 | 235,411,713 | 213,258,132 | 156,761,727 |
| `hold` | 800 | 915,950,749 | 845,133,793 | 619,661,610 |
| `scope` | 100 | 17,353,971 | 13,774,566 | 9,880,729 |
| `scope` | 200 | 62,977,494 | 54,591,492 | 39,270,978 |
| `scope` | 400 | 240,408,879 | 217,767,216 | 156,832,704 |
| `scope` | 800 | 937,917,114 | 866,822,540 | 624,510,063 |

The `serve` shape at K=1000 is the control. It holds no loser. Its total is
119,646,427.

### Allocations, `hold` at K=400

dhat: 1,961,714 bytes in 15,236 blocks. Peak 1,636,439 bytes in 12,814
blocks.

## Hypothesis

`Value::eq` is 66.59% of `hold` at K=400 and 67.65% at K=800. The decision
verdict depends only on the two decision ranges. `decision_siblings` returns
a maximal run of commands, so its start fixes the range. A memo keyed by the
start of the source range and of the fork range answers every loser after
the first with one lookup. The input comparison then runs once per decision
pair, K pairs per batch, not K × K.
