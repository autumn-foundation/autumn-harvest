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
