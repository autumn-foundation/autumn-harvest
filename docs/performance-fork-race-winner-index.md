# `fork::settle_holds`: index the source terminals once per batch

A recorded fork (issue #2000) settles the race losers of each decision batch
in `settle_holds` (`crates/autumn-harvest/src/fork.rs`). The worker calls it
in the decision transaction, through `serve_recorded_activities`.
[`performance-fork-resolve-shapes.md`](performance-fork-resolve-shapes.md)
found that its `hold` and `scope` paths are cubic in the batch size K. That
page lists the first idea of its table: index the first non-loser terminal
of each source activity once per call. This page measures that idea.

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`). Wall-clock timing is not admissible evidence
on this shared-vCPU machine.

## Workload

[`benches/fork_resolve_profile.rs`](../crates/autumn-harvest/benches/fork_resolve_profile.rs)
drives the public `fork` API. The `hold` shape forks
`race(join_all(K), timer)` where the timer won. The `scope` shape forks a
cancellation scope of K activities that a signal cancelled. Both histories
are built before the measured loop. The harness is unchanged by this work.

```bash
BIN=$(cargo bench -p autumn-harvest --bench fork_resolve_profile --no-run \
  --message-format=json 2>/dev/null \
  | jq -r 'select(.reason=="compiler-artifact" and .target.name=="fork_resolve_profile") | .executable')
FORK_RESOLVE_PROFILE_SHAPE=hold FORK_RESOLVE_PROFILE_N=400 valgrind \
  --tool=callgrind --branch-sim=no --cache-sim=no --callgrind-out-file=cg.out "$BIN"
callgrind_annotate --inclusive=yes --threshold=99 cg.out
FORK_RESOLVE_PROFILE_SHAPE=hold FORK_RESOLVE_PROFILE_N=400 valgrind \
  --tool=dhat --dhat-out-file=dhat.json "$BIN"
```

## Baseline

Measured on `trunk-dev` at `cf9f3b9`, 2026-12-06. Host: 4 logical CPUs,
valgrind-3.22.0, Rust 1.99.1.

### Profile, `hold` at K=400

| Entry | Inclusive Ir | Share |
|---|---:|---:|
| Program total | 1,331,229,569 | 100% |
| `settle_holds` | 1,309,079,942 | 98.34% |
| `held_for_its_winner` | 1,309,011,271 | 98.33% |
| `source_race_winner` | 1,133,195,000 | 85.12% |
| The sibling `find` in `source_race_winner` | 1,128,425,600 | 84.77% |
| `resolve_activity` | 14,175,598 | 1.06% |

A second run gave a total of 1,331,229,130. The target is the sibling scan.
It is 84.77% of the run. For each held loser, `resolved_before` scans the
source prefix once per sibling. So a batch costs O(K × K × N).

### Scaling

| Shape | K | Total Ir | `settle_holds` Ir |
|---|---:|---:|---:|
| `hold` | 100 | 32,825,088 | 29,279,614 |
| `hold` | 200 | 195,616,859 | 187,292,974 |
| `hold` | 400 | 1,331,229,569 | 1,309,079,942 |
| `hold` | 800 | 9,779,136,088 | 9,708,323,534 |
| `scope` | 100 | 33,356,592 | 29,781,248 |
| `scope` | 200 | 197,114,638 | 188,732,550 |
| `scope` | 400 | 1,337,120,891 | 1,314,483,091 |
| `scope` | 800 | 9,805,389,172 | 9,734,299,231 |

Each doubling of K multiplies `settle_holds` by 6.4, then 7.0, then 7.4. The
ratio tends to 8, so the path is cubic.

The `serve` shape at K=1000 is the control. Its total is 119,640,107. Its
`settle_holds` costs 767,763, because it holds no loser.

### Allocations, `hold` at K=400

dhat: 1,919,766 bytes in 15,228 blocks. Peak 1,604,919 bytes in 12,812
blocks.

## The change

`settle_holds` now builds a `SourceTerminals` index on its first held loser.
One pass over the source records, for each activity, the index of its first
terminal and of its first terminal that is not a race loser.
`source_race_winner` reads both from the index. The old scan asked "does a
non-loser terminal of this sibling come before the cancel?" The index answers
the same question with one comparison. A batch with no held loser never
builds the index, so `serve`, `override` and `miss` pay nothing.

The timer branch keeps its scan. A race has one timer at most in the
measured shapes, so it is not a cubic term there.

`the_terminal_index_finds_the_winner_that_the_scan_finds` keeps the old scan
as a reference. It checks every loser index of every terminal order of a
three-branch race with a timer, 25,443 histories. Each activity has no
terminal, a completion, a loser terminal, or a loser terminal and then a
completion.

## After

Same harness, same host, same session.

| Shape | K | Total Ir before | Total Ir after | Delta | `settle_holds` before | `settle_holds` after | Delta |
|---|---:|---:|---:|---:|---:|---:|---:|
| `hold` | 100 | 32,825,088 | 16,890,999 | -48.5% | 29,279,614 | 13,345,962 | -54.4% |
| `hold` | 200 | 195,616,859 | 61,713,749 | -68.5% | 187,292,974 | 53,390,289 | -71.5% |
| `hold` | 400 | 1,331,229,569 | 235,400,337 | -82.3% | 1,309,079,942 | 213,251,100 | -83.7% |
| `hold` | 800 | 9,779,136,088 | 915,729,320 | -90.6% | 9,708,323,534 | 844,916,708 | -91.3% |
| `scope` | 100 | 33,356,592 | 17,355,998 | -48.0% | 29,781,248 | 13,780,951 | -53.7% |
| `scope` | 200 | 197,114,638 | 63,002,068 | -68.0% | 188,732,550 | 54,620,424 | -71.1% |
| `scope` | 400 | 1,337,120,891 | 240,371,889 | -82.0% | 1,314,483,091 | 217,734,584 | -83.4% |
| `scope` | 800 | 9,805,389,172 | 937,989,981 | -90.4% | 9,734,299,231 | 866,899,765 | -91.1% |
| `serve` | 1000 | 119,640,107 | 119,642,628 | +0.002% | 767,763 | 770,240 | +0.3% |

After the change, each doubling of K multiplies `settle_holds` by 4.0, 3.99
and 3.96. The path is quadratic. The `serve` control moves within the
`RandomState` noise of its `HashSet`, which the earlier page puts at about
1,000 instructions. The index is also a `HashMap` with `RandomState`. A second
`hold` run at K=400 gave 235,465,285, 0.03% from the first.

dhat, `hold` at K=400:

| | Before | After |
|---|---:|---:|
| Total bytes | 1,919,766 | 1,961,714 |
| Total blocks | 15,228 | 15,236 |
| Peak bytes | 1,604,919 | 1,636,439 |

The index costs 41,948 bytes in 8 blocks for 400 activities. It lives for
one `settle_holds` call.

## What remains

At K=400 after the change, `held_for_its_winner` is 90.47% of the run.
`Value::eq` from `same_command` is 156,761,727 `Ir`, 66.59%. For each loser,
`held_for_its_winner` compares every command of the decision again. That is
the second idea of the
[resolve-shapes table](performance-fork-resolve-shapes.md#ideas-not-implemented):
compare the source and fork decisions once per decision. It is now the
largest term, and it is quadratic. `source_race_winner` is 15.78%, mostly
the sibling walk, which is O(K) per loser.
